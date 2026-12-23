"""The master: one per server. Schedules units onto workers, never runs user code itself
(DESIGN.md, sections 5, 7 and 9).

Scope so far (milestones 2 to 4): a fixed number of workers, rows with affinity, order and
start policies, validation and done steps, retries with limits, runs-alone for units that killed two workers, the
leave rules, stop (drain / now), signals, and freeing the claims of servers that are gone.
"""
from __future__ import annotations

import errno
import fnmatch
import logging
import multiprocessing as mp
import os
import signal
import socket
import time
from dataclasses import dataclass, field, fields
from multiprocessing.connection import wait as mp_wait

from . import fs
from .folder import SERVERS, STEP, FarmFolder, RowSpec
from .worker import EXIT_NO_MEMORY, EXIT_SETUP, worker_main

log = logging.getLogger('farmkit')

LEAVE_AFTER = 5             # the first this many units all fail: something is wrong here
ROW_AFTER = 5               # this many failures of one row in a row: leave it to the others
FEW = 16                    # rows up to this long cannot use many workers ('few_first')


@dataclass
class Timing:
    """Periods of the master's chores (seconds). Tests shorten them."""
    status_s: float = 10.0          # write the status file for check
    refresh_s: float = 20.0         # re-read what the other servers did
    idle_refresh_s: float = 5.0     # ... when there is nothing to do here
    abandoned_s: float = 60.0       # look for claims of servers that are gone
    stop_s: float = 1.0             # look for stop requests
    lock_s: float = 30.0            # check that our server lock is still ours
    retry_s: float = 5.0            # pause after an error of the shared volume, ...
    give_up_s: float = 900.0        # ... and how long such errors may last
    report_s: float = 0.5           # workers' report() throttle
    beat_s: float = fs.BEAT_S       # server lock heartbeat
    recheck_s: float = 65.0         # look again at items that seem unusable (done step)
    stale_s: float = fs.STALE_S     # a server without heartbeat for this long is gone

    @classmethod
    def of(cls, overrides: dict | None) -> 'Timing':
        known = {f.name for f in fields(cls)}
        bad = set(overrides or {}) - known
        if bad:
            raise ValueError(f'unknown timing settings: {", ".join(sorted(bad))}')
        return cls(**(overrides or {}))


@dataclass(eq=False)
class WorkerHandle:
    id: int
    proc: object
    conn: object
    ready: bool = False
    unit: tuple | None = None       # (RowSpec, index, claim token) being computed
    since: float = 0.0              # when it got its unit (time.time())
    report: str | None = None
    alone: bool = False             # its unit runs with nothing else on this server
    last: tuple | None = None       # (RowSpec, index) it finished last, whose state it holds


def _order(rows: list, how: str) -> list:
    """Rows in the order they are started (DESIGN.md, 7.2). Ties keep the order given."""
    if how == 'smallest':
        return sorted(rows, key=lambda r: r.cost)
    if how == 'largest':
        return sorted(rows, key=lambda r: -r.cost)
    if how == 'few_first':
        return sorted(rows, key=lambda r: (0, -r.cost) if len(r) <= FEW else (1, r.cost))
    return list(rows)


def _fmt_unit(row: RowSpec, index: int) -> str:
    if index == STEP:
        return f'{row.name} done()'
    return row.name if len(row) == 1 else f'{row.name}[{index}]'


def _clock() -> float:
    """Seconds, also counting the time this machine was suspended."""
    return time.clock_gettime(time.CLOCK_BOOTTIME)


def _last_line(text: str) -> str:
    lines = [x for x in (text or '').strip().splitlines() if x.strip()]
    return lines[-1].strip() if lines else '?'


def _why_dead(code) -> str:
    if code == EXIT_NO_MEMORY:
        return 'out of memory (MemoryError)'
    if code is not None and code < 0:
        why = f'killed by signal {-code}'
        return why + (' (probably out of memory)' if code == -signal.SIGKILL else '')
    return f'exit code {code}'


def _memory_like(code) -> bool:
    return code in (EXIT_NO_MEMORY, -signal.SIGKILL)


class Server:
    def __init__(self, folder: FarmFolder, worker_cls, name: str, workers: int,
                 only=None, retry_failed=False, timing: Timing | None = None):
        self.folder = folder
        self.cls = worker_cls
        self.name = name
        self.asked = self.target = workers
        self.only = list(only) if only else None
        self.retry_failed = retry_failed
        self.t = timing or Timing()
        settings = folder.settings()
        self.max_errors = settings['limits']['max_errors']
        self.max_deaths = settings['limits']['max_deaths']
        self.row_order = settings.get('row_order', 'given')
        self.start = settings.get('start', 'sequential')
        self.has_step = settings.get('done_step', False)
        self.args = folder.args()
        self.lock = folder.server_lock(name, beat_s=self.t.beat_s, stale_s=self.t.stale_s)
        self.ctx = mp.get_context('spawn')
        self.workers: list[WorkerHandle] = []
        self.next_id = 0
        self.rows: list[RowSpec] = []
        self.done: dict[str, set] = {}
        self.claimed: dict[str, set] = {}
        self.problems: dict[str, dict] = {}
        self.failed_here: set = set()   # (row id, index) of units that failed on this server
        self.row_fails: dict[str, int] = {}     # failures in a row here, per row
        self.left_rows: set = set()     # rows this server leaves to the others
        self.refreshed = None
        self.last = {}                  # chore -> time.monotonic() when last done
        self.since = None               # start, on the volume's clock
        self.started = time.strftime('%Y-%m-%d %H:%M:%S')
        self.signals = 0
        self.stopping = None            # None / 'drain' / 'now'
        self.failure = None             # why this server has to leave
        self.good = self.bad = 0        # units done / failed here
        self.bad_starts = 0
        self.waiting = False            # logged that it waits for other servers
        self.stats = {}                 # group -> {'units', 'seconds'}
        self.on_started = None          # callback once running (detach)

    # -- life cycle ---------------------------------------------------------------------- #

    def run(self) -> tuple[int, str]:
        """Join the farm and work until there is nothing left or it is stopped. Returns
        (exit code, final state): 0 = all finished; 1 = failures left, or left early."""
        if not self.lock.try_acquire():
            o = fs.read_owner(self.lock.path)
            beat = fs.heartbeat_age(self.lock.path)
            raise RuntimeError(
                f'a server named {self.name} is already working on this farm (host '
                f'{o.get("host", "?")}, pid {o.get("pid", "?")}, last sign of life '
                f'{beat if beat is None else round(beat)} s ago). Give this one another name if '
                f'it is a different machine. If that server crashed on another machine, its lock '
                f'expires {fs.STALE_S:.0f} s after its last sign of life.')
        state = 'crashed'
        try:
            self.since = fs.fs_now(self.folder.p(SERVERS))
            previous = fs.read_json(self.folder.p(SERVERS, f'{self.name}.json'), {})
            self.stats = previous.get('stats', {})
            self._prepare()
            self.write_status('running')
            if self.on_started:
                self.on_started()
            rc = self._loop()
            state = (f'left: {self.failure}' if self.failure else
                     'stopped' if self.stopping else 'finished' if rc == 0 else 'failures left')
        except KeyboardInterrupt:
            rc, state = 1, 'stopped'
        finally:
            try:
                self._close(state)
            finally:
                self.lock.release()
        log.info('server %s: %s', self.name, state)
        return rc, state

    def _prepare(self):
        rows = self.folder.rows()
        if self.only:
            rows = [r for r in rows if any(fnmatch.fnmatchcase(r.name, pat) for pat in self.only)]
            if not rows:
                raise ValueError(f'no row matches only={self.only}')
        self.rows = _order(rows, self.row_order)
        self.refresh()
        if self.retry_failed:
            for row in rows:
                for i, p in list(self.problems[row.id].items()):
                    if self.given_up(p):
                        log.info('trying again: %s', _fmt_unit(row, i))
                        self.folder.clear_problem(row.id, i)
                        del self.problems[row.id][i]
        n_items = sum(len(r) for r in rows)
        n_done = sum(len(self.done[r.id] - {STEP}) for r in rows)
        log.info('server %s: %d worker(s) on %s; %d rows, %d of %d items done',
                 self.name, self.target, self.folder.path, len(rows), n_done, n_items)

    # -- what is where --------------------------------------------------------------------- #

    def refresh(self, max_age: float = 0.0) -> None:
        """Re-read done markers, claims and problems (what the other servers did)."""
        if self.refreshed is not None and time.monotonic() - self.refreshed < max_age:
            return
        # A finished row stays finished: no need to look at it again.
        rows = [r for r in self.rows if len(self.done.get(r.id, ())) < len(r) + self.has_step]
        for rid, (done, claims, problems) in self.folder.snapshot(rows).items():
            # (not merged with what we knew: a done step may have found items unusable)
            self.done[rid], self.claimed[rid], self.problems[rid] = done, claims, problems
        self.refreshed = time.monotonic()

    def given_up(self, problem: dict) -> bool:
        return problem.get('deaths', 0) >= self.max_deaths or problem.get('errors', 0) >= self.max_errors

    @staticmethod
    def runs_alone(problem: dict) -> bool:
        """A unit that killed two workers: kept for the end, then run with nothing else on
        this server. One death can be bad luck: the kernel picks its victim."""
        return problem.get('deaths', 0) >= 2

    def mine(self):
        return {(w.unit[0].id, w.unit[1]) for w in self.workers if w.unit}

    def free(self, kind: str = 'now'):
        """Units nobody is computing, of one kind: done steps first (their row's results are
        one step away), then items, row by row. Kinds:
        'now'    the others;
        'later'  units that failed on this server: tried again once nothing else is left
                 here (time for a passing problem to pass; other servers go first);
        'alone'  units that killed two workers: last, with nothing else running here."""
        rows = [r for r in self.rows if r.id not in self.left_rows]
        if self.has_step:
            for row in rows:
                if len(self.done[row.id]) == len(row) and self.kind(row, STEP) == kind:
                    yield row, STEP
        for row in rows:
            if len(self.done[row.id]) < len(row):
                for i in range(len(row)):
                    if self.kind(row, i) == kind:
                        yield row, i

    def kind(self, row: RowSpec, i: int) -> str | None:
        """'now', 'later' or 'alone' (see free); None if the unit is not to be had."""
        if i in self.done[row.id] or i in self.claimed[row.id]:
            return None
        p = self.problems[row.id].get(i, {})
        if self.given_up(p):
            return None
        return 'alone' if self.runs_alone(p) else \
            'later' if (row.id, i) in self.failed_here else 'now'

    def choose(self, kind: str):
        """The next unit to start, or None: the first free one, or with start='spread' one
        in the longest stretch of free items of its row: at its start, or in its middle if
        somebody is computing the item before it and about to walk into it."""
        first = next(self.free(kind), None)
        if first is None or self.start != 'spread' or first[1] == STEP or kind != 'now':
            return first
        row = first[0]
        best, at, n = 0, first[1], 0
        for i in range(len(row) + 1):
            if i < len(row) and self.kind(row, i) == 'now':
                n += 1
                continue
            if n > best:
                best, at = n, i - n
            n = 0
        return row, at + best // 2 if at - 1 in self.claimed[row.id] else at

    def has_free(self, kind: str = 'now') -> bool:
        return next(self.free(kind), None) is not None

    def has_any_free(self) -> bool:
        return any(self.has_free(k) for k in ('now', 'later', 'alone'))

    # -- main loop ----------------------------------------------------------------------- #

    def due(self, chore: str, every: float) -> bool:
        now = time.monotonic()
        if now - self.last.get(chore, -1e18) < every:
            return False
        self.last[chore] = now
        return True

    def _loop(self) -> int:
        """Steps until done. An error of the shared volume interrupts one step only; it is
        tried again for up to give_up_s (claims it left are found by free_abandoned)."""
        troubled_since = None
        last_step = _clock()
        while True:
            try:
                now = _clock()
                if now - last_step > self.t.stale_s / 2:
                    log.warning('WARNING: this server was stalled for %.0f s; checking its claims',
                                now - last_step)
                    self.last.pop('lock', None)         # before anything else in this step
                last_step = now
                rc = self.step()
                troubled_since = None
            except OSError as e:
                rc = None
                self.last.pop('lock', None)     # the others may have given us up meanwhile
                if _disk_full(e):
                    self.leave('the disk is full (' + str(e) + ')')
                elif troubled_since is None:
                    troubled_since = time.monotonic()
                    log.warning('WARNING: %s; trying again', e)
                elif time.monotonic() - troubled_since > self.t.give_up_s:
                    raise
                time.sleep(self.t.retry_s)
            if rc is not None:
                return rc

    def step(self):
        if self.due('lock', self.t.lock_s):
            self.keep_claims()
        if self.signals or self.failure or self.due('stop', self.t.stop_s):
            self.check_stop()
        if self.stopping == 'now':
            self.kill_busy('stopped now')
            return 1
        if self.stopping and not self.busy() and not self.starting():
            return 1 if self.failure else 0
        if not self.stopping and self.due('abandoned', self.t.abandoned_s):
            self.free_abandoned()
        if not self.stopping:
            self.assign()
            self.spawn()
        rc = None
        if not self.busy() and not self.starting():
            rc = self.nothing_running()
        self.receive()
        if self.due('status', self.t.status_s):
            self.write_status()
        return rc

    def keep_claims(self) -> None:
        """If this server did not respond for so long that the others gave it up (frozen,
        or cut off from the volume), they may have taken its units, or its name. Sign in
        again if needed, and give up what somebody else is computing by now."""
        new = False
        if self.lock.lost():
            log.warning('WARNING: this server lost its lock (it did not respond for too long); '
                        'signing in again')
            self.lock.release()
            if not self.lock.try_acquire():
                self.failure = f'another server named {self.name} has started meanwhile'
                self.stopping = 'now'
                log.error('ERROR: %s; stopping now', self.failure)
                return
            new = True
        for w in self.busy():
            row, index, token = w.unit
            owner = fs.read_owner(self.folder.claim_path(row.id, index), strict=True)
            if owner.get('token') == token:
                if not new:
                    continue
                self.folder.unclaim(row.id, index, token)   # it names our old lock
            elif owner and owner.get('server_token') == self.lock.token:
                w.unit = (row, index, owner['token'])       # ours: an error cut this short before
                continue
            elif owner:
                self.abandon(w, f'{owner.get("server", "another server")} took it over')
                continue
            token = self.take(row, index, w.alone)
            if token:
                w.unit = (row, index, token)
            else:
                self.abandon(w, 'another server took it over')

    def abandon(self, w: WorkerHandle, why: str) -> None:
        """Stop computing a unit, without counting a failure."""
        row, index, token = w.unit
        self.kill(w)
        self.workers.remove(w)
        if self.folder.unclaim(row.id, index, token):
            self.claimed[row.id].discard(index)
        log.info('released %s (%s)', _fmt_unit(row, index), why)

    def check_stop(self):
        req = self.folder.stop_request(self.name, self.since)
        if self.signals:
            req = 'now' if self.signals > 1 or req == 'now' else 'drain'
        if self.failure:
            req = req or 'drain'
        if req and req != self.stopping and self.stopping != 'now':
            self.stopping = req
            n = len(self.busy())
            log.info('stopping now' if req == 'now' else
                     f'stopping: finishing the {n} unit(s) being computed, starting no more'
                     + (' (Ctrl-C again to stop now)' if self.signals and n else ''))

    def leave(self, why: str):
        if not self.failure:
            self.failure = why
            log.error('ERROR: %s. Leaving once the running units are done.', why)

    def nothing_running(self):
        """No worker busy or starting: is the run over for this server?"""
        self.refresh(self.t.idle_refresh_s)
        if self.has_any_free():
            self.waiting = False
            return None
        mine = self.mine()
        others = [(row, i) for row in self.rows for i in self.claimed[row.id]
                  if i not in self.done[row.id] and (row.id, i) not in mine]
        if others:
            if not self.waiting:
                log.info('nothing left to start: waiting in case another server fails '
                         '(%d unit(s) running elsewhere; stop or Ctrl-C to leave)', len(others))
                self.waiting = True
            if self.due('abandoned_idle', self.t.idle_refresh_s):
                self.free_abandoned()
            time.sleep(0.2)
            return None
        failed = [(row, i) for row in self.rows for i, p in self.problems[row.id].items()
                  if self.given_up(p) and i not in self.done[row.id]]
        if failed:
            log.info('finished, except for %d unit(s) given up (see check; retry with '
                     'run(retry_failed=True))', len(failed))
        left = [r.name for r in self.rows if r.id in self.left_rows
                and len(self.done[r.id]) < len(r) + self.has_step]
        if left:
            log.info('finished, except for rows left alone after %d failures in a row: %s',
                     ROW_AFTER, ', '.join(left))
        if failed or left:
            return 1
        log.info('all units are finished')
        return 0

    # -- handing out work ------------------------------------------------------------------ #

    def busy(self):
        return [w for w in self.workers if w.unit]

    def starting(self):
        return [w for w in self.workers if not w.ready]

    def idle(self):
        return [w for w in self.workers if w.ready and not w.unit]

    def take(self, row: RowSpec, index: int, alone: bool = False) -> str | None:
        """Claim a unit; None if somebody has it, or if it turns out to be done, given up or
        (unless ``alone``) to be run alone by now."""
        self.claimed[row.id].add(index)     # by us, or (if this fails) by somebody else
        if os.path.exists(self.folder.claim_path(row.id, index)):
            return None                     # (cheaper than trying)
        token = self.folder.claim(row.id, index, self.name, self.lock.token)
        if token is None:
            return None
        # Our view may be old: look again, now that nobody else can be computing it.
        fs.see_changes(os.path.dirname(self.folder.done_path(row.id, index)))
        if self.folder.is_done(row.id, index):
            self.done[row.id].add(index)
            self.drop(row, index, token)
            return None
        if index == STEP:
            done = {i for i in self.folder.done_in(row.id) if i < len(row)}
            if len(done) < len(row):        # an item was found unusable since we looked
                self.done[row.id] = done
                self.drop(row, index, token)
                return None
        p = self.folder.problem(row.id, index)          # (the same: failures elsewhere)
        if p:
            self.problems[row.id][index] = p
        if self.given_up(p) or (self.runs_alone(p) and not alone):
            self.drop(row, index, token)
            return None
        return token

    def drop(self, row: RowSpec, index: int, token: str | None) -> None:
        self.folder.unclaim(row.id, index, token)
        self.claimed[row.id].discard(index)

    def give(self, w: WorkerHandle, row: RowSpec, index: int, token: str, alone=False) -> None:
        w.unit, w.since, w.report, w.alone = (row, index, token), time.time(), None, alone
        w.last = None
        job = ('step', row.name, row.group, [x['value'] for x in row.items],
               self.t.recheck_s) if index == STEP \
            else ('unit', row.name, index, row.items[index]['value'])
        try:
            w.conn.send(job)
        except OSError:
            pass                            # it just died: handled as a death

    def assign(self) -> None:
        """Give work to idle workers."""
        if any(w.alone for w in self.busy()):
            return                          # a unit runs alone
        self.refresh(self.t.refresh_s)
        for w in self.idle():
            if not self.assign_one(w):
                break

    def assign_one(self, w: WorkerHandle) -> bool:
        if w.last:                              # the next item of its row, whose state it has
            row, i = w.last[0], w.last[1] + 1
            if i < len(row) and row.id not in self.left_rows and self.kind(row, i) == 'now':
                token = self.take(row, i)
                if token:
                    self.give(w, row, i, token)
                    return True
        for kind in ('now', 'later'):
            while unit := self.choose(kind):    # (a failed take updates our view)
                token = self.take(*unit)
                if token:
                    self.give(w, *unit, token)
                    return True
        if self.busy() or self.has_free('now') or self.has_free('later'):
            return False
        for row, i in self.free('alone'):       # nothing else left: one at a time, alone
            token = self.take(row, i, alone=True)
            if token:
                for x in self.idle():
                    if x is not w:
                        self.send_home(x)
                log.info('%s killed %d workers before: running it alone',
                         _fmt_unit(row, i), self.problems[row.id][i].get('deaths', 0))
                self.give(w, row, i, token, alone=True)
                return True
        return False

    def spawn(self) -> None:
        """Start workers for free units; send home those with nothing to do."""
        waiting = len(self.idle()) + len(self.starting())
        free = 0
        for kind in ('now', 'later'):
            for _ in self.free(kind):
                free += 1
                if free > waiting:
                    break
        if free == 0 and not self.busy() and self.has_free('alone'):
            free = 1                        # a unit kept for the end needs one worker
        if any(w.alone for w in self.busy()):
            free = 0
        while free > waiting and len(self.workers) < self.target:
            self.start_worker()
            waiting += 1
        if free == 0:
            for w in self.idle():
                self.send_home(w)

    def start_worker(self) -> None:
        parent, child = self.ctx.Pipe()
        proc = self.ctx.Process(target=worker_main, name=f'farmkit-worker-{self.next_id}',
                                args=(child, self.cls, self.args, os.getpid(), self.t.report_s))
        proc.start()
        child.close()
        self.workers.append(WorkerHandle(self.next_id, proc, parent))
        self.next_id += 1

    def send_home(self, w: WorkerHandle) -> None:
        try:
            w.conn.send(None)
        except OSError:
            pass
        self.workers.remove(w)
        w.proc.join(timeout=10)
        if w.proc.is_alive():
            self.kill(w)

    def kill(self, w: WorkerHandle) -> None:
        if w.proc.is_alive():
            try:
                os.killpg(w.proc.pid, signal.SIGKILL)   # its whole group (own session)
            except OSError:
                w.proc.kill()
        w.proc.join()

    def kill_busy(self, why: str) -> None:
        """Abandon the running units (stop now): released, not counted as failures."""
        for w in list(self.workers):
            if w.unit:
                self.abandon(w, why)

    def free_abandoned(self) -> None:
        """Free the claims of servers that are gone, and our own claims that no worker
        holds (left behind when an error of the volume interrupted a step)."""
        self.refresh(self.t.refresh_s)
        mine = self.mine()
        for row in self.rows:
            for i in sorted(self.claimed[row.id]):
                if (row.id, i) in mine or i in self.done[row.id]:
                    continue
                token, dead = self.folder.claim_is_dead(row.id, i, idle_token=self.lock.token,
                                                       stale_s=self.t.stale_s)
                if dead and self.folder.unclaim(row.id, i, token):
                    self.claimed[row.id].discard(i)
                    log.info('took over %s from a server that is gone', _fmt_unit(row, i))

    # -- what comes back ------------------------------------------------------------------- #

    def receive(self) -> None:
        if not self.workers:
            time.sleep(0.2)
            return
        by = {}
        for w in self.workers:
            by[w.conn] = w
            by[w.proc.sentinel] = w
        ready = mp_wait(list(by), timeout=0.5)
        for w in {id(by[x]): by[x] for x in ready}.values():
            if w not in self.workers:
                continue
            dead = not w.proc.is_alive()
            try:
                while w.conn.poll():
                    self.on_message(w, w.conn.recv())
            except (EOFError, OSError):
                dead = True
            if dead or not w.proc.is_alive():
                w.proc.join(timeout=5)
                if w in self.workers:
                    self.on_death(w)

    def on_message(self, w: WorkerHandle, msg) -> None:
        kind = msg[0]
        if kind == 'ready':
            w.ready, self.bad_starts = True, 0
        elif kind == 'report':
            w.report = msg[1]
        elif kind == 'setup_failed':
            self.leave(f'setup() failed on this server: {_last_line(msg[1])}')
            log.error('setup() traceback:\n%s', msg[1].rstrip())
        elif kind == 'result':
            self.on_result(w, *msg[1:])

    def on_result(self, w, outcome, seconds, peak, text, invalid=()) -> None:
        row, index, token = w.unit
        w.unit, w.alone = None, False
        what = _fmt_unit(row, index)
        if outcome == 'done':
            self.good += 1
            self.folder.mark_done(row.id, index, seconds=round(seconds, 3), server=self.name,
                                  peak_gb=peak, time=time.strftime('%Y-%m-%d %H:%M:%S'))
            self.done[row.id].add(index)
            self.failed_here.discard((row.id, index))
            self.row_fails[row.id] = 0
            # A record of an item found unusable stays until its row is finished.
            for i in list(self.problems[row.id]) if index == STEP else [index]:
                if index == STEP or not self.problems[row.id].get(i, {}).get('invalid'):
                    if self.problems[row.id].pop(i, None):
                        self.folder.clear_problem(row.id, i)
            if index == STEP:
                log.info('%s is finished', row.name)
            else:
                w.last = (row, index)
                s = self.stats.setdefault(row.group or '', {})
                for k, v in (('units', 1), ('seconds', seconds),
                             ('cost', row.items[index].get('cost', 1.0))):
                    s[k] = round(s.get(k, 0) + v, 3)
        elif outcome == 'full':
            self.leave(f'the disk is full ({_last_line(text)})')
        elif self.folder.claim_owner(row.id, index).get('token') != token:
            log.info('%s failed here, but another server took it over: not counted', what)
        elif outcome == 'invalid':
            for i, why in invalid:
                # The error first: whoever sees the item free again also sees its count.
                p = self.count(row, i, 'errors', why, invalid=True)
                self.folder.clear_done(row.id, i)
                self.done[row.id].discard(i)
                log.warning('WARNING: %s: %s; %s', _fmt_unit(row, i), why,
                            'given up' if self.given_up(p) else 'computing it again')
        else:
            self.bad += 1
            self.row_fails[row.id] = self.row_fails.get(row.id, 0) + 1
            self.failed_here.add((row.id, index))
            p = self.count(row, index, 'errors', text)
            log.error('ERROR %s: %s; %s', what, _last_line(text),
                      'given up' if self.given_up(p) else 'will be tried again')
            if not self.good and self.bad >= LEAVE_AFTER:
                self.leave(f'the first {self.bad} units all failed on this server: something '
                           f'may be wrong with it (see the errors above)')
            elif self.row_fails[row.id] >= ROW_AFTER and row.id not in self.left_rows:
                self.left_rows.add(row.id)
                log.error('ERROR %s: %d failures in a row: this server leaves it to the others',
                          row.name, ROW_AFTER)
        self.drop(row, index, token)

    def on_death(self, w: WorkerHandle) -> None:
        self.workers.remove(w)
        code = w.proc.exitcode
        if code == EXIT_SETUP:
            return                              # (reported by its setup_failed message)
        why = _why_dead(code)
        if not w.ready:
            self.bad_starts += 1
            log.error('ERROR: a worker died while starting (%s)', why)
            if self.bad_starts >= 3:
                self.leave(f'workers die while starting ({why})')
            return
        if not w.unit:
            return                              # (idle: nothing lost)
        row, index, token = w.unit
        if self.folder.claim_owner(row.id, index).get('token') != token:
            log.info('a worker died on %s (%s), which another server took over: not counted',
                     _fmt_unit(row, index), why)
            return
        p = self.count(row, index, 'deaths', f'a worker died ({why})')
        self.drop(row, index, token)
        fate = ('given up' if self.given_up(p) else
                'kept for the end, to run alone' if self.runs_alone(p) else 'will be tried again')
        if _memory_like(code) and self.target > 1:
            self.target -= 1
            fate += f'; going on with at most {self.target} worker(s)'
        log.warning('WARNING: a worker died on %s (%s): %s', _fmt_unit(row, index), why, fate)

    def count(self, row, index, kind, text, invalid=False) -> dict:
        """Record a failure for all servers. Returns the unit's problem record."""
        try:
            p = self.folder.add_problem(row.id, index, kind, text, self.name, invalid)
        except OSError as e:
            if _disk_full(e):
                self.leave(f'the disk is full ({e})')
            log.warning('WARNING: could not record a failure of %s: %s', _fmt_unit(row, index), e)
            p = dict(self.problems[row.id].get(index, {}))
            p[kind] = p.get(kind, 0) + 1
        self.problems[row.id][index] = p
        return p

    # -- status and closing ---------------------------------------------------------------- #

    def write_status(self, state: str | None = None) -> None:
        state = state or ('stopping' if self.stopping else 'running')
        status = {
            'host': socket.gethostname(), 'pid': os.getpid(), 'state': state,
            'started': self.started, 'time': time.strftime('%Y-%m-%d %H:%M:%S'),
            'workers': len(self.workers), 'target': self.target, 'asked': self.asked,
            'running': [{'row': w.unit[0].name, 'index': w.unit[1],
                         'seconds': round(time.time() - w.since, 1), 'report': w.report}
                        for w in self.busy()],
            'done_here': self.good, 'failed_here': self.bad, 'stats': self.stats,
            'failure': self.failure,
        }
        try:
            self.folder.write_status(self.name, status)
        except OSError as e:
            log.warning('WARNING: could not write the status: %s', e)

    def _close(self, state: str) -> None:
        for w in list(self.workers):
            if w.unit:
                row, index, token = w.unit
                self.kill(w)
                self.drop(row, index, token)
            else:
                try:
                    w.conn.send(None)
                except OSError:
                    pass
        for w in self.workers:
            w.proc.join(timeout=10)
            if w.proc.is_alive():
                self.kill(w)
        self.workers = []
        self.write_status(state)


def _disk_full(e: BaseException) -> bool:
    return isinstance(e, OSError) and e.errno in (errno.ENOSPC, errno.EDQUOT)
