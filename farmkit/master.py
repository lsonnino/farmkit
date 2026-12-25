"""The master: one per server. Schedules units onto workers, never runs user code itself
(DESIGN.md, sections 5, 7 and 9).

A fixed or automatic number of workers, rows with affinity, order and start policies, validation
and done steps, retries with limits, runs-alone for units that killed two workers, the leave
rules, stop (drain / now), signals, freeing the claims of servers that are gone, rows added
meanwhile, units reserved for other machines, and the check that all servers run the same code.
"""
from __future__ import annotations

import errno
import logging
import multiprocessing as mp
import os
import signal
import socket
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field, fields
from multiprocessing.connection import wait as mp_wait

from . import fs, memory, version
from .auto import Needs, key_of
from .bulk import validate_all
from .folder import INPUTS, READERS, SERVERS, STEP, FarmFolder, RowSpec, matches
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
    watch_s: float = 2.0            # look at the workers' memory (automatic workers)
    learn_s: float = 60.0           # read what the other servers measured
    measure_s: float = 300.0        # a unit watched for this long says enough about its memory
    idle_s: float = 60.0            # a worker without work for this long is sent home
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
    plan: tuple | None = None       # (RowSpec, index) it was started for, until it is ready
    now: float = 0.0                # GB of the worker and its children, as last seen
    peak: float = 0.0               # ... at most, during its unit
    key: str | None = None          # kind of unit it computed last (auto.key_of)
    idle_since: float = field(default_factory=time.monotonic)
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
                 only=None, retry_failed=False, timing: Timing | None = None,
                 margin_gb: float | None = None, revalidate=False, new_version=False):
        """``margin_gb``: None for a fixed number of workers; else as many as the memory
        allows, at most ``workers``, leaving this much free."""
        self.folder = folder
        self.cls = worker_cls
        self.name = name
        self.asked = self.target = workers
        self.only = list(only) if only else None
        self.retry_failed = retry_failed
        self.want_revalidate, self.new_version = revalidate, new_version
        self.t = timing or Timing()
        settings = folder.settings()
        self.max_errors = settings['limits']['max_errors']
        self.max_deaths = settings['limits']['max_deaths']
        self.row_order = settings.get('row_order', 'given')
        self.start = settings.get('start', 'sequential')
        self.has_step = settings.get('done_step', False)
        self.args = folder.args()
        self.version = settings['version']      # (check_version makes sure of it)
        self.lock = folder.server_lock(name, beat_s=self.t.beat_s, stale_s=self.t.stale_s)
        self.ctx = mp.get_context('spawn')
        self.workers: list[WorkerHandle] = []
        self.next_id = 0
        self.rows: list[RowSpec] = []
        self.inputs = None              # all rows of the farm, as last read
        self.away: set = set()          # (row id, index) of units reserved for other machines
        self.ending = 'failures left'   # final state when something is left
        self.done: dict[str, set] = {}
        self.claimed: dict[str, set] = {}
        self.problems: dict[str, dict] = {}
        self.failed_here: set = set()   # (row id, index) of units that failed on this server
        self.auto = margin_gb is not None
        self.margin = margin_gb or 0.0
        self.free_gb, self.total_gb = memory.memory_gb()
        self.needs = Needs()
        self.held = None                # why no more workers: None / 'memory' / 'measuring'
        self.capped_by = None           # key of the units that lowered self.target
        self.recorder = ThreadPoolExecutor(8, thread_name_prefix='farmkit-record')
        self.recording: list = []       # (RowSpec, index, future) of finished units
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
        (exit code, final state): 0 = all finished; 1 = something is left."""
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
            self.learn()
            state = 'refused: the code differs'
            self.check_version()
            state = 'crashed'
            self._prepare()
            self.write_status('running')
            if self.on_started:
                self.on_started()
            if self.want_revalidate:
                self.revalidate()
            rc = self._loop()
            state = (f'left: {self.failure}' if self.failure else
                     'stopped' if self.stopping else 'finished' if rc == 0 else self.ending)
        except KeyboardInterrupt:
            rc, state = 1, 'stopped'
        finally:
            try:
                self._close(state)
            finally:
                self.lock.release()
        log.info('server %s: %s', self.name, state)
        return rc, state

    def check_version(self) -> None:
        """Refuse to work with other code than the farm's, or make this the farm's code
        (new_version). This server has signed in before, and only one at a time gets here: so
        either it sees the version another one has just recorded, or that one sees this server."""
        with fs.DirLock(self.folder.p('version.lock'), what='the version check'):
            settings = self.folder.settings()
            self.version = settings['version']
            changed = version.differences(self.cls, self.version)
            if not changed:
                return
            what = f'the code is not the one of this farm (different: {", ".join(changed)})'
            if not self.new_version:
                raise RuntimeError(f'{what}. Use the same code on every server; or, if it was '
                                   f'changed on purpose, stop them all and start one with new_version')
            fs.see_changes(self.folder.p(SERVERS))
            others = [n for n, s in self.folder.servers().items() if s['alive'] and n != self.name]
            if others:
                raise RuntimeError(f'{what}, and {", ".join(others)} may be computing with that: '
                                   f'stop every server before going on with new code')
            self.version = version.record(self.cls, self.version['files'])
            self.folder.write_settings({**settings, 'version': self.version})
        log.warning('WARNING: %s: going on with this one. What is finished is kept', what)

    def _prepare(self):
        self.refresh()
        rows = self.rows
        if self.only and not rows:
            raise ValueError(f'no row matches only={self.only}')
        if self.retry_failed:
            for row in rows:
                for i, p in list(self.problems[row.id].items()):
                    if self.given_up(p):
                        log.info('trying again: %s', _fmt_unit(row, i))
                        self.folder.clear_problem(row.id, i)
                        del self.problems[row.id][i]
        n_items = sum(len(r) for r in rows)
        n_done = sum(len(self.done[r.id] - {STEP}) for r in rows)
        log.info('server %s: %d worker(s)%s on %s; %d rows, %d of %d items done',
                 self.name, self.target, f' at most, leaving {self.margin:.1f} of '
                 f'{self.total_gb:.0f} GB free,' if self.auto else '', self.folder.path, len(rows), n_done, n_items)

    def revalidate(self) -> None:
        """Compute again the finished items that validate() refuses. Not counted as errors: it
        was fine once, and this happens only once per run."""
        units = [(row, i) for row in self.rows for i in sorted(self.done[row.id] - {STEP})]
        log.info('validating %d finished items', len(units))
        self.write_status('validating')
        n = min(self.target, 4) if self.auto else self.target

        def verdicts():
            return zip(units, validate_all(self.cls, self.args, self.version,
                                           [(r.name, i, r.items[i]['value']) for r, i in units], n,
                                           self.asked_to_stop, self.folder.path) or ())
        found = list(verdicts())
        for (row, i), (state, why) in found:
            if state == 'unknown':
                log.warning('WARNING: %s: %s; left as it is', _fmt_unit(row, i), why)
        units = [unit for unit, (state, _why) in found if state == 'bad']
        end = time.monotonic() + self.t.recheck_s       # (see worker._step: files show up late)
        while units and time.monotonic() < end and not self.asked_to_stop():
            time.sleep(0.2)
        bad = {}
        for (row, i), (state, why) in verdicts() if units and not self.stopping else ():
            if state == 'bad':
                bad.setdefault(row.id, (row, {}))[1][i] = why
        self.keep_claims()                              # (it may have taken long)
        for row, items in bad.values() if not self.stopping else ():
            self.reopen(row, items)

    def reopen(self, row: RowSpec, items: dict) -> None:
        """Take back that items {index: why} are done, and with them their row's done step."""
        step = None
        if self.has_step:
            step = self.folder.claim(row.id, STEP, self.name, self.lock.token)
            if step is None:
                log.info('%s: its done step is running on another server and validates it', row.name)
                return
            self.folder.clear_done(row.id, STEP)        # first: it was made from those items
            self.done[row.id].discard(STEP)
        for i, why in items.items():
            token = self.folder.claim(row.id, i, self.name, self.lock.token)
            if token:                                   # (else somebody is computing it already)
                self.folder.clear_done(row.id, i)
                self.folder.unclaim(row.id, i, token)
                log.warning('WARNING: %s: %s; computing it again', _fmt_unit(row, i), why)
            self.done[row.id].discard(i)
        if step:
            self.folder.unclaim(row.id, STEP, step)

    def asked_to_stop(self) -> bool:
        if self.signals or self.due('stop', self.t.stop_s):
            self.check_stop()
        return bool(self.stopping)

    # -- what is where --------------------------------------------------------------------- #

    def add_rows(self) -> None:
        """Take in the rows added since we last looked (at first: all)."""
        rows = self.folder.rows()
        if rows is self.inputs:
            return
        known = {r.id for r in self.rows}
        new = [r for r in rows[len(self.inputs or ()):] if r.id not in known
               and (not self.only or any(matches(r.name, pat) for pat in self.only))]
        if self.inputs is not None and new:
            log.info('%d row(s) were added to the farm', len(new))
        self.inputs = rows
        self.rows = _order(self.rows + new, self.row_order)
        for r in new:
            self.done[r.id], self.claimed[r.id], self.problems[r.id] = set(), set(), {}

    def refresh(self, max_age: float = 0.0) -> None:
        """Re-read done markers, claims and problems (what the other servers did)."""
        if self.refreshed is not None and time.monotonic() - self.refreshed < max_age:
            return
        self.add_rows()
        # A finished row stays finished: no need to look at it again.
        rows = [r for r in self.rows if len(self.done.get(r.id, ())) < len(r) + self.has_step]
        for rid, (done, claims, problems) in self.folder.snapshot(rows).items():
            # (not merged with what we knew: a done step may have found items unusable)
            self.done[rid], self.claimed[rid], self.problems[rid] = done, claims, problems
        # What is still being recorded is done, although the folder does not say so yet: taken for
        # an idle claim of ours, it would be freed and computed again. (settle: if that fails)
        for row, i, _future in self.recording:
            self.done[row.id].add(i)
            self.claimed[row.id].discard(i)
        self.away = {(rid, i) for rid, i in self.away if i in self.claimed[rid]}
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
        if self.given_up(p) or self.too_large(row, i):
            return None
        return 'alone' if self.runs_alone(p) else \
            'later' if (row.id, i) in self.failed_here else 'now'

    def choose(self, kind: str, w: WorkerHandle | None = None):
        """The next unit to start, or None: the first free one, or with start='spread' one
        in the longest stretch of free items of its row: at its start, or in its middle if
        somebody is computing the item before it and about to walk into it."""
        first = next(self.fitting(self.free(kind), w), None)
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
        unit = row, at + best // 2 if at - 1 in self.claimed[row.id] else at
        return next(self.fitting([unit], w), first)

    # -- automatic number of workers (DESIGN.md, 7.5) ---------------------------------------- #
    #
    # What counts is the memory each unit is going to need, not the number of workers: it is
    # checked whenever a unit is handed out. A worker that gets none for lack of memory goes
    # home, and a new one is started when there is a unit that fits.

    def too_large(self, row: RowSpec, i: int) -> bool:
        """Whether a unit can never fit on this server."""
        return self.auto and self.needs.likely(row, i) > self.total_gb - self.margin

    def running(self, but=None):
        """[(worker, row, index)] of workers with a unit, or starting for one."""
        return [(w, *(w.unit or w.plan)[:2]) for w in self.workers
                if w is not but and (w.unit or w.plan)]

    def reserved(self, w: WorkerHandle, row: RowSpec, i: int) -> float:
        """GB for a unit handed out. After a while on it, its peak until now says enough."""
        need = self.needs.need(row, i)
        if w.unit and time.time() - w.since >= self.t.measure_s and w.peak:
            need = min(need, 1.1 * w.peak)
        return max(w.peak, need)

    def room(self, w: WorkerHandle | None = None) -> float:
        """GB for one more unit, computed by ``w`` or a new worker: what is free, less the
        margin and what the running units are still going to take."""
        room = self.free_gb - self.margin
        for x, row, i in self.running(but=w):
            room -= max(0.0, self.reserved(x, row, i) - x.now)
        return room + (w.now if w else 0.0)         # (it uses its memory again)

    def fitting(self, units, w: WorkerHandle | None = None):
        """Those of ``units`` there is memory for now. With nothing else running, all: one
        worker always runs, whatever its unit needs."""
        if not self.auto or not self.running(but=w):
            yield from units
            return
        room = self.room(w)
        for row, i in units:
            if self.needs.need(row, i) <= room:
                yield row, i
            elif self.needs.known(row, i):
                self.held = 'memory'
            else:
                self.held = self.held or 'measuring'

    def look(self) -> None:
        """Read the free memory and the workers' memory, and learn from them."""
        now = memory.trees_gb([w.proc.pid for w in self.workers])
        free = memory.memory_gb()[0]
        self.free_gb = self.free_gb if free is None else free
        for w in self.workers:
            w.now = now[w.proc.pid]
            if w.unit:
                w.peak = max(w.peak, w.now)
                self.needs.measure(*w.unit[:2], w.peak, finished=False,
                                   watched=time.time() - w.since >= self.t.measure_s)

    def watch(self) -> None:
        """If memory runs out although every unit had its reserve, give up one unit before
        the system kills a process of its choice."""
        self.look()
        while self.free_gb < self.margin / 4 and len(self.workers) > 1:
            idle = self.idle()
            if idle:
                for w in idle:
                    self.send_home(w)
            else:                       # the one that loses the least work for its memory
                w = min(self.workers, key=lambda x:
                        (time.time() - x.since if x.unit else 0) / max(x.now, 0.1))
                unit = w.unit or w.plan
                why = f'only {self.free_gb:.1f} GB of memory left'
                if w.unit:
                    self.abandon(w, f'{why}; it is computed again later')
                else:
                    self.kill(w)
                    self.workers.remove(w)
                if unit:
                    self.cap(key_of(*unit[:2]), why)
            self.look()

    def cap(self, key: str, why: str) -> None:
        """No more workers than now until the units of this kind are finished."""
        self.target, self.capped_by = max(1, len(self.workers)), key
        log.warning('WARNING: %s: at most %d worker(s) until the units of %s are finished',
                    why, self.target, key)

    def uncap(self) -> None:
        if self.capped_by and not any(key_of(row, i) == self.capped_by for units in (
                [x[1:] for x in self.running()], self.free('now'), self.free('later'),
                self.free('alone')) for row, i in units):
            self.target, self.capped_by = self.asked, None

    def learn(self) -> None:
        """Take over what was measured by all servers, also in earlier runs."""
        for s in self.folder.servers().values():
            self.needs.merge(s['status'].get('memory'))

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

    def record(self, row: RowSpec, index: int, token: str, solved: list, info: dict) -> None:
        """Record a finished unit in the background: these are many operations, and on a busy
        volume the workers would wait for them. The order counts: marked done first, claim
        released last, so to the others the unit is always either taken or done."""
        def work():
            self.folder.mark_done(row.id, index, **info)
            for i in solved:
                self.folder.clear_problem(row.id, i)
            self.folder.unclaim(row.id, index, token)
        self.recording.append((row, index, self.recorder.submit(work)))

    def settle(self, wait: bool = False, row: RowSpec | None = None) -> None:
        """Look at what was recorded (``wait``: until all, or all of ``row``, is). What could
        not be is taken for not done, and the error raised: the claim is still ours, so
        free_abandoned frees the unit and it is computed again."""
        error, left = None, []
        for x in self.recording:
            r, index, future = x
            if not (future.done() or wait and (row is None or r is row)):
                left.append(x)
            elif future.exception():
                error = future.exception()
                self.done[r.id].discard(index)
                self.claimed[r.id].add(index)
                log.warning('WARNING: could not record that %s is done (%s): it will be computed '
                            'again', _fmt_unit(r, index), error)
        self.recording = left
        if error:
            raise error

    def step(self):
        self.settle()
        if self.due('lock', self.t.lock_s):
            self.keep_claims()
        if self.signals or self.failure or self.due('stop', self.t.stop_s):
            self.check_stop()
        if self.stopping == 'now':
            self.kill_busy('stopped now')
            return 1
        if self.stopping and not self.busy() and not self.starting():
            self.settle(wait=True)
            left = any(len(self.done[r.id]) < len(r) + self.has_step for r in self.rows)
            return int(bool(self.failure or left))
        if not self.stopping and self.due('abandoned', self.t.abandoned_s):
            self.free_abandoned()
        if self.auto:
            if self.due('learn', self.t.learn_s):
                self.learn()
            if self.due('watch', self.t.watch_s):
                self.watch()
            if self.due('uncap', self.t.idle_refresh_s):
                self.uncap()
        if not self.stopping:
            self.held = None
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
        self.settle(wait=True)
        self.refresh(self.t.idle_refresh_s)
        if self.has_any_free():
            self.waiting = False
            return None
        mine = self.mine()

        def elsewhere():
            return [(row, i) for row in self.rows for i in self.claimed[row.id]
                    if i not in self.done[row.id] and (row.id, i) not in mine]
        if elsewhere() and self.due('abandoned_idle', self.t.idle_refresh_s):
            self.free_abandoned()               # (also tells which are only reserved)
            if self.has_any_free():
                return None
        reserved = [(row, i) for row, i in elsewhere() if (row.id, i) in self.away]
        others = [(row, i) for row, i in elsewhere() if (row.id, i) not in self.away]
        if others:
            if not self.waiting:
                log.info('nothing left to start: waiting in case another server fails '
                         '(%d unit(s) running elsewhere; stop or Ctrl-C to leave)', len(others))
                self.waiting = True
            time.sleep(0.2)
            return None
        # Before leaving, make sure of what we may know from a while ago.
        fs.see_changes(self.folder.p(INPUTS))
        if self.folder.rows() is not self.inputs:
            self.refresh()
            return None
        if reserved:
            with ThreadPoolExecutor(READERS) as pool:
                owners = list(pool.map(lambda u: self.folder.claim_owner(u[0].id, u[1]), reserved))
            if not all(o.get('reserved') for o in owners):
                self.away.clear()
                self.last.pop('abandoned_idle', None)
                self.refresh()
                return None
        failed = [(row, i) for row in self.rows for i, p in self.problems[row.id].items()
                  if self.given_up(p) and i not in self.done[row.id] and (row.id, i) not in self.away]
        if failed:
            log.info('finished, except for %d unit(s) given up (see check; run with '
                     'retry_failed tries them again)', len(failed))
        left = [r.name for r in self.rows if r.id in self.left_rows
                and len(self.done[r.id]) < len(r) + self.has_step]
        if left:
            log.info('finished, except for rows left alone after %d failures in a row: %s',
                     ROW_AFTER, ', '.join(left))
        large = [_fmt_unit(row, i) for row in self.rows for i in range(len(row))
                 if i not in self.done[row.id] and self.too_large(row, i) and (row.id, i) not in self.away
                 and not self.given_up(self.problems[row.id].get(i, {}))]
        if large:
            log.info('finished, except for %d unit(s) that need a server with more memory: %s',
                     len(large), ', '.join(large[:10]) + (' ...' if len(large) > 10 else ''))
        if reserved:
            log.info('finished, except for %d unit(s) reserved by %s (then adopt or release them, '
                     'and run again)', len(reserved), ', '.join(sorted({o['reserved'] for o in owners})))
        if failed or left or large or reserved:
            if not (failed or left or large):
                self.ending = 'reserved units left'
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
            self.settle(wait=True, row=row)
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
        w.last, w.plan, w.peak, w.key, self.held = None, None, 0.0, key_of(row, index), None
        job = ('step', row.name, row.group, [x['value'] for x in row.items],
               self.t.recheck_s) if index == STEP \
            else ('unit', row.name, index, row.items[index]['value'], row.id)
        try:
            w.conn.send(job)
        except OSError:
            pass                            # it just died: handled as a death

    def assign(self) -> None:
        """Give work to idle workers."""
        if any(w.alone for w in self.busy()):
            return                          # a unit runs alone
        self.refresh(self.t.refresh_s)
        if self.auto and self.idle() and self.due('look', 0.25):
            self.look()
        for w in self.idle():
            if w in self.workers and not self.assign_one(w):
                break

    def assign_one(self, w: WorkerHandle) -> bool:
        if w.last:                              # the next item of its row, whose state it has
            row, i = w.last[0], w.last[1] + 1
            if i < len(row) and row.id not in self.left_rows and self.kind(row, i) == 'now' \
                    and next(self.fitting([(row, i)], w), None):
                token = self.take(row, i)
                if token:
                    self.give(w, row, i, token)
                    return True
        for kind in ('now', 'later'):
            while unit := self.choose(kind, w):     # (a failed take updates our view)
                if self.auto and w.key not in (None, key_of(*unit)) \
                        and w.now > max(1.5, 2 * self.needs.need(*unit)):
                    # It kept memory of heavier units (Python does not give all of it back),
                    # which would be taken for this one's. A new worker takes the unit.
                    self.send_home(w)
                    return True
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
        if self.auto:
            self.spawn_auto()
            return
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

    def spawn_auto(self) -> None:
        """Start workers as long as there are units that fit."""
        if any(w.alone for w in self.busy()):
            return
        for w in self.idle():                   # (assign() had nothing for them)
            if self.held == 'memory' or not self.has_any_free() \
                    or time.monotonic() - w.idle_since > self.t.idle_s:
                self.send_home(w)
        if self.idle():
            return
        while len(self.workers) < self.target:
            planned = [w.plan for w in self.starting()]
            kind = 'now' if self.has_free('now') else 'later'
            unit = next((u for u in self.fitting(self.free(kind)) if u not in planned), None)
            if unit is None:
                break
            self.start_worker(unit)
        if not self.workers and self.has_free('alone'):
            self.start_worker()

    def start_worker(self, plan=None) -> None:
        parent, child = self.ctx.Pipe()
        proc = self.ctx.Process(target=worker_main, name=f'farmkit-worker-{self.next_id}',
                                args=(child, self.cls, self.args, os.getpid(), self.t.report_s,
                                      self.version, self.folder.path))
        proc.start()
        child.close()
        self.workers.append(WorkerHandle(self.next_id, proc, parent, plan=plan))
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
        """End a worker with its whole process group (it has its own session). Also for one that
        died by itself: what it had started may still be running."""
        try:
            os.killpg(w.proc.pid, signal.SIGKILL)
        except OSError:
            w.proc.kill()                   # (does nothing if it is dead)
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
                if (row.id, i) in mine or i in self.done[row.id] or (row.id, i) in self.away:
                    continue
                owner = self.folder.claim_owner(row.id, i)
                if owner.get('reserved'):
                    self.away.add((row.id, i))
                    continue
                token, dead = self.folder.claim_is_dead(row.id, i, idle_token=self.lock.token,
                                                       stale_s=self.t.stale_s, owner=owner)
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
        # Ask every worker: a process forked by run() keeps both ends open after its worker died.
        gone = [w for w in self.workers if not w.proc.is_alive()]
        for w in {id(w): w for w in [by[x] for x in ready] + gone}.values():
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
            w.ready, w.plan, w.idle_since, self.bad_starts = True, None, time.monotonic(), 0
        elif kind == 'report':
            w.report = msg[1]
        elif kind == 'changed':
            self.leave(f'the code changed since this server started ({msg[1]})')
        elif kind == 'setup_failed':
            self.leave(f'setup() failed on this server: {_last_line(msg[1])}')
            log.error('setup() traceback:\n%s', msg[1].rstrip())
        elif kind == 'result':
            self.on_result(w, *msg[1:])

    def on_result(self, w, outcome, seconds, peak, text, invalid=()) -> None:
        row, index, token = w.unit
        w.unit, w.alone, w.idle_since = None, False, time.monotonic()
        peak = round(max(peak or 0.0, w.peak), 4)
        what = _fmt_unit(row, index)
        if outcome == 'done':
            self.good += 1
            self.done[row.id].add(index)
            self.failed_here.discard((row.id, index))
            self.row_fails[row.id] = 0
            self.needs.measure(row, index, peak, finished=True)
            # A record of an item found unusable stays until its row is finished.
            solved = [i for i, p in self.problems[row.id].items()
                      if index == STEP or i == index and not p.get('invalid')]
            for i in solved:
                del self.problems[row.id][i]
            self.record(row, index, token, solved, dict(
                seconds=round(seconds, 3), server=self.name, peak_gb=peak,
                time=time.strftime('%Y-%m-%d %H:%M:%S')))
            self.claimed[row.id].discard(index)
            if index == STEP:
                log.info('%s is finished', row.name)
            else:
                w.last = (row, index)
                s = self.stats.setdefault(row.group or '', {})
                for k, v in (('units', 1), ('seconds', seconds),
                             ('cost', row.items[index].get('cost', 1.0))):
                    s[k] = round(s.get(k, 0) + v, 3)
            return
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
        self.kill(w)                            # what it started, before its unit is free again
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
        if _memory_like(code) and self.auto:
            self.cap(key_of(row, index), 'a worker died, probably for lack of memory')
        elif _memory_like(code) and self.target > 1:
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
                         'seconds': round(time.time() - w.since, 1), 'report': w.report,
                         'gb': round(w.now, 2) if self.auto else None}
                        for w in self.busy()],
            'done_here': self.good, 'failed_here': self.bad, 'stats': self.stats,
            'failure': self.failure, 'memory': self.needs.of,
            'auto': self.auto, 'held': self.held, 'capped_by': self.capped_by,
            'free_gb': self.free_gb, 'total_gb': self.total_gb,
            'limit_gb': self.total_gb - self.margin if self.auto else None,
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
        end = time.monotonic() + 10             # for all together: they may still be in setup()
        for w in self.workers:
            w.proc.join(timeout=max(0.0, end - time.monotonic()))
            if w.proc.is_alive():
                self.kill(w)
        self.workers = []
        try:
            self.settle(wait=True)
        except OSError:
            pass                                # (logged)
        self.recorder.shutdown()
        self.write_status(state)


def _disk_full(e: BaseException) -> bool:
    return isinstance(e, OSError) and e.errno in (errno.ENOSPC, errno.EDQUOT)
