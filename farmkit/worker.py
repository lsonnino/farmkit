"""Worker processes and the class users extend (DESIGN.md, sections 4 and 9).

A worker is a process started by the master with the spawn method. It runs in its own
session (Ctrl-C in the terminal reaches the master only, which decides), calls the user's
setup() once, then computes one unit at a time as the master sends them. If the master
disappears, the worker kills its own process group, so nothing keeps running unclaimed.

Messages, worker to master:   ('ready',) | ('setup_failed', text) | ('changed', text)
                              | ('report', text) | ('validated', 'ok'/'bad'/'unknown', why)
                              | ('result', outcome, seconds, peak_gb, text, invalid)
           master to worker:  ('unit', row_name, index, value, row_id)
                              | ('step', row_name, group, values, recheck_s)
                              | ('validate', row_name, index, value) | None (go home)
outcome: 'done' (run returned 0, and validate True), 'error' (returned 1, anything else, or
raised), 'full' (the disk is full: nobody's fault, not counted against the unit), 'invalid'
(done step only: ``invalid`` lists the unusable items, [(index, why)]).
"""
from __future__ import annotations

import contextlib
import errno
import os
import signal
import sys
import threading
import time
import traceback
from dataclasses import dataclass

from . import memory, version as code

EXIT_NO_MEMORY = 77         # a worker that hit MemoryError
EXIT_SETUP = 78             # setup() failed
REPORT_S = 0.5              # report() sends at most this often


@dataclass(frozen=True)
class DoneRow:
    """What FarmWorker.done receives: a row whose items are all done."""
    name: str
    group: str | None
    items: list                 # the items' values, in order


class FarmWorker:
    """Extend this class and override ``run``; ``validate`` and ``done`` are optional.

    Attributes set by farmkit before each ``run``:
      unit      (row name, index) of the item being computed ((row name, None) in ``done``)
      previous  (row name, index) of the item this worker last finished successfully, or
                None after start-up, after an error or after a done step. Reuse state kept from
                that item only if it is the predecessor you need: farmkit does not promise it.
    and before ``setup``:
      farm_folder  the farm's folder, as this server sees it
    """
    unit = None
    previous = None
    farm_folder = None
    _farmkit_row = None         # folder name of the row of ``unit`` (FarmFolder.rows)

    def __getstate__(self):
        """Without the connection to the master, so that run() can hand ``self`` to processes
        of its own (e.g. ``pool.map(self.part, ...)``). report() does nothing there."""
        state = self.__dict__.copy()
        state.pop('_farmkit_report', None)
        return state

    def setup(self, **args):
        """Called once, after the worker process starts, with the farm's ``args``. Build
        state that is expensive to make here. If it raises, the server leaves."""

    def run(self, item) -> int:
        """Compute one item; return 0 (done) or 1 (error). Raising counts as an error.
        ``item`` is the item's value as stored in the folder (decoded JSON)."""
        raise NotImplementedError('override FarmWorker.run')

    def validate(self, item) -> bool:
        """Optional: can the output of this finished item be used? Must be cheap, change
        nothing, and answer the same on every server. Called after each successful ``run``,
        on every item of a row before ``done``, and for run(revalidate=True) and adopt() at any
        time, also after ``done``: if that removes the items' outputs, say True then. An item
        found unusable is computed again, and counts one error (not with revalidate). Raising means unusable too, except for errors of the
        file system other than a missing file: those say nothing about the output."""
        return True

    def done(self, row: DoneRow) -> int:
        """Optional: called once every item of a row is done and valid (e.g. to export its
        results). Same rules as ``run``: return 0 or 1, may be started again."""
        return 0

    def cleanup(self):
        """Best effort, when the worker is sent home. Never called if it is killed."""

    def report(self, text) -> None:
        """Tell check how far the current item is (e.g. "1234/5678 kernels"). Cheap: sent
        at most every half second, the latest text winning."""
        sender = getattr(self, '_farmkit_report', None)
        if sender is not None:
            sender(str(text)[:200])


def worker_class_name(cls) -> str:
    return f'{cls.__module__}:{cls.__qualname__}'


def has_step(cls) -> bool:
    """Whether rows have a done step."""
    return cls.done is not FarmWorker.done


def check_worker_class(cls) -> None:
    """Refuse what cannot work, before anything starts."""
    if not (isinstance(cls, type) and issubclass(cls, FarmWorker)):
        raise TypeError(f'the worker must be a subclass of farmkit.FarmWorker, not {cls!r}')
    if '<locals>' in cls.__qualname__:
        raise TypeError(f'{cls.__qualname__} is defined inside a function: workers are started '
                        'with the spawn method, which needs to import the class by name. '
                        'Define it at the top level of a module.')
    if cls.run is FarmWorker.run:
        raise TypeError(f'{cls.__qualname__} does not override run()')


def _disk_full(e: BaseException) -> bool:
    return isinstance(e, OSError) and e.errno in (errno.ENOSPC, errno.EDQUOT)


def _kill_group_but_me() -> int:
    """SIGKILL every other process of this worker's process group (what its run() started
    and left behind). Returns how many were signalled."""
    me, group, n = os.getpid(), os.getpgrp(), 0
    try:
        pids = [int(x) for x in os.listdir('/proc') if x.isdigit()]
    except OSError:
        return 0
    for pid in pids:
        if pid == me:
            continue
        try:
            with open(f'/proc/{pid}/stat', 'rb') as f:
                data = f.read()
            if int(data[data.rindex(b')') + 2:].split()[2]) != group:
                continue
            os.kill(pid, signal.SIGKILL)
            n += 1
        except (OSError, ValueError, IndexError):
            pass                                # gone meanwhile, or not ours
    return n


def _exit(code: int) -> None:
    """Leave nothing behind: a worker's children die with it (DESIGN.md, 9.3)."""
    _kill_group_but_me()
    os._exit(code)


def _watch_master(master_pid: int) -> None:
    """If the master is gone (we were re-parented), take our whole group down with us."""
    while True:
        time.sleep(1.0)
        if os.getppid() != master_pid:
            _exit(1)


def worker_main(conn, cls, args: dict, master_pid: int, report_s: float = REPORT_S,
                version: dict | None = None, folder: str | None = None) -> None:
    """Body of a worker process. ``version``: the farm's; the files may have changed since the
    master started, and this process has just imported them."""
    os.setsid()                                 # own session and process group
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    with _suppress_reconfigure():
        sys.stdout.reconfigure(line_buffering=True)
    threading.Thread(target=_watch_master, args=(master_pid,), daemon=True,
                     name='farmkit-watch-master').start()
    try:
        changed = code.differences(cls, version) if version else None
        if changed:
            conn.send(('changed', ', '.join(changed)))
            _exit(EXIT_SETUP)
        _serve(conn, cls, args, report_s, folder)
    except (EOFError, BrokenPipeError, ConnectionResetError):
        _exit(1)                                # the master is gone
    _exit(0)


class _suppress_reconfigure:
    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return exc[0] is not None and issubclass(exc[0], (AttributeError, ValueError, OSError))


def _outcome(method: str, rc) -> tuple[str, str]:
    """Exactly 0 or 1: a forgotten ``return`` must not count as success."""
    if rc == 0 and rc is not False:
        return 'done', ''
    if rc == 1 and rc is not True:
        return 'error', f'{method}() returned 1'
    return 'error', f'{method}() returned {rc!r}, not 0 or 1'


def _unusable(w: FarmWorker, value) -> str | None:
    """Why validate() refuses an item, or None if it is usable. Raises when it cannot tell
    (an error of the volume, or a validate() that does not answer True or False)."""
    try:
        ok = w.validate(value)
    except MemoryError:
        raise
    except OSError as e:
        if isinstance(e, (FileNotFoundError, NotADirectoryError)):
            return f'validate() raised {type(e).__name__}: {e}'
        raise
    except Exception as e:
        return f'validate() raised {type(e).__name__}: {e}'
    if ok is True or ok is False:
        return None if ok else 'validate() refused its output'
    raise TypeError(f'validate() returned {ok!r}, not True or False')


def _step(w: FarmWorker, row: DoneRow, recheck_s: float = 0.0):
    """A row's done step: validate every item, then done(). -> (outcome, text, invalid)

    Items that look unusable are looked at again after ``recheck_s``: an NFS client may not
    see for up to a minute a file that another server has just written."""
    if type(w).validate is not FarmWorker.validate:
        invalid = []
        for i, value in enumerate(row.items):
            w.report(f'validating {i + 1}/{len(row.items)}')
            if _unusable(w, value):
                invalid.append(i)
        if invalid:
            w.report(f'{len(invalid)} item(s) look unusable: looking again in {recheck_s:.0f} s')
            time.sleep(recheck_s)
            invalid = [(i, why) for i in invalid if (why := _unusable(w, row.items[i]))]
        if invalid:
            return 'invalid', f'{len(invalid)} item(s) unusable', invalid
        w.report('')
    return *_outcome('done', w.done(row)), []


class _Reports:
    """Sends what report() says at most every ``every`` seconds. A text that comes too early is
    held back and sent when its time has come, unless a later one replaces it. The lock is
    needed because a connection must not be written to by two threads at once."""

    def __init__(self, conn, every: float):
        self.conn, self.every = conn, every
        self.lock = threading.Lock()
        self.sent = 0.0                         # when the last one was sent (time.monotonic())
        self.held = self.timer = None

    def report(self, text: str) -> None:
        with self.lock:
            wait = self.sent + self.every - time.monotonic()
            self.held = text
            if wait <= 0:
                self._send()
            elif self.timer is None:
                self.timer = threading.Timer(wait, self._late)
                self.timer.daemon = True
                self.timer.start()

    def result(self, *msg) -> None:
        """The end of a unit, after its last report."""
        with self.lock:
            self._send()
            self.conn.send(('result', *msg))

    def _late(self) -> None:
        with self.lock, contextlib.suppress(OSError):   # (the master is gone: see _watch_master)
            self.timer = None
            self._send()

    def _send(self) -> None:
        if self.held is not None:
            text, self.held = self.held, None
            self.conn.send(('report', text))
            self.sent = time.monotonic()


def _serve(conn, cls, args, report_s, folder):
    w = cls()
    w.farm_folder = folder
    try:
        w.setup(**args)
    except BaseException:
        conn.send(('setup_failed', traceback.format_exc()[-4000:]))
        _exit(EXIT_SETUP)

    reports = _Reports(conn, report_s)
    w._farmkit_report = reports.report
    conn.send(('ready',))

    while True:
        job = conn.recv()
        if job is None:
            try:
                w.cleanup()
            except Exception:
                traceback.print_exc()
            return
        if job[0] == 'validate':
            _kind, row, index, value = job
            w.unit = (row, index)
            try:
                why = _unusable(w, value)
                state = 'bad' if why else 'ok'
            except Exception as e:
                state, why = 'unknown', f'validate() cannot tell: {type(e).__name__}: {e}'
            w.unit = None
            conn.send(('validated', state, why))
            continue
        invalid = []
        memory.reset_peak()
        children = memory.children_peak_gb()
        t = time.monotonic()
        try:
            if job[0] == 'step':
                _kind, row, group, values, recheck_s = job
                w.unit = (row, None)
                outcome, text, invalid = _step(w, DoneRow(row, group, values), recheck_s)
            else:
                _kind, row, index, value, w._farmkit_row = job
                w.unit = (row, index)
                outcome, text = _outcome('run', w.run(value))
                if outcome == 'done':
                    why = _unusable(w, value)
                    if why:
                        outcome, text = 'error', f'run() returned 0, but {why}'
        except MemoryError:
            traceback.print_exc()
            _exit(EXIT_NO_MEMORY)               # as if the system had killed it
        except Exception as e:
            outcome = 'full' if _disk_full(e) else 'error'
            text = traceback.format_exc()
        seconds = time.monotonic() - t
        w.previous = w.unit if outcome == 'done' and job[0] == 'unit' else None
        w.unit = None
        peak, ended = memory.peak_gb() or 0.0, memory.children_peak_gb()
        if ended > children:                    # a program run() started, larger than any before
            peak = max(peak, ended)
        reports.result(outcome, seconds, peak, text[-4000:], invalid)
