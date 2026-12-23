"""Worker processes and the class users extend (DESIGN.md, sections 4 and 9).

A worker is a process started by the master with the spawn method. It runs in its own
session (Ctrl-C in the terminal reaches the master only, which decides), calls the user's
setup() once, then computes one unit at a time as the master sends them. If the master
disappears, the worker kills its own process group, so nothing keeps running unclaimed.

Messages, worker to master:   ('ready',) | ('setup_failed', text) | ('report', text)
                              | ('result', outcome, seconds, peak_gb, text)
           master to worker:  ('unit', row_name, index, value) | None (go home)
outcome: 'done' (run returned 0), 'error' (returned 1, anything else, or raised), 'full'
(the disk is full: nobody's fault, not counted against the unit).
"""
from __future__ import annotations

import errno
import os
import signal
import sys
import threading
import time
import traceback

from . import memory

EXIT_NO_MEMORY = 77         # a worker that hit MemoryError
EXIT_SETUP = 78             # setup() failed
REPORT_S = 0.5              # report() sends at most this often


class FarmWorker:
    """Extend this class and override ``run``.

    Attributes set by farmkit before each ``run``:
      unit      (row name, index) of the item being computed
      previous  (row name, index) of the item this worker last finished successfully, or
                None after start-up or after an error. Reuse state kept from that item only
                if it is the predecessor you need: farmkit does not promise it.
    """
    unit = None
    previous = None

    def setup(self, **args):
        """Called once, after the worker process starts, with the farm's ``args``. Build
        state that is expensive to make here. If it raises, the server leaves."""

    def run(self, item) -> int:
        """Compute one item; return 0 (done) or 1 (error). Raising counts as an error.
        ``item`` is the item's value as stored in the folder (decoded JSON)."""
        raise NotImplementedError('override FarmWorker.run')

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


def worker_main(conn, cls, args: dict, master_pid: int, report_s: float = REPORT_S) -> None:
    """Body of a worker process."""
    os.setsid()                                 # own session and process group
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    with _suppress_reconfigure():
        sys.stdout.reconfigure(line_buffering=True)
    threading.Thread(target=_watch_master, args=(master_pid,), daemon=True,
                     name='farmkit-watch-master').start()
    try:
        _serve(conn, cls, args, report_s)
    except (EOFError, BrokenPipeError, ConnectionResetError):
        _exit(1)                                # the master is gone
    _exit(0)


class _suppress_reconfigure:
    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return exc[0] is not None and issubclass(exc[0], (AttributeError, ValueError, OSError))


def _serve(conn, cls, args, report_s):
    w = cls()
    try:
        w.setup(**args)
    except BaseException:
        conn.send(('setup_failed', traceback.format_exc()[-4000:]))
        _exit(EXIT_SETUP)

    last = [0.0, None]                          # time of the last report sent, pending text

    def send_report(text):
        now = time.monotonic()
        if now - last[0] >= report_s:
            conn.send(('report', text))
            last[0], last[1] = now, None
        else:
            last[1] = text
    w._farmkit_report = send_report
    conn.send(('ready',))

    while True:
        job = conn.recv()
        if job is None:
            try:
                w.cleanup()
            except Exception:
                traceback.print_exc()
            return
        _kind, row, index, value = job
        w.unit = (row, index)
        memory.reset_peak()
        t = time.monotonic()
        try:
            rc = w.run(value)
            if rc == 0 and rc is not False:
                outcome, text = 'done', ''
            elif rc == 1 and rc is not True:
                outcome, text = 'error', 'run() returned 1'
            else:
                outcome, text = 'error', f'run() returned {rc!r}, not 0 or 1'
        except MemoryError:
            traceback.print_exc()
            _exit(EXIT_NO_MEMORY)               # as if the system had killed it
        except Exception as e:
            outcome = 'full' if _disk_full(e) else 'error'
            text = traceback.format_exc()
        seconds = time.monotonic() - t
        if last[1] is not None:                 # the latest report, held back by the throttle
            conn.send(('report', last[1]))
            last[1] = None
        w.previous = w.unit if outcome == 'done' else None
        w.unit = None
        conn.send(('result', outcome, seconds, memory.peak_gb(), text[-4000:]))
