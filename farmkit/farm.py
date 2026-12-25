"""The public API: Farm.create, run, stop, status, check (DESIGN.md, section 10)."""
from __future__ import annotations

import json
import logging
import os
import select
import signal
import socket
import sys
import threading
import time
from dataclasses import dataclass

from . import __version__, PROTOCOL, away, version as code
from .check import SILENT_S, report, status
from .folder import LOGS, ROW_ORDERS, STARTS, FarmFolder, normalize_inputs, server_name
from .master import Server, Timing
from .memory import memory_gb, usable_cpus
from .worker import FarmWorker, check_worker_class, has_step, worker_class_name

log = logging.getLogger('farmkit')


@dataclass
class RunResult:
    """What run() returns. code: 0 = everything is finished; 1 = something is left
    (given up, reserved, stopped; see state). For run(detach=True): the background server's pid and log."""
    code: int
    state: str
    server: str
    pid: int | None = None
    log: str | None = None


def _setup_logging():
    """Show farmkit's messages if the program has not configured logging itself."""
    if log.handlers or logging.getLogger().handlers:
        if log.level == logging.NOTSET:
            log.setLevel(logging.INFO)
        return
    h = logging.StreamHandler(sys.stdout)
    h.setFormatter(logging.Formatter('[%(asctime)s] %(message)s', '%m-%d %H:%M:%S'))
    log.addHandler(h)
    log.setLevel(logging.INFO)
    log.propagate = False


def _same_class(saved: str, given: str) -> bool:
    """A class run as a script is '__main__:Worker', imported it is 'module:Worker': compare
    the modules only when both are known."""
    sm, _, sq = saved.partition(':')
    gm, _, gq = given.partition(':')
    return sq == gq and (sm == gm or '__main__' in (sm, gm))


def _file_of(cls) -> str | None:
    path = getattr(sys.modules.get(cls.__module__), '__file__', None)
    return os.path.abspath(path) if path else None


class Farm:
    """A farm, identified by its folder on a shared volume."""

    def __init__(self, folder: str):
        self.folder = FarmFolder(folder)
        self.settings = self.folder.settings()          # (raises if it is not a farm)
        if self.settings.get('protocol') != PROTOCOL:
            raise RuntimeError(f'{self.folder.path} was made by farmkit with protocol '
                               f'{self.settings.get("protocol")}; this is protocol {PROTOCOL}')

    @property
    def path(self) -> str:
        return self.folder.path

    # -- create ------------------------------------------------------------------------ #

    @classmethod
    def create(cls, folder: str, inputs, worker, args: dict | None = None, version=None,
               max_errors: int = 2, max_deaths: int = 3, row_order: str = 'given',
               start: str = 'sequential') -> 'Farm':
        """Write a new farm into ``folder`` (created if needed; must not hold a farm).

        inputs   a list of values or Items (each a row of its own), a list of Rows, or a
                 dict {row name: [items]}. Everything is checked before anything is written.
        worker   the FarmWorker subclass that will run the items.
        args     JSON-serialisable keyword arguments for the worker's setup().
        version  files the results depend on (relative paths start at the folder of the
                 worker's module). Servers where they differ, or farmkit does, are refused.
        max_errors, max_deaths  failures of a unit before it is given up.
        row_order  which row first: "given", "smallest", "largest" (by total cost), or
                 "few_first" (short rows first, longest first; then the others, smallest
                 first).
        start    where a worker starts in a row: "sequential" (first free item) or "spread"
                 (away from the others: best when run() reuses the previous item's state)."""
        check_worker_class(worker)
        rows = normalize_inputs(inputs)
        args = dict(args or {})
        try:
            json.dumps(args, allow_nan=False)
        except (TypeError, ValueError) as e:
            raise TypeError(f'args must be JSON-serialisable: {e}') from None
        for name, v in (('max_errors', max_errors), ('max_deaths', max_deaths)):
            if not (isinstance(v, int) and v >= 1):
                raise ValueError(f'{name} must be an integer >= 1, not {v!r}')
        for name, v, known in (('row_order', row_order, ROW_ORDERS), ('start', start, STARTS)):
            if v not in known:
                raise ValueError(f'{name} must be one of {", ".join(known)}, not {v!r}')
        settings = {
            'protocol': PROTOCOL, 'farmkit': __version__,
            'created': time.strftime('%Y-%m-%d %H:%M:%S'), 'host': socket.gethostname(),
            'worker': worker_class_name(worker),
            'worker_file': _file_of(worker),        # (where the command line looks for it)
            'limits': {'max_errors': max_errors, 'max_deaths': max_deaths},
            'row_order': row_order, 'start': start, 'done_step': has_step(worker),
            'version': code.record(worker, version),
        }
        FarmFolder(folder).write_new(settings, args, rows)
        return cls(folder)

    # -- run --------------------------------------------------------------------------- #

    def run(self, worker, workers='auto', name: str | None = None, only=None,
            retry_failed: bool = False, detach: bool = False, margin_gb=None,
            max_workers=None, revalidate: bool = False, new_version: bool = False,
            _timing: dict | None = None) -> RunResult:
        """This server joins the farm and works until nothing is left, or it is stopped.

        workers       a number, or "auto": as many as the free memory allows. Items' mem_gb
                      make it start faster; it corrects them with what it measures.
        margin_gb     "auto": memory to leave free (default: 10 % of this server's).
        max_workers   "auto": at most this many (default: the usable CPUs).
        name          this server's name (default: the host name); unique among servers.
        only          row names or shell-style patterns ("bfs-*"): only those, here.
        retry_failed  try again the units that were given up.
        revalidate    first validate() every finished item, and compute again those that are
                      not usable any more (not counted as errors), and their rows' done steps.
        new_version   go on although the code changed since the last run. Only when no other
                      server is running. What is finished stays (see revalidate).
        detach        run in the background, logging to <folder>/logs/; returns at once.

        Ctrl-C (or SIGTERM / SIGHUP): once = finish the running units and stop; twice = now."""
        check_worker_class(worker)
        given = worker_class_name(worker)
        if not _same_class(self.settings['worker'], given):
            raise TypeError(f'this farm was created with worker {self.settings["worker"]}, '
                            f'not {given}')
        if has_step(worker) != self.settings.get('done_step', False):
            raise TypeError(f'{given} {"has" if has_step(worker) else "does not have"} a done() '
                            f'method, unlike when this farm was created')
        if revalidate and worker.validate is FarmWorker.validate:
            raise ValueError(f'{given} has no validate(): nothing to revalidate with')
        margin = None
        if workers == 'auto':
            total = memory_gb()[1]
            if total is None:
                raise RuntimeError('cannot read the memory of this machine: give workers a number')
            margin = 0.1 * total if margin_gb is None else float(margin_gb)
            if not 0 <= margin < total:
                raise ValueError(f'margin_gb must be between 0 and the memory of this server '
                                 f'({total:.1f} GB)')
            workers = usable_cpus() if max_workers is None else max_workers
        elif margin_gb is not None or max_workers is not None:
            raise ValueError('margin_gb and max_workers are for workers="auto"')
        if isinstance(workers, bool) or not (isinstance(workers, int) and workers >= 1):
            raise ValueError(f'the number of workers must be >= 1 (or "auto"), not {workers!r}')
        if isinstance(only, str):
            only = [only]
        name = server_name(name)
        timing = Timing.of(_timing)
        start = self._detach if detach else self._run_here
        return start(worker, name, workers=workers, margin_gb=margin, only=only, timing=timing,
                     retry_failed=retry_failed, revalidate=revalidate, new_version=new_version)

    def _run_here(self, worker, name, on_started=None, **kw) -> RunResult:
        _setup_logging()
        server = Server(self.folder, worker, name, **kw)
        server.on_started = on_started
        restore = {}

        def on_signal(_num, _frame):
            server.signals += 1
        if threading.current_thread() is threading.main_thread():
            for s in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP):
                if s == signal.SIGHUP and signal.getsignal(s) == signal.SIG_IGN:
                    continue                    # started with nohup: go on when the terminal closes
                restore[s] = signal.signal(s, on_signal)
        try:
            code, state = server.run()
        finally:
            for s, h in restore.items():
                signal.signal(s, h)
        return RunResult(code, state, name, os.getpid())

    def _detach(self, worker, name, **kw) -> RunResult:
        """Double fork: the server runs in a new session, its output in a log file. Returns
        once it has started (or failed to)."""
        os.makedirs(self.folder.p(LOGS), exist_ok=True)
        path = self.folder.p(LOGS, f'{name}-{time.strftime("%Y%m%d-%H%M%S")}.log')
        r, w = os.pipe()
        pid = os.fork()
        if pid:                                         # the caller
            os.close(w)
            os.waitpid(pid, 0)                          # (the middle process exits at once)
            msg = b''
            deadline = time.monotonic() + 120
            while time.monotonic() < deadline:
                ready, _, _ = select.select([r], [], [], 1.0)
                if ready:
                    chunk = os.read(r, 65536)
                    if not chunk:
                        break
                    msg += chunk
            os.close(r)
            text = msg.decode(errors='replace')
            if text.startswith('ok '):
                bg = int(text.split()[1])
                print(f'server {name} runs in the background (pid {bg})\n'
                      f'  log:      tail -f {path}\n'
                      f'  progress: farmkit check {self.folder.path}   or Farm(folder).check()\n'
                      f'  stop:     farmkit stop {self.folder.path}   or Farm(folder).stop()', flush=True)
                return RunResult(0, 'detached', name, bg, path)
            raise RuntimeError(f'the background server did not start: '
                               f'{text.partition(" ")[2] or "it exited at once"} (log: {path})')
        # middle process
        try:
            os.close(r)
            os.setsid()
            if os.fork():
                os._exit(0)
            # the background server
            fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o644)
            null = os.open(os.devnull, os.O_RDONLY)
            os.dup2(null, 0)
            os.dup2(fd, 1)
            os.dup2(fd, 2)
            os.close(fd)
            os.close(null)
            sys.stdout = os.fdopen(1, 'w', buffering=1)
            sys.stderr = os.fdopen(2, 'w', buffering=1)
            for h in list(log.handlers):                # (they point at the old streams)
                log.removeHandler(h)

            def started():
                os.write(w, f'ok {os.getpid()}'.encode())
                os.close(w)
            code = 1
            try:
                code = self._run_here(worker, name, on_started=started, **kw).code
            except BaseException as e:
                import traceback
                traceback.print_exc()
                try:
                    os.write(w, f'error {type(e).__name__}: {e}'.encode())
                except OSError:
                    pass
            sys.stdout.flush()
            sys.stderr.flush()
            os._exit(code)
        except BaseException:
            os._exit(1)

    # -- stop, status, check ------------------------------------------------------------- #

    def stop(self, now: bool = False, server: str | None = None, wait: bool = False,
             timeout: float | None = None) -> list[str]:
        """Ask every server (or one) to stop: by default once their running units are done;
        ``now``: abandon them (they are released, not counted as failures). With ``wait``,
        return when they have stopped (servers that went silent are not waited for).
        Returns the names of the servers asked."""
        live = [n for n, s in self.folder.servers().items() if s['alive']]
        if server is not None and server not in live:
            raise ValueError(f'{server} is not running (running: {", ".join(live) or "none"})')
        self.folder.request_stop(server, now)
        asked = [server] if server else live
        if wait:
            deadline = None if timeout is None else time.monotonic() + timeout
            while True:
                left = [n for n, s in self.folder.servers().items()
                        if n in asked and s['alive'] and (s['beat'] or 0) <= SILENT_S]
                if not left:
                    break
                if deadline is not None and time.monotonic() > deadline:
                    raise TimeoutError(f'still running: {", ".join(left)}')
                time.sleep(0.5)
        return asked

    def status(self) -> dict:
        """Progress as plain data (what check prints)."""
        return status(self.folder)

    def check(self, running: bool = False, failed: bool = False, file=None) -> str:
        """Print (and return) the progress: units per group, rows, servers; with
        ``running`` the units being computed, with ``failed`` all given-up units."""
        text = report(self.status(), show_running=running, show_failed=failed)
        print(text, file=file or sys.stdout, flush=True)
        return text

    # -- more work, and work done elsewhere ----------------------------------------------- #

    def extend(self, inputs) -> list[str]:
        """Add rows (any form create takes), also while servers are running: they pick them up
        within half a minute or so. Rows already in the farm cannot change. Servers that
        have finished do not come back: run() again. Returns the names of the new rows."""
        return [r.name for r in self.folder.add_rows(inputs)]

    def reserve(self, units, owner: str) -> list[tuple]:
        """Keep units from being computed here, because ``owner`` (any name) does it on a
        machine that cannot see the folder. ``units``: a list of row names, shell-style
        patterns and (row name, index) pairs. Leaves out what is done, running or reserved by
        others. Returns what the owner has got of them, as (row name, index) pairs."""
        return away.reserve(self.folder, units, owner)

    def reserved(self, owner: str | None = None) -> list[tuple]:
        """The units reserved by ``owner`` (default: by anybody)."""
        return [(row.name, i) for row, i, _o in away.reserved(self.folder, owner)]

    def release(self, owner: str, units=None) -> list[tuple]:
        """Give back what ``owner`` has reserved, or only what it has of ``units`` (as in
        reserve). Returns those units."""
        return away.release(self.folder, owner, units)

    def adopt(self, units, worker, workers: int = 4) -> away.Adopted:
        """Take over results computed elsewhere and copied into place: validate() each unit, in
        ``workers`` processes, and mark the usable ones done, reserved or not. The others stay
        as they are. Done steps are left to the next run()."""
        check_worker_class(worker)
        if not _same_class(self.settings['worker'], worker_class_name(worker)):
            raise TypeError(f'this farm was created with worker {self.settings["worker"]}, '
                            f'not {worker_class_name(worker)}')
        if isinstance(workers, bool) or not (isinstance(workers, int) and workers >= 1):
            raise ValueError(f'the number of workers must be >= 1, not {workers!r}')
        return away.adopt(self.folder, units, worker, workers)
