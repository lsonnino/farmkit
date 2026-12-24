"""Validating many finished items at once, in worker processes: a slow, buggy or memory-hungry
validate() must not hurt the master (DESIGN.md, 5.3)."""
from __future__ import annotations

import multiprocessing as mp
import os
import signal
from multiprocessing.connection import wait

from .worker import worker_main


def validate_all(cls, args: dict, version: dict, units: list, workers: int,
                 stopped=lambda: False, folder: str | None = None) -> list | None:
    """For each of ``units`` [(row name, index, value)]: ('ok', None), ('bad', why), or
    ('unknown', why) when validate() could not tell. None if ``stopped()``.
    Raises RuntimeError if a worker cannot start or dies."""
    out, todo = [None] * len(units), iter(range(len(units)))
    ctx, busy = mp.get_context('spawn'), {}         # connection -> [process, unit number]
    left = len(units)
    try:
        for _ in range(min(workers, len(units))):
            here, there = ctx.Pipe()
            proc = ctx.Process(target=worker_main, args=(there, cls, args, os.getpid(), 0.5, version,
                                                          folder))
            proc.start()
            there.close()
            busy[here] = [proc, None]
        while left:
            if stopped():
                return None
            for conn in wait(list(busy), timeout=0.5):
                at = busy[conn][1]
                try:
                    msg = conn.recv()
                    if msg[0] in ('setup_failed', 'changed'):
                        raise RuntimeError(f'cannot validate: {msg[1].strip().splitlines()[-1]}')
                    if msg[0] == 'report':
                        continue
                    if msg[0] == 'validated':
                        out[at], left = msg[1:], left - 1
                    busy[conn][1] = at = next(todo, None)
                    if at is None:
                        conn.send(None)
                        busy.pop(conn)[0].join()
                    else:
                        conn.send(('validate', *units[at]))
                except (EOFError, OSError):
                    raise RuntimeError('a worker died while ' + (
                        'starting' if at is None else f'validating {units[at][0]}[{units[at][1]}]'
                    )) from None
        return out
    finally:
        for proc, _at in busy.values():
            try:
                os.killpg(proc.pid, signal.SIGKILL)     # with what it started (own session)
            except OSError:
                proc.kill()
            proc.join()
