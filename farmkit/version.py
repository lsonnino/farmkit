"""Which code a farm runs: servers with different code give different results without any
error (DESIGN.md, section 11)."""
from __future__ import annotations

import glob
import hashlib
import os
import sys


def _home(cls) -> str:
    """The folder of the module that defines the worker class: files are recorded relative to
    it, as the project may be somewhere else on another server."""
    if cls.__module__.split('.')[0] == __package__:     # farmkit's own workers: installed anywhere
        return os.sep
    path = getattr(sys.modules.get(cls.__module__), '__file__', None)
    return os.path.dirname(os.path.abspath(path)) if path else os.getcwd()


def _hash(paths) -> str:
    h = hashlib.sha256()
    for path in paths:
        with open(path, 'rb') as f:
            h.update(hashlib.sha256(f.read()).digest())
    return h.hexdigest()[:16]


def record(cls, files) -> dict:
    """What farm.json keeps: a hash of each file (relative paths start at the folder of the
    worker's module), and one of farmkit itself."""
    if isinstance(files, (str, os.PathLike)):
        files = [files]
    home = _home(cls)
    paths = sorted({os.path.relpath(os.path.join(home, f), home) for f in files or ()})
    own = sorted(glob.glob(os.path.join(os.path.dirname(os.path.abspath(__file__)), '*.py')))
    return {'files': {p: _hash([os.path.join(home, p)]) for p in paths}, 'farmkit': _hash(own)}


def differences(cls, saved: dict) -> list[str]:
    """The files that are not here as recorded."""
    out = []
    for p, h in saved['files'].items():
        try:
            if record(cls, [p])['files'][p] != h:
                out.append(p)
        except FileNotFoundError:
            out.append(f'{p} (missing here)')
    if record(cls, ())['farmkit'] != saved['farmkit']:
        out.append('farmkit itself')
    return out
