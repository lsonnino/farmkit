"""Shared test helpers. Tests run in a fresh folder under FARMKIT_TEST_DIR if it is set (use
it to test on a real shared volume, e.g. NFS), else under the system's temporary folder."""
import multiprocessing as mp
import os
import shutil
import tempfile
import unittest

CTX = mp.get_context('spawn')       # as farmkit's workers; no fork with threads around


class FolderTest(unittest.TestCase):
    """Gives each test its own empty folder, ``self.dir``."""

    def setUp(self):
        base = os.environ.get('FARMKIT_TEST_DIR') or None
        if base:
            os.makedirs(base, exist_ok=True)
        self.dir = tempfile.mkdtemp(prefix='farmkit-test-', dir=base)

    def tearDown(self):
        shutil.rmtree(self.dir, ignore_errors=True)

    def p(self, *parts):
        return os.path.join(self.dir, *parts)

    def leftovers(self, folder=None):
        """Temporary names left in a folder (there should be none)."""
        return [n for n in os.listdir(folder or self.dir) if n.endswith('.tmp')]


def run_procs(target, args_list, timeout=60):
    """Start one spawn process per argument tuple, wait for all, return their exit codes."""
    procs = [CTX.Process(target=target, args=args) for args in args_list]
    for p in procs:
        p.start()
    for p in procs:
        p.join(timeout)
    for p in procs:
        if p.is_alive():
            p.kill()
            p.join()
    return [p.exitcode for p in procs]


def foreign_owned(path, age_s=0.0, **fields):
    """Make an owned folder that looks like it belongs to a process on another host, whose
    last heartbeat was ``age_s`` seconds ago. Returns its token."""
    import json
    import uuid
    token = uuid.uuid4().hex
    os.makedirs(path)
    owner = os.path.join(path, 'owner.json')
    with open(owner, 'w') as f:
        json.dump({'token': token, 'host': 'elsewhere', 'pid': 4242, 'pidns': 'pid:[1]',
                   'pstart': 1, 'since': '2026-01-01 00:00:00', **fields}, f)
    set_age(path, age_s)
    return token


def set_mtime_age(path, age_s):
    """Pretend ``path`` was last modified ``age_s`` seconds ago, on the clock of its volume
    (on a shared volume it can be minutes away from this machine's: never use time.time())."""
    from farmkit import fs
    t = fs.fs_now(os.path.dirname(path)) - age_s
    os.utime(path, (t, t))


def set_age(path, age_s):
    """Pretend the owned folder ``path`` was last touched ``age_s`` seconds ago."""
    set_mtime_age(os.path.join(path, 'owner.json'), age_s)
