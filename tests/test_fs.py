"""Tests of farmkit.fs: atomic files, owned folders, locks, takeovers (DESIGN.md, 8)."""
import json
import os
import random
import signal
import socket
import threading
import time
import unittest
from unittest import mock

from farmkit import fs
from tests.helpers import CTX, FolderTest, foreign_owned, run_procs, set_age, set_mtime_age


# ------------------------------------------------------------------ process bodies (spawn)
def _write_many(path, n, size, barrier):
    barrier.wait()
    for i in range(n):
        fs.write_json(path, {'writer': os.getpid(), 'i': i, 'pad': 'x' * size})


def _race_create(folder, rounds, barrier, results):
    won = []
    for r in range(rounds):
        barrier.wait()
        if fs.create_owned(os.path.join(folder, f'claim{r}'), round=r) is not None:
            won.append(r)
    results.put(won)


def _count_under_lock(lock_path, counter, n):
    for _ in range(n):
        with fs.DirLock(lock_path, poll_s=0.001):
            with open(counter) as f:
                v = int(f.read())
            time.sleep(0.0005)              # widen the window a race would need
            with open(counter, 'w') as f:
                f.write(str(v + 1))


def _create_and_exit(path):
    fs.create_owned(path)                   # the owner dies at once, leaving the folder


def _hold_forever(lock_path, ready):
    lock = fs.DirLock(lock_path, beat_s=0.05)
    lock.acquire()
    ready.set()
    time.sleep(600)


def _chaos(lock_path, marker, stop, rounds):
    """Take and release the lock in a loop. Inside, check that no other live process is
    inside (a marker file naming the holder). Exit 3 if two live holders ever overlap.
    ``stop``, ``rounds``: shared memory without a lock (a killed process could keep one);
    ``rounds`` is only changed inside the DirLock."""
    while not stop.value:
        with fs.DirLock(lock_path, stale_s=60, beat_s=0.5, poll_s=0.005):
            try:
                fd = os.open(marker, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
            except FileExistsError:
                with open(marker) as f:
                    prev = f.read()
                if prev and fs.pid_alive(int(prev)):
                    os._exit(3)             # a live process is inside too
                os.remove(marker)           # left by a holder that was killed inside
                fd = os.open(marker, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
            os.write(fd, str(os.getpid()).encode())
            os.close(fd)
            time.sleep(random.uniform(0.001, 0.02))
            os.remove(marker)
            rounds.value += 1


def _take_over(lock_path, barrier, results, hold_s):
    lock = fs.DirLock(lock_path, stale_s=10, beat_s=1)
    barrier.wait()
    ok = lock.try_acquire()
    results.put(ok)
    if ok:
        time.sleep(hold_s)                  # the others must see a live holder
        lock.release()


# ------------------------------------------------------------------ atomic files
class AtomicFiles(FolderTest):
    def test_appears_only_when_complete(self):
        path = self.p('a.json')
        with fs.atomic_open(path) as f:
            f.write('{"half": ')
            self.assertFalse(os.path.exists(path))
            f.write('1}')
        self.assertEqual(fs.read_json(path), {'half': 1})
        self.assertEqual(self.leftovers(), [])

    def test_error_leaves_nothing(self):
        path = self.p('b.json')
        fs.write_json(path, {'old': True})
        with self.assertRaises(RuntimeError):
            with fs.atomic_open(path) as f:
                f.write('garbage')
                raise RuntimeError('boom')
        self.assertEqual(fs.read_json(path), {'old': True})
        self.assertEqual(self.leftovers(), [])

    def test_modes(self):
        with fs.atomic_open(self.p('bin'), 'wb') as f:
            f.write(b'\x00\x01')
        with open(self.p('bin'), 'rb') as f:
            self.assertEqual(f.read(), b'\x00\x01')
        for mode in ('a', 'r+', 'x', 'w+'):
            with self.assertRaises(ValueError):
                with fs.atomic_open(self.p('m'), mode):
                    pass

    def test_write_json_creates_parents(self):
        path = self.p('deep', 'er', 'c.json')
        fs.write_json(path, [1, 2])
        self.assertEqual(fs.read_json(path), [1, 2])

    def test_read_json_default(self):
        self.assertIsNone(fs.read_json(self.p('missing.json')))
        self.assertEqual(fs.read_json(self.p('nofolder', 'x.json'), {}), {})
        with open(self.p('bad.json'), 'w') as f:
            f.write('{')
        self.assertEqual(fs.read_json(self.p('bad.json'), 'dflt'), 'dflt')

    def test_concurrent_writers_never_show_half_a_file(self):
        path = self.p('shared.json')
        fs.write_json(path, {'writer': 0, 'i': -1, 'pad': ''})
        barrier = CTX.Barrier(4)
        procs = [CTX.Process(target=_write_many, args=(path, 40, 50_000, barrier)) for _ in range(3)]
        for p in procs:
            p.start()
        barrier.wait()
        reads = 0
        while any(p.is_alive() for p in procs):
            with open(path) as f:
                json.load(f)                # raises if a reader ever sees half a file
            reads += 1
        for p in procs:
            p.join()
            self.assertEqual(p.exitcode, 0)
        self.assertGreater(reads, 0)
        self.assertEqual(self.leftovers(), [])


# ------------------------------------------------------------------ clock and processes
class ClockAndProcesses(FolderTest):
    def test_fs_now_is_close_and_clean(self):
        a = fs.fs_now(self.dir)
        time.sleep(1.1)
        b = fs.fs_now(self.dir)
        self.assertGreater(b, a)                        # (not compared with time.time(): a
        self.assertLess(b - a, 60)                      # volume may be minutes away from it)
        self.assertEqual(os.listdir(self.dir), [])

    def test_touch_uses_the_volume_clock(self):
        """Heartbeats must be stamped by the volume, as new files are: otherwise servers
        whose clocks differ misjudge each other. Only meaningful on a shared volume whose
        clock differs from this machine's; the message gives the numbers."""
        path = self.p('c')
        fs.create_owned(path)
        before = fs.fs_now(self.dir)
        fs.touch(path)
        beat = os.stat(os.path.join(path, fs.OWNER)).st_mtime
        after = fs.fs_now(self.dir)
        msg = (f'volume clock {before:.1f}..{after:.1f}, heartbeat {beat:.1f}, '
               f'this machine {time.time():.1f}')
        self.assertGreaterEqual(beat, before - 2, msg)
        self.assertLessEqual(beat, after + 2, msg)

    def test_identity(self):
        me = fs.identity()
        self.assertEqual(me['pid'], os.getpid())
        self.assertEqual(me['host'], socket.gethostname())
        self.assertIsNotNone(me['pstart'])

    def test_pid_alive(self):
        me = os.getpid()
        self.assertTrue(fs.pid_alive(me))
        self.assertTrue(fs.pid_alive(me, fs.process_start(me)))
        self.assertFalse(fs.pid_alive(me, fs.process_start(me) + 1))    # pid reused
        p = CTX.Process(target=time.sleep, args=(0,))
        p.start()
        p.join()
        self.assertFalse(fs.pid_alive(p.pid))
        self.assertTrue(fs.pid_alive('garbage'))        # unknown: assume alive

    def test_zombie_is_not_alive(self):
        import subprocess
        child = subprocess.Popen(['sleep', '60'])
        try:
            os.kill(child.pid, signal.SIGKILL)
            for _ in range(100):                        # dead, not reaped yet
                if fs._proc_stat(child.pid) and fs._proc_stat(child.pid)[0] == b'Z':
                    break
                time.sleep(0.01)
            self.assertEqual(fs._proc_stat(child.pid)[0], b'Z')
            self.assertFalse(fs.pid_alive(child.pid))
            self.assertFalse(fs.pid_alive(child.pid, fs.process_start(child.pid)))
        finally:
            child.wait()

    def test_gone_here(self):
        me = fs.identity()
        self.assertFalse(fs.gone_here(me))
        self.assertTrue(fs.gone_here(dict(me, pstart=me['pstart'] + 1)))
        self.assertFalse(fs.gone_here(dict(me, host='elsewhere', pstart=me['pstart'] + 1)))
        self.assertFalse(fs.gone_here(dict(me, pidns='', pstart=me['pstart'] + 1)))
        self.assertFalse(fs.gone_here({}))


# ------------------------------------------------------------------ owned folders
class OwnedFolders(FolderTest):
    def test_create_read_remove(self):
        path = self.p('sub', 'claim')
        token = fs.create_owned(path, server='s1')
        self.assertIsNotNone(token)
        o = fs.read_owner(path)
        self.assertEqual((o['token'], o['server'], o['pid']), (token, 's1', os.getpid()))
        self.assertIsNone(fs.create_owned(path))        # taken
        self.assertFalse(fs.remove_owned(path, 'not-the-token'))
        self.assertTrue(os.path.isdir(path))
        self.assertTrue(fs.remove_owned(path, token))
        self.assertFalse(os.path.exists(path))
        self.assertFalse(fs.remove_owned(path))         # gone already
        self.assertEqual(fs.read_owner(path), {})
        self.assertEqual(self.leftovers(self.p('sub')), [])

    def test_one_winner_per_race(self):
        n, rounds = 6, 15
        barrier, results = CTX.Barrier(n), CTX.Queue()
        codes = run_procs(_race_create, [(self.dir, rounds, barrier, results)] * n)
        self.assertEqual(codes, [0] * n)
        won = sorted(r for _ in range(n) for r in results.get(timeout=10))
        self.assertEqual(won, list(range(rounds)))      # every round won exactly once
        self.assertEqual(self.leftovers(), [])

    def test_heartbeat_age_and_staleness(self):
        path = self.p('c')
        fs.create_owned(path)
        self.assertLess(fs.heartbeat_age(path), 5)
        self.assertFalse(fs.is_stale(path, stale_s=60))
        set_age(path, 120)
        self.assertGreater(fs.heartbeat_age(path), 100)
        self.assertTrue(fs.is_stale(path, stale_s=60))
        fs.touch(path)
        self.assertFalse(fs.is_stale(path, stale_s=60))
        self.assertIsNone(fs.heartbeat_age(self.p('none')))
        self.assertFalse(fs.is_stale(self.p('none')))   # released: not stale

    def test_dead_owner_here_is_stale_at_once(self):
        path = self.p('d')
        self.assertEqual(run_procs(_create_and_exit, [(path,)]), [0])
        self.assertTrue(os.path.isdir(path))
        self.assertTrue(fs.is_stale(path, stale_s=3600))

    def test_identity_fields_cannot_be_overridden(self):
        for field in fs.RESERVED:
            with self.assertRaises(ValueError):
                fs.create_owned(self.p('r'), **{field: 'forged'})
        self.assertFalse(os.path.exists(self.p('r')))

    def test_unserialisable_extra_leaves_nothing(self):
        with self.assertRaises(TypeError):
            fs.create_owned(self.p('c'), bad=object())
        self.assertEqual(os.listdir(self.dir), [])

    def test_wrong_token_never_moves_the_folder(self):
        path = self.p('f')
        fs.create_owned(path)
        with mock.patch('farmkit.fs.os.rename', wraps=os.rename) as rename:
            self.assertFalse(fs.remove_owned(path, 'wrong'))
        self.assertEqual([c for c in rename.call_args_list if c.args[0] == path], [])

    def test_ownerless_folder_ages_from_its_mtime(self):
        path = self.p('o')
        os.makedirs(os.path.join(path, 'junk'))         # not made by create_owned
        self.assertFalse(fs.is_stale(path, stale_s=60))
        set_mtime_age(path, 120)
        self.assertTrue(fs.is_stale(path, stale_s=60))
        lock = fs.DirLock(path, stale_s=60, beat_s=1)
        self.assertTrue(lock.try_acquire())             # so it cannot block a lock forever
        lock.release()

    def test_parent_gone_while_looking(self):
        path = self.p('sub', 'c')
        fs.create_owned(path)
        with mock.patch('farmkit.fs.fs_now', side_effect=FileNotFoundError):
            self.assertIsNone(fs.heartbeat_age(path))
            self.assertFalse(fs.is_stale(path))

    def test_long_and_unicode_names(self):
        for name in ('x' * 250, 'ベンチマーク' * 40, 'a.b.c' * 50):
            self.assertLessEqual(len(os.path.basename(fs.unique_tmp(self.p(name))).encode()), 255)
        long = self.p('y' * 240)
        fs.write_json(long, {'ok': 1})
        self.assertEqual(fs.read_json(long), {'ok': 1})
        claim = self.p('ベンチ' * 25)
        self.assertIsNotNone(fs.create_owned(claim))
        with fs.DirLock(self.p('z' * 240)):
            pass
        self.assertEqual(self.leftovers(), [])
        # two long names differing only at the end must not share temporary names' stems
        a, b = fs.unique_tmp(self.p('q' * 300 + 'a')), fs.unique_tmp(self.p('q' * 300 + 'b'))
        self.assertNotEqual(a.split('.')[0], b.split('.')[0])

    def test_remove_dead_tmp(self):
        old = fs.unique_tmp(self.p('x'))
        young = fs.unique_tmp(self.p('y'))
        olddir = fs.unique_tmp(self.p('z'))
        keep = self.p('real.json')
        user = self.p('notes.tmp')                      # not ours: never removed
        for f in (old, young, keep, user):
            open(f, 'w').close()
        os.makedirs(os.path.join(olddir, 'inside'))
        set_mtime_age(old, 1000)
        set_mtime_age(olddir, 1000)
        self.assertEqual(fs.remove_dead_tmp(self.dir, min_age_s=300), 2)
        self.assertEqual(sorted(os.listdir(self.dir)),
                         sorted(['real.json', 'notes.tmp', os.path.basename(young)]))
        self.assertEqual(fs.remove_dead_tmp(self.dir, min_age_s=0), 1)
        self.assertEqual(sorted(os.listdir(self.dir)), ['notes.tmp', 'real.json'])


# ------------------------------------------------------------------ locks
class Locks(FolderTest):
    def test_exclusive_and_released(self):
        path = self.p('lock')
        a, b = fs.DirLock(path), fs.DirLock(path)
        self.assertTrue(a.try_acquire())
        self.assertTrue(a.held and a.still_mine() and not a.lost())
        self.assertFalse(b.try_acquire())
        with self.assertRaises(TimeoutError):
            b.acquire(timeout=0.3)
        a.release()
        self.assertFalse(os.path.exists(path))
        with b:
            self.assertTrue(b.still_mine())
        self.assertFalse(b.held)
        self.assertEqual(self.leftovers(), [])

    def test_not_reentrant(self):
        lock = fs.DirLock(self.p('l2'))
        with lock:
            with self.assertRaises(RuntimeError):
                lock.try_acquire()

    def test_mutual_exclusion_across_processes(self):
        counter = self.p('counter')
        with open(counter, 'w') as f:
            f.write('0')
        n, each = 4, 25
        codes = run_procs(_count_under_lock, [(self.p('lock'), counter, each)] * n, timeout=120)
        self.assertEqual(codes, [0] * n)
        with open(counter) as f:
            self.assertEqual(int(f.read()), n * each)
        self.assertEqual(sorted(os.listdir(self.dir)), ['counter'])

    def test_heartbeat_keeps_it_fresh(self):
        lock = fs.DirLock(self.p('hb'), stale_s=60, beat_s=0.05)
        with lock:
            set_age(lock.path, 100)
            end = time.monotonic() + 30
            while fs.heartbeat_age(lock.path) > 50 and time.monotonic() < end:
                time.sleep(0.05)
            self.assertLess(fs.heartbeat_age(lock.path), 50)
            self.assertFalse(lock.is_stale())

    def test_extra_fields(self):
        with fs.DirLock(self.p('x'), server='s7') as lock:
            self.assertEqual(fs.read_owner(lock.path)['server'], 's7')

    def test_dead_holder_on_this_host_is_taken_over_at_once(self):
        path = self.p('lock')
        run_procs(_create_and_exit, [(path,)])
        lock = fs.DirLock(path)                         # stale_s 300: not by age
        self.assertTrue(lock.try_acquire())
        self.assertTrue(lock.still_mine())
        lock.release()

    def test_silent_holder_elsewhere_is_taken_over_after_stale_s(self):
        path = self.p('lock')
        foreign_owned(path)
        lock = fs.DirLock(path, stale_s=60, beat_s=1)
        self.assertFalse(lock.try_acquire())            # fresh: alive
        set_age(path, 120)
        self.assertTrue(lock.try_acquire())
        lock.release()
        self.assertEqual(self.leftovers(), [])

    def test_only_one_takes_over(self):
        path = self.p('lock')
        foreign_owned(path, age_s=120)
        n = 6
        barrier, results = CTX.Barrier(n), CTX.Queue()
        codes = run_procs(_take_over, [(path, barrier, results, 3.0)] * n)
        self.assertEqual(codes, [0] * n)
        wins = [results.get(timeout=10) for _ in range(n)]
        self.assertEqual(wins.count(True), 1)
        self.assertFalse(os.path.exists(path + '.takeover'))

    def test_lost_lock_is_left_alone(self):
        path = self.p('lock')
        a = fs.DirLock(path, stale_s=2, beat_s=0.05)
        a.acquire()
        # Somebody decides a is dead, removes its lock and takes it.
        self.assertTrue(fs.remove_owned(path))
        other = foreign_owned(path)
        self.assertTrue(a.lost())
        self.assertFalse(a.still_mine())
        set_age(path, 100)
        time.sleep(0.5)                                 # a's heartbeat must not touch it
        self.assertGreater(fs.heartbeat_age(path), 50)
        a.release()                                     # nor its release remove it
        self.assertEqual(fs.read_owner(path)['token'], other)

    def test_dead_takeover_gate_is_cleared(self):
        path = self.p('lock')
        foreign_owned(path, age_s=1000)
        foreign_owned(path + '.takeover', age_s=1000)
        lock = fs.DirLock(path, stale_s=60, beat_s=1)
        self.assertFalse(lock.try_acquire())            # clears the dead gate only
        self.assertFalse(os.path.exists(path + '.takeover'))
        self.assertTrue(lock.try_acquire())
        lock.release()

    def test_takeover_never_removes_a_live_holder(self):
        """A dead holder's lock is taken by a live process just while we decide to take it
        over: the live one must keep it."""
        path = self.p('lock')
        foreign_owned(path, age_s=1000)
        live = {}
        real = fs.heartbeat_age

        def swap_then_age(p, *a, **k):
            if p == path and not live:          # right after the owner was read
                fs.remove_owned(path)
                live['token'] = foreign_owned(path, host='live-server')
                return 1000.0                   # ... and the old owner's age
            return real(p, *a, **k)
        with mock.patch('farmkit.fs.heartbeat_age', side_effect=swap_then_age):
            got = fs.DirLock(path, stale_s=60, beat_s=1)._take_over()
        self.assertFalse(got)
        self.assertEqual(fs.read_owner(path).get('token'), live['token'])

    def test_try_acquire_when_released_meanwhile(self):
        path = self.p('lock')
        other = fs.create_owned(path)
        real = fs.is_stale

        def release_first(p, *a, **k):
            fs.remove_owned(path, other)        # the holder lets go just now
            return real(p, *a, **k)
        lock = fs.DirLock(path)
        with mock.patch('farmkit.fs.is_stale', side_effect=release_first):
            self.assertTrue(lock.try_acquire())
        lock.release()

    def test_killed_holder_is_taken_over_by_a_waiter(self):
        path = self.p('lock')
        ready = CTX.Event()
        holder = CTX.Process(target=_hold_forever, args=(path, ready))
        holder.start()
        try:
            self.assertTrue(ready.wait(20))
            lock = fs.DirLock(path, poll_s=0.02)
            self.assertFalse(lock.try_acquire())
            os.kill(holder.pid, signal.SIGKILL)
            holder.join()
            t = time.monotonic()
            lock.acquire(timeout=60)
            self.assertLess(time.monotonic() - t, 60)   # dead pid here: no 5-minute wait
            lock.release()
        finally:
            if holder.is_alive():
                holder.kill()

    def test_chaos_kills_never_give_two_holders(self):
        """Processes take the lock in a loop; some are killed with SIGKILL, holding it or
        not, and replaced. Never two live holders at once, and the work goes on."""
        lock_path, marker = self.p('lock'), self.p('inside')
        stop, rounds = CTX.RawValue('i', 0), CTX.RawValue('i', 0)
        procs = []

        def start():
            proc = CTX.Process(target=_chaos, args=(lock_path, marker, stop, rounds))
            proc.start()
            procs.append(proc)
        for _ in range(4):
            start()
        # Paced by progress, not by time: a busy shared volume can be 100 times slower.
        killed, deadline = 0, time.monotonic() + 150
        while killed < 10 and time.monotonic() < deadline:
            goal = rounds.value + 3
            while rounds.value < goal and time.monotonic() < deadline \
                    and not any(p.exitcode == 3 for p in procs):
                time.sleep(0.01)
            time.sleep(random.uniform(0, 0.05))         # anywhere in the cycle
            alive = [p for p in procs if p.is_alive()]
            if not alive:
                break
            os.kill(random.choice(alive).pid, signal.SIGKILL)
            killed += 1
            start()
        stop.value = 1
        for p in procs:
            p.join(60)
        codes = [p.exitcode for p in procs]
        self.assertNotIn(3, codes, 'two live holders overlapped')
        self.assertTrue(all(c in (0, -signal.SIGKILL) for c in codes), codes)
        self.assertEqual(killed, 10, 'the lock stopped moving')
        self.assertGreaterEqual(rounds.value, 30)       # it kept moving despite the kills
        with fs.DirLock(lock_path, poll_s=0.02):        # and is usable afterwards
            pass

    def test_beat_must_be_shorter_than_stale(self):
        with self.assertRaises(ValueError):
            fs.DirLock(self.p('l'), stale_s=1, beat_s=2)


if __name__ == '__main__':
    unittest.main()
