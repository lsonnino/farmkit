"""Milestone 5: as many workers as the memory allows. The memory of the machine is simulated
(total minus what the workers really hold), so the tests do not depend on it."""
import os
import subprocess
import sys
import time
import unittest
from unittest import mock

from farmkit import Farm, Item, Row, fs, memory
from farmkit.auto import NEVER, STEP_GB, Needs
from farmkit.folder import STEP, normalize_inputs
from farmkit.master import Server, Timing, WorkerHandle
from tests.helpers import FolderTest
from tests.test_run import FAST, FarmTest
from tests.workers import Echo

AUTO = dict(FAST, watch_s=0.1, learn_s=0.5, idle_s=2.0)


class Memory(unittest.TestCase):
    def test_trees_include_children(self):
        code = ('import subprocess, sys, time; x = bytearray(b"x") * 40_000_000; '
                'subprocess.Popen([sys.executable, "-c", "import time; x = bytearray(b\'x\') * '
                '120_000_000; print(1, flush=True); time.sleep(60)"], start_new_session=%s); '
                'time.sleep(60)')
        for own_session in (False, True):           # (then only its parent tells)
            with self.subTest(own_session):
                p = subprocess.Popen([sys.executable, '-c', code % own_session],
                                     stdout=subprocess.PIPE, start_new_session=True)
                try:
                    p.stdout.readline()             # the grandchild holds its memory
                    self.assertAlmostEqual(memory.trees_gb([p.pid])[p.pid], 0.18, delta=0.04)
                finally:
                    subprocess.run(['pkill', '-9', '-P', str(p.pid)])
                    p.kill()
                    p.wait()
                    p.stdout.close()
        self.assertEqual(memory.trees_gb([p.pid]), {p.pid: 0.0})     # gone


class Estimates(unittest.TestCase):
    def rows(self):
        return normalize_inputs([
            Row([Item(k, mem_gb=g, cost=c) for k, g, c in ((0, 2, 1), (1, 2.5, 1), (2, 8, 1),
                                                           (3, 2, 9))], name='est', group='g'),
            Row([Item(0, cost=1), Item(1, cost=9), 2], name='blind')])

    def test_with_estimates(self):
        n, (row, _) = Needs(), self.rows()
        self.assertEqual(n.need(row, 0), 6)                         # 3 x, nothing measured
        n.measure(row, 0, 1.0, finished=True)                       # half the estimate
        self.assertAlmostEqual(n.need(row, 0), 1.1)
        self.assertAlmostEqual(n.need(row, 1), 1.375)               # scaled
        self.assertEqual(n.need(row, 2), 24)                        # much larger: unknown
        self.assertEqual(n.need(row, 3), 6)                         # much more work: unknown
        self.assertEqual(n.likely(row, 0), 1.0)
        self.assertEqual(n.likely(row, 2), 8)
        n.measure(row, 0, 5.0, finished=False)                      # running ones count too
        self.assertAlmostEqual(n.need(row, 0), 5.5)

    def test_without_estimates(self):
        n, (_, row) = Needs(), self.rows()
        self.assertEqual(n.need(row, 0), NEVER)
        n.measure(row, 0, 1.0, finished=False)                      # too early to tell
        self.assertEqual(n.need(row, 0), NEVER)
        n.measure(row, 0, 1.0, finished=False, watched=True)
        self.assertEqual(n.need(row, 0), 3)
        n.measure(row, 0, 2.0, finished=True)
        self.assertAlmostEqual(n.need(row, 2), 2.2)
        n.measure(row, 2, 4.0, finished=False)                      # a running one takes more
        self.assertAlmostEqual(n.need(row, 0), 4.4)
        self.assertEqual(n.need(row, 1), 6)                         # 9 x the work: careful
        self.assertEqual(n.likely(row, 1), 0)

    def test_done_steps_and_sharing(self):
        a, b, (row, other) = Needs(), Needs(), self.rows()
        self.assertEqual(a.need(row, STEP), STEP_GB)
        a.measure(row, STEP, 4.0, finished=True)
        b.merge(a.of)
        b.merge(None)
        self.assertAlmostEqual(b.need(other, STEP), 4.4)

    def test_tiny_units_do_not_spoil_large_ones(self):
        row, = normalize_inputs([Row([Item(0, mem_gb=0.001), Item(1, mem_gb=10)], name='r')])
        n = Needs()
        n.measure(row, 0, 0.05, finished=True)                      # 50 x its estimate
        self.assertEqual(n.need(row, 1), 30)
        n.measure(row, 1, 10.0, finished=True)
        self.assertAlmostEqual(n.need(row, 1), 11)


class Decisions(FolderTest):
    """The master's choices, with made-up workers."""

    def server(self, inputs, free=10.0, total=20.0, margin=2.0, workers=8, **timing):
        farm = Farm.create(self.p('farm'), inputs, Echo)
        s = Server(farm.folder, Echo, 's1', workers, timing=Timing.of(dict(AUTO, **timing)),
                   margin_gb=margin)
        s.lock.acquire()
        self.addCleanup(s.lock.release)
        s.rows = farm.folder.rows()
        s.refresh()
        s.free_gb, s.total_gb = free, total
        s.start_worker = lambda plan=None: s.workers.append(self.handle(plan=plan))
        s.killed = []
        s.kill = s.killed.append
        s.send_home = lambda w: s.workers.remove(w)
        return s

    @staticmethod
    def handle(**kw):
        w = WorkerHandle(0, mock.Mock(pid=1), mock.Mock())
        for k, v in kw.items():
            setattr(w, k, v)
        return w

    def test_starts_as_many_as_fit(self):
        s = self.server([Item(k, mem_gb=1) for k in range(9)])
        s.spawn_auto()                          # 8 GB of room, 3 GB each until measured
        self.assertEqual(len(s.workers), 2)
        self.assertEqual(s.held, 'measuring')
        self.assertEqual(len({w.plan[0].name for w in s.workers}), 2)
        s.needs.measure(s.rows[0], 0, 1.0, finished=True)
        s.spawn_auto()                          # 1.1 GB each
        self.assertEqual(len(s.workers), 7)
        self.assertEqual(s.held, 'memory')

    def test_without_estimates_one_goes_first(self):
        s = self.server(list(range(9)))
        s.spawn_auto()
        self.assertEqual(len(s.workers), 1)
        self.assertEqual(s.held, 'measuring')
        s.needs.measure(s.rows[0], 0, 2.0, finished=True)
        s.spawn_auto()
        self.assertEqual(len(s.workers), 3)     # 8 / 2.2

    def test_never_more_than_asked(self):
        s = self.server([Item(k, mem_gb=0.3) for k in range(9)], workers=2)
        s.spawn_auto()
        self.assertEqual(len(s.workers), 2)

    def test_one_always_runs(self):
        s = self.server([Item(0, mem_gb=9), Item(1, mem_gb=9)], free=1.0)
        s.spawn_auto()
        self.assertEqual(len(s.workers), 1)

    def test_memory_in_use_is_not_reserved_twice(self):
        s = self.server([Item(k, mem_gb=4) for k in range(3)], free=6.5)
        s.needs.measure(s.rows[0], 0, 4.0, finished=True)
        s.workers = [self.handle(ready=True, unit=(s.rows[0], 0, 't'), since=time.time(), now=4.0)]
        self.assertAlmostEqual(s.room(), 6.5 - 2 - 0.4)     # it may still grow by 0.4

    def test_too_large_units_are_left(self):
        s = self.server([Item(0, mem_gb=30), Item(1, mem_gb=1)])
        self.assertEqual([r.name for r, _ in s.free()], ['1'])
        s.folder.mark_done(s.rows[1].id, 0)
        s.refresh()
        with self.assertLogs('farmkit', 'INFO') as logs:
            self.assertEqual(s.nothing_running(), 1)
        self.assertIn('need a server with more memory: 0', logs.output[0])

    def test_short_memory_gives_up_the_cheapest_unit(self):
        s = self.server([Item(k, mem_gb=1) for k in range(3)], free=0.3)
        s.workers = [self.handle(ready=True, unit=(s.rows[k], 0, s.take(s.rows[k], 0)),
                                 since=time.time() - t, now=g)
                     for k, t, g in ((0, 1000, 1.0), (1, 100, 1.0), (2, 1000, 5.0))]
        victim = s.workers[1]                               # 100 s of work per GB
        def look():
            if s.killed:
                s.free_gb = 1.5
        s.look = look
        s.watch()
        self.assertEqual(s.killed, [victim])
        self.assertEqual((s.target, s.capped_by), (2, 'single items'))
        self.assertEqual(s.folder.problem(s.rows[1].id, 0), {})     # not a failure
        self.assertEqual(s.kind(s.rows[1], 0), 'now')               # to be computed again
        s.uncap()
        self.assertEqual(s.target, 2)                               # still units of that kind
        for r in s.rows:
            s.done[r.id] = {0}
        s.workers = []
        s.uncap()
        self.assertEqual((s.target, s.capped_by), (8, None))

    def test_worker_with_leftover_memory_is_replaced(self):
        s = self.server({'big': [0, 1], 'small': [Item(0, mem_gb=0.5), 1]})
        s.done[s.rows[0].id] = {0, 1}
        w = self.handle(ready=True, now=6.0, key='row big')
        s.workers = [w]
        self.assertTrue(s.assign_one(w))
        self.assertEqual((s.workers, w.unit), ([], None))


class Runs(FarmTest):
    """Real farms on a machine with 1 GB (simulated), 0.2 GB of it to be left free."""
    TOTAL = 1.0

    def setUp(self):
        super().setUp()
        self.low, self.most = self.TOTAL, 0

        def simulated(root='/'):
            kids = [int(x) for x in subprocess.run(
                ['pgrep', '-P', str(os.getpid()), '-f', 'spawn_main'],
                capture_output=True, text=True).stdout.split()]
            used = sum(memory.trees_gb(kids).values())
            self.low = min(self.low, self.TOTAL - used)
            self.most = max(self.most, len(kids))
            return self.TOTAL - used, self.TOTAL
        for where in ('farmkit.memory.memory_gb', 'farmkit.farm.memory_gb'):
            p = mock.patch(where, simulated)
            p.start()
            self.addCleanup(p.stop)

    def run_auto(self, farm, **kw):
        return farm.run(Echo, margin_gb=0.2, _timing=AUTO, **dict({'max_workers': 6}, **kw))

    def test_stays_within_the_memory(self):
        farm = self.create([dict(id=f'i{k}', out=self.out, gb=0.2, sleep=0.8) for k in range(10)])
        self.assertEqual(self.run_auto(farm).code, 0)
        self.assertEqual(len(self.results()), 10)
        self.assertGreater(self.low, 0.1)                   # the margin, but for its last bit
        self.assertGreaterEqual(self.most, 2)               # and yet several at once
        self.assertLessEqual(self.most, 4)
        learnt = next(iter(farm.folder.servers().values()))['status']['memory']
        self.assertAlmostEqual(learnt['single items']['peak'], 0.22, delta=0.04)
        # A second run knows from the start.
        self.assertAlmostEqual(
            fs.read_json(farm.folder.p('servers', f'{next(iter(farm.folder.servers()))}.json'))
            ['total_gb'], self.TOTAL)

    def test_programs_started_by_run_count(self):
        farm = self.create([dict(id=f'i{k}', out=self.out, child_gb=0.3, sleep=1) for k in range(5)])
        self.assertEqual(self.run_auto(farm).code, 0)
        self.assertEqual(len(self.results()), 5)
        self.assertGreater(self.low, 0.1)
        self.assertLessEqual(self.most, 3)
        learnt = next(iter(farm.folder.servers().values()))['status']['memory']
        self.assertGreater(learnt['single items']['peak'], 0.29)

    def test_memory_running_short_is_survived(self):
        """A small unit is measured first, so the large ones all start on the strength of it:
        some are given up before memory runs out, none is counted as failed, all get done."""
        farm = self.create([dict(id='i0', out=self.out, sleep=0.5)]
                           + [dict(id=f'i{k}', out=self.out, gb=0.45, sleep=2, pause=3) for k in range(1, 5)])
        with self.assertLogs('farmkit', 'INFO') as logs:
            self.assertEqual(self.run_auto(farm).code, 0)
        text = '\n'.join(logs.output)
        self.assertIn('it is computed again later', text)
        self.assertIn('until the units of single items are finished', text)
        self.assertEqual(len(self.results()), 5)
        self.assertEqual([self.problem(f'i{k}') for k in range(5)], [{}] * 5)

    def test_too_large_is_reported(self):
        inputs = {'small': [dict(id='small', out=self.out)],
                  'huge': [Item(dict(id='huge', out=self.out), mem_gb=50)]}
        farm = Farm.create(self.farm_dir, inputs, Echo)
        r = self.run_auto(farm)
        self.assertEqual((r.code, r.state), (1, 'failures left'))
        self.assertEqual(self.results(), ['small'])
        with farm.folder.server_lock('s2') as _:
            farm.folder.write_status('s2', {'limit_gb': 10, 'auto': True, 'free_gb': 1, 'total_gb': 2})
            self.assertIn('NEED A LARGER SERVER: 1\n  huge: 50 GB', farm.check(file=self.null))

    def test_arguments(self):
        farm = self.create(self.items(1))
        for kw in (dict(workers=2, margin_gb=1), dict(workers=2, max_workers=1),
                   dict(margin_gb=5), dict(margin_gb=-1), dict(max_workers=0), dict(workers=True)):
            with self.assertRaises(ValueError, msg=kw):
                farm.run(Echo, _timing=AUTO, **kw)


if __name__ == '__main__':
    unittest.main()
