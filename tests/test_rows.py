"""Milestone 4: affinity, order and start policies, validate, the done step."""
import os
import random
import signal
import time
import unittest
from unittest import mock

from farmkit import Farm, Item, Row, fs
from farmkit.folder import STEP, FarmFolder
from farmkit.master import Server, Timing, _order
from tests.helpers import CTX, FolderTest
from tests.test_run import FAST
from tests.test_servers import QUICK
from tests.workers import Echo, Rows, RowsNoStep


def _serve(folder, name, result_path):
    r = Farm(folder).run(Rows, name=name, workers=1, _timing=QUICK)
    fs.write_json(result_path, {'code': r.code, 'state': r.state})


class RowsTest(FolderTest):
    def setUp(self):
        super().setUp()
        os.makedirs(self.p('ckpt'))
        self.null = open(os.devnull, 'w')
        self.addCleanup(self.null.close)

    def create(self, sizes, switches=None, **kw):
        inputs = {r: [[r, i] for i in range(n)] for r, n in sizes.items()}
        return Farm.create(self.p('farm'), inputs, Rows,
                           args=dict(switches or {}, base=self.dir), **kw)

    def run_farm(self, farm, workers=2, **kw):
        return farm.run(Rows, workers=workers, _timing=FAST, **kw)

    def log(self, what=''):
        try:
            with open(self.p('log')) as f:
                return [x.strip() for x in f if x.startswith(what)]
        except FileNotFoundError:
            return []

    def problem(self, farm, name, i):
        rid = next(r.id for r in farm.folder.rows() if r.name == name)
        return farm.folder.problem(rid, i)

    def export(self, name):
        with open(self.p(f'export-{name}')) as f:
            return f.read()

    def wait_for(self, cond, timeout=90):
        end = time.monotonic() + timeout
        while not cond():
            self.assertLess(time.monotonic(), end, 'timed out')
            time.sleep(0.05)


class DoneStep(RowsTest):
    def test_runs_once_after_every_item(self):
        farm = self.create({'a': 5, 'b': 1, 'c': 3})
        self.assertEqual(self.run_farm(farm, 3).code, 0)
        self.assertEqual(sorted(self.log('done')), ['done a', 'done b', 'done c'])
        log = self.log()
        for name, n in (('a', 5), ('b', 1), ('c', 3)):
            runs = [i for i, x in enumerate(log) if x.startswith(f'run {name}/')]
            self.assertEqual(len(runs), n)
            self.assertGreater(log.index(f'done {name}'), max(runs))
        self.assertEqual(self.export('a'), '0 1 3 6 10')
        self.assertIn('All 9 units are done.', farm.check(file=self.null))
        self.assertEqual(self.run_farm(farm).code, 0)       # nothing is started again
        self.assertEqual(len(self.log()), 12)

    def test_waits_for_a_given_up_item(self):
        farm = self.create({'a': 2, 'b': 2}, {'validate': 'false'}, max_errors=1)
        self.assertEqual(self.run_farm(farm, 1).code, 1)
        self.assertEqual(self.log('done'), [])
        rows = {r['name']: r['step'] for r in farm.status()['rows']}
        self.assertEqual(rows, {'a': 'blocked', 'b': 'blocked'})
        self.assertIn('blocked', farm.check(file=self.null))

    def test_failing_step_is_given_up_then_retried(self):
        farm = self.create({'a': 2}, {'step': 'fail'})
        self.assertEqual(self.run_farm(farm).code, 1)
        self.assertEqual(len(self.log('done')), 2)          # max_errors
        text = farm.check(file=self.null)
        self.assertIn('a done() on', text)
        self.assertNotIn('All 2 units', text)
        open(self.p('ok'), 'w').close()
        self.assertEqual(self.run_farm(farm, retry_failed=True).code, 0)
        self.assertEqual(len(self.log('run')), 2)           # the items were not redone
        self.assertEqual(self.export('a'), '0 1')

    def test_dying_step_counts_deaths(self):
        farm = self.create({'a': 1}, {'step': 'die'}, max_deaths=3)
        self.assertEqual(self.run_farm(farm).code, 1)
        self.assertEqual(self.problem(farm, 'a', STEP)['deaths'], 3)

    def test_step_of_a_killed_server_is_taken_over(self):
        farm = self.create({'a': 2}, {'wait_step': True})
        procs = {}
        for n in ('s1', 's2'):
            procs[n] = CTX.Process(target=_serve, args=(self.p('farm'), n, self.p(n)))
            procs[n].start()
        try:
            self.wait_for(lambda: any(r['index'] == 'done()' and r['report'] == 'exporting'
                                      for r in farm.status()['running']))
            r = farm.status()['running'][0]
            self.assertIn('a done()', farm.check(running=True, file=self.null))
            procs[r['server']].kill()
            other = 's2' if r['server'] == 's1' else 's1'
            open(self.p('go'), 'w').close()
            procs[other].join(90)
            self.assertEqual(fs.read_json(self.p(other))['code'], 0)
            self.assertEqual(self.export('a'), '0 1')
        finally:
            for p in procs.values():
                p.kill()
                p.join()

    def test_class_must_agree_with_the_farm(self):
        farm = self.create({'a': 1})
        with self.assertRaisesRegex(TypeError, r'does not have a done\(\)'):
            farm.run(RowsNoStep, workers=1)


class Chaos(RowsTest):
    def test_servers_killed_and_frozen(self):
        sizes = {f'r{k}': 3 + 2 * k for k in range(7)}      # 63 items
        farm = self.create(sizes, {'sleep': 0.2, 'corrupt': {'r5/2': 1}}, start='spread',
                           row_order='few_first', max_errors=3)
        alive, n = {}, 0

        def start():
            nonlocal n
            name, n = f's{n}', n + 1
            alive[name] = CTX.Process(target=_serve, args=(self.p('farm'), name, self.p(name)))
            alive[name].start()
        for _ in range(3):
            start()
        try:
            for _ in range(4):
                time.sleep(random.uniform(1, 2))
                name = random.choice(sorted(alive))
                if not alive[name].is_alive():
                    continue
                if random.random() < 0.6:
                    alive.pop(name).kill()
                    start()
                else:
                    os.kill(alive[name].pid, signal.SIGSTOP)
                    time.sleep(random.uniform(0.5, 1.3 * QUICK['stale_s']))
                    os.kill(alive[name].pid, signal.SIGCONT)
            for p in alive.values():
                p.join(150)
            self.assertEqual({fs.read_json(self.p(x))['code'] for x in alive}, {0})
        finally:
            for p in alive.values():
                p.kill()
                p.join()
        for name, size in sizes.items():
            self.assertEqual(self.export(name), ' '.join(str(sum(range(i + 1))) for i in range(size)))
        self.assertIn('All 63 units are done.', farm.check(file=self.null))


class Validate(RowsTest):
    def test_refused_after_run_is_an_error(self):
        farm = self.create({'a': 1}, {'validate': 'false'})
        self.assertEqual(self.run_farm(farm).code, 1)
        p = self.problem(farm, 'a', 0)
        self.assertEqual(p['errors'], 2)
        self.assertIn('run() returned 0, but validate() refused', p['last'])

    def test_no_answer_and_exceptions(self):
        for mode, text in (('none', 'returned None, not True or False'),
                           ('raise', 'validate() raised ValueError: cannot parse'),
                           ('oserror', 'the volume has a problem')):
            with self.subTest(mode):
                farm = Farm.create(self.p(f'f-{mode}'), {'a': [['a', 0]]}, Rows, max_errors=1,
                                   args={'base': self.dir, 'validate': mode})
                self.assertEqual(self.run_farm(farm).code, 1)
                self.assertIn(text, self.problem(farm, 'a', 0)['last'])

    def test_unusable_item_is_computed_again_before_done(self):
        farm = self.create({'a': 4}, {'corrupt': {'a/1': 1}})
        self.assertEqual(self.run_farm(farm, 1).code, 0)
        self.assertEqual(len(self.log('run a/1 ')), 2)
        self.assertEqual(len(self.log('run')), 5)           # only that one
        self.assertEqual(self.log('done'), ['done a'])
        self.assertEqual(self.export('a'), '0 1 3 6')
        self.assertEqual(self.problem(farm, 'a', 1), {})    # cleared with the row

    def test_never_an_endless_loop(self):
        """run() always succeeds, but the output is always damaged before done()."""
        farm = self.create({'a': 3}, {'corrupt': {'a/1': 99}}, max_errors=3)
        self.assertEqual(self.run_farm(farm, 1).code, 1)
        self.assertEqual(self.problem(farm, 'a', 1)['errors'], 3)
        self.assertEqual(len(self.log('run a/1 ')), 3)
        self.assertEqual(self.log('done'), [])

    def test_late_file_is_not_an_unusable_item(self):
        from farmkit.worker import DoneRow, _step
        w = Rows()
        w.setup(self.dir)
        w.unit = ('a', None)
        with open(self.p('ckpt', 'a-0'), 'w') as f:
            f.write('0')
        real, calls = w.validate, []

        def late(item):                                     # as an NFS client may see it
            calls.append(item)
            if len(calls) == 1:
                raise FileNotFoundError('not visible yet')
            return real(item)
        w.validate = late
        self.assertEqual(_step(w, DoneRow('a', None, [['a', 0]]), 0.01)[0], 'done')
        self.assertEqual(len(calls), 2)

    def test_volume_error_in_the_step_keeps_the_items(self):
        from tests.workers import Rows as W
        from farmkit.worker import DoneRow, _step
        w = W()
        w.setup(self.dir, validate='oserror')
        with self.assertRaises(OSError):
            _step(w, DoneRow('a', None, [['a', 0]]))
        w.setup(self.dir)                                   # a missing file: unusable
        self.assertEqual(_step(w, DoneRow('a', None, [['a', 0]]))[0], 'invalid')


class Policies(RowsTest):
    def server(self, sizes, **kw):
        farm = self.create(sizes, **kw)
        s = Server(farm.folder, Rows, 's1', 2, timing=Timing.of(FAST))
        s.lock.acquire()
        self.addCleanup(s.lock.release)
        s.rows = farm.folder.rows()
        s.refresh()
        return s

    def test_worker_walks_along_its_row(self):
        farm = self.create({'a': 20}, {'sleep': 0.05}, start='spread')
        self.assertEqual(self.run_farm(farm, 2).code, 0)
        self.assertLessEqual(len([x for x in self.log('run') if x.endswith('cold')]), 2)
        self.assertEqual(self.export('a').split()[-1], '190')

    def test_affinity_beats_the_first_free_item(self):
        s = self.server({'a': 3, 'b': 6})
        w = mock.Mock(last=(s.rows[1], 2))
        self.assertTrue(s.assign_one(w))
        self.assertEqual((w.unit[0].name, w.unit[1]), ('b', 3))

    def test_spread(self):
        s = self.server({'a': 10}, start='spread')
        row = s.rows[0]
        seen = []
        for _ in range(4):
            unit = s.choose('now')
            seen.append(unit[1])
            self.assertIsNotNone(s.take(*unit))
        self.assertEqual(seen, [0, 5, 3, 8])                # each away from the others
        s.claimed[row.id] = set()
        s.done[row.id] = {0, 1}
        self.assertEqual(s.choose('now')[1], 2)             # nobody is walking into it

    def test_row_orders(self):
        rows = Farm.create(self.p('o'), [
            Row([Item(0, cost=5), 1], name='mid'), Row([0], name='tiny'),
            Row(list(range(40)), name='long'), Row([Item(0, cost=90)], name='heavy'),
            Row(list(range(30)), name='long2')], Echo).folder.rows()

        def names(how):
            return [r.name for r in _order(rows, how)]
        self.assertEqual(names('given'), ['mid', 'tiny', 'long', 'heavy', 'long2'])
        self.assertEqual(names('smallest'), ['tiny', 'mid', 'long2', 'long', 'heavy'])
        self.assertEqual(names('largest'), ['heavy', 'long', 'long2', 'mid', 'tiny'])
        self.assertEqual(names('few_first'), ['heavy', 'mid', 'tiny', 'long2', 'long'])
        with self.assertRaises(ValueError):
            Farm.create(self.p('o2'), [1], Echo, row_order='random')

    def test_done_steps_go_first(self):
        s = self.server({'a': 2, 'b': 1})
        s.folder.mark_done(s.rows[1].id, 0)
        s.refresh()
        self.assertEqual(s.choose('now'), (s.rows[1], STEP))

    def test_step_is_not_taken_when_an_item_was_found_unusable(self):
        """Another server cleared an item since our last look: validating again would count
        its error twice."""
        s = self.server({'a': 2})
        row = s.rows[0]
        for i in (0, 1):
            s.folder.mark_done(row.id, i)
        s.refresh()
        s.folder.clear_done(row.id, 1)
        self.assertIsNone(s.take(row, STEP))
        self.assertEqual(s.done[row.id], {0})
        self.assertEqual(s.folder.claims_in(row.id), set())
        self.assertEqual(s.choose('now'), (row, 1))

    def test_bad_row_is_left_to_others(self):
        inputs = {'good': [dict(id=f'g{k}') for k in range(3)],
                  'bad': [dict(id=f'b{k}', fail=True) for k in range(12)]}
        farm = Farm.create(self.p('farm'), inputs, Echo, max_errors=9)
        with self.assertLogs('farmkit', 'INFO') as logs:
            r = farm.run(Echo, workers=1, _timing=FAST)
        self.assertEqual((r.code, r.state), (1, 'failures left'))
        self.assertEqual(farm.status()['groups']['']['done'], 3)
        self.assertIn('leaves it to the others', '\n'.join(logs.output))
        errors = [self.problem(farm, 'bad', k).get('errors', 0) for k in range(12)]
        self.assertEqual(sum(errors), 5)

    def test_time_left_follows_cost(self):
        farm = Farm.create(self.p('farm'), {'a': [Item(1, cost=1), Item(2, cost=9)]}, Echo)
        f, rid = farm.folder, farm.folder.rows()[0].id
        lock = f.server_lock('s1')
        with lock:
            f.mark_done(rid, 0)
            f.claim(rid, 1, 's1', lock.token)
            f.write_status('s1', {'stats': {'': {'units': 1, 'seconds': 10, 'cost': 1}}})
            self.assertEqual(farm.status()['groups']['']['left_s'], 90)


if __name__ == '__main__':
    unittest.main()
