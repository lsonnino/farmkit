"""What may change in a farm after create: more rows, units computed elsewhere,
finished items that are not usable any more, new code."""
import importlib
import logging
import os
import sys
import threading
import time
import unittest
from unittest import mock

from farmkit import Farm, fs
from farmkit.folder import STEP, FarmFolder
from farmkit.master import Server, Timing
from tests.helpers import foreign_owned
from tests.test_rows import RowsTest
from tests.test_run import FAST
from tests.test_servers import QUICK, ServersTest
from tests.workers import Echo, Rows


class Extend(ServersTest):
    def row(self, name, **kw):
        return {name: [dict(id=name, out=self.out, **kw)]}

    def test_running_server_picks_up_new_rows(self):
        farm = self.create([dict(id='a', out=self.out, wait=self.go)])
        p = self.server('A')
        self.wait_for(lambda: farm.status()['running'])
        self.assertEqual(farm.extend(self.row('b')), ['b'])
        self.assertEqual(farm.extend(self.row('c')), ['c'])
        self.wait_for(lambda: self.results() == ['b', 'c'])         # while a is still running
        self.let_go()
        p.join(60)
        self.assertEqual(self.end('A'), {'code': 0, 'state': 'finished'})
        self.assertEqual(self.results(), ['a', 'b', 'c'])
        self.assertEqual([r.generation for r in farm.folder.rows()], [1, 2, 3])
        self.assertIn('All 3 units', farm.check(file=self.null))

    def test_rows_added_at_the_last_moment_are_not_missed(self):
        """Added after the last regular look at the folder, before the server leaves."""
        farm = self.create([dict(id='a', out=self.out)])
        real, added = Server.nothing_running, []

        def late(server):
            if server.done and all(server.done.values()) and not added:
                server.refresh()
                added.append(farm.extend(self.row('late')))
            return real(server)
        with mock.patch.object(Server, 'nothing_running', late):
            r = farm.run(Echo, workers=1, _timing=dict(FAST, refresh_s=1000, idle_refresh_s=1000))
        self.assertEqual((r.code, self.results()), (0, ['a', 'late']))

    def test_finished_farm_goes_on(self):
        farm = self.create([dict(id='a', out=self.out)])
        self.assertEqual(farm.run(Echo, workers=1, _timing=FAST).code, 0)
        farm.extend(self.row('b'))
        self.assertIn('Nothing is running', farm.check(file=self.null))
        self.assertEqual(farm.run(Echo, workers=1, _timing=FAST).code, 0)
        self.assertEqual(self.results(), ['a', 'b'])

    def test_refusals_write_nothing(self):
        farm = self.create([dict(id='a', out=self.out)])
        for bad in (self.row('a'), {}, [], {'x': []}, {'x': [object()]}):
            with self.assertRaises((ValueError, TypeError)):
                farm.extend(bad)
        self.assertEqual(os.listdir(self.p('farm', 'inputs')), ['0001.json'])

    def test_only_and_order_hold_for_new_rows(self):
        self.create([dict(id='bfs-1', out=self.out)], row_order='largest')
        s = Server(FarmFolder(self.farm_dir), Echo, 's', 1, only=['bfs-*'], timing=Timing.of(FAST))
        s.refresh()
        first = s.rows[0]
        Farm(self.farm_dir).extend({'bfs-2': [1, 2, 3], 'lud': [1]})
        s.refresh()
        self.assertEqual([r.name for r in s.rows], ['bfs-2', 'bfs-1'])
        self.assertIs(s.rows[1], first)             # units being recorded point at it

    def test_at_the_same_time(self):
        self.create([dict(id='a', out=self.out)])
        errors = []

        def add(k):
            try:
                Farm(self.farm_dir).extend({f'x{k}': [k]})
            except Exception as e:
                errors.append(e)
        threads = [threading.Thread(target=add, args=(k,)) for k in range(6)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(errors, [])
        rows = FarmFolder(self.farm_dir).rows()
        self.assertEqual({r.name for r in rows}, {'a', *(f'x{k}' for k in range(6))})
        self.assertEqual(len({r.generation for r in rows}), 7)


class Elsewhere(RowsTest):
    def compute(self, row, i):
        """What another machine did, copied back."""
        with open(self.p('ckpt', f'{row}-{i}'), 'w') as f:
            f.write(str(sum(range(i + 1))))

    def test_reserve_adopt_release(self):
        farm = self.create({'a': 3, 'b': 2}, max_errors=1)
        self.assertEqual(farm.reserve(['a'], 'box'), [('a', 0), ('a', 1), ('a', 2)])
        self.assertEqual(farm.reserve([('a', 1), ('b', 0)], 'other'), [('b', 0)])
        self.assertEqual(farm.reserve('a', 'box'), [('a', 0), ('a', 1), ('a', 2)])  # again: the same
        t = time.monotonic()
        r = self.run_farm(farm)                     # does the rest and does not wait for them
        self.assertLess(time.monotonic() - t, 30)
        self.assertEqual((r.code, r.state), (1, 'reserved units left'))
        self.assertEqual(self.log('run'), ['run b/1 cold'])
        st = farm.status()
        self.assertEqual(st['reserved'], {'box': 3, 'other': 1})
        self.assertEqual((st['groups']['']['pending'], st['groups']['']['reserved']), (0, 4))
        self.assertIn('box: 3 unit(s)', farm.check(file=self.null))

        self.compute('a', 0)
        self.compute('a', 1)
        with open(self.p('ckpt', 'a-2'), 'w') as f:
            f.write('damaged')
        got = farm.adopt(farm.reserved('box') + [('b', 1)], Rows, workers=2)
        self.assertEqual(got.adopted, [('a', 0), ('a', 1)])
        self.assertEqual(got.already, [('b', 1)])
        self.assertEqual(list(got.refused), [('a', 2)])
        self.assertEqual(farm.reserved(), [('a', 2), ('b', 0)])     # refused: still reserved
        self.assertEqual(farm.release('box', ['a', 'b']), [('a', 2)])      # b is not the box's
        self.assertEqual(farm.release('box'), [])
        self.assertEqual(self.run_farm(farm).code, 1)
        self.assertEqual(self.export('a'), '0 1 3')
        farm.release('other')
        self.assertEqual(self.run_farm(farm).code, 0)
        self.assertEqual(sorted(self.log('run')), ['run a/2 cold', 'run b/0 warm', 'run b/1 cold'])

    def test_adopt_what_was_not_reserved_or_was_given_up(self):
        farm = self.create({'a': 2}, max_errors=1)
        row = farm.folder.rows()[0]
        farm.folder.add_problem(row.id, 0, 'errors', 'failed here', 's')
        self.compute('a', 0)
        self.compute('a', 1)
        self.assertEqual(farm.adopt(['a'], Rows).adopted, [('a', 0), ('a', 1)])
        self.assertEqual(farm.folder.problem(row.id, 0), {})
        self.assertEqual(self.run_farm(farm).code, 0)
        self.assertEqual(self.log(), ['done a'])

    def test_running_and_finished_units_are_left_alone(self):
        farm = self.create({'a': 3})
        row, f = farm.folder.rows()[0], farm.folder
        lock = f.server_lock('s')
        self.assertTrue(lock.try_acquire())
        self.addCleanup(lock.release)
        f.claim(row.id, 0, 's', lock.token)
        f.mark_done(row.id, 1)
        self.assertEqual(farm.reserve(['a'], 'box'), [('a', 2)])
        self.assertEqual(f.claims_in(row.id), {0, 2})
        self.compute('a', 0)
        self.assertIn('server s', farm.adopt([('a', 0)], Rows).refused['a', 0])

    def test_reservation_never_expires(self):
        farm = self.create({'a': 1})
        farm.reserve(['a'], 'box')
        s = Server(farm.folder, Rows, 's', 1, timing=Timing.of(QUICK))
        s.refresh()
        s.free_abandoned()
        self.assertEqual(list(s.free('now')), [])
        self.assertEqual(farm.reserved(), [('a', 0)])

    def test_released_while_a_server_works(self):
        """Units given back are computed by a server that already knew them as reserved."""
        farm = self.create({'a': 2, 'b': 1}, switches={'wait_step': True})
        farm.reserve(['a'], 'box')
        real, released = Server.nothing_running, []

        def nothing(server):
            if server.away and not released:
                released.append(farm.release('box'))
            return real(server)
        open(self.p('go'), 'w').close()
        with mock.patch.object(Server, 'nothing_running', nothing):
            r = farm.run(Rows, workers=1, _timing=dict(FAST, refresh_s=1000))
        self.assertEqual((r.code, len(released)), (0, 1))
        self.assertEqual(self.export('a'), '0 1')

    def test_refusals(self):
        farm = self.create({'a': 2})
        for units in (['nothing*'], [('a', 2)], [('b', 0)]):
            with self.assertRaises(ValueError):
                farm.reserve(units, 'box')
        with self.assertRaises(TypeError):
            farm.reserve(('a', 0), 'box')               # a pair, not a list of pairs
        with self.assertRaises(ValueError):
            farm.reserve(['a'], ' ')
        with self.assertRaises(TypeError):
            farm.adopt(['a'], Echo)
        self.assertEqual(farm.reserved(), [])
        echo = Farm.create(self.p('echo'), [1], Echo)
        with self.assertRaisesRegex(ValueError, 'no validate'):
            echo.adopt(['1'], Echo)

    def test_needs_a_worker(self):
        farm = self.create({'a': 1})
        with self.assertRaisesRegex(ValueError, '>= 1'):    # (it waited forever)
            farm.adopt(['a'], Rows, workers=0)

    def test_cannot_tell_is_not_adopted(self):
        farm = self.create({'a': 1}, switches={'validate': 'oserror'})
        self.assertIn('cannot tell', farm.adopt(['a'], Rows).refused['a', 0])


class Revalidate(RowsTest):
    def test_lost_outputs_are_computed_again(self):
        farm = self.create({'a': 3, 'b': 2}, max_errors=1)          # not counted as an error
        self.assertEqual(self.run_farm(farm).code, 0)
        os.remove(self.p('ckpt', 'a-1'))
        os.remove(self.p('export-a'))
        os.remove(self.p('log'))
        self.assertEqual(self.run_farm(farm).code, 0)               # not asked to look
        self.assertEqual(self.log(), [])
        self.assertEqual(self.run_farm(farm, revalidate=True).code, 0)
        self.assertEqual(self.log(), ['run a/1 cold', 'done a'])
        self.assertEqual(self.export('a'), '0 1 3')
        self.assertEqual(farm.folder.problems_in(farm.folder.rows()[0].id), set())
        self.assertEqual(self.run_farm(farm, revalidate=True).code, 0)
        self.assertEqual(len(self.log()), 2)                        # all fine: nothing to do

    def test_cannot_tell_leaves_items_alone(self):
        farm = self.create({'a': 2})
        self.assertEqual(self.run_farm(farm).code, 0)
        args = farm.folder.args()
        fs.write_json(farm.folder.p('args.json'), dict(args, validate='oserror'))
        os.remove(self.p('log'))
        self.assertEqual(self.run_farm(farm, revalidate=True).code, 0)
        self.assertEqual(self.log(), [])

    def test_file_that_shows_up_late(self):
        farm = self.create({'a': 2})
        self.assertEqual(self.run_farm(farm).code, 0)
        os.remove(self.p('log'))
        os.rename(self.p('ckpt', 'a-1'), self.p('aside'))
        t = threading.Timer(4, os.rename, (self.p('aside'), self.p('ckpt', 'a-1')))
        t.start()
        self.addCleanup(t.join)
        r = farm.run(Rows, workers=1, revalidate=True, _timing=dict(FAST, recheck_s=8))
        self.assertEqual((r.code, self.log()), (0, []))

    def test_row_being_exported_elsewhere_is_left(self):
        farm = self.create({'a': 2})
        f, row = farm.folder, farm.folder.rows()[0]
        for i in (0, 1):
            f.mark_done(row.id, i)
        lock = f.server_lock('other')
        self.assertTrue(lock.try_acquire())
        self.addCleanup(lock.release)
        f.claim(row.id, STEP, 'other', lock.token)
        s = Server(f, Rows, 's', 1, timing=Timing.of(FAST))
        self.assertTrue(s.lock.try_acquire())
        self.addCleanup(s.lock.release)
        s.refresh()
        s.reopen(row, {0: 'gone'})
        self.assertEqual(f.done_in(row.id), {0, 1})

    def test_worker_that_dies_validating(self):
        from farmkit.bulk import validate_all
        with self.assertRaisesRegex(RuntimeError, 'refuses to start'):
            validate_all(Echo, {'setup_fails': True}, None, [('a', 0, {})], 2)

    def test_needs_validate(self):
        farm = Farm.create(self.p('farm'), [1], Echo)
        with self.assertRaisesRegex(ValueError, 'no validate'):
            farm.run(Echo, workers=1, revalidate=True)


CODE = '''
import os
from farmkit import FarmWorker

class W(FarmWorker):
    def run(self, item):
        if item.get("change"):
            with open(os.path.join(os.path.dirname(__file__), "model.txt"), "w") as f:
                f.write("changed while running")
        with open(item["log"], "a") as f:
            f.write(str(item["id"]))
        return 0
'''


class Version(ServersTest):
    def setUp(self):
        super().setUp()
        os.makedirs(self.p('code'))
        self.write('model.txt', 'one')
        self.write('codeworker.py', CODE)
        sys.path.insert(0, self.p('code'))
        self.addCleanup(sys.path.remove, self.p('code'))
        sys.modules.pop('codeworker', None)
        self.W = importlib.import_module('codeworker').W

    def write(self, name, text):
        with open(self.p('code', name), 'w') as f:
            f.write(text)

    def make(self, n=2, **kw):
        return Farm.create(self.farm_dir, [dict(id=k, log=self.p('log'), **(kw if k == 0 else {}))
                                           for k in range(n)], self.W, version=['model.txt', 'codeworker.py'])

    def go_on(self, farm, **kw):
        return farm.run(self.W, workers=1, _timing=FAST, **kw)

    def ran(self):
        if not os.path.exists(self.p('log')):
            return ''
        with open(self.p('log')) as f:
            return f.read()

    def test_other_code_is_refused_until_acknowledged(self):
        farm = self.make()
        self.write('model.txt', 'two')
        with self.assertRaisesRegex(RuntimeError, r'different: model\.txt\)'):
            self.go_on(farm)
        self.assertEqual(self.ran(), '')
        self.assertFalse(any(s['alive'] for s in farm.folder.servers().values()))
        self.assertIn('refused', farm.check(file=self.null))
        self.assertEqual(self.go_on(farm, new_version=True).code, 0)
        farm.extend([dict(id=2, log=self.p('log'))])
        self.assertEqual(self.go_on(farm).code, 0)          # recorded: no need to say it again
        self.assertEqual(self.ran(), '012')

    def test_not_while_another_server_runs(self):
        farm = self.make()
        foreign_owned(farm.folder.p('servers', 'other.lock'))
        self.write('model.txt', 'two')
        with self.assertRaisesRegex(RuntimeError, 'other may be computing'):
            self.go_on(farm, new_version=True)
        self.write('model.txt', 'one')
        self.assertEqual(self.go_on(farm).code, 0)

    def test_missing_file_and_other_farmkit(self):
        farm = self.make()
        os.rename(self.p('code', 'model.txt'), self.p('aside'))
        with self.assertRaisesRegex(RuntimeError, 'missing here'):
            self.go_on(farm)
        os.rename(self.p('aside'), self.p('code', 'model.txt'))
        s = farm.folder.settings()
        s['version']['farmkit'] = '0'
        farm.folder.write_settings(s)
        with self.assertRaisesRegex(RuntimeError, 'farmkit itself'):
            self.go_on(farm)
        with self.assertRaises(FileNotFoundError):
            Farm.create(self.p('f2'), [1], self.W, version=['nothing.py'])

    def test_change_under_a_running_server(self):
        """Workers started after the change must not compute: the server leaves."""
        farm = self.make(3, change=True)
        with self.assertLogs('farmkit', logging.ERROR) as logs:
            real = Server.assign_one

            def one_unit_each(server, w):               # so that each unit needs a new worker
                if w.last:
                    server.send_home(w)
                    return True
                return real(server, w)
            with mock.patch.object(Server, 'assign_one', one_unit_each):
                r = self.go_on(farm)
        self.assertEqual((r.code, self.ran()), (1, '0'))
        self.assertIn('the code changed since this server started (model.txt)', '\n'.join(logs.output))

    def test_two_servers_with_different_new_code(self):
        """Whoever comes second sees the version of the first, or is seen by it."""
        farm = self.make()
        s = Server(farm.folder, self.W, 'first', 1, timing=Timing.of(FAST), new_version=True)
        self.write('model.txt', 'two')
        self.assertTrue(s.lock.try_acquire())
        self.addCleanup(s.lock.release)
        s.check_version()
        self.write('model.txt', 'three')
        with self.assertRaisesRegex(RuntimeError, 'first may be computing'):
            self.go_on(farm, new_version=True)


if __name__ == '__main__':
    unittest.main()
