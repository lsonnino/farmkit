"""Tests of farmkit.folder: inputs, identity, records in the farm folder."""
import os
import tempfile
import time
import unittest

from farmkit import Command, Farm, fs
from farmkit.folder import (FarmFolder, Item, Row, default_name, normalize_inputs, row_id,
                            server_name)
from tests.helpers import FolderTest


class Inputs(unittest.TestCase):
    def test_flat_list(self):
        rows = normalize_inputs(['bfs', 7, {'k': 1}, Item('x', cost=2, mem_gb=1.5)])
        self.assertEqual([len(r) for r in rows], [1, 1, 1, 1])
        self.assertEqual([r.name for r in rows][:2], ['bfs', '7'])
        self.assertEqual(len(rows[2].name), 12)                     # a hash
        self.assertEqual(rows[3].items[0], {'value': 'x', 'cost': 2.0, 'mem_gb': 1.5})
        self.assertEqual(rows[0].items[0], {'value': 'bfs'})        # defaults not stored

    def test_list_of_lists_is_flat(self):
        rows = normalize_inputs([['bfs', 0], ['bfs', 1]])
        self.assertEqual([len(r) for r in rows], [1, 1])
        self.assertEqual(rows[0].items[0]['value'], ['bfs', 0])

    def test_dict_and_rows(self):
        rows = normalize_inputs({'bfs': [0, 1, 2], 'atax': [9]})
        self.assertEqual([(r.name, len(r)) for r in rows], [('bfs', 3), ('atax', 1)])
        rows = normalize_inputs([Row([1, 2], name='a', group='hpc'), Row([3])])
        self.assertEqual((rows[0].name, rows[0].group, len(rows[0])), ('a', 'hpc', 2))
        self.assertEqual(rows[1].group, None)

    def test_refusals(self):
        with self.assertRaises(ValueError):
            normalize_inputs([])
        with self.assertRaises(TypeError):
            normalize_inputs('abc')
        with self.assertRaises(TypeError):
            normalize_inputs([Row([1]), 2])                         # mixed
        with self.assertRaises(TypeError):
            normalize_inputs([object()])                            # not JSON
        with self.assertRaises(TypeError):
            normalize_inputs([float('nan')])                        # not JSON either
        with self.assertRaises(ValueError):
            normalize_inputs({'a': []})                             # empty row
        with self.assertRaises(ValueError):
            normalize_inputs(['same', 'same'])                      # duplicate names
        with self.assertRaises(ValueError):
            normalize_inputs([Item(1, cost=0)])
        with self.assertRaises(ValueError):
            normalize_inputs([Item(1, mem_gb=-1)])
        with self.assertRaises(TypeError):
            normalize_inputs([Row([1], name='')])
        with self.assertRaises(ValueError):
            normalize_inputs(['a'], taken={'a'})                    # (extend)

    def test_default_names(self):
        self.assertEqual(default_name(['bfs']), 'bfs')
        self.assertEqual(default_name([3.5]), '3.5')
        self.assertEqual(len(default_name([True])), 12)             # not 'True'
        self.assertEqual(len(default_name(['x' * 101])), 12)
        self.assertEqual(len(default_name(['a\nb'])), 12)
        self.assertEqual(len(default_name([1, 2])), 12)
        self.assertEqual(default_name([{'b': 1, 'a': 2}]), default_name([{'a': 2, 'b': 1}]))

    def test_row_ids_are_safe_and_distinct(self):
        names = ['a/b', 'a b', 'a_b', '..', 'ベンチ', 'x' * 300, '.hidden']
        ids = [row_id(n) for n in names]
        self.assertEqual(len(set(ids)), len(ids))
        for i in ids:
            self.assertRegex(i, r'^[A-Za-z0-9._-]+$')
            self.assertFalse(i.startswith('.'))
            self.assertLessEqual(len(i), 100)

    def test_rows_whose_short_hashes_are_equal(self):
        names = ['/shared/projects/measurements/2026/station-kanagawa/raw/session-0001/recording/'
                 f'part-{n}.dat' for n in ('0021072', '0183463')]
        self.assertEqual(row_id(names[0]), row_id(names[1]))
        with tempfile.TemporaryDirectory() as d:
            farm = Farm.create(d, [names[0], 'x'], Command, args={'command': ['echo', '{}']})
            farm.extend([names[1]])
            ids = [r.id for r in farm.folder.rows()]
            self.assertEqual(ids[:2], [row_id(names[0]), row_id('x')])      # as ever
            self.assertEqual(len(set(ids)), 3)
            self.assertEqual([r.id for r in Farm(d).folder.rows()], ids)    # the same elsewhere
            self.assertEqual(farm.run(Command, workers=1).code, 0)
            logs = []
            for i in ids:
                with open(os.path.join(d, 'output', i, '000000.log')) as f:
                    logs.append(f.read().strip())
            self.assertEqual(logs, [names[0], 'x', names[1]])

    def test_server_names(self):
        self.assertEqual(server_name('gpu box/1'), 'gpu_box_1')
        with self.assertRaises(ValueError):
            server_name('ALL')
        with self.assertRaises(ValueError):
            server_name('///')
        self.assertTrue(server_name(None))


class Records(FolderTest):
    def setUp(self):
        super().setUp()
        self.f = FarmFolder(self.p('farm'))
        self.rows = normalize_inputs({'bfs': [0, 1], 'atax': [5]})
        self.f.write_new({'protocol': 1, 'limits': {'max_errors': 2, 'max_deaths': 3}}, {'a': 1},
                         self.rows)

    def test_written(self):
        self.assertTrue(self.f.exists())
        self.assertEqual(self.f.args(), {'a': 1})
        self.assertEqual([(r.name, len(r)) for r in self.f.rows()], [('bfs', 2), ('atax', 1)])
        with self.assertRaises(FileExistsError):
            self.f.write_new({}, {}, self.rows)
        with self.assertRaises(FileNotFoundError):
            FarmFolder(self.p('nothing')).settings()

    def test_done(self):
        rid = self.rows[0].id
        self.assertEqual(self.f.done_in(rid), set())
        self.f.mark_done(rid, 1, seconds=2.5)
        self.assertTrue(self.f.is_done(rid, 1))
        self.assertEqual(self.f.done_in(rid), {1})
        self.assertEqual(fs.read_json(self.f.done_path(rid, 1)), {'seconds': 2.5})
        self.f.clear_done(rid, 1)
        self.assertEqual(self.f.done_in(rid), set())

    def test_claims_follow_their_server(self):
        rid = self.rows[0].id
        lock = self.f.server_lock('s1')
        lock.acquire()
        token = self.f.claim(rid, 0, 's1', lock.token)
        self.assertIsNotNone(token)
        self.assertIsNone(self.f.claim(rid, 0, 's2', 'x'))
        self.assertEqual(self.f.claims_in(rid), {0})
        self.assertEqual(self.f.claim_is_dead(rid, 0), (token, False))
        self.assertEqual(self.f.claim_is_dead(rid, 0, idle_token=lock.token), (token, True))
        lock.release()                                   # its server left: the claim is dead
        self.assertEqual(self.f.claim_is_dead(rid, 0), (token, True))
        lock2 = self.f.server_lock('s1')
        lock2.acquire()                                  # same name, new run: still dead
        self.assertEqual(self.f.claim_is_dead(rid, 0)[1], True)
        lock2.release()
        self.assertTrue(self.f.unclaim(rid, 0, token))
        self.assertEqual(self.f.claim_is_dead(rid, 0), (None, False))

    def test_problems(self):
        rid = self.rows[1].id
        self.f.add_problem(rid, 0, 'errors', 'Traceback\nValueError: x', 's1')
        p = self.f.add_problem(rid, 0, 'deaths', 'killed', 's2')
        self.assertEqual((p['errors'], p['deaths'], p['last'], p['server']), (1, 1, 'killed', 's2'))
        self.assertEqual(self.f.problems_in(rid), {0})
        self.f.clear_problem(rid, 0)
        self.assertEqual(self.f.problem(rid, 0), {})

    def test_stop_requests(self):
        os.makedirs(self.f.p('servers'), exist_ok=True)
        since = fs.fs_now(self.f.p('servers'))
        self.assertIsNone(self.f.stop_request('s1', since))
        self.f.request_stop('s2', now=False)
        self.assertIsNone(self.f.stop_request('s1', since))         # for another server
        self.assertEqual(self.f.stop_request('s2', since), 'drain')
        self.f.request_stop(None, now=True)
        self.assertEqual(self.f.stop_request('s1', since), 'now')
        self.assertEqual(self.f.stop_request('s2', since), 'now')
        time.sleep(0.05)
        later = fs.fs_now(self.f.p('servers')) + 1                  # a server started after
        self.assertIsNone(self.f.stop_request('s1', later))

    def test_servers(self):
        self.assertEqual(self.f.servers(), {})
        lock = self.f.server_lock('s1')
        lock.acquire()
        self.f.write_status('s1', {'state': 'running'})
        self.f.write_status('old', {'state': 'finished'})
        s = self.f.servers()
        self.assertEqual(s['s1']['alive'], True)
        self.assertEqual(s['s1']['token'], lock.token)
        self.assertEqual(s['s1']['status'], {'state': 'running'})
        self.assertEqual(s['old']['alive'], False)
        self.assertIsNone(s['old']['beat'])
        lock.release()


if __name__ == '__main__':
    unittest.main()
