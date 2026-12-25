"""End-to-end tests with one server and a fixed number of workers."""
import json
import logging
import os
import signal
import time
import unittest

from farmkit import Farm, Item, Row, fs
from farmkit.folder import FarmFolder
from tests.helpers import CTX, FolderTest
from tests.workers import Echo, NoRun

FAST = {'status_s': 0.3, 'refresh_s': 0.5, 'idle_refresh_s': 0.2, 'abandoned_s': 1.0,
        'stop_s': 0.2, 'lock_s': 1.0, 'beat_s': 0.5, 'retry_s': 0.2, 'recheck_s': 0.1}

logging.getLogger('farmkit').addHandler(logging.NullHandler())   # quiet unless captured


def _serve(folder, kwargs, result_path):
    """A master in its own process (so that tests can signal, kill or stop it)."""
    r = Farm(folder).run(Echo, _timing=FAST, **kwargs)
    fs.write_json(result_path, {'code': r.code, 'state': r.state})


def _detach(folder, kwargs, result_path):
    r = Farm(folder).run(Echo, detach=True, _timing=FAST, **kwargs)
    fs.write_json(result_path, {'code': r.code, 'state': r.state, 'pid': r.pid, 'log': r.log})


class FarmTest(FolderTest):
    def setUp(self):
        super().setUp()
        self.out = self.p('out')
        os.makedirs(self.out)
        self.farm_dir = self.p('farm')
        self.null = open(os.devnull, 'w')
        self.addCleanup(self.null.close)

    def result(self, name):
        with open(os.path.join(self.out, f'{name}.json')) as f:
            return json.load(f)

    def items(self, n, **behaviour):
        return [dict({'id': f'i{k}', 'out': self.out}, **behaviour) for k in range(n)]

    def create(self, inputs, **kw):
        if isinstance(inputs, list) and inputs and isinstance(inputs[0], dict):
            inputs = {it['id']: [it] for it in inputs}
        return Farm.create(self.farm_dir, inputs=inputs, worker=Echo, **kw)

    def results(self):
        return sorted(f[:-5] for f in os.listdir(self.out) if f.endswith('.json'))

    def serve(self, **kwargs):
        """Start a master in a process; returns (process, path of its result)."""
        path = self.p(f'result-{time.monotonic_ns()}.json')
        proc = CTX.Process(target=_serve, args=(self.farm_dir, kwargs, path))
        proc.start()
        return proc, path

    def wait_for(self, cond, timeout=90, what='condition'):
        end = time.monotonic() + timeout
        while time.monotonic() < end:
            if cond():
                return
            time.sleep(0.05)
        self.fail(f'timed out waiting for {what}')

    def problem(self, row_name, index=0):
        f = FarmFolder(self.farm_dir)
        row = next(r for r in f.rows() if r.name == row_name)
        return f.problem(row.id, index)

    def claims_left(self):
        root = os.path.join(self.farm_dir, 'claims')
        return [os.path.join(d, n) for d, dirs, _ in os.walk(root) for n in dirs
                if os.path.exists(os.path.join(d, n, 'owner.json'))]


class Basics(FarmTest):
    def test_everything_runs_once(self):
        farm = self.create(self.items(10), args={'k': 'v'})
        r = farm.run(Echo, workers=3, _timing=FAST)
        self.assertEqual((r.code, r.state), (0, 'finished'))
        self.assertEqual(self.results(), sorted(f'i{k}' for k in range(10)))
        one = self.result('i3')
        self.assertEqual(one['args'], {'k': 'v'})
        self.assertEqual(one['unit'], ['i3', 0])
        st = farm.status()
        self.assertEqual(st['groups']['']['done'], 10)
        self.assertEqual(st['given_up'], [])
        self.assertEqual(self.claims_left(), [])
        self.assertIn('All 10 units are done.', farm.check(file=self.null))
        r = farm.run(Echo, workers=2, _timing=FAST)            # nothing left: finishes at once
        self.assertEqual(r.code, 0)

    def test_rows_and_previous(self):
        rows = [Row([dict(id=f'a{k}', out=self.out) for k in range(4)], name='a', group='g1'),
                Row([dict(id='b0', out=self.out)], name='b', group='g2')]
        farm = Farm.create(self.farm_dir, inputs=rows, worker=Echo)
        self.assertEqual(farm.run(Echo, workers=1, _timing=FAST).code, 0)
        self.assertEqual(self.results(), ['a0', 'a1', 'a2', 'a3', 'b0'])
        prev = [self.result(f'a{k}')['previous'] for k in range(4)]
        self.assertEqual(prev, [None, ['a', 0], ['a', 1], ['a', 2]])   # one worker: a chain
        st = farm.status()
        self.assertEqual((st['groups']['g1']['done'], st['groups']['g2']['done']), (4, 1))

    def test_values_come_back_as_json(self):
        farm = Farm.create(self.farm_dir, inputs=[Item({'id': 't', 'out': self.out, 'tup': (1, 2)})],
                           worker=Echo)
        self.assertEqual(farm.run(Echo, workers=1, _timing=FAST).code, 0)

    def test_only(self):
        farm = self.create([dict(id=n, out=self.out) for n in ('alpha', 'beta', 'alto')])
        self.assertEqual(farm.run(Echo, workers=2, only='al*', _timing=FAST).code, 0)
        self.assertEqual(self.results(), ['alpha', 'alto'])
        with self.assertRaises(ValueError):
            farm.run(Echo, workers=1, only=['nothing*'], _timing=FAST)

    def test_refusals(self):
        farm = self.create(self.items(2))
        with self.assertRaises(FileExistsError):
            self.create(self.items(2))
        with self.assertRaises(TypeError):
            farm.run(NoRun)                                     # no run(), other class
        with self.assertRaises(ValueError):
            farm.run(Echo, workers=0)
        with self.assertRaises(FileNotFoundError):
            Farm(self.p('nothing'))
        with self.assertRaises(TypeError):
            Farm.create(self.p('f2'), inputs=[1], worker=Echo, args={'x': object()})
        self.assertFalse(os.path.exists(self.p('f2', 'farm.json')))
        with self.assertRaises(TypeError):
            Farm.create(self.p('f3'), inputs=[object()], worker=Echo)
        self.assertFalse(os.path.exists(self.p('f3')))         # nothing written

        class Local(Echo):
            pass
        with self.assertRaises(TypeError):
            Farm.create(self.p('f4'), inputs=[1], worker=Local)


class Failures(FarmTest):
    def test_errors_are_retried_then_given_up(self):
        farm = self.create(self.items(3) + [dict(id='bad', fail=True)], max_errors=2)
        r = farm.run(Echo, workers=2, _timing=FAST)
        self.assertEqual((r.code, r.state), (1, 'failures left'))
        self.assertEqual(self.results(), ['i0', 'i1', 'i2'])
        p = self.problem('bad')
        self.assertEqual((p['errors'], p['last']), (2, 'run() returned 1'))
        st = farm.status()
        self.assertEqual(st['groups']['']['given_up'], 1)
        self.assertIn('GIVEN UP: 1', farm.check(file=self.null))
        self.assertEqual(self.claims_left(), [])

    def test_exceptions_and_bad_returns(self):
        farm = self.create([dict(id='r', **{'raise': True}), dict(id='b', bad=True)], max_errors=1)
        self.assertEqual(farm.run(Echo, workers=2, _timing=FAST).code, 1)
        self.assertIn('ValueError: bad item r', self.problem('r')['last'])
        self.assertIn("run() returned 'yes', not 0 or 1", self.problem('b')['last'])

    def test_retry_failed(self):
        flag = self.p('flag')
        farm = self.create([dict(id='x', out=self.out, fail=True, until=flag)], max_errors=1)
        self.assertEqual(farm.run(Echo, workers=1, _timing=FAST).code, 1)
        open(flag, 'w').close()
        self.assertEqual(farm.run(Echo, workers=1, _timing=FAST).code, 1)   # still given up
        r = farm.run(Echo, workers=1, retry_failed=True, _timing=FAST)
        self.assertEqual(r.code, 0)
        self.assertEqual(self.results(), ['x'])
        self.assertEqual(self.problem('x'), {})                 # cleared once done

    def test_error_then_success_clears_the_problem(self):
        flag = self.p('flag')
        inputs = {'x': [dict(id='x', out=self.out, fail=True, until=flag)],
                  'y': [dict(id='y', out=self.out, touch=flag)]}
        farm = Farm.create(self.farm_dir, inputs=inputs, worker=Echo, max_errors=3)
        self.assertEqual(farm.run(Echo, workers=1, _timing=FAST).code, 0)
        self.assertEqual(self.results(), ['x', 'y'])
        self.assertEqual(self.problem('x'), {})

    def test_deaths_run_alone_then_give_up(self):
        farm = self.create(self.items(4) + [dict(id='die', die=True)], max_deaths=3)
        with self.assertLogs('farmkit', 'INFO') as logs:
            r = farm.run(Echo, workers=3, _timing=FAST)
        self.assertEqual(r.code, 1)
        self.assertEqual(self.results(), ['i0', 'i1', 'i2', 'i3'])
        p = self.problem('die')
        self.assertEqual(p['deaths'], 3)
        self.assertIn('killed by signal 9', p['last'])
        text = '\n'.join(logs.output)
        self.assertIn('running it alone', text)
        self.assertIn('going on with at most 2 worker(s)', text)

    def test_memory_error_is_a_death(self):
        farm = self.create([dict(id='oom', oom=True)], max_deaths=1)
        self.assertEqual(farm.run(Echo, workers=1, _timing=FAST).code, 1)
        self.assertIn('out of memory (MemoryError)', self.problem('oom')['last'])

    def test_setup_failure_makes_the_server_leave(self):
        farm = self.create(self.items(3), args={'setup_fails': True})
        with self.assertLogs('farmkit', 'INFO') as logs:
            r = farm.run(Echo, workers=2, _timing=FAST)
        self.assertEqual(r.code, 1)
        self.assertTrue(r.state.startswith('left: setup() failed'), r.state)
        self.assertIn('RuntimeError: setup refuses to start', '\n'.join(logs.output))
        self.assertEqual(self.results(), [])
        self.assertEqual(self.claims_left(), [])

    def test_a_server_where_everything_fails_leaves(self):
        farm = self.create([dict(id=f'f{k}', fail=True) for k in range(8)], max_errors=9)
        r = farm.run(Echo, workers=2, _timing=FAST)
        self.assertEqual(r.code, 1)
        self.assertIn('the first', r.state)
        self.assertIn('all failed on this server', r.state)


class Stopping(FarmTest):
    # Items wait for a file ("go") instead of sleeping: the tests then do not depend on how
    # fast the volume and the machine are.

    def setUp(self):
        super().setUp()
        self.go = self.p('go')

    def let_go(self):
        open(self.go, 'w').close()

    def wait_running(self, farm, n):
        self.wait_for(lambda: farm.status()['groups']['']['running'] == n, 90, f'{n} running')

    def wait_stopping(self, farm):
        self.wait_for(lambda: any(s['status'].get('state') == 'stopping'
                                  for s in farm.folder.servers().values()), 60, 'stopping')

    def test_stop_drains_then_resumes(self):
        farm = self.create(self.items(6, wait=self.go))
        proc, res = self.serve(workers=2)
        self.wait_running(farm, 2)
        self.assertEqual(len(farm.stop()), 1)                   # the one server running
        self.wait_stopping(farm)
        self.let_go()
        proc.join(90)
        self.assertEqual(fs.read_json(res), {'code': 1, 'state': 'stopped'})
        self.assertEqual(len(self.results()), 2)                # exactly the running ones
        self.assertEqual(self.claims_left(), [])
        self.assertEqual(farm.run(Echo, workers=3, _timing=FAST).code, 0)
        self.assertEqual(len(self.results()), 6)

    def test_stopped_with_nothing_left_is_a_success(self):
        farm = self.create(self.items(2, wait=self.go))
        proc, res = self.serve(workers=2)
        self.wait_running(farm, 2)
        farm.stop()
        self.wait_stopping(farm)
        self.let_go()
        proc.join(90)
        self.assertEqual(fs.read_json(res), {'code': 0, 'state': 'stopped'})

    def test_stop_now_releases_without_counting(self):
        farm = self.create(self.items(3, wait=self.go))         # (never let go)
        proc, res = self.serve(workers=3)
        self.wait_running(farm, 3)
        farm.stop(now=True, wait=True, timeout=90)
        proc.join(90)
        self.assertEqual(fs.read_json(res)['state'], 'stopped')
        self.assertEqual(self.results(), [])
        self.assertEqual(self.claims_left(), [])
        self.assertEqual([self.problem(f'i{k}') for k in range(3)], [{}, {}, {}])

    def test_ctrl_c_once_drains_twice_stops_now(self):
        farm = self.create(self.items(4, wait=self.go))
        proc, res = self.serve(workers=2)
        self.wait_running(farm, 2)
        os.kill(proc.pid, signal.SIGINT)                        # drain: the 2 running finish
        self.wait_stopping(farm)
        self.let_go()
        proc.join(90)
        self.assertEqual(fs.read_json(res)['state'], 'stopped')
        self.assertEqual(len(self.results()), 2)
        os.remove(self.go)
        proc, res = self.serve(workers=2)
        self.wait_running(farm, 2)
        os.kill(proc.pid, signal.SIGINT)
        self.wait_stopping(farm)
        os.kill(proc.pid, signal.SIGINT)                        # now: abandoned
        proc.join(90)
        self.assertEqual(fs.read_json(res)['state'], 'stopped')
        self.assertEqual(len(self.results()), 2)
        self.assertEqual(self.claims_left(), [])

    def test_report_shows_in_status(self):
        farm = self.create(self.items(1, wait=self.go))
        proc, _res = self.serve(workers=1)
        self.wait_for(lambda: any(r['report'] == 'waiting' for r in farm.status()['running']),
                      90, 'a report')
        self.assertIn('waiting', farm.check(running=True, file=self.null))
        farm.stop(now=True)
        proc.join(90)


    def test_last_of_several_quick_reports_shows(self):
        farm = self.create([dict(id='r', say=['one', 'two', 'three'], pause=600)])
        proc, _res = self.serve(workers=1)
        try:
            self.wait_for(lambda: [r['report'] for r in farm.status()['running']] == ['three'],
                          timeout=30, what='the last report')
        finally:
            farm.stop(now=True)
            proc.join(60)

    def test_hangup_stops_it_unless_started_with_nohup(self):
        for nohup, code in ((False, 1), (True, 0)):
            with self.subTest(nohup=nohup):
                self.farm_dir, go = self.p(f'farm-{nohup}'), self.p(f'go-{nohup}')
                farm = self.create(self.items(2, wait=go))
                old = signal.signal(signal.SIGHUP, signal.SIG_IGN if nohup else signal.SIG_DFL)
                try:
                    proc, res = self.serve(workers=1)       # (inherits what is ignored)
                finally:
                    signal.signal(signal.SIGHUP, old)
                self.wait_for(lambda: farm.status()['groups']['']['running'] == 1, what='1 running')
                os.kill(proc.pid, signal.SIGHUP)
                time.sleep(1)
                open(go, 'w').close()
                proc.join(60)
                self.assertEqual(fs.read_json(res)['code'], code)

    def test_stop_now_does_not_wait_for_each_worker_in_setup(self):
        farm = self.create(self.items(4), args={'setup_sleeps': 600})
        proc, _res = self.serve(workers=4)
        self.wait_for(lambda: any(s['status'].get('workers') == 4 for s in farm.status()['servers'].values()),
                      what='4 workers')
        start = time.monotonic()
        farm.stop(now=True)
        proc.join(60)
        self.assertLess(time.monotonic() - start, 25)       # 10 s for all, not for each

    def test_run_can_use_a_process_pool_with_its_own_methods(self):
        farm = self.create([dict(id='p', pool=[1, 2, 3], say=['x'], out=self.out)], max_errors=1)
        self.assertEqual(farm.run(Echo, workers=1, _timing=FAST).code, 0, self.problem('p'))


class Crashes(FarmTest):
    def test_killed_master_takes_its_workers_and_their_children(self):
        child_file = self.p('child.pid')
        farm = self.create([dict(id='c', sleep=600, child=child_file)])
        proc, _res = self.serve(workers=1)
        self.wait_for(lambda: os.path.exists(child_file) and os.path.getsize(child_file), what='child')
        with open(child_file) as f:
            child = int(f.read())
        os.kill(proc.pid, signal.SIGKILL)
        proc.join()
        self.wait_for(lambda: not fs.pid_alive(child), timeout=60, what='the child to die')

    def test_children_left_by_run_die_with_the_worker(self):
        child_file = self.p('child.pid')
        farm = self.create([dict(id='c', out=self.out, child=child_file)])   # run() returns, child stays
        self.assertEqual(farm.run(Echo, workers=1, _timing=FAST).code, 0)
        with open(child_file) as f:
            child = int(f.read())
        self.wait_for(lambda: not fs.pid_alive(child), timeout=60, what='the child to die')

    def test_children_of_a_killed_worker_die_before_its_unit_is_tried_again(self):
        for kind in ('child', 'forked'):            # (forked: it also hides the worker's death)
            with self.subTest(kind):
                self.farm_dir, pid, ok = self.p(kind), self.p(kind + '.pid'), self.p(kind + '.ok')
                farm = self.create([{'id': kind, 'die': True, 'until': ok, kind: pid}], max_deaths=1)
                start = time.monotonic()
                self.assertEqual(farm.run(Echo, workers=1, _timing=FAST).code, 1)
                self.assertLess(time.monotonic() - start, 60)       # the child sleeps for 600 s
                self.assertEqual(self.problem(kind)['deaths'], 1)
                with open(pid) as f:
                    child = int(f.read())
                self.wait_for(lambda: not fs.pid_alive(child), timeout=10, what='the child to die')

    def test_restart_after_a_crash_takes_over(self):
        go = self.p('go')
        farm = self.create(self.items(4, wait=go))
        proc, _res = self.serve(workers=2)
        self.wait_for(lambda: farm.status()['groups']['']['running'] == 2, what='2 running')
        os.kill(proc.pid, signal.SIGKILL)
        proc.join()
        open(go, 'w').close()
        self.assertTrue(self.claims_left())                     # left behind by the crash
        r = farm.run(Echo, workers=2, _timing=FAST)             # same name: dead pid, at once
        self.assertEqual(r.code, 0)
        self.assertEqual(len(self.results()), 4)
        self.assertEqual(self.claims_left(), [])

    def test_same_name_twice_is_refused(self):
        farm = self.create(self.items(1, sleep=30))
        proc, _res = self.serve(workers=1)
        self.wait_for(lambda: farm.status()['groups']['']['running'] == 1, what='running')
        with self.assertRaises(RuntimeError):
            farm.run(Echo, workers=1, _timing=FAST)
        farm.stop(now=True)
        proc.join(90)

    def test_waits_for_a_live_server_then_takes_over_when_it_dies(self):
        farm = self.create(self.items(2))
        f = FarmFolder(self.farm_dir)
        rows = {r.name: r for r in f.rows()}
        other = f.server_lock('other', beat_s=0.2)
        other.acquire()                                         # another live server ...
        f.claim(rows['i1'].id, 0, 'other', other.token)         # ... computing i1
        proc, res = self.serve(workers=1)
        self.wait_for(lambda: 'i0' in self.results(), what='i0')
        time.sleep(1.5)
        self.assertTrue(proc.is_alive())                        # waits for 'other'
        self.assertNotIn('i1', self.results())
        other.release()                                         # 'other' leaves without i1
        proc.join(90)
        self.assertEqual(fs.read_json(res)['code'], 0)
        self.assertEqual(self.results(), ['i0', 'i1'])

    def test_detach(self):
        farm = self.create(self.items(3, sleep=0.3))
        res = self.p('detach.json')
        p = CTX.Process(target=_detach, args=(self.farm_dir, {'workers': 2}, res))
        p.start()
        p.join(60)
        r = fs.read_json(res)
        self.assertEqual(r['state'], 'detached')
        self.assertNotEqual(r['pid'], p.pid)
        self.wait_for(lambda: len(self.results()) == 3, what='the detached server to finish')
        self.wait_for(lambda: not fs.pid_alive(r['pid']), what='it to exit')
        with open(r['log']) as f:
            self.assertIn('finished', f.read())


if __name__ == '__main__':
    unittest.main()
