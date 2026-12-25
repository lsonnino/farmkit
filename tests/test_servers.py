"""Several servers on one farm. Masters are processes with different names;
the stale limit is shortened so that a frozen server is given up within seconds."""
import os
import random
import signal
import threading
import time
import unittest
from unittest import mock

from farmkit import Farm, fs
from farmkit.folder import FarmFolder
from farmkit.master import Server, Timing
from tests.helpers import CTX, FolderTest, foreign_owned
from tests.test_run import FAST, FarmTest
from tests.workers import Echo

# On a real shared volume a heartbeat can take seconds: leave it more time there.
STALE = 30.0 if os.environ.get('FARMKIT_TEST_DIR') else 6.0
QUICK = dict(FAST, stale_s=STALE, lock_s=1.0)


def _serve(folder, name, kwargs, result_path):
    r = Farm(folder).run(Echo, name=name, _timing=QUICK, **kwargs)
    fs.write_json(result_path, {'code': r.code, 'state': r.state})


class ServersTest(FarmTest):
    def setUp(self):
        super().setUp()
        self.go = self.p('go')
        self.procs = []
        self.addCleanup(self.end_all)

    def end_all(self):
        for p in self.procs:
            if p.is_alive():
                p.kill()
            p.join()

    def server(self, name, **kwargs):
        proc = CTX.Process(target=_serve, args=(self.farm_dir, name, dict({'workers': 2}, **kwargs),
                                                self.p(f'end-{name}.json')))
        proc.start()
        self.procs.append(proc)
        return proc

    def end(self, name):
        return fs.read_json(self.p(f'end-{name}.json'))

    def let_go(self):
        open(self.go, 'w').close()

    def owner(self, row_name, index=0):
        f = FarmFolder(self.farm_dir)
        return f.claim_owner(next(r for r in f.rows() if r.name == row_name).id, index)

    def done_by(self):
        """{unit: server} from the done markers."""
        f = FarmFolder(self.farm_dir)
        return {(r.name, i): fs.read_json(f.done_path(r.id, i))['server']
                for r in f.rows() for i in f.done_in(r.id)}


class SeveralServers(ServersTest):
    def test_they_share_the_work_and_run_each_unit_once(self):
        log = self.p('runs')
        farm = self.create(self.items(24, sleep=0.3, append=log))
        ps = [self.server(n) for n in ('s1', 's2', 's3')]
        for p in ps:
            p.join(120)
        self.assertEqual([self.end(n)['code'] for n in ('s1', 's2', 's3')], [0, 0, 0])
        with open(log) as f:
            runs = f.read().split()
        self.assertEqual(sorted(runs), sorted(f'i{k}' for k in range(24)))      # once each
        self.assertGreater(len(set(self.done_by().values())), 1)
        self.assertEqual(self.claims_left(), [])
        self.assertEqual(farm.status()['groups']['']['done'], 24)

    def test_late_server_joins_and_status_shows_both(self):
        farm = self.create(self.items(4, wait=self.go))
        self.server('s1')
        self.wait_for(lambda: farm.status()['groups']['']['running'] == 2, what='s1 busy')
        self.server('s2')
        self.wait_for(lambda: farm.status()['groups']['']['running'] == 4, what='both busy')
        self.assertEqual({r['server'] for r in farm.status()['running']}, {'s1', 's2'})
        self.assertIn('Servers: 2 running', farm.check(file=self.null))
        self.let_go()
        for p in self.procs:
            p.join(90)
        self.assertEqual(farm.status()['groups']['']['done'], 4)

    def test_stop_one_server_only(self):
        farm = self.create(self.items(4, wait=self.go))
        a, b = self.server('s1'), self.server('s2')
        self.wait_for(lambda: farm.status()['groups']['']['running'] == 4, what='both busy')
        farm.stop(server='s1', now=True)
        a.join(90)
        self.assertEqual(self.end('s1')['state'], 'stopped')
        self.assertTrue(b.is_alive())
        self.let_go()
        b.join(90)
        self.assertEqual(self.end('s2')['code'], 0)
        self.assertEqual(set(self.done_by().values()), {'s2'})  # it took s1's units too

    def test_errors_on_different_servers_add_up(self):
        farm = self.create([dict(id='bad', fail=True)] + self.items(4, sleep=0.3), max_errors=2)
        self.server('s1')
        self.server('s2')
        for p in self.procs:
            p.join(90)
        self.assertEqual(self.problem('bad')['errors'], 2)
        self.assertEqual(farm.status()['groups']['']['done'], 4)
        self.assertEqual({self.end('s1')['code'], self.end('s2')['code']}, {1})


class Stalls(ServersTest):
    def test_frozen_server_gives_up_what_others_took(self):
        """s1 is frozen past the stale limit; s2 takes its unit; s1 wakes up: it must stop
        computing it, count no failure, and go on working."""
        farm = self.create({'a': [dict(id='a', out=self.out, wait=self.go, pids=self.p('pids'))]})
        s1 = self.server('s1', workers=1)
        self.wait_for(lambda: self.owner('a').get('server') == 's1', what='s1 to claim')
        self.wait_for(lambda: os.path.exists(self.p('pids')), what='the first worker')
        os.kill(s1.pid, signal.SIGSTOP)
        s2 = self.server('s2', workers=1)
        self.wait_for(lambda: self.owner('a').get('server') == 's2', what='s2 to take over')

        def pids():
            with open(self.p('pids')) as f:
                return [int(x) for x in f.read().split()]
        self.wait_for(lambda: len(pids()) == 2, what='the second worker')
        os.kill(s1.pid, signal.SIGCONT)
        first, second = pids()
        self.wait_for(lambda: not fs.pid_alive(first), what='s1 to drop the unit')
        self.assertTrue(fs.pid_alive(second))
        self.assertEqual(self.owner('a').get('server'), 's2')
        self.assertTrue(s1.is_alive())
        self.let_go()
        s1.join(90)
        s2.join(90)
        self.assertEqual((self.end('s1')['code'], self.end('s2')['code']), (0, 0))
        self.assertEqual(self.done_by(), {('a', 0): 's2'})
        self.assertEqual(self.problem('a'), {})
        self.assertEqual(self.claims_left(), [])

    def test_lost_lock_signs_in_again_and_keeps_its_units(self):
        farm = self.create({'a': [dict(id='a', out=self.out, wait=self.go, pids=self.p('pids'))]})
        s1 = self.server('s1', workers=1)
        self.wait_for(lambda: os.path.exists(self.p('pids')), what='the worker')
        lock = farm.folder.p('servers', 's1.lock')
        old = fs.read_owner(lock)['token']
        fs.remove_owned(lock)                       # as if somebody had cleaned it up
        self.wait_for(lambda: fs.read_owner(lock).get('token') not in (None, old), what='sign-in')
        new = fs.read_owner(lock)['token']
        self.wait_for(lambda: self.owner('a').get('server_token') == new, what='the new claim')
        self.let_go()
        s1.join(90)
        self.assertEqual(self.end('s1')['code'], 0)
        with open(self.p('pids')) as f:
            self.assertEqual(len(f.read().split()), 1)      # never restarted
        self.assertEqual(self.claims_left(), [])

    def test_name_taken_meanwhile_makes_it_leave(self):
        farm = self.create(self.items(1, wait=self.go))
        s1 = self.server('s1', workers=1)
        self.wait_for(lambda: farm.status()['groups']['']['running'] == 1, what='running')
        lock = farm.folder.p('servers', 's1.lock')
        fs.remove_owned(lock)
        try:
            token = foreign_owned(lock)
        except FileExistsError:
            self.skipTest('it signed in again before the test could take its name')
        s1.join(90)
        self.assertIn('another server named s1', self.end('s1')['state'])
        self.assertEqual(fs.read_owner(lock)['token'], token)   # the other one is left alone
        self.assertEqual(self.claims_left(), [])

    def test_chaos_servers_killed_and_frozen(self):
        """Servers are killed, frozen and replaced at random; everything still gets done,
        nothing is counted as a failure, nothing is left behind."""
        farm = self.create(self.items(30, sleep=0.4))
        alive = {}
        for n in range(3):
            alive[f's{n}'] = self.server(f's{n}')
        next_id = 3
        for _ in range(5):
            time.sleep(random.uniform(1, 2))
            name = random.choice(sorted(alive))
            proc = alive[name]
            if not proc.is_alive():
                continue
            if random.random() < 0.5:
                os.kill(proc.pid, signal.SIGKILL)
                del alive[name]
                alive[f's{next_id}'] = self.server(f's{next_id}')
                next_id += 1
            else:
                os.kill(proc.pid, signal.SIGSTOP)
                time.sleep(random.uniform(0.5, 1.3 * STALE))   # shorter or longer than stale_s
                os.kill(proc.pid, signal.SIGCONT)
        for p in alive.values():
            p.join(120)
        self.assertEqual(len(self.results()), 30)
        self.assertEqual(farm.status()['groups']['']['done'], 30)
        self.assertEqual([self.problem(f'i{k}') for k in range(30)], [{}] * 30)
        self.assertEqual({self.end(n)['code'] for n in alive}, {0})
        self.assertEqual(self.claims_left(), [])


class Volume(FolderTest):
    """What the master reads, and stale views of the volume (as NFS clients have them)."""

    def make(self, n):
        farm = Farm.create(self.p('farm'), list(range(n)), Echo)
        s = Server(farm.folder, Echo, 's1', 1, timing=Timing.of(FAST))
        s.lock.acquire()
        self.addCleanup(s.lock.release)
        s.rows = farm.folder.rows()
        return farm.folder, s

    def test_reads_do_not_grow_with_the_farm(self):
        f, s = self.make(40)
        for r in s.rows[:30]:
            f.mark_done(r.id, 0)
        s.refresh()
        self.assertEqual(sum(len(d) for d in s.done.values()), 30)
        with mock.patch('farmkit.folder.os.listdir', wraps=os.listdir) as ls:
            s.refresh()
        self.assertLessEqual(ls.call_count, 5)          # finished rows are not read again

    def test_unit_finished_elsewhere_is_not_taken(self):
        f, s = self.make(2)
        s.refresh()
        row = s.rows[0]
        f.mark_done(row.id, 0)                          # since our last look
        self.assertIsNone(s.take(row, 0))
        self.assertIn(0, s.done[row.id])
        self.assertEqual(f.claims_in(row.id), set())

    def test_unit_given_up_or_deadly_elsewhere_is_not_taken(self):
        f, s = self.make(2)
        s.refresh()
        a, b = s.rows
        for _ in range(2):                              # since our last look, on another server
            f.add_problem(a.id, 0, 'errors', 'x', 's2')
            f.add_problem(b.id, 0, 'deaths', 'x', 's2')
        self.assertIsNone(s.take(a, 0))                 # given up (max_errors 2)
        self.assertIsNone(s.take(b, 0))                 # must run alone by now
        self.assertEqual(f.claims_in(a.id) | f.claims_in(b.id), set())
        self.assertIsNotNone(s.take(b, 0, alone=True))

    def test_server_not_visible_at_first_is_not_declared_dead(self):
        f, s = self.make(1)
        row = s.rows[0]
        f.claim(row.id, 0, 's1', s.lock.token)
        real, calls = fs.read_owner, []

        def blind_once(path, strict=False):
            if path.endswith('s1.lock'):
                calls.append(path)
                if len(calls) == 1:
                    return {}                           # as from a client's old cache
            return real(path, strict)
        with mock.patch('farmkit.fs.read_owner', side_effect=blind_once):
            self.assertEqual(f.claim_is_dead(row.id, 0)[1], False)

    def test_unit_that_cannot_be_recorded_is_computed_again(self):
        f, s = self.make(2)
        s.refresh()
        row = s.rows[0]
        w = mock.Mock(unit=(row, 0, s.take(row, 0)), alone=False, peak=0.0)
        with mock.patch.object(f, 'mark_done', side_effect=OSError(5, 'no answer')), \
                mock.patch.object(s.folder, 'mark_done', side_effect=OSError(5, 'no answer')):
            s.on_result(w, 'done', 1.0, None, '')
            self.assertIn(0, s.done[row.id])
            with self.assertRaises(OSError):
                s.settle(wait=True)
        self.assertEqual(s.done[row.id], set())
        s.t.refresh_s = 0
        s.free_abandoned()                              # the claim was still ours
        self.assertEqual(s.kind(row, 0), 'now')

    def test_unit_being_recorded_is_not_computed_again(self):
        farm = Farm.create(self.p('farm'), {'r': [1, 2]}, Echo)
        f, s = farm.folder, Server(farm.folder, Echo, 's1', 1, timing=Timing.of(FAST))
        s.lock.acquire()
        self.addCleanup(s.lock.release)
        s.refresh()
        row, go, real = s.rows[0], threading.Event(), f.mark_done
        token = s.take(row, 0)
        w = mock.Mock(unit=(row, 0, token), alone=False, peak=0.0)

        def slow(*args, **info):                        # a busy volume
            go.wait(30)
            real(*args, **info)
        with mock.patch.object(f, 'mark_done', side_effect=slow):
            s.on_result(w, 'done', 1.0, None, '')
            s.t.refresh_s = 0
            s.free_abandoned()
            self.assertIsNone(s.kind(row, 0))
            self.assertEqual(f.claim_owner(row.id, 0).get('token'), token)
            go.set()
            s.settle(wait=True)
        s.refresh()
        self.assertEqual((s.done[row.id], s.claimed[row.id]), ({0}, set()))

    def test_claim_made_just_before_an_error_is_kept(self):
        f, s = self.make(1)
        s.refresh()
        row = s.rows[0]
        new = f.claim(row.id, 0, 's1', s.lock.token)    # made, but the master never heard
        w = mock.Mock(unit=(row, 0, 'old-token'))
        s.workers = [w]
        s.keep_claims()
        self.assertEqual(w.unit, (row, 0, new))
        s.workers = []

    def test_failure_of_a_unit_taken_over_is_not_counted(self):
        f, s = self.make(1)
        s.refresh()
        row = s.rows[0]
        token = s.take(row, 0)
        f.unclaim(row.id, 0, token)
        other = f.claim(row.id, 0, 's2', 'x')
        w = mock.Mock(unit=(row, 0, token), alone=False, peak=0.0)
        s.on_result(w, 'error', 1.0, None, 'boom')
        self.assertEqual(f.problem(row.id, 0), {})
        self.assertEqual(f.claim_owner(row.id, 0)['token'], other)


if __name__ == '__main__':
    unittest.main()
