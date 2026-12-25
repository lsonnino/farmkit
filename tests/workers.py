"""Worker classes for the tests (importable at module level, as spawn requires).

Each item is a dict; keys select a behaviour, so one class covers many test cases:
  out      folder where the result goes (a file named after the item's 'id')
  sleep    seconds to sleep before finishing (reports progress while sleeping)
  wait     do not finish before this file exists (reports 'waiting')
  fail     return 1;   raise: raise an exception;   bad: return something not 0/1
  die      kill own process (SIGKILL);   oom: raise MemoryError
  until    fail / die only while this file does not exist (to test retries succeeding)
  forked   the same with a forked process, which inherits the worker's connections
  say      report these texts at once, one after the other
  pool     square these numbers in a process pool, with a method of this worker
  child    start a child process that sleeps (to test that it dies with the worker)
  pids     append this worker's pid to this file at the start
  append   append the item's id to this file at the start
  runs     create a file <id>.<random> in this folder at the start
  pause    seconds to wait before taking that memory
  gb       hold this much memory while running;  child_gb: in a child process instead
  touch    create this file (to let a later retry of another item succeed)
"""
import json
import multiprocessing as mp
import os
import signal
import subprocess
import sys
import time
import uuid

from farmkit import FarmWorker, atomic_open


class Echo(FarmWorker):
    def setup(self, **args):
        self.args = args
        if args.get('setup_fails'):
            raise RuntimeError('setup refuses to start')
        time.sleep(args.get('setup_sleeps', 0))
        self.setups = 1

    def square(self, x):
        return x ** 2

    def run(self, item):
        cond = item.get('until') is None or not os.path.exists(item['until'])
        if item.get('child'):
            p = subprocess.Popen(['sleep', '600'])
            with open(item['child'], 'w') as f:
                f.write(str(p.pid))
        if item.get('forked') and cond:
            p = mp.get_context('fork').Process(target=time.sleep, args=(600,))
            p.start()
            with open(item['forked'], 'w') as f:
                f.write(str(p.pid))
        for text in item.get('say', ()):
            self.report(text)
        if item.get('pool'):
            with mp.get_context('spawn').Pool(1) as pool:
                assert pool.map(self.square, item['pool']) == [x ** 2 for x in item['pool']]
        for key, text in (('pids', os.getpid()), ('append', item['id'])):
            if item.get(key):
                with open(item[key], 'a') as f:
                    f.write(f'{text}\n')
        if item.get('runs'):
            open(os.path.join(item['runs'], f'{item["id"]}.{uuid.uuid4().hex}'), 'w').close()
        time.sleep(item.get('pause', 0))
        hold = bytearray(b'x') * int(1e9 * item.get('gb', 0))
        if item.get('child_gb'):
            subprocess.run([sys.executable, '-c', 'import sys, time; x = bytearray(b"x") * '
                            'int(1e9 * float(sys.argv[1])); time.sleep(float(sys.argv[2]))',
                            str(item['child_gb']), str(item.get('sleep', 0))], check=True)
        t = 0 if item.get('child_gb') else item.get('sleep', 0)
        end = time.monotonic() + t
        while time.monotonic() < end:
            self.report(f'{end - time.monotonic():.1f} s left')
            time.sleep(min(0.05, max(0, end - time.monotonic())))
        while item.get('wait') and not os.path.exists(item['wait']):
            self.report('waiting')
            time.sleep(0.05)
        if cond and item.get('die'):
            os.kill(os.getpid(), signal.SIGKILL)
        if cond and item.get('oom'):
            raise MemoryError
        if cond and item.get('raise'):
            raise ValueError(f'bad item {item["id"]}')
        if cond and item.get('fail'):
            return 1
        if item.get('touch'):
            open(item['touch'], 'w').close()
        if item.get('bad'):
            return 'yes'
        if item.get('out'):
            with atomic_open(os.path.join(item['out'], f'{item["id"]}.json')) as f:
                json.dump({'id': item['id'], 'pid': os.getpid(), 'unit': self.unit,
                           'previous': self.previous, 'args': self.args}, f)
        return 0


class NoRun(FarmWorker):
    pass


class Rows(FarmWorker):
    """Like a trace analysis: each item (row, i) needs the sum of the items before it, kept
    from the previous item if possible, else recomputed ("cold"). Writes one checkpoint per
    item; done() exports the row. args: base (folder) and optional switches:
      validate  'false' refuse everything, 'none' forget to answer, 'oserror' raise EIO,
                'raise' raise ValueError
      corrupt   {"row/i": n}: the first n outputs of that item are damaged after run() was
                accepted (by a later item of the row)
      step      'fail', 'die': what done() does while <base>/ok does not exist
      wait_step done() waits for <base>/go"""

    def setup(self, base, **switches):
        self.base, self.sw, self.total = base, switches, None

    def log(self, what):
        with open(os.path.join(self.base, 'log'), 'a') as f:
            f.write(what + '\n')

    def path(self, item):
        return os.path.join(self.base, 'ckpt', f'{item[0]}-{item[1]}')

    def run(self, item):
        row, i = item
        warm = self.previous == (row, i - 1)
        if not warm:
            self.total = sum(range(i))
        self.total += i
        self.log(f'run {row}/{i} {"warm" if warm or i == 0 else "cold"}')
        time.sleep(self.sw.get('sleep', 0.02))
        with atomic_open(self.path(item)) as f:
            f.write(str(self.total))
        for key, n in self.sw.get('corrupt', {}).items():
            r, _, k = key.partition('/')
            mark = os.path.join(self.base, f'damage-{r}-{k}')
            times = len(open(mark).read()) if os.path.exists(mark) else 0
            if r == row and (i > int(k) or times and i == int(k) and n > 1) and times < n \
                    and os.path.exists(self.path([r, int(k)])):
                self.damage = (mark, self.path([r, int(k)]))
        return 0

    def validate(self, item):
        mode = self.sw.get('validate')
        if mode == 'none':
            return None
        if mode == 'oserror':
            raise OSError(5, 'the volume has a problem')
        if mode == 'raise':
            raise ValueError('cannot parse')
        with open(self.path(item)) as f:            # (missing: raises FileNotFoundError)
            ok = f.read() == str(sum(range(item[1] + 1)))
        if getattr(self, 'damage', None) and self.unit[1] is not None:
            mark, path = self.damage                # after this item was judged: damage
            self.damage = None
            with open(mark, 'a') as f:
                f.write('x')
            os.remove(path)
        return ok and mode != 'false'

    def done(self, row):
        self.log(f'done {row.name}')
        while self.sw.get('wait_step') and not os.path.exists(os.path.join(self.base, 'go')):
            self.report('exporting')
            time.sleep(0.05)
        if not os.path.exists(os.path.join(self.base, 'ok')):
            if self.sw.get('step') == 'die':
                os.kill(os.getpid(), signal.SIGKILL)
            if self.sw.get('step') == 'fail':
                return 1
        with atomic_open(os.path.join(self.base, f'export-{row.name}')) as f:
            for i, x in enumerate(row.items):
                with open(self.path(x)) as part:
                    f.write(' ' * (i > 0) + part.read())
        return 0


class RowsNoStep(FarmWorker):
    def run(self, item):
        return 0 if item[1] != -1 else 1


RowsNoStep.__qualname__ = 'Rows'                    # the same class, its done() removed
