"""Worker classes for the tests (importable at module level, as spawn requires).

Each item is a dict; keys select a behaviour, so one class covers many test cases:
  out      folder where the result goes (a file named after the item's 'id')
  sleep    seconds to sleep before finishing (reports progress while sleeping)
  wait     do not finish before this file exists (reports 'waiting')
  fail     return 1;   raise: raise an exception;   bad: return something not 0/1
  die      kill own process (SIGKILL);   oom: raise MemoryError
  until    fail / die only while this file does not exist (to test retries succeeding)
  child    start a child process that sleeps (to test that it dies with the worker)
  pids     append this worker's pid to this file at the start
  append   append the item's id to this file at the start
  runs     create a file <id>.<random> in this folder at the start
  touch    create this file (to let a later retry of another item succeed)
"""
import json
import os
import signal
import subprocess
import time
import uuid

from farmkit import FarmWorker, atomic_open


class Echo(FarmWorker):
    def setup(self, **args):
        self.args = args
        if args.get('setup_fails'):
            raise RuntimeError('setup refuses to start')
        self.setups = 1

    def run(self, item):
        cond = item.get('until') is None or not os.path.exists(item['until'])
        if item.get('child'):
            p = subprocess.Popen(['sleep', '600'])
            with open(item['child'], 'w') as f:
                f.write(str(p.pid))
        for key, text in (('pids', os.getpid()), ('append', item['id'])):
            if item.get(key):
                with open(item[key], 'a') as f:
                    f.write(f'{text}\n')
        if item.get('runs'):
            open(os.path.join(item['runs'], f'{item["id"]}.{uuid.uuid4().hex}'), 'w').close()
        t = item.get('sleep', 0)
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
