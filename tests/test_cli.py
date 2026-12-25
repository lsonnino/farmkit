"""The command line and the command workers, each command in a process of its own."""
import json
import os
import shutil
import subprocess
import sys
import time
import unittest
from unittest import mock

from farmkit import CheckedCommand, Command, Farm, fs
from farmkit.cli import read_inputs
from farmkit.command import fill
from tests.helpers import FolderTest
from tests.test_run import FAST

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

WORKER = '''
import os, sys
from farmkit import Farm, FarmWorker
import helper

class Outer:
    class Double(FarmWorker):
        def setup(self, out, plus=0):
            self.out, self.plus = out, plus
        def run(self, item):
            with open(os.path.join(self.out, str(item)), "w") as f:
                f.write(str(helper.double(item) + self.plus))
            return 0
        def validate(self, item):
            return os.path.exists(os.path.join(self.out, str(item)))

if __name__ == "__main__":
    class_ = Outer.Double
    Farm.create(sys.argv[1], [1, 2], class_, args={"out": sys.argv[2]})
'''


class CliTest(FolderTest):
    def setUp(self):
        super().setUp()
        self.farm = self.p('farm')

    def write(self, name, text):
        os.makedirs(os.path.dirname(self.p(name)), exist_ok=True)
        with open(self.p(name), 'w') as f:
            f.write(text)
        return self.p(name)

    def read(self, name):
        with open(self.p(name)) as f:
            return f.read()

    def cli(self, *args, rc=0, cwd=None, stdin=''):
        p = subprocess.run([sys.executable, '-m', 'farmkit', *map(str, args)], cwd=cwd or self.dir, input=stdin,
                           stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=120,
                           env=dict(os.environ, PYTHONPATH=HERE))
        self.assertEqual(p.returncode, rc, p.stdout)
        self.assertNotIn('cli.py', p.stdout)                 # (no traceback of the command line itself)
        return p.stdout

    def run_farm(self, *args, rc=0, **kw):
        return self.cli('run', self.farm, '--workers', 2, *args, rc=rc, **kw)


class Commands(CliTest):
    def test_without_any_python(self):
        os.makedirs(self.p('out'))
        self.write('list.txt', 'a b\n\n  c;d\n$HOME\n')           # nothing in an item is interpreted
        self.assertIn('created', self.cli('create', self.farm, '--inputs', 'list.txt', '--creates', 'out/{}.txt', '--',
                                          'bash', '-c', 'echo "got $1"; echo "$1" > "out/$1.txt"', '_', '{}'))
        self.assertIn('Nothing is running', self.cli('check', self.farm))
        self.assertIn('all units are finished', self.run_farm(cwd='/'))         # runs where it was created
        self.assertEqual(sorted(os.listdir(self.p('out'))), ['  c;d.txt', '$HOME.txt', 'a b.txt'])
        self.assertIn('All 3 units', self.cli('check', self.farm))
        self.assertEqual(self.read('farm/output/' + os.listdir(self.p('farm/output'))[0] + '/000000.log')[:4], 'got ')

    def test_errors_say_what_the_command_said(self):
        self.write('list.txt', 'good\nbad\ndead\n')
        self.cli('create', self.farm, '--inputs', 'list.txt', '--max-errors', 1, '--max-deaths', 1, '--', 'bash', '-c',
                 'case $1 in bad) echo "no such thing"; exit 3;; dead) kill -9 $$;; esac', '_', '{}')
        self.run_farm(rc=1)
        text = self.cli('check', self.farm, '--failed')
        self.assertIn('ended with exit code 3: no such thing', text)
        self.assertIn('out of memory', text)
        st = json.loads(self.cli('check', self.farm, '--json'))
        self.assertEqual((st['groups']['']['done'], len(st['given_up'])), (1, 2))

    def test_table_with_metadata(self):
        self.write('jobs.csv', 'name,size,gb,kind\nx,10,0.5,k1\ny,20,1.5,k2\n')
        self.cli('create', self.farm, '--inputs', 'jobs.csv', '--row-name', 'name', '--cost', 'size', '--mem-gb', 'gb',
                 '--group', 'kind', '--row-order', 'largest', '--', 'bash', '-c',
                 'echo "$0 $FARMKIT_ROW $FARMKIT_INDEX $FARMKIT_ITEM" >> log', '{name}:{size}')
        rows = Farm(self.farm).folder.rows()
        self.assertEqual([(r.name, r.group, r.cost, r.items[0]['mem_gb']) for r in rows],
                         [('x', 'k1', 10, 0.5), ('y', 'k2', 20, 1.5)])
        self.cli('run', self.farm, '--workers', 1)
        self.assertEqual([x.split()[:3] for x in self.read('log').splitlines()], [['y:20', 'y', '0'], ['x:10', 'x', '0']])
        self.write('more.csv', 'name,size,gb,kind\nz,1,1,k1\n')
        self.assertIn('added 1', self.cli('extend', self.farm, '--inputs', 'more.csv', '--row-name', 'name'))
        self.write('bad.jsonl', '{"name": "w"}\n')
        self.assertIn("has no 'size'", self.cli('extend', self.farm, '--inputs', 'bad.jsonl', rc=2))
        self.run_farm()
        self.assertIn('z:1 z 0', self.read('log'))

    def test_rows_from_standard_input_and_json(self):
        self.cli('create', self.farm, '--inputs', '-', '--', 'echo', '{}', stdin='a\nb\n')
        self.assertEqual([r.name for r in Farm(self.farm).folder.rows()], ['a', 'b'])
        self.write('rows.json', '{"r1": [1, 2], "r2": [[3, "x"]]}')
        text = self.cli('create', self.p('f2'), '--inputs', 'rows.json', '--mem-gb', '0.5', '--', 'bash', '-c',
                        'echo "$1" >> log', '_', '{}')
        self.assertIn('3 items in 2 rows', text)
        self.cli('run', self.p('f2'), '--workers', 1)
        self.assertEqual(self.read('log').splitlines(), ['1', '2', '[3, "x"]'])

    def test_files_as_spreadsheets_write_them(self):
        self.write('jobs.csv', '\ufeffname,size\r\nx,"1\n2"\r\n')
        self.write('list.txt', '\ufeffa\r\nb\r\n')
        self.write('list.json', '\ufeff["a"]')
        self.assertEqual(read_inputs(self.p('jobs.csv')), [{'name': 'x', 'size': '1\n2'}])
        self.assertEqual(read_inputs(self.p('list.txt')), ['a', 'b'])
        self.assertEqual(read_inputs(self.p('list.json')), ['a'])

    def test_table_with_missing_or_extra_fields(self):
        for line in ('b', 'b,2,3'):
            self.write('jobs.csv', f'name,size\na,1\n{line}\n')
            self.assertIn('line 3 does not have the 2 fields', self.cli(
                'create', self.farm, '--inputs', 'jobs.csv', '--', 'echo', '{size}', rc=2))
        self.assertFalse(os.path.exists(self.farm))

    def test_volume_error_says_nothing_about_the_output(self):
        w = CheckedCommand()
        w.setup(['true'], creates=self.p('{}'))
        self.assertIs(w.validate('missing'), False)
        with mock.patch('os.stat', side_effect=OSError(5, 'no answer')), self.assertRaises(OSError):
            w.validate('x')

    def test_refused_before_anything_is_written(self):
        self.write('l.txt', 'a\n')
        self.write('broken.json', '[1,')
        for args, why in ((['--inputs', 'l.txt'], 'say what to run'),
                          (['--inputs', 'l.txt', '--'], 'nothing after --'),
                          (['--inputs', 'l.txt', '--worker', 'x.py:A', '--', 'ls'], 'say what to run'),
                          (['--inputs', 'nothing.txt', '--', 'ls'], 'nothing.txt'),
                          (['--inputs', 'broken.json', '--', 'ls'], 'broken.json'),
                          (['--inputs', 'l.txt', '--', 'ls', '{key}'], "has no 'key'"),
                          (['--inputs', 'l.txt', '--row-name', 'k', '--', 'ls'], "has no 'k'"),
                          (['--inputs', 'l.txt', '--worker', 'nothing.py:A'], 'nothing.py'),
                          (['--inputs', 'l.txt', '--worker', 'nothing_like_this:A'], 'cannot import'),
                          (['--inputs', 'l.txt', '--worker', 'json:A'], 'no class A')):
            self.assertIn(why, self.cli('create', self.farm, *args, rc=2))
        self.assertFalse(os.path.exists(self.farm))
        self.assertIn('not a farm', self.cli('check', self.farm, rc=2))

    def test_missing_program_makes_the_server_leave(self):
        self.write('l.txt', '\n'.join('abcdefgh'))
        self.cli('create', self.farm, '--inputs', 'l.txt', '--', 'no-such-program', '{}')
        self.assertIn('there is no program', self.run_farm(rc=1))
        self.assertEqual(json.loads(self.cli('check', self.farm, '--json'))['given_up'], [])

    def test_stop_kills_the_command(self):
        self.write('l.txt', 'a\n')
        self.cli('create', self.farm, '--inputs', 'l.txt', '--', 'bash', '-c', 'echo $$ > pid; echo working; sleep 600; :')
        self.assertIn('farmkit stop', self.cli('run', self.farm, '--workers', 1, '--detach', '--name', 'S'))
        end = time.monotonic() + 30
        while not os.path.exists(self.p('pid')) or not self.read('pid').strip():
            self.assertLess(time.monotonic(), end)
            time.sleep(0.1)
        self.assertIn('S', self.cli('check', self.farm, '--running'))
        self.assertIn('stopped: S', self.cli('stop', self.farm, '--now', '--wait'))
        self.assertFalse(fs.pid_alive(self.read('pid')))      # (in a container, it can stay a zombie)
        self.assertIn('no server', self.cli('stop', self.farm))
        self.assertIn('is not running', self.cli('stop', self.farm, '--server', 'S', rc=2))

    def test_elsewhere(self):
        self.write('rows.json', '{"r": ["a", "b", "c"], "s": ["d"]}')
        self.cli('create', self.farm, '--inputs', 'rows.json', '--creates', '{}.out', '--', 'touch', '{}.out')
        text = self.cli('reserve', self.farm, 'box', 'r[0]', 'r[1]')
        self.assertIn('r[0]\nr[1]\n', text)
        self.assertIn('the farm has no', self.cli('reserve', self.farm, 'box', 'r[7]', rc=2))
        self.write('a.out', '')
        text = self.cli('adopt', self.farm, '--owner', 'box', rc=1)
        self.assertIn('refused r[1]', text)
        self.assertIn('1 adopted, 0 were done already, 1 refused', text)
        self.assertIn('1 released', self.cli('release', self.farm, 'box'))
        self.run_farm()
        self.assertTrue(all(os.path.exists(self.p(f'{x}.out')) for x in 'abcd'))

    def test_revalidate_in_process(self):
        farm = Farm.create(self.farm, ['a', 'b'], CheckedCommand,
                           args=dict(command=['touch', '{}'], creates='{}', cwd=self.dir))
        self.assertEqual(farm.run(CheckedCommand, workers=1, _timing=FAST).code, 0)
        os.remove(self.p('a'))
        self.assertEqual(farm.run(CheckedCommand, workers=1, revalidate=True, _timing=FAST).code, 0)
        self.assertTrue(os.path.exists(self.p('a')))

    def test_command_that_leaves_nothing_is_an_error(self):
        farm = Farm.create(self.farm, ['a'], CheckedCommand, args=dict(command=['true'], creates='{}', cwd=self.dir))
        self.assertEqual(farm.run(CheckedCommand, workers=1, _timing=FAST).code, 1)
        self.assertIn('refused', farm.status()['given_up'][0]['last'])

    def test_progress(self):
        farm = Farm.create(self.farm, ['a'], Command, args=dict(command=['bash', '-c', 'printf "10%%\\r50%%\\r"; sleep 7']))
        seen, real = [], fs.write_json

        def look(path, obj, *a, **k):
            seen.extend(r['report'] for r in obj.get('running', []) if r.get('report'))
            return real(path, obj, *a, **k)
        with mock.patch.object(fs, 'write_json', look):
            farm.run(Command, workers=1, _timing=FAST)
        self.assertIn('50%', seen)


class Fill(unittest.TestCase):
    def test_fields(self):
        for text, item, want in (('x{}y', 'a', 'xay'), ('{}', 5, '5'), ('{}', [1, 'b'], '[1, "b"]'),
                                 ('{a}-{b}', {'a': 1, 'b': 'z'}, '1-z'), ('{{}} {{a}}', 'i', '{} {a}'),
                                 ("awk '{print $1}'", 'i', "awk '{print $1}'"), ('{"a": {"b": 1}}', 'i', '{"a": {"b": 1}}'),
                                 ('{}', '{}', '{}')):
            self.assertEqual(fill(text, item), want)
        for item in ('text', {'b': 1}):
            with self.assertRaisesRegex(ValueError, r'write \{\{a\}\}'):
                fill('{a}', item)


class Workers(CliTest):
    def setUp(self):
        super().setUp()
        os.makedirs(self.p('out'))
        self.write('proj/my-worker.py', WORKER)
        self.write('proj/helper.py', 'def double(x):\n    return 2 * x\n')
        self.write('in.json', '[1, 2]')

    def test_class_in_a_file(self):
        self.cli('create', self.farm, '--inputs', 'in.json', '--worker', 'proj/my-worker.py:Outer.Double',
                 '--arg', f'out={self.p("out")}', '--arg', 'plus=1')
        self.run_farm(cwd='/')                      # finds it, and what it imports, by itself
        self.assertEqual([self.read('out/1'), self.read('out/2')], ['3', '5'])
        with open(self.p('proj/my-worker.py'), 'a') as f:
            f.write('# changed\n')
        self.assertIn('different: my-worker.py', self.run_farm(rc=2))
        self.assertIn('all units', self.run_farm('--new-version'))
        self.assertIn('2 were done already', self.cli('adopt', self.farm, '1', '2'))

    def test_farm_created_by_a_script(self):
        subprocess.run([sys.executable, 'proj/my-worker.py', self.farm, self.p('out')], cwd=self.dir, check=True,
                       env=dict(os.environ, PYTHONPATH=HERE))
        os.rename(self.p('proj'), self.p('moved'))
        self.assertIn('--worker', self.run_farm(rc=2))
        self.run_farm('--worker', 'moved/my-worker.py:Outer.Double')
        self.assertEqual(self.read('out/2'), '4')

    def test_class_in_a_package(self):
        os.makedirs(self.p('src/pkg/sub'))
        for d in ('src/pkg', 'src/pkg/sub'):
            self.write(f'{d}/__init__.py', '')
        self.write('src/pkg/helper.py', 'def double(x):\n    return 2 * x\n')
        self.write('src/pkg/sub/work.py', WORKER.replace('import helper', 'from .. import helper'))
        self.write('args.json', json.dumps({'out': self.p('out')}))
        self.cli('create', self.farm, '--inputs', self.p('in.json'), '--worker', 'pkg.sub.work:Outer.Double',
                 '--args', self.p('args.json'), cwd=self.p('src'))
        self.run_farm()                             # from another folder
        self.assertEqual(self.read('out/2'), '4')

    def test_name_taken_by_another_module(self):
        shutil.copy(self.p('proj/my-worker.py'), self.p('proj/json.py'))
        self.assertIn('Rename it', self.cli('create', self.farm, '--inputs', 'in.json', '--worker',
                                            'proj/json.py:Outer.Double', rc=2))


if __name__ == '__main__':
    unittest.main()
