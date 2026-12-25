"""The documentation: its examples run, its links lead somewhere, its references are complete.

Before a code block, ``<!-- file: NAME -->`` saves it, and ``<!-- run -->`` runs it with bash, both in
one folder per document that stands for /shared."""
import argparse
import inspect
import os
import re
import subprocess
import sys
import unittest

import farmkit
from farmkit.cli import parser
from tests.helpers import FolderTest

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
REPO = 'https://github.com/lsonnino/farmkit/blob/main/'    # the README's links are full: PyPI shows it too
PAGES = ('README.md', 'CONTRIBUTING.md', 'DESIGN.md', 'docs/guide.md', 'docs/cli.md', 'docs/api.md')


def page(name):
    with open(os.path.join(HERE, name)) as f:
        return f.read()


class Examples(FolderTest):
    def play(self, name):
        """Write and run the marked blocks of a page, in order."""
        os.makedirs(self.p('bin'))
        os.makedirs(self.p('out'))
        with open(self.p('bin/farmkit'), 'w') as f:
            f.write(f'#!/bin/sh\nexec {sys.executable} -m farmkit "$@"\n')
        os.chmod(self.p('bin/farmkit'), 0o755)
        n = 0
        for what, text in re.findall(r'<!-- (run|file: \S+) -->\n```\w*\n(.*?)```', page(name), re.S):
            text = text.replace('/shared', self.dir)
            if what == 'run':
                self.bash(text)
            else:
                with open(self.p(what[6:]), 'w') as f:
                    f.write(text)
            n += 1
        return n

    def bash(self, text):
        p = subprocess.run(['bash', '-e', '-c', text], cwd=self.dir, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                           text=True, timeout=120, env=dict(os.environ, PYTHONPATH=HERE,
                                                            PATH=self.p('bin') + os.pathsep + os.environ['PATH']))
        self.assertEqual(p.returncode, 0, f'{text}\n{p.stdout}')

    def read(self, name):
        with open(self.p(name)) as f:
            return f.read()

    def test_readme(self):
        os.makedirs(self.p('data'))
        for name in ('a.log', 'b c.log'):
            open(self.p('data', name), 'w').close()
        self.assertEqual(self.play('README.md'), 3)
        self.assertTrue(os.path.exists(self.p('data/b c.log.gz')))
        for _ in range(2):                          # the second finds everything done
            self.bash(f'{sys.executable} squares.py')
        self.assertEqual(self.read('out/12.txt'), '144')

    def test_guide(self):
        self.assertEqual(self.play('docs/guide.md'), 5)
        self.assertEqual(self.read('my list.txt.sorted'), 'a\nb\n')
        self.assertTrue(all(os.path.exists(self.p(f'{x}.out')) for x in 'abc'))
        self.bash(f'{sys.executable} stations.py')
        self.assertEqual(self.read('out/rome.txt'), '0 1 3 6 10')

    def test_api(self):
        for name in ('x.txt', 'y.txt'):
            open(self.p(name), 'w').close()
        self.assertEqual(self.play('docs/api.md'), 1)
        self.bash(f'{sys.executable} compress.py')
        self.assertTrue(os.path.exists(self.p('y.txt.gz')))


class Complete(unittest.TestCase):
    def test_links(self):
        def anchors(text):
            heads = re.findall(r'^#+ (.+)$', re.sub(r'```.*?```', '', text, flags=re.S), re.M)
            return {re.sub(r'[^\w\- ]', '', h.lower()).replace(' ', '-') for h in heads}
        for name in PAGES:
            for link in re.findall(r'\]\(([^)]+)\)', page(name)):
                if link.startswith('http') and not link.startswith(REPO):
                    continue
                if name == 'README.md':
                    self.assertTrue(link.startswith((REPO, '#')), f'{link}: does not work on PyPI')
                path, _, anchor = link.removeprefix(REPO).partition('#')
                home = '' if link.startswith(REPO) else os.path.dirname(name)
                target = os.path.normpath(os.path.join(home, path)) if path else name
                self.assertTrue(os.path.exists(os.path.join(HERE, target)), f'{name}: {link}')
                if anchor:
                    self.assertIn(anchor, anchors(page(target)), f'{name}: {link}')

    def test_every_option(self):
        text = page('docs/cli.md')
        commands = next(a for a in parser()._actions if isinstance(a, argparse._SubParsersAction)).choices
        parts = dict(re.findall(r'^## (\w+)[^\n]*\n(.*?)(?=^## |\Z)', text, re.S | re.M))
        for name, p in commands.items():
            part = parts.get(name) or parts['reserve']
            known = {o for a in p._actions for o in a.option_strings} - {'-h', '--help'}
            for option in known:
                self.assertIn(option, part, f'{name} {option}')
            if name in parts and name != 'reserve':
                extra = set(re.findall(r'(?<![\w-])--[a-z][a-z-]+', part)) - known - {'--help'}
                self.assertEqual(extra, set(), name)

    def test_every_name_and_parameter(self):
        text = page('docs/api.md')
        for name in farmkit.__all__:
            if name not in ('__version__', 'PROTOCOL'):
                self.assertIn(name, text)
        for cls in (farmkit.Farm, farmkit.FarmWorker):
            for name, f in inspect.getmembers(cls, inspect.isroutine):
                if name.startswith('_'):
                    continue
                m = re.search(rf'{name}\(([^)]*)\)', text)
                self.assertTrue(m, name)
                if cls is farmkit.Farm:
                    want = [str(p.replace(annotation=p.empty)) for p in inspect.signature(f).parameters.values()
                            if p.name != 'self' and not p.name.startswith('_')]
                    self.assertEqual(m.group(1).split(', ') if m.group(1) else [], want, name)


if __name__ == '__main__':
    unittest.main()
