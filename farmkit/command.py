"""Ready-made workers for work that is a command, not Python (DESIGN.md, 4.4).

    Farm.create(folder, ['a.txt', 'b.txt'], Command, args=dict(command=['gzip', '-k', '{}']))

or, without any Python, ``farmkit create <folder> --inputs list.txt -- gzip -k {}``.

In the command, ``{}`` stands for the item and ``{key}`` for one value of an item that is a dict;
``{{}}`` and ``{{key}}`` are these texts themselves, and any other brace is left alone. There is no
shell in between, so nothing needs quoting; for pipes and the like, call one, with the item as an
argument: ``bash -c 'sort "$1" | uniq > "$1.out"' _ {}``. The command also finds the item in
its environment: FARMKIT_ITEM (as JSON), FARMKIT_ROW, FARMKIT_INDEX.

Exit code 0 is done, any other an error. Its output goes to <farm>/output/<row>/<index>.log.
"""
from __future__ import annotations

import json
import os
import re
import shutil
import signal
import subprocess

from .folder import unit_name
from .worker import FarmWorker

FIELD = re.compile(r'\{\{(\w*)\}\}|\{(\w*)\}')
TAIL = 4096                 # bytes of output looked at for progress and errors
KILLED = (-signal.SIGKILL, 128 + signal.SIGKILL)    # (the second: as a shell passes it on)


def fill(text: str, item) -> str:
    """``text`` with its {} and {key} filled in. Raises ValueError if the item lacks one."""
    def value(m):
        if m.group(2) is None:
            return '{' + m.group(1) + '}'
        x = item
        if m.group(2):
            if not isinstance(item, dict) or m.group(2) not in item:
                raise ValueError(f'the item {json.dumps(item)[:200]} has no {m.group(2)!r} for {text!r} '
                                 f'(write {{{{{m.group(2)}}}}} for {{{m.group(2)}}} itself)')
            x = item[m.group(2)]
        return x if isinstance(x, str) else json.dumps(x)
    return FIELD.sub(value, text)


def last_line(path: str) -> str:
    """The last line with something on it."""
    try:
        with open(path, 'rb') as f:
            f.seek(max(0, os.fstat(f.fileno()).st_size - TAIL))
            lines = f.read().decode(errors='replace').replace('\r', '\n').splitlines()
    except OSError:
        return ''
    return next((x.strip() for x in reversed(lines) if x.strip()), '')


class Command(FarmWorker):
    """Runs one command per item. args: ``command`` (list of texts: program and arguments), and
    optionally ``cwd`` (folder to run it in; default: where the server was started)."""

    def setup(self, command, cwd=None, creates=None):
        if not isinstance(command, list) or not command or not all(isinstance(x, str) for x in command):
            raise TypeError(f'command must be a list of texts, not {command!r}')
        if cwd is not None and not os.path.isdir(cwd):
            raise RuntimeError(f'the folder {cwd} does not exist on this server')
        if not FIELD.search(command[0]) and not shutil.which(os.path.join(cwd or '', command[0])
                                                             if os.sep in command[0] else command[0]):
            raise RuntimeError(f'there is no program {command[0]!r} on this server')
        self.command, self.cwd, self.creates = command, cwd, creates

    def run(self, item):
        row, index = self.unit
        log = os.path.join(self.farm_folder, 'output', self._farmkit_row, unit_name(index) + '.log')
        os.makedirs(os.path.dirname(log), exist_ok=True)
        env = dict(os.environ, FARMKIT_ITEM=json.dumps(item), FARMKIT_ROW=row, FARMKIT_INDEX=str(index))
        with open(log, 'wb') as out:
            # In this worker's process group: whatever ends the worker ends the command too.
            p = subprocess.Popen([fill(x, item) for x in self.command], cwd=self.cwd, env=env,
                                 stdin=subprocess.DEVNULL, stdout=out, stderr=subprocess.STDOUT)
            while True:
                try:
                    code = p.wait(timeout=5)
                    break
                except subprocess.TimeoutExpired:
                    self.report(last_line(log)[-100:])
        if code in KILLED:
            raise MemoryError('the command was killed (SIGKILL)')     # counts as a death, not an error
        if code:
            how = f'was killed by signal {-code}' if code < 0 else f'ended with exit code {code}'
            raise RuntimeError(f'the command {how}: {last_line(log)[-300:] or "(no output)"} (all of it: {log})')
        return 0


class CheckedCommand(Command):
    """The same for commands that leave a file: an item is done only if ``creates`` (a path, with
    {} and {key} as in the command) exists. With it, revalidate and adopt work."""

    def validate(self, item):
        try:                                # (not os.path.exists: False also if the volume fails)
            os.stat(os.path.join(self.cwd or '', fill(self.creates, item)))
        except (FileNotFoundError, NotADirectoryError):
            return False
        return True
