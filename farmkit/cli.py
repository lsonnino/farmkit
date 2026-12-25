"""The command line, ``farmkit`` or ``python -m farmkit`` (DESIGN.md, 10.2)."""
from __future__ import annotations

import argparse
import csv
import importlib
import io
import json
import os
import re
import sys

from . import __version__
from .command import CheckedCommand, Command, fill
from .farm import Farm
from .folder import ROW_ORDERS, STARTS, Item, Row, default_name


class Stop(Exception):
    """A message for the user, without a traceback."""


# ------------------------------------------------------------------------------- inputs
def read_inputs(path: str):
    """The items in a file ('-': standard input): .json (a list, or {row name: [items]}), .jsonl
    (a JSON value per line), .csv (a dict per line, named by the header), or else text (one item
    per line)."""
    try:
        with (open(0, closefd=False) if path == '-' else open(path, newline='')) as f:
            text = f.read().removeprefix('\ufeff')      # (a mark that Excel and others put first)
        kind = os.path.splitext(path)[1].lower()
        if kind == '.json':
            return json.loads(text)
        if kind == '.csv':
            return read_csv(text)
        lines = [x.rstrip('\r\n') for x in io.StringIO(text, newline='') if x.strip()]
        return [json.loads(x) for x in lines] if kind == '.jsonl' else lines
    except (OSError, ValueError, csv.Error) as e:
        raise Stop(f'cannot read the inputs from {path}: {e}') from None


def read_csv(text: str) -> list[dict]:
    table, out = csv.DictReader(io.StringIO(text, newline=''), strict=True), []
    for x in table:
        if None in x or None in x.values():     # (how DictReader marks too many and too few)
            raise ValueError(f'line {table.line_num} does not have the {len(table.fieldnames)} fields '
                             f'of the header')
        out.append(x)
    return out


def with_metadata(inputs, a):
    """Name, group, cost and memory of the items, as asked for by the options."""
    if not (a.row_name or a.group or a.cost or a.mem_gb):
        return inputs

    def get(item, key, number=False):
        if not isinstance(item, dict) or key not in item:
            raise Stop(f'the item {json.dumps(item)[:200]} has no {key!r}')
        try:
            return float(item[key]) if number else str(item[key])
        except (TypeError, ValueError):
            raise Stop(f'{key!r} must be a number, not {item[key]!r}') from None

    def as_item(x):
        mem = None
        if a.mem_gb:
            try:
                mem = float(a.mem_gb)
            except ValueError:
                mem = get(x, a.mem_gb, number=True)
        return Item(x, cost=get(x, a.cost, number=True) if a.cost else 1.0, mem_gb=mem)
    if isinstance(inputs, dict):
        if a.row_name or a.group:
            raise Stop('--row-name and --group are for items without rows: these inputs have named rows')
        return {name: [as_item(x) for x in items] if isinstance(items, list) else items
                for name, items in inputs.items()}
    if not isinstance(inputs, list):
        return inputs                               # (refused by farmkit)
    return [Row([as_item(x)], name=get(x, a.row_name) if a.row_name else default_name([x]),
                group=get(x, a.group) if a.group else None) for x in inputs]


def check_fields(inputs, args) -> None:
    """Every item must have what the command asks for: better said now than by each item."""
    texts = args['command'] + ([args['creates']] if args.get('creates') else [])
    rows = inputs.values() if isinstance(inputs, dict) else [inputs] if isinstance(inputs, list) else []
    try:
        for row in rows:
            for item in row if isinstance(row, list) else []:
                for text in texts:
                    fill(text, item)
    except ValueError as e:
        raise Stop(str(e)) from None


# ------------------------------------------------------------------------------- worker classes
def load_class(module: str, name: str, file: str | None = None):
    """The class ``name`` of a module, found by its file if given, else by import."""
    if file:
        root, here = os.path.split(os.path.abspath(file))
        if not os.path.isfile(file):
            raise Stop(f'there is no {file} on this server: say where the worker is with --worker')
        if here == '__init__.py':
            root = os.path.dirname(root)
        for _ in range(module.count('.')):          # the folder its packages are in
            root = os.path.dirname(root)
    else:
        root = os.getcwd()
    if root not in sys.path:
        sys.path.insert(0, root)                    # (the worker processes get the same path)
    try:
        m = importlib.import_module(module)
    except ModuleNotFoundError as e:
        if e.name != module.split('.')[0] and e.name != module:
            raise                                   # something it imports itself
        raise Stop(f'cannot import {module}: is it installed, or in this folder?') from None
    if file and not (getattr(m, '__file__', None) and os.path.samefile(m.__file__, file)):
        raise Stop(f'{file} cannot be used under its name: there is another module {module!r} '
                   f'({getattr(m, "__file__", "built in")}). Rename it')
    for part in name.split('.'):
        m = getattr(m, part, None)
    if m is None:
        raise Stop(f'{file or module} has no class {name}')
    return m


def parse_worker(spec: str):
    """FILE.py:Class or module:Class"""
    where, colon, name = spec.rpartition(':')
    if not colon or not where or not name:
        raise Stop(f'--worker {spec}: expected FILE.py:Class or module:Class')
    if where.endswith('.py'):
        stem = os.path.basename(where)[:-3]
        if '.' in stem:
            raise Stop(f'{where}: a module cannot have a dot in its name')
        return load_class(stem, name, where)
    return load_class(where, name)


def farm_worker(farm: Farm, spec: str | None):
    """The worker class of a farm: as given, or as recorded when it was created."""
    if spec:
        return parse_worker(spec)
    module, _, name = farm.settings['worker'].partition(':')
    file = farm.settings.get('worker_file')
    if module.split('.')[0] == __package__:
        return load_class(module, name)             # (one of farmkit's own, wherever it is installed)
    if module == '__main__':                        # the farm was created by a script
        if not file:
            raise Stop('the farm does not say where its worker is: use --worker')
        module = os.path.basename(file)[:-3]
    return load_class(module, name, file)


def parse_units(farm: Farm, names: list[str]) -> list:
    """Row names, patterns, and items written NAME[INDEX]."""
    rows, out = {r.name for r in farm.folder.rows()}, []
    for x in names:
        m = re.fullmatch(r'(.+)\[(\d+)\]', x, re.S)
        out.append((m.group(1), int(m.group(2))) if m and x not in rows and m.group(1) in rows else x)
    return out


# ------------------------------------------------------------------------------- commands
def json_or_text(text: str):
    try:
        return json.loads(text)
    except ValueError:
        return text


def cmd_create(a):
    inputs = read_inputs(a.inputs)
    if bool(a.worker) == bool(a.command):
        raise Stop('say what to run: either --worker FILE.py:Class, or a command after --')
    if a.command:
        if a.arg or a.args:
            raise Stop('--arg and --args are for --worker')
        cls = CheckedCommand if a.creates else Command
        args = {'command': a.command, 'cwd': os.path.abspath(a.cwd or '.')}
        if a.creates:
            args['creates'] = a.creates
        check_fields(inputs, args)
        version = []
    else:
        if a.creates or a.cwd:
            raise Stop('--creates and --cwd are for commands')
        cls, args = parse_worker(a.worker), {}
        if a.args:
            args = read_inputs(a.args) if a.args.endswith('.json') else None
            if not isinstance(args, dict):
                raise Stop('--args: expected a .json file with an object')
        for x in a.arg or []:
            key, eq, value = x.partition('=')
            if not eq:
                raise Stop(f'--arg {x}: expected KEY=VALUE')
            args[key] = json_or_text(value)
        version = [sys.modules[cls.__module__].__file__]
    version += [os.path.abspath(f) for f in a.version_file or []]
    farm = Farm.create(a.folder, with_metadata(inputs, a), cls, args=args, version=version,
                       max_errors=a.max_errors, max_deaths=a.max_deaths, row_order=a.row_order,
                       start=a.start)
    rows = farm.folder.rows()
    print(f'created {farm.path}: {sum(len(r) for r in rows)} items'
          + (f' in {len(rows)} rows' if any(len(r) > 1 for r in rows) else '')
          + f'\n  on every server that should work on it:  farmkit run {farm.path}')
    return 0


def cmd_run(a):
    farm = Farm(a.folder)
    r = farm.run(farm_worker(farm, a.worker), workers=a.workers, margin_gb=a.margin_gb,
                 max_workers=a.max_workers, name=a.name, only=a.only, retry_failed=a.retry_failed,
                 revalidate=a.revalidate, new_version=a.new_version, detach=a.detach)
    return r.code


def cmd_extend(a):
    farm, inputs = Farm(a.folder), read_inputs(a.inputs)
    if farm.settings['worker'].startswith(f'{__package__}.command:'):
        check_fields(inputs, farm.folder.args())
    print(f'added {len(farm.extend(with_metadata(inputs, a)))} rows')
    return 0


def cmd_check(a):
    farm = Farm(a.folder)
    if a.json:
        print(json.dumps(farm.status(), indent=1))
    else:
        farm.check(running=a.running, failed=a.failed)
    return 0


def cmd_stop(a):
    names = Farm(a.folder).stop(now=a.now, server=a.server, wait=a.wait)
    print(f'{"stopped" if a.wait else "asked to stop"}: {", ".join(names)}' if names else
          'no server is running')
    return 0


def _show(units):
    for name, i in units:
        print(f'{name}[{i}]')


def cmd_reserve(a):
    farm = Farm(a.folder)
    got = farm.reserve(parse_units(farm, a.units), a.owner)
    print(f'{len(got)} reserved for {a.owner}:', file=sys.stderr)
    _show(got)
    return 0 if got else 1


def cmd_release(a):
    farm = Farm(a.folder)
    got = farm.release(a.owner, parse_units(farm, a.units) if a.units else None)
    print(f'{len(got)} released', file=sys.stderr)
    _show(got)
    return 0


def cmd_adopt(a):
    farm = Farm(a.folder)
    if bool(a.units) == bool(a.owner):
        raise Stop('say what to adopt: either units, or --owner for all that one has reserved')
    r = farm.adopt(farm.reserved(a.owner) if a.owner else parse_units(farm, a.units),
                   farm_worker(farm, a.worker))
    for (name, i), why in r.refused.items():
        print(f'refused {name}[{i}]: {why}')
    print(f'{len(r.adopted)} adopted, {len(r.already)} were done already, {len(r.refused)} refused')
    return int(bool(r.refused))


# ------------------------------------------------------------------------------- arguments
def _workers(x):
    if x == 'auto' or x.isdigit() and int(x) > 0:
        return x if x == 'auto' else int(x)
    raise argparse.ArgumentTypeError(f'a number or auto, not {x!r}')


def parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(prog='farmkit', allow_abbrev=False, formatter_class=argparse.RawDescriptionHelpFormatter,
                                 description='Run one piece of work over many inputs, on many servers that share only a '
                                 'folder.', epilog='example:\n'
                                 '  farmkit create /shared/farm --inputs files.txt -- gzip -k {}\n'
                                 '  farmkit run /shared/farm --detach          (on every server)\n'
                                 '  farmkit check /shared/farm\n\n'
                                 'exit codes of run: 0 everything is finished, 1 something is left, 2 it could not start')
    ap.add_argument('--version', action='version', version=f'farmkit {__version__}')
    sp = ap.add_subparsers(dest='cmd', required=True, metavar='COMMAND')

    def add(name, func, text, **kw):
        p = sp.add_parser(name, help=text, description=text[0].upper() + text[1:] + '.', allow_abbrev=False, **kw)
        p.set_defaults(func=func)
        p.add_argument('folder', help="the farm's folder, on the shared volume")
        return p

    def add_inputs(p):
        p.add_argument('--inputs', required=True, metavar='FILE', help='the items: .json (a list, or {row name: '
                       '[items]}), .jsonl, .csv (a dict per line), else text with one item per line; - for '
                       'standard input (text)')
        g = p.add_argument_group('about the items (KEY: a field of items that are dicts)')
        g.add_argument('--row-name', metavar='KEY', help='names the item in check (must be unique)')
        g.add_argument('--group', metavar='KEY', help='for check, time estimates and memory estimates')
        g.add_argument('--cost', metavar='KEY', help='relative amount of work')
        g.add_argument('--mem-gb', metavar='GB|KEY', help='estimate of the memory an item takes')

    p = add('create', cmd_create, 'write a new farm; nothing runs yet',
            usage='farmkit create FOLDER --inputs FILE [options] -- COMMAND [ARG ...]\n'
                  '       farmkit create FOLDER --inputs FILE [options] --worker FILE.py:Class')
    add_inputs(p)
    g = p.add_argument_group('a command: {} is the item, {key} a field of it')
    g.add_argument('--creates', metavar='PATH', help='file the command leaves, e.g. out/{}.txt: an item is done '
                   'only if it exists')
    g.add_argument('--cwd', metavar='DIR', help='folder to run it in, on every server (default: this one)')
    g = p.add_argument_group('or a Python class')
    g.add_argument('--worker', metavar='FILE.py:Class', help='a farmkit.FarmWorker (also module:Class)')
    g.add_argument('--arg', action='append', metavar='KEY=VALUE', help='an argument of its setup() (repeatable; JSON or text)')
    g.add_argument('--args', metavar='FILE.json', help='the same from a file')
    p.add_argument('--version-file', nargs='+', metavar='FILE', help='files the results depend on, besides that of '
                   'the class: servers where they differ are refused')
    p.add_argument('--max-errors', type=int, default=2, metavar='N', help='errors before an item is given up (default 2)')
    p.add_argument('--max-deaths', type=int, default=3, metavar='N', help='the same for workers that die (default 3)')
    p.add_argument('--row-order', choices=ROW_ORDERS, default='given')
    p.add_argument('--start', choices=STARTS, default='sequential', help='where workers start in a row')

    p = add('run', cmd_run, 'work on a farm with this server, until everything is finished; also resumes')
    p.add_argument('--workers', type=_workers, default='auto', metavar='N', help='default: auto, as many as the memory allows')
    p.add_argument('--margin-gb', type=float, metavar='GB', help='auto: memory to leave free (default: 10%%)')
    p.add_argument('--max-workers', type=int, metavar='N', help='auto: at most this many (default: one per CPU)')
    p.add_argument('--name', help='name of this server (default: its host name)')
    p.add_argument('--only', nargs='+', metavar='ROW', help='only these rows here (names or patterns)')
    p.add_argument('--retry-failed', action='store_true', help='try again what was given up')
    p.add_argument('--revalidate', action='store_true', help='first compute again what is finished but not usable any more')
    p.add_argument('--new-version', action='store_true', help='go on although the code changed (no other server may be running)')
    p.add_argument('--detach', action='store_true', help='in the background, with a log file')
    p.add_argument('--worker', metavar='FILE.py:Class', help='where the class is, if not where the farm was created')

    p = add('check', cmd_check, 'show the progress')
    p.add_argument('--running', action='store_true', help='also what each worker is doing')
    p.add_argument('--failed', action='store_true', help='all that was given up, not only the first 20')
    p.add_argument('--json', action='store_true', help='everything, as JSON')

    p = add('stop', cmd_stop, 'stop the servers once their running items are done')
    p.add_argument('--now', action='store_true', help='abandon the running items (they start over later)')
    p.add_argument('--server', metavar='NAME', help='only this one')
    p.add_argument('--wait', action='store_true', help='return when they have stopped')

    p = add('extend', cmd_extend, 'add items to a farm, also while servers are running')
    add_inputs(p)

    what = 'row names, patterns, or NAME[INDEX]'
    p = add('reserve', cmd_reserve, 'keep items from being computed here: another machine does them')
    p.add_argument('owner', help='any name for that machine')
    p.add_argument('units', nargs='+', metavar='ITEM', help=what)
    p = add('release', cmd_release, 'give back what was reserved')
    p.add_argument('owner')
    p.add_argument('units', nargs='*', metavar='ITEM', help=f'only these: {what}')
    p = add('adopt', cmd_adopt, 'take over results computed elsewhere, if they are usable')
    p.add_argument('units', nargs='*', metavar='ITEM', help=what)
    p.add_argument('--owner', help='all that this one has reserved')
    p.add_argument('--worker', metavar='FILE.py:Class', help='as for run')
    return ap


def main(argv: list[str] | None = None) -> int:
    argv = sys.argv[1:] if argv is None else list(argv)
    command = []
    if argv[:1] == ['create'] and '--' in argv:         # all that follows is the command, as it is
        i = argv.index('--')
        argv, command = argv[:i], argv[i + 1:]
        if not command:
            print('farmkit: nothing after --', file=sys.stderr)
            return 2
    a = parser().parse_args(argv)
    a.command = command
    try:
        return a.func(a)
    except (Stop, OSError, RuntimeError, TypeError, ValueError) as e:
        if os.environ.get('FARMKIT_DEBUG'):
            raise
        print(f'farmkit: {e}', file=sys.stderr)
        return 2
    except KeyboardInterrupt:
        return 130
