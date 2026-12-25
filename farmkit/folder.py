"""The farm folder: what farmkit keeps on the shared volume (DESIGN.md, sections 3 and 6).

    <folder>/
      farm.json                      settings fixed at create
      args.json                      arguments of FarmWorker.setup()
      inputs/0001.json ...           input generations, append-only
      create.lock/, extend.lock/, version.lock/   held for a moment while those change
      servers/<server>.lock/         a running server (owned folder, heartbeat)
      servers/<server>.json          what it is doing, for check
      claims/<row>/<index>/          one owned folder per unit being computed, or reserved
      done/<row>/<index>             finished items (small JSON: seconds, server, time)
      <any>/<row>/row                the same records for the row's done step
      problems/<row>/<index>.json    deaths and errors of a unit
      stop/ALL.json, stop/<server>.json   stop requests
      logs/<server>-<time>.log       output of detached servers

``<row>`` is a row's file-safe id (row_id), ``<index>`` an item's position in its row.
Nothing here runs user code: check and stop need only this module.
"""
from __future__ import annotations

import contextlib
import fnmatch
import hashlib
import json
import math
import os
import re
import socket
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from typing import Any

from . import fs

FARM = 'farm.json'
ARGS = 'args.json'
INPUTS = 'inputs'
SERVERS = 'servers'
CLAIMS = 'claims'
DONE = 'done'
PROBLEMS = 'problems'
STOP = 'stop'
LOGS = 'logs'
ALL = 'ALL'                     # stop request for every server

ROW_ORDERS = ('given', 'smallest', 'largest', 'few_first')     # DESIGN.md, 7.2
STARTS = ('sequential', 'spread')

STEP = -1                       # "index" of a row's done step; its files are named 'row'

READERS = 16                    # parallel reads: on a busy shared volume each one waits long


# ------------------------------------------------------------------------------ inputs
@dataclass(frozen=True)
class Item:
    """An item with metadata. A plain value is the same as ``Item(value)``.

    ``value`` must survive JSON: run() receives it as decoded from the folder (tuples come
    back as lists, dict keys as strings)."""
    value: Any
    cost: float = 1.0               # relative amount of work (ordering, time estimates)
    mem_gb: float | None = None     # prior estimate of peak memory (automatic workers)


@dataclass
class Row:
    """Items that belong together, in order (e.g. the kernels of one benchmark)."""
    items: list
    name: str | None = None         # unique in the farm; default: a hash of the items
    group: str | None = None        # for check, time estimates and memory learning


@dataclass(frozen=True)
class RowSpec:
    """A row as stored in the folder."""
    name: str
    id: str                         # file-safe; unique in what FarmFolder.rows() returns
    group: str | None
    items: tuple                    # of dicts: value, cost, mem_gb
    generation: int = 1

    def __len__(self):
        return len(self.items)

    @property
    def cost(self) -> float:
        return sum(x.get('cost', 1.0) for x in self.items)


def canonical(obj) -> str:
    """Canonical JSON: the same text for the same value, on every server."""
    return json.dumps(obj, sort_keys=True, separators=(',', ':'), ensure_ascii=False,
                      allow_nan=False)


def short_hash(text: str, n: int = 12) -> str:
    return hashlib.sha256(text.encode()).hexdigest()[:n]


def default_name(values: list) -> str:
    """Name of a row given without one: a lone short string or number names itself (so that
    check shows 'bfs', not a hash); anything else is named by a hash of its content."""
    if len(values) == 1:
        v = values[0]
        if isinstance(v, (str, int, float)) and not isinstance(v, bool):
            text = str(v)
            if text and len(text) <= 100 and text.isprintable():
                return text
    return short_hash(canonical(values))


def row_id(name: str, taken=()) -> str:
    """A row's folder name: its name made file-safe, plus a hash of the exact name, for names
    that look alike after cleaning. The hash is short: among 100 000 names that differ only after
    80 characters, two are likely to share it. ``taken``: the ids of the rows before this one; if
    it is among them, it gets a longer hash."""
    safe = re.sub(r'[^A-Za-z0-9._-]+', '_', name).strip('._')[:80] or 'row'
    return next(x for n in (8, 16, 32, 64) if (x := f'{safe}-{short_hash(name, n)}') not in taken)


def matches(name: str, pattern: str) -> bool:
    """Whether a row's name is this one, or fits a shell-style pattern."""
    return name == pattern or fnmatch.fnmatchcase(name, pattern)


def unit_name(index: int) -> str:
    return 'row' if index == STEP else f'{index:06d}'


def _item_record(x, where: str) -> dict:
    item = x if isinstance(x, Item) else Item(x)
    try:
        canonical(item.value)
    except (TypeError, ValueError) as e:
        raise TypeError(f'{where}: the value is not JSON-serialisable ({e})') from None
    if not (isinstance(item.cost, (int, float)) and math.isfinite(item.cost) and item.cost > 0):
        raise ValueError(f'{where}: cost must be a positive number, not {item.cost!r}')
    if item.mem_gb is not None and not (isinstance(item.mem_gb, (int, float))
                                        and math.isfinite(item.mem_gb) and item.mem_gb > 0):
        raise ValueError(f'{where}: mem_gb must be a positive number or None, not {item.mem_gb!r}')
    rec = {'value': item.value}
    if item.cost != 1.0:
        rec['cost'] = float(item.cost)
    if item.mem_gb is not None:
        rec['mem_gb'] = float(item.mem_gb)
    return rec


def normalize_inputs(inputs, generation: int = 1, taken: set | None = None) -> list[RowSpec]:
    """Turn what the user gives into rows, checking everything before anything is written.

    - a list of values (or Items): flat inputs, every item a row of its own;
    - a list of Rows: rows with optional names and groups;
    - a dict {name: list of items}: named rows.
    A plain list of lists is flat (each inner list is one item's value): use a dict or Rows
    for rows. ``taken``: names already in the farm (extend)."""
    if isinstance(inputs, dict):
        rows = [Row(list(items) if isinstance(items, (list, tuple)) else items, name=name)
                for name, items in inputs.items()]
    elif isinstance(inputs, (list, tuple)):
        n_rows = sum(isinstance(x, Row) for x in inputs)
        if n_rows and n_rows != len(inputs):
            raise TypeError('inputs mix Row objects and plain items: use only one kind')
        rows = list(inputs) if n_rows else [Row([x]) for x in inputs]
    else:
        raise TypeError(f'inputs must be a list or a dict, not {type(inputs).__name__}')
    if not rows:
        raise ValueError('inputs are empty')
    out, names = [], set(taken or ())
    for i, row in enumerate(rows):
        if not isinstance(row.items, (list, tuple)) or not row.items:
            raise ValueError(f'row {row.name or i}: needs a non-empty list of items')
        where = f'row {row.name!r}' if row.name is not None else f'item {i}'
        items = tuple(_item_record(x, f'{where}, item {j}' if len(row.items) > 1 else where)
                      for j, x in enumerate(row.items))
        if row.name is None:
            name = default_name([x['value'] for x in items])
        elif isinstance(row.name, str) and row.name:
            name = row.name
        else:
            raise TypeError(f'row {i}: the name must be a non-empty string, not {row.name!r}')
        if row.group is not None and not isinstance(row.group, str):
            raise TypeError(f'row {name!r}: the group must be a string')
        if name in (taken or ()):
            raise ValueError(f'the farm already has a row {name!r}: rows cannot change, only be '
                             f'added (under another name)')
        if name in names:
            raise ValueError(f'two rows are named {name!r}' + (
                ' (rows without a name are named by a hash of their items: are two of them '
                'identical?)' if row.name is None else ''))
        names.add(name)
        out.append(RowSpec(name, row_id(name), row.group, items, generation))
    return out


# ------------------------------------------------------------------------------ folder
class FarmFolder:
    """Paths and records of one farm folder. Cheap to create; reads go to the volume."""

    def __init__(self, path: str):
        self.path = os.path.realpath(path)      # the same on every server, links or not
        self._rows = None                       # (generation files seen, rows)

    def p(self, *parts) -> str:
        return os.path.join(self.path, *parts)

    # -- settings ---------------------------------------------------------------------- #

    def exists(self) -> bool:
        return os.path.exists(self.p(FARM))

    def settings(self) -> dict:
        s = fs.read_json(self.p(FARM))
        if not s:
            raise FileNotFoundError(f'{self.path} is not a farm (no {FARM}): Farm.create() it first')
        return s

    def args(self) -> dict:
        return fs.read_json(self.p(ARGS), {})

    def write_new(self, settings: dict, args: dict, rows: list[RowSpec]) -> None:
        """Write a new farm. Refuses a folder that already holds one. farm.json comes last:
        a folder without it is not a farm, whatever else it holds."""
        os.makedirs(self.path, exist_ok=True)
        with fs.DirLock(self.p('create.lock'), what=f'the creation of {self.path}'):
            if self.exists():
                raise FileExistsError(f'{self.path} already holds a farm')
            fs.write_json(self.p(ARGS), args)
            self._write_generation(1, rows)
            fs.write_json(self.p(FARM), settings)

    def _write_generation(self, n: int, rows: list[RowSpec]) -> None:
        fs.write_json(self.p(INPUTS, f'{n:04d}.json'), {
            'generation': n,
            'rows': [{'name': r.name, 'group': r.group, 'items': list(r.items)} for r in rows]},
            indent=None)

    def write_settings(self, settings: dict) -> None:
        fs.write_json(self.p(FARM), settings)

    def add_rows(self, inputs) -> list[RowSpec]:
        """Append a generation of inputs. Running servers find it when they look again."""
        with fs.DirLock(self.p('extend.lock'), what=f'the inputs of {self.path}'):
            fs.see_changes(self.p(INPUTS))
            old = self.rows()
            n = 1 + max(r.generation for r in old)
            rows = normalize_inputs(inputs, n, {r.name for r in old})
            self._write_generation(n, rows)
        return rows

    def rows(self) -> list[RowSpec]:
        """All rows, generation by generation, in the order given. The same list, and the same
        objects, as before unless there are new ones."""
        try:
            files = sorted(f for f in os.listdir(self.p(INPUTS)) if re.fullmatch(r'\d{4,}\.json', f))
        except FileNotFoundError:
            files = []
        known, rows = self._rows or ([], [])
        if known == files and rows:
            return rows
        if files[:len(known)] != known:
            raise OSError(f'inputs are missing from {self.p(INPUTS)}')
        rows = list(rows)
        ids = {r.id for r in rows}
        for f in files[len(known):]:
            data = fs.read_json(self.p(INPUTS, f))
            if data is None:
                raise OSError(f'cannot read {self.p(INPUTS, f)}')
            for r in data['rows']:
                # (the same on every server: all read the same rows in the same order)
                rows.append(RowSpec(r['name'], row_id(r['name'], ids), r.get('group'),
                                    tuple(r['items']), data['generation']))
                ids.add(rows[-1].id)
        self._rows = (files, rows)
        return rows

    def units(self, which) -> list[tuple[RowSpec, int]]:
        """The items meant by a list of row names, shell-style patterns, and (row name, index)
        pairs. Refuses what is not in the farm."""
        out = {}
        for x in [which] if isinstance(which, str) else which:
            if isinstance(x, str):
                found = [(r, i) for r in self.rows() if matches(r.name, x) for i in range(len(r))]
            elif isinstance(x, (tuple, list)) and len(x) == 2 and type(x[1]) is int:
                found = [(r, x[1]) for r in self.rows() if r.name == x[0] and 0 <= x[1] < len(r)]
            else:
                raise TypeError(f'give row names, patterns or (row name, index) pairs, not {x!r}')
            if not found:
                raise ValueError(f'the farm has no {x!r}')
            out.update({(r.id, i): (r, i) for r, i in found})
        return list(out.values())

    # -- done ---------------------------------------------------------------------------- #

    def done_path(self, rid: str, index: int) -> str:
        return self.p(DONE, rid, unit_name(index))

    def mark_done(self, rid: str, index: int, **info) -> None:
        fs.write_json(self.done_path(rid, index), info, indent=None)

    def is_done(self, rid: str, index: int) -> bool:
        return os.path.exists(self.done_path(rid, index))

    def done_in(self, rid: str) -> set[int]:
        return _indices(self.p(DONE, rid))

    def clear_done(self, rid: str, index: int) -> None:
        with contextlib.suppress(FileNotFoundError):
            os.remove(self.done_path(rid, index))

    # -- claims -------------------------------------------------------------------------- #

    def claim_path(self, rid: str, index: int) -> str:
        return self.p(CLAIMS, rid, unit_name(index))

    def claim(self, rid: str, index: int, server: str, server_token: str) -> str | None:
        """Claim a unit for a server. Returns the claim's token, or None if it is taken."""
        return fs.create_owned(self.claim_path(rid, index), server=server, server_token=server_token)

    def unclaim(self, rid: str, index: int, token: str | None) -> bool:
        return fs.remove_owned(self.claim_path(rid, index), token)

    def claims_in(self, rid: str) -> set[int]:
        return _indices(self.p(CLAIMS, rid))

    def claim_owner(self, rid: str, index: int) -> dict:
        return fs.read_owner(self.claim_path(rid, index))

    def claim_is_dead(self, rid: str, index: int, idle_token: str | None = None,
                      stale_s: float = fs.STALE_S, owner: dict | None = None):
        """``(claim token, dead)``. A claim is worth what its server's lock is worth: dead
        when that lock is stale, gone, or held under another token (the server restarted).
        ``idle_token``: the caller's own server token, for its claims that no worker of its
        holds (left behind when an error interrupted it). ``owner``: its record, if just read.
        A reserved unit (away.py) has no server: never dead."""
        o = owner or self.claim_owner(rid, index)
        if not o:
            return None, False                  # released meanwhile
        if o.get('reserved'):
            return o.get('token'), False
        if idle_token is not None and o.get('server_token') == idle_token:
            return o.get('token'), True
        lock = self.p(SERVERS, f"{o.get('server', '?')}.lock")

        def dead():
            return fs.read_owner(lock, strict=True).get('token') != o.get('server_token') \
                or fs.is_stale(lock, stale_s)
        try:
            if not dead():
                return o.get('token'), False
            # Look again: a server that has just started may not be visible here yet.
            fs.see_changes(self.p(SERVERS))
            return o.get('token'), dead()
        except OSError:
            return o.get('token'), False        # the volume does not answer: not dead

    # -- problems ------------------------------------------------------------------------ #

    def problem_path(self, rid: str, index: int) -> str:
        return self.p(PROBLEMS, rid, unit_name(index) + '.json')

    def problem(self, rid: str, index: int) -> dict:
        return fs.read_json(self.problem_path(rid, index), {})

    def add_problem(self, rid: str, index: int, kind: str, text: str, server: str,
                    invalid: bool = False) -> dict:
        """Count one more 'deaths' or 'errors' of a unit. Only the holder of its claim (or
        of its row's done step) does this, so updates do not race. Returns the new record.
        ``invalid``: the error is a finished item found unusable; such a record outlives the
        item's next success, so that finishing and being refused cannot go on forever."""
        assert kind in ('deaths', 'errors')
        o = self.problem(rid, index)
        o[kind] = o.get(kind, 0) + 1
        if invalid:
            o['invalid'] = o.get('invalid', 0) + 1
        o.update(last=text[-4000:], server=server, time=time.strftime('%Y-%m-%d %H:%M:%S'))
        fs.write_json(self.problem_path(rid, index), o)
        return o

    def clear_problem(self, rid: str, index: int) -> None:
        with contextlib.suppress(FileNotFoundError):
            os.remove(self.problem_path(rid, index))

    def problems_in(self, rid: str) -> set[int]:
        return _indices(self.p(PROBLEMS, rid), suffix='.json')

    # -- everything at once ---------------------------------------------------------------- #

    def snapshot(self, rows) -> dict:
        """{row id: (done, claims, problems)}: two sets of indices, and {index: record}.

        One listing per kind tells which rows have anything at all; only those are read,
        several at a time. So the cost follows the rows being worked on, not all rows."""
        def names(kind):
            try:
                return set(os.listdir(self.p(kind)))
            except FileNotFoundError:
                return set()
        # Claims before done markers: a unit finished in between then looks taken, not free.
        claims_of, done_of, problems_of = names(CLAIMS), names(DONE), names(PROBLEMS)

        def read(row):
            rid = row.id
            claims = self.claims_in(rid) if rid in claims_of else set()
            done = {i for i in self.done_in(rid) if i < len(row)} if rid in done_of else set()
            problems = {i: self.problem(rid, i) for i in self.problems_in(rid)} \
                if rid in problems_of else {}
            return rid, (done, claims, problems)
        some = claims_of | done_of | problems_of
        out = {r.id: (set(), set(), {}) for r in rows if r.id not in some}
        busy = [r for r in rows if r.id in some]
        if len(busy) > 1:
            with ThreadPoolExecutor(min(READERS, len(busy))) as pool:
                out.update(pool.map(read, busy))
        else:
            out.update(map(read, busy))
        return out

    # -- stop requests --------------------------------------------------------------------- #

    def request_stop(self, server: str | None, now: bool) -> None:
        fs.write_json(self.p(STOP, f'{server or ALL}.json'),
                      {'mode': 'now' if now else 'drain', 'by': socket.gethostname(),
                       'time': time.strftime('%Y-%m-%d %H:%M:%S')})

    def stop_request(self, server: str, since: float) -> str | None:
        """None, 'drain' or 'now': requests for this server (or all) made after ``since``,
        a time on the volume's clock."""
        mode = None
        for who in (ALL, server):
            path = self.p(STOP, f'{who}.json')
            try:
                if os.stat(path).st_mtime < since:
                    continue
            except FileNotFoundError:
                continue
            now = (fs.read_json(path) or {}).get('mode') == 'now'
            mode = 'now' if now or mode == 'now' else 'drain'
        return mode

    # -- servers --------------------------------------------------------------------------- #

    def server_lock(self, name: str, **kw) -> fs.DirLock:
        return fs.DirLock(self.p(SERVERS, f'{name}.lock'), what=f'server {name}', server=name, **kw)

    def write_status(self, name: str, status: dict) -> None:
        fs.write_json(self.p(SERVERS, f'{name}.json'), status)

    def servers(self) -> dict:
        """{name: {'status': its last status, 'beat': seconds since its heartbeat or None,
        'alive': whether its lock is held by a live owner}}"""
        folder = self.p(SERVERS)
        try:
            names = os.listdir(folder)
        except FileNotFoundError:
            return {}
        out = {}
        for n in names:
            if n.endswith('.json'):
                out.setdefault(n[:-5], {'status': {}, 'beat': None, 'alive': False})['status'] = \
                    fs.read_json(os.path.join(folder, n), {})
        now = fs.fs_now(folder) if any(n.endswith('.lock') for n in names) else None
        for n in names:
            if n.endswith('.lock'):
                path = os.path.join(folder, n)
                beat = fs.heartbeat_age(path, now)
                if beat is None:
                    continue
                entry = out.setdefault(n[:-5], {'status': {}, 'beat': None, 'alive': False})
                entry['beat'] = beat
                entry['alive'] = not fs.is_stale(path, now=now)
                entry['token'] = fs.read_owner(path).get('token')
        return dict(sorted(out.items()))


def _indices(folder: str, suffix: str = '') -> set[int]:
    try:
        names = os.listdir(folder)
    except (FileNotFoundError, NotADirectoryError):
        return set()
    out = set()
    for n in names:
        if suffix:
            if not n.endswith(suffix):
                continue
            n = n[:-len(suffix)]
        if n.isdigit():
            out.add(int(n))
        elif n == unit_name(STEP):
            out.add(STEP)
    return out


def server_name(name: str | None) -> str:
    """A server name usable as a file name (default: the host name)."""
    name = name or socket.gethostname()
    clean = re.sub(r'[^A-Za-z0-9._-]+', '_', name).strip('._')
    if not clean or clean == ALL:
        raise ValueError(f'{name!r} cannot be a server name')
    return clean[:100]
