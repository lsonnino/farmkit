"""Work done elsewhere, on machines that cannot see the folder (DESIGN.md, 10.4).

A reservation is a claim without a server: it carries the name of its owner instead of a
server's token, and never goes stale."""
from __future__ import annotations

import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field

from . import fs, version
from .bulk import validate_all
from .folder import CLAIMS, DONE, READERS, FarmFolder
from .worker import FarmWorker


@dataclass
class Adopted:
    """What adopt() did, as (row name, index) pairs."""
    adopted: list = field(default_factory=list)     # valid: done now
    already: list = field(default_factory=list)     # were done before
    refused: dict = field(default_factory=dict)     # unit -> why; still to be computed


def _name(units):
    return [(row.name, i) for row, i in units]


def reserve(folder: FarmFolder, which, owner: str) -> list:
    if not isinstance(owner, str) or not owner.strip():
        raise ValueError(f'the owner must be a name, not {owner!r}')
    units = folder.units(which)
    rows = {row.id for row, _i in units}
    done = {rid: folder.done_in(rid) for rid in rows}

    def claim(unit):
        row, i = unit
        if i in done[row.id]:
            return None
        path = folder.claim_path(row.id, i)
        return fs.create_owned(path, reserved=owner) or (
            'before' if fs.read_owner(path).get('reserved') == owner else None)
    with ThreadPoolExecutor(READERS) as pool:
        tokens = list(pool.map(claim, units))
        # Some may have been finished since we looked: nobody can be computing them now.
        list(pool.map(lambda rid: fs.see_changes(folder.p(DONE, rid)), rows))
        done = {rid: folder.done_in(rid) for rid in rows}
        for (row, i), token in zip(units, tokens):
            if token and i in done[row.id] and token != 'before':
                folder.unclaim(row.id, i, token)
    return _name((row, i) for (row, i), token in zip(units, tokens) if token and i not in done[row.id])


def reserved(folder: FarmFolder, owner: str | None = None) -> list:
    """[(RowSpec, index, claim record)] of what an owner (default: anybody) has reserved."""
    fs.see_changes(folder.p(CLAIMS))
    units = [(row, i) for row in folder.rows() for i in sorted(folder.claims_in(row.id))]
    with ThreadPoolExecutor(READERS) as pool:
        owners = pool.map(lambda u: folder.claim_owner(u[0].id, u[1]), units)
        return [(row, i, o) for (row, i), o in zip(units, owners)
                if o.get('reserved') and owner in (None, o['reserved'])]


def release(folder: FarmFolder, owner: str, which=None) -> list:
    held = reserved(folder, owner)
    if which is not None:
        units = {(row.id, i) for row, i in folder.units(which)}
        held = [x for x in held if (x[0].id, x[1]) in units]
    with ThreadPoolExecutor(READERS) as pool:
        gone = pool.map(lambda x: folder.unclaim(x[0].id, x[1], x[2]['token']), held)
        return _name((row, i) for (row, i, _o), ok in zip(held, gone) if ok)


def adopt(folder: FarmFolder, which, cls, workers: int) -> Adopted:
    if cls.validate is FarmWorker.validate:
        raise ValueError(f'{cls.__qualname__} has no validate(): nothing could tell which results '
                         f'are usable')
    saved = folder.settings()['version']
    diff = version.differences(cls, saved)
    if diff:
        raise RuntimeError(f'the code is not the one of this farm: {", ".join(diff)}')
    out, units = Adopted(), folder.units(which)
    done = {rid: folder.done_in(rid) for rid in {row.id for row, _i in units}}
    out.already = _name((row, i) for row, i in units if i in done[row.id])
    units = [(row, i) for row, i in units if i not in done[row.id]]
    verdicts = validate_all(cls, folder.args(), saved,
                            [(row.name, i, row.items[i]['value']) for row, i in units], workers,
                            folder=folder.path)

    def settle(x):
        (row, i), (state, why) = x
        if state != 'ok':
            return why
        o = folder.claim_owner(row.id, i)
        if o and not o.get('reserved'):
            return f'it is being computed by server {o.get("server")}'
        token = o.get('token') or fs.create_owned(folder.claim_path(row.id, i), reserved='adopt()')
        if token is None:
            return 'another server has just started it'
        folder.mark_done(row.id, i, server=None, adopted=o.get('reserved') or True,
                         time=time.strftime('%Y-%m-%d %H:%M:%S'))
        folder.clear_problem(row.id, i)
        folder.unclaim(row.id, i, token)
        return None
    with ThreadPoolExecutor(READERS) as pool:
        for unit, why in zip(_name(units), pool.map(settle, zip(units, verdicts))):
            if why is None:
                out.adopted.append(unit)
            else:
                out.refused[unit] = why
    return out
