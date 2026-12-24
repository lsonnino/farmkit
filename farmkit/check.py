"""Progress of a farm, from its folder alone: no user code needed (DESIGN.md, 10.3)."""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor

from .folder import READERS, STEP, FarmFolder

SILENT_S = 90.0             # no heartbeat for this long: shown as "crashed?"


def hms(s) -> str:
    if s is None:
        return '-'
    if s < 60:
        return f'{s:.0f} s' if s >= 10 else f'{s:.1f} s'
    if s < 3600:
        return f'{s // 60:.0f} min'
    if s < 48 * 3600:
        return f'{s // 3600:.0f} h {s % 3600 // 60:02.0f} min'
    return f'{s / 86400:.1f} days'


def status(folder: FarmFolder) -> dict:
    """Everything check shows, as plain data."""
    settings = folder.settings()
    max_e, max_d = settings['limits']['max_errors'], settings['limits']['max_deaths']
    servers = folder.servers()
    live = {n: s['token'] for n, s in servers.items() if s['alive']}

    def given_up(p):
        return p.get('errors', 0) >= max_e or p.get('deaths', 0) >= max_d

    step = settings.get('done_step', False)
    groups, rows, running, failed = {}, [], [], []
    by_unit = {}                                    # (row, index) -> (server, status entry)
    for n, s in servers.items():
        if s['alive']:
            for r in s['status'].get('running', []):
                by_unit[(r['row'], r['index'])] = (n, r)
    inputs = folder.rows()
    snap = folder.snapshot(inputs)
    claimed = [(row.id, i) for row in inputs for i in snap[row.id][1] - snap[row.id][0]]
    with ThreadPoolExecutor(READERS) as pool:
        owners = dict(zip(claimed, pool.map(lambda c: folder.claim_owner(*c), claimed)))
    reserved = {}                                   # owner -> number of units
    for row in inputs:
        done, claims, problems = snap[row.id]
        claims = claims - done
        run_here, away = set(), set()
        for i in claims:
            o = owners[row.id, i]
            if o.get('reserved'):
                away.add(i)
                reserved[o['reserved']] = reserved.get(o['reserved'], 0) + 1
            elif o and live.get(o.get('server')) == o.get('server_token'):
                run_here.add(i)
                srv, entry = by_unit.get((row.name, i), (o.get('server'), {}))
                running.append({'row': row.name, 'index': _public(i), 'server': srv,
                                'seconds': entry.get('seconds'), 'report': entry.get('report'), 'gb': entry.get('gb')})
        problems = {i: p for i, p in problems.items() if i not in done and i not in away}
        gave_up = {i for i, p in problems.items() if given_up(p)}
        failing = set(problems) - gave_up
        for i in sorted(gave_up):
            p = problems[i]
            failed.append({'row': row.name, 'index': _public(i), 'last': p.get('last', ''),
                           'errors': p.get('errors', 0), 'deaths': p.get('deaths', 0),
                           'server': p.get('server'), 'time': p.get('time'),
                           'path': folder.problem_path(row.id, i)})
        state = 'done' if STEP in done else 'running' if STEP in run_here else \
            'given up' if STEP in gave_up else 'blocked' if gave_up else 'waiting'
        for x in (done, run_here, gave_up, failing):
            x.discard(STEP)                         # (the counts below are about items)
        g = groups.setdefault(row.group or '', dict.fromkeys(
            ('total', 'done', 'running', 'pending', 'retrying', 'given_up', 'reserved', 'steps',
             'steps_done', 'cost_left'), 0))
        n = len(row)
        g['steps'] += step
        g['steps_done'] += step and state == 'done'
        g['cost_left'] += sum(x.get('cost', 1.0) for i, x in enumerate(row.items)
                              if i not in done and i not in gave_up and i not in away)
        g['reserved'] += len(away)
        g['total'] += n
        g['done'] += len(done)
        g['running'] += len(run_here)
        g['given_up'] += len(gave_up)
        g['retrying'] += len(failing - run_here)
        g['pending'] += n - len(done) - len(run_here) - len(gave_up) - len(failing - run_here) \
            - len(away)
        if len(done) < n or (step and state != 'done'):
            rows.append({'name': row.name, 'group': row.group, 'items': n, 'done': len(done),
                         'running': len(run_here), 'given_up': len(gave_up), 'reserved': len(away),
                         'step': state if step else None})
    # units too large for every server running
    limits = [s['status'].get('limit_gb') for s in servers.values() if s['alive']]
    large = []
    if limits and None not in limits:
        large = [{'row': row.name, 'index': i, 'mem_gb': x['mem_gb']} for row in inputs
                 for i, x in enumerate(row.items)
                 if x.get('mem_gb', 0) > max(limits) and i not in snap[row.id][0]
                 and not owners.get((row.id, i), {}).get('reserved')]
    # time left: time per cost of finished items (all servers) x the cost left / busy workers
    stats = {}
    for s in servers.values():
        for grp, x in s['status'].get('stats', {}).items():
            t = stats.setdefault(grp, [0, 0.0, 0.0])
            t[0] += x.get('units', 0)
            t[1] += x.get('seconds', 0.0)
            t[2] += x.get('cost', 0.0)
    busy = len(running)
    for grp, g in groups.items():
        units, seconds, cost = stats.get(grp, (0, 0.0, 0.0))
        g['average_s'] = seconds / units if units else None
        g['left_s'] = g['cost_left'] * seconds / cost / busy if busy and cost else None
    return {'folder': folder.path, 'settings': settings, 'groups': groups, 'rows': rows,
            'servers': servers, 'running': running, 'given_up': failed, 'too_large': large,
            'reserved': reserved}


def _public(index: int):
    return 'done()' if index == STEP else index


def _unit(st: dict, row: str, index) -> str:
    if index == 'done()':
        return f'{row} done()'
    return row if _single(st, row) else f'{row}[{index}]'


def report(st: dict, show_running: bool = False, show_failed: bool = False,
           max_list: int = 20) -> str:
    """The text check prints."""
    out = [st['folder']]
    groups = st['groups']
    tot = {k: sum(g[k] for g in groups.values()) for k in
           ('total', 'done', 'running', 'pending', 'retrying', 'given_up', 'steps', 'steps_done')}
    finished = tot['done'] == tot['total'] and tot['steps_done'] == tot['steps']
    if finished:
        out.append(f'\nAll {tot["total"]} units are done.')
    named = [k for k in groups if k]
    table = [('', 'done', 'running', 'pending', 'retrying', 'given up', 'per unit', 'time left')]
    for name in (sorted(groups, key=str) if named else ['']):
        g = groups[name]
        table.append((name or 'all', f'{g["done"]}/{g["total"]}', g['running'] or '-',
                      g['pending'] or '-', g['retrying'] or '-', g['given_up'] or '-',
                      hms(g['average_s']), hms(g['left_s'])))
    if not finished:
        out.append('\nUnits')
        out += _table(table)
        multi = [r for r in st['rows'] if r['items'] > 1 or r['step']]
        if multi:
            out.append('\nRows not finished')
            rt = [('', 'items done', 'running', 'given up') + (('done()',) if tot['steps'] else ())]
            for r in multi[:max_list]:
                rt.append((r['name'], f'{r["done"]}/{r["items"]}', r['running'] or '-',
                           r['given_up'] or '-') + ((r['step'],) if tot['steps'] else ()))
            out += _table(rt)
            if len(multi) > max_list:
                out.append(f'  ... {len(multi) - max_list} more')

    servers = st['servers']
    out.append(f'\nServers: {sum(s["alive"] for s in servers.values())} running')
    for n, s in servers.items():
        stt = s['status']
        if s['alive'] and s['beat'] is not None and s['beat'] > SILENT_S:
            text = f'NO SIGN OF LIFE for {hms(s["beat"])}: crashed? Its units are taken over ' \
                   f'once it is silent for 5 min'
        elif s['alive']:
            text = f'{len(stt.get("running", []))} of {stt.get("workers", "?")} workers busy, ' \
                   f'{stt.get("done_here", 0)} done here, {stt.get("state", "starting")}'
            why = {'memory': 'no more: memory', 'measuring': 'more once it is known how much '
                   'memory they need'}.get(stt.get('held'))
            if stt.get('auto'):
                if stt.get('capped_by'):
                    why = f'at most {stt["target"]} until the units of {stt["capped_by"]} are finished'
                text += f' (automatic{"; " + why if why else ""}), {stt["free_gb"]:.1f} of ' \
                        f'{stt["total_gb"]:.0f} GB free'
            elif stt.get('target', 0) < stt.get('asked', 0):
                text += f' (started with {stt["asked"]} workers; lowered after workers died)'
        elif s['beat'] is not None:
            text = 'GONE without stopping; the others take its units over'
        else:
            text = f'{stt.get("state", "?")} ({stt.get("time", "?")})'
        out.append(f'  {n}: {text}')

    if show_running and st['running']:
        out.append('\nRunning')
        rt = [('', 'server', 'for', 'memory', 'progress')]
        for r in sorted(st['running'], key=lambda r: -(r['seconds'] or 0))[:max_list]:
            unit = _unit(st, r['row'], r['index'])
            rt.append((unit, r['server'] or '?', hms(r['seconds']),
                       f'{r["gb"]:.1f} GB' if r.get('gb') is not None else '-', r['report'] or ''))
        out += _table(rt)

    if st['reserved']:
        out.append('\nReserved, computed elsewhere (then adopt or release them)')
        out += [f'  {owner}: {n} unit(s)' for owner, n in sorted(st['reserved'].items())]

    if st['too_large']:
        out.append(f'\nNEED A LARGER SERVER: {len(st["too_large"])}')
        out += [f'  {_unit(st, x["row"], x["index"])}: {x["mem_gb"]:.0f} GB'
                for x in st['too_large'][:max_list]]

    failed = st['given_up']
    if failed:
        out.append(f'\nGIVEN UP: {len(failed)} (run(retry_failed=True) tries them again)')
        for f in failed[: len(failed) if show_failed else max_list]:
            lines = [x for x in f['last'].strip().splitlines() if x.strip()] or ['?']
            unit = _unit(st, f['row'], f['index'])
            out.append(f'  {unit} on {f["server"]}, {f["time"]}: {lines[-1].strip()}')
            out.append(f'      details: {f["path"]}')
        if not show_failed and len(failed) > max_list:
            out.append(f'  ... {len(failed) - max_list} more')
    ready = any(r['step'] == 'waiting' and r['done'] == r['items'] for r in st['rows'])
    if (tot['pending'] or tot['retrying'] or ready) and not any(s['alive'] for s in servers.values()):
        out.append('\nNothing is running: Farm(folder).run(Worker) continues.')
    return '\n'.join(out)


def _single(st, row_name) -> bool:
    return not any(r['name'] == row_name and r['items'] > 1 for r in st['rows'])


def _table(rows) -> list[str]:
    widths = [max(len(str(r[i])) for r in rows) for i in range(len(rows[0]))]
    out = []
    for r in rows:
        cells = [f'{str(v):<{w}}' if i in (0, len(r) - 1) else f'{str(v):>{w}}'
                 for i, (v, w) in enumerate(zip(r, widths))]
        out.append(('  ' + '  '.join(cells)).rstrip())
    return out
