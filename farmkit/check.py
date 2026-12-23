"""Progress of a farm, from its folder alone: no user code needed (DESIGN.md, 10.3)."""
from __future__ import annotations

import os

from .folder import FarmFolder, unit_name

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

    groups, rows, running, failed = {}, [], [], []
    by_unit = {}                                    # (row, index) -> (server, status entry)
    for n, s in servers.items():
        if s['alive']:
            for r in s['status'].get('running', []):
                by_unit[(r['row'], r['index'])] = (n, r)
    for row in folder.rows():
        done = {i for i in folder.done_in(row.id) if i < len(row)}
        claims = folder.claims_in(row.id) - done
        problems = {i: folder.problem(row.id, i) for i in folder.problems_in(row.id)}
        run_here = set()
        for i in claims:
            o = folder.claim_owner(row.id, i)
            if o and live.get(o.get('server')) == o.get('server_token'):
                run_here.add(i)
                srv, entry = by_unit.get((row.name, i), (o.get('server'), {}))
                running.append({'row': row.name, 'index': i, 'server': srv,
                                'seconds': entry.get('seconds'), 'report': entry.get('report')})
        gave_up = {i for i, p in problems.items() if i not in done and given_up(p)}
        failing = {i for i, p in problems.items() if i not in done and i not in gave_up}
        for i in sorted(gave_up):
            p = problems[i]
            failed.append({'row': row.name, 'index': i, 'last': p.get('last', ''),
                           'errors': p.get('errors', 0), 'deaths': p.get('deaths', 0),
                           'server': p.get('server'), 'time': p.get('time'),
                           'path': folder.problem_path(row.id, i)})
        g = groups.setdefault(row.group or '', dict.fromkeys(
            ('total', 'done', 'running', 'pending', 'retrying', 'given_up'), 0))
        n = len(row)
        g['total'] += n
        g['done'] += len(done)
        g['running'] += len(run_here)
        g['given_up'] += len(gave_up)
        g['retrying'] += len(failing - run_here)
        g['pending'] += n - len(done) - len(run_here) - len(gave_up) - len(failing - run_here)
        if len(done) < n:
            rows.append({'name': row.name, 'group': row.group, 'items': n, 'done': len(done),
                         'running': len(run_here), 'given_up': len(gave_up)})
    # time left: average duration of finished units (all servers) x what is left / busy workers
    stats = {}
    for s in servers.values():
        for grp, x in s['status'].get('stats', {}).items():
            t = stats.setdefault(grp, [0, 0.0])
            t[0] += x.get('units', 0)
            t[1] += x.get('seconds', 0.0)
    busy = len(running)
    for grp, g in groups.items():
        units, seconds = stats.get(grp, (0, 0.0))
        g['average_s'] = seconds / units if units else None
        left = g['pending'] + g['running'] + g['retrying']
        g['left_s'] = left * g['average_s'] / busy if busy and g['average_s'] else None
    return {'folder': folder.path, 'settings': settings, 'groups': groups, 'rows': rows,
            'servers': servers, 'running': running, 'given_up': failed}


def report(st: dict, show_running: bool = False, show_failed: bool = False,
           max_list: int = 20) -> str:
    """The text check prints."""
    out = [st['folder']]
    groups = st['groups']
    tot = {k: sum(g[k] for g in groups.values()) for k in
           ('total', 'done', 'running', 'pending', 'retrying', 'given_up')}
    if tot['done'] == tot['total']:
        out.append(f'\nAll {tot["total"]} units are done.')
    named = [k for k in groups if k]
    table = [('', 'done', 'running', 'pending', 'retrying', 'given up', 'per unit', 'time left')]
    for name in (sorted(groups, key=str) if named else ['']):
        g = groups[name]
        table.append((name or 'all', f'{g["done"]}/{g["total"]}', g['running'] or '-',
                      g['pending'] or '-', g['retrying'] or '-', g['given_up'] or '-',
                      hms(g['average_s']), hms(g['left_s'])))
    if tot['done'] < tot['total']:
        out.append('\nUnits')
        out += _table(table)
        multi = [r for r in st['rows'] if r['items'] > 1]
        if multi:
            out.append('\nRows not finished')
            rt = [('', 'items done', 'running', 'given up')]
            for r in multi[:max_list]:
                rt.append((r['name'], f'{r["done"]}/{r["items"]}', r['running'] or '-',
                           r['given_up'] or '-'))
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
            if stt.get('target', 0) < stt.get('asked', 0):
                text += f' (started with {stt["asked"]} workers; lowered after workers died)'
        elif s['beat'] is not None:
            text = 'GONE without stopping; the others take its units over'
        else:
            text = f'{stt.get("state", "?")} ({stt.get("time", "?")})'
        out.append(f'  {n}: {text}')

    if show_running and st['running']:
        out.append('\nRunning')
        rt = [('', 'server', 'for', 'progress')]
        for r in sorted(st['running'], key=lambda r: -(r['seconds'] or 0))[:max_list]:
            unit = r['row'] if _single(st, r['row']) else f'{r["row"]}[{r["index"]}]'
            rt.append((unit, r['server'] or '?', hms(r['seconds']), r['report'] or ''))
        out += _table(rt)

    failed = st['given_up']
    if failed:
        out.append(f'\nGIVEN UP: {len(failed)} (run(retry_failed=True) tries them again)')
        for f in failed[: len(failed) if show_failed else max_list]:
            lines = [x for x in f['last'].strip().splitlines() if x.strip()] or ['?']
            unit = f['row'] if _single(st, f['row']) else f'{f["row"]}[{f["index"]}]'
            out.append(f'  {unit} on {f["server"]}, {f["time"]}: {lines[-1].strip()}')
            out.append(f'      details: {f["path"]}')
        if not show_failed and len(failed) > max_list:
            out.append(f'  ... {len(failed) - max_list} more')
    if tot['done'] < tot['total'] and not any(s['alive'] for s in servers.values()):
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
