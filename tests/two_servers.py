"""One farm on several real servers. Run the same command on each, within a few minutes:

    python3 -m tests.two_servers /shared/farmkit-two

The first one creates the farm (60 units of about 2 s, 2 workers per server); each prints
the verdict when everything is done. Use a new folder for each try.

    python3 -m tests.two_servers --rows /shared/farmkit-rows

The same with rows: 6 rows of 10 items whose workers keep state from item to item, checkpoints
validated before each row's done step, which exports the row."""
import os
import sys
import time

from farmkit import Farm, fs
from farmkit.folder import FarmFolder
from tests.workers import Echo, Rows

N = 60


def main(base):
    out, runs = os.path.join(base, 'out'), os.path.join(base, 'runs')
    for d in (out, runs):
        os.makedirs(d, exist_ok=True)
    folder = os.path.join(base, 'farm')
    try:
        Farm.create(folder, {f'u{k:02d}': [dict(id=f'u{k:02d}', out=out, sleep=2, runs=runs)]
                             for k in range(N)}, Echo)
        print('created the farm: now start the same command on the other server(s)')
    except FileExistsError:
        print('joining the farm')
    farm = Farm(folder)
    code = farm.run(Echo, workers=2).code
    farm.check()
    f = FarmFolder(folder)
    by = {}
    for r in f.rows():
        by.setdefault((fs.read_json(f.done_path(r.id, 0)) or {}).get('server'), []).append(r.name)
    ran = [n.split('.')[0] for n in os.listdir(runs)]
    twice = sorted({n for n in ran if ran.count(n) > 1})
    print('\nunits per server:', {k: len(v) for k, v in by.items()})
    print('computed twice:  ', twice or 'none')
    ok = code == 0 and None not in by and not twice and len(by) > 1
    print('VERDICT:', 'OK' if ok else 'only one server took part' if len(by) == 1 else 'PROBLEM')
    return 0 if ok else 1


def main_rows(base):
    os.makedirs(os.path.join(base, 'ckpt'), exist_ok=True)
    folder, names, n = os.path.join(base, 'farm'), [f'r{k}' for k in range(6)], 10
    try:
        Farm.create(folder, {r: [[r, i] for i in range(n)] for r in names}, Rows,
                    args={'base': base, 'sleep': 2}, start='spread')
        print('created the farm: now start the same command on the other server(s)')
    except FileExistsError:
        print('joining the farm')
    farm = Farm(folder)
    code = farm.run(Rows, workers=2).code
    farm.check()
    time.sleep(3)                               # (let this machine see the last exports)
    want = ' '.join(str(sum(range(i + 1))) for i in range(n))
    bad = []
    for r in names:
        try:
            with open(os.path.join(base, f'export-{r}')) as f:
                if f.read() != want:
                    bad.append(r)
        except FileNotFoundError:
            bad.append(r)
    by = {}
    for r in farm.folder.rows():
        for i in farm.folder.done_in(r.id):
            s = (fs.read_json(farm.folder.done_path(r.id, i)) or {}).get('server')
            by[s] = by.get(s, 0) + 1
    print('\nitems and done steps per server:', by)
    print('wrong or missing exports:', bad or 'none')
    ok = code == 0 and not bad and sum(by.values()) == len(names) * (n + 1) and len(by) > 1
    print('VERDICT:', 'OK' if ok else 'only one server took part' if len(by) == 1 else 'PROBLEM')
    return 0 if ok else 1


if __name__ == '__main__':
    if len(sys.argv) == 3 and sys.argv[1] == '--rows':
        sys.exit(main_rows(os.path.abspath(sys.argv[2])))
    if len(sys.argv) != 2 or sys.argv[1].startswith('-'):
        sys.exit(__doc__)
    sys.exit(main(os.path.abspath(sys.argv[1])))
