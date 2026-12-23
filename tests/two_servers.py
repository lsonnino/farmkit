"""One farm on several real servers. Run the same command on each, within a few minutes:

    python3 -m tests.two_servers /shared/farmkit-two

The first one creates the farm (60 units of about 2 s, 2 workers per server); each prints
the verdict when everything is done. Use a new folder for each try."""
import os
import sys

from farmkit import Farm, fs
from farmkit.folder import FarmFolder
from tests.workers import Echo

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


if __name__ == '__main__':
    if len(sys.argv) != 2:
        sys.exit(__doc__)
    sys.exit(main(os.path.abspath(sys.argv[1])))
