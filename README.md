# farmkit

Run one piece of work over many inputs, on as many servers as you like. The servers share
nothing but a folder.

```
   server A              server B              server C
 ┌───────────┐         ┌───────────┐         ┌───────────┐
 │  workers  │         │  workers  │         │  workers  │
 └─────┬─────┘         └─────┬─────┘         └─────┬─────┘
       └─────────────────────┼─────────────────────┘
                 ┌───────────┴───────────┐
                 │ folder on NFS or such │   what to do, who does what, what is done
                 └───────────────────────┘
```

- **Nothing to set up.** No daemon, no ports, no database, no scheduler. If the servers see the
  same folder, they can work together. Pure Python, no dependencies.
- **Servers come and go.** Start one at any time and it takes its share. If one crashes, the
  others take over what it was doing. Run the same command again to resume.
- **As many workers as the memory allows**, measured while they run. Or a number you give.
- **Failures don't stop the rest.** What fails is tried again, then set aside with its error.
- **For commands and for Python.** Any program, or a class of yours that can keep its state from
  one item to the next.

## Install

```
pip install farmkit
```

Linux, Python 3.10 or later, on every server.

## Commands

Compress every file in a list, on several servers:

<!-- run -->
```bash
cd /shared/data
ls *.log > files.txt
farmkit create /shared/farm --inputs files.txt --creates {}.gz -- gzip -k {}
```

Then, on each server:

<!-- run -->
```bash
farmkit run /shared/farm
```

`farmkit check /shared/farm` shows the progress from anywhere, and `farmkit stop /shared/farm`
stops the servers once their running items are done.

## Python

<!-- file: squares.py -->
```python
from farmkit import Farm, FarmWorker, atomic_open

class Square(FarmWorker):
    def run(self, item):
        with atomic_open(f'/shared/out/{item}.txt') as f:
            f.write(str(item ** 2))
        return 0                                    # 0: done, 1: error

if __name__ == '__main__':                          # needed: the workers import this file
    try:
        farm = Farm.create('/shared/squares', inputs=list(range(100)), worker=Square)
    except FileExistsError:                         # another server was first: join it
        farm = Farm('/shared/squares')
    farm.run(Square)
```

Run `python squares.py` on every server, at any time, as often as you like.

## Documentation

- [User guide](https://github.com/lsonnino/farmkit/blob/main/docs/guide.md): how it works, writing workers, what happens when things fail
- [Command line](https://github.com/lsonnino/farmkit/blob/main/docs/cli.md)
- [Python API](https://github.com/lsonnino/farmkit/blob/main/docs/api.md)
- For developers: [contributing](https://github.com/lsonnino/farmkit/blob/main/CONTRIBUTING.md), [design](https://github.com/lsonnino/farmkit/blob/main/DESIGN.md), and the
  [file-system layer](https://github.com/lsonnino/farmkit/blob/main/docs/fs.md)

## When to use something else

- **A cluster with a scheduler** (Slurm, PBS, ...): use its job arrays.
- **Tasks that depend on each other**: a workflow tool, such as Snakemake or Make. farmkit knows
  independent rows of items, each with one final step, and no more.
- **Tasks of milliseconds**: every item costs some file operations on the shared folder. Put
  many into one item, so that it takes seconds or more.

## Status

Young, and used so far for its author's own work: trace analyses and simulation campaigns.
Tested on Python 3.10 to 3.14. Sharing work and taking over from dead servers were also
verified on two servers over a network volume; what was added since, on one machine.

Copyright 2026 Lorenzo Sonnino. Licensed under the [Apache License 2.0](https://github.com/lsonnino/farmkit/blob/main/LICENSE).
