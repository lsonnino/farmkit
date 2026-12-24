# User guide

1. [How it works](#1-how-it-works)
2. [Items and rows](#2-items-and-rows)
3. [Writing a worker](#3-writing-a-worker)
4. [Running commands](#4-running-commands)
5. [Running: servers, workers, memory](#5-running-servers-workers-memory)
6. [Watching the progress](#6-watching-the-progress)
7. [When things go wrong](#7-when-things-go-wrong)
8. [Stopping and resuming](#8-stopping-and-resuming)
9. [Adding work](#9-adding-work)
10. [Changing the code](#10-changing-the-code)
11. [Machines that don't see the folder](#11-machines-that-dont-see-the-folder)
12. [Questions](#12-questions)

---

## 1. How it works

A **farm** is a folder on a volume that all your servers see. It holds the list of **items** to
compute, and what became of each. You create it once; then every server that should help runs
it.

```mermaid
flowchart LR
  subgraph A["server A"]
    MA[master] --> A1[worker] & A2[worker]
  end
  subgraph B["server B"]
    MB[master] --> B1[worker] & B2[worker]
  end
  MA <--> F[("the farm's folder<br/>inputs · claims · done")]
  MB <--> F
```

On each server one **master** process hands out items to its **workers**, which run your code.
Masters never talk to each other. Before a master starts an item it *claims* it, by creating a
folder with an atomic rename, so only one can win.

```mermaid
stateDiagram-v2
  direction LR
  [*] --> pending
  pending --> running: a server claims it
  running --> done: 0
  running --> pending: failed, to be tried again
  running --> pending: its server died
  running --> given_up: failed too often
  given_up --> pending: --retry-failed
  done --> [*]
```

An item can be started twice: when it failed, when its server died, and in rare cases when a
server only seemed dead. Your code must be fine with that ([section 3](#3-writing-a-worker)).

---

## 2. Items and rows

The simplest inputs are a list. Every item is computed on its own, in any order, anywhere:

```python
Farm.create(folder, ['a.csv', 'b.csv', 'c.csv'], Worker)
```

An item is anything that JSON can hold: a text, a number, a list, a dict. Your code gets it back
as JSON gives it: tuples become lists.

### Rows

Some items belong together: the days of a station, the kernels of a benchmark, the frames of a
video. Put them in a **row**:

```python
Farm.create(folder, {'lima': [['lima', 1], ['lima', 2], ['lima', 3]],
                     'oslo': [['oslo', 1], ['oslo', 2]]}, Worker)
```

```mermaid
flowchart LR
  subgraph lima
    direction LR
    l1["lima 1"] --> l2["lima 2"] --> l3["lima 3"] --> ld(["done('lima')"])
  end
  subgraph oslo
    direction LR
    o1["oslo 1"] --> o2["oslo 2"] --> od(["done('oslo')"])
  end
```

Rows give you two things:

- **A final step.** Once every item of a row is done, on whatever servers, `done()` runs once
  for the row: merge the parts, write the summary.
- **State from one item to the next.** A worker that finishes an item gets the next one of the
  row if it is still free, so it can go on from what it has in memory.

The arrows are what usually happens, not a promise. Several workers can be on one row at the same
time, so items must not need the *output* of the one before.

### What farmkit can know about an item

`Item` and `Row` carry hints, all optional:

```python
Row([Item('a.csv', cost=120, mem_gb=4), Item('b.csv', cost=30, mem_gb=1)],
    name='first batch', group='large files')
```

| Hint | Effect |
|---|---|
| `cost` | Relative amount of work, e.g. the file size. Better time estimates; rows can be ordered by it. |
| `mem_gb` | Rough estimate of the memory needed. Automatic workers start faster ([section 5](#5-running-servers-workers-memory)). |
| `name` | Of a row; must be unique. Default: the item itself if it is a short text or a number, else a hash. |
| `group` | Rows that behave alike: a line of its own in `check`, its own time and memory estimates. |

---

## 3. Writing a worker

Only `run` is needed. Here is a worker that uses everything: it adds up numbers day by day, going
on from the previous day where it can, and writes one report per station.

<!-- file: stations.py -->
```python
import json
import os
from farmkit import Farm, FarmWorker, atomic_open

class Stations(FarmWorker):
    def setup(self, out):                   # once per worker process
        self.out = out
        self.total = 0

    def path(self, station, day):
        return os.path.join(self.out, f'{station}-{day}.json')

    def run(self, item):                    # once per item
        station, day = item
        if self.previous != (station, day - 1):         # not where this worker left off:
            self.total = sum(range(day))                # start from scratch
        self.total += day
        self.report(f'day {day}')                       # shown by check --running
        with atomic_open(self.path(station, day)) as f:
            json.dump(self.total, f)
        return 0

    def validate(self, item):               # can this item's output be used?
        with open(self.path(*item)) as f:
            return isinstance(json.load(f), int)

    def done(self, row):                    # once per row, when all its items are done
        totals = [json.load(open(self.path(*item))) for item in row.items]
        with atomic_open(os.path.join(self.out, f'{row.name}.txt')) as f:
            f.write(' '.join(map(str, totals)))
        return 0

if __name__ == '__main__':
    rows = {s: [[s, day] for day in range(5)] for s in ('lima', 'oslo', 'rome')}
    try:
        farm = Farm.create('/shared/stations', rows, Stations, args={'out': '/shared/out'},
                           version=['stations.py'])
    except FileExistsError:
        farm = Farm('/shared/stations')
    raise SystemExit(farm.run(Stations).code)
```

| Method | When | Returns |
|---|---|---|
| `setup(**args)` | once per worker process, with the `args` given to `create` | nothing; if it raises, the server leaves |
| `run(item)` | for each item | `0` done, `1` error; raising is an error too |
| `validate(item)` | after each `run`, and again before `done` | `True` or `False` |
| `done(row)` | when all items of a row are done | as `run` |
| `cleanup()` | when the worker is sent home; not if it is killed | nothing |

### The rules

farmkit cannot check these. Breaking one gives wrong results, not an error message.

1. **An item can be interrupted at any point and started again.** The second time must give the
   same result as a clean first time.
2. **Write files so that they are never half there.** Use `atomic_open`: the file appears under
   its name only when it is complete. In rare cases two servers compute the same item at once,
   and then the last one to finish wins, with a whole file.
3. **State is only a shortcut.** Use what the last item left in memory only if `self.previous`
   says that it is the one you need. It is `None` after a start or an error.
4. **Items mean the same on every server.** Above all paths: use ones that exist everywhere.
5. **`validate` is cheap and only looks.** It may be asked at any time, also after `done`. If
   `done` deletes the items' files, `validate` must say `True` from then on.

### Good to know

- The class must be at the top level of a module, and the script's own work under
  `if __name__ == '__main__':`. Workers are new processes that import your file.
- `run` must return exactly `0` or `1`. A forgotten `return` is reported as an error rather than
  taken for a success.
- `run` may start programs and processes of its own. They die with the worker.
- `print` works and shows up in the server's output.
- `self.farm_folder` is the farm's folder, `self.unit` the `(row name, index)` being computed.

---

## 4. Running commands

If the work is a program, you need no Python:

```bash
farmkit create /shared/farm --inputs files.txt -- convert {} -resize 50% small/{}
```

- `{}` is the item. If items are dicts, `{key}` is a field of it. A CSV file gives such items, one
  per line:

<!-- file: runs.csv -->
```
name,size,seed
small,10,1
large,5000,2
```

<!-- run -->
```bash
farmkit create /shared/runs --inputs runs.csv --row-name name --cost size -- \
    echo "simulating {size} with seed {seed}"
farmkit run /shared/runs --workers 2
```

- **There is no shell**, so an item with spaces or a `$` in it is harmless, and `|`, `>` and `*`
  mean nothing. If you need them, call a shell and give it the item as an argument:

<!-- run -->
```bash
printf 'b\na\nb\n' > "/shared/my list.txt"
echo "/shared/my list.txt" > lists.txt
farmkit create /shared/sort --inputs lists.txt -- bash -c 'sort -u "$1" > "$1.sorted"' _ {}
farmkit run /shared/sort --workers 1
```

- **Exit code 0 is done**, any other an error. With `--creates out/{}.txt` that file must exist
  too.
- **Output** goes to `output/<row>/<index>.log` in the farm's folder. Its last line is shown as
  the progress, and with the error if the command fails.
- The command runs in the folder where you created the farm (`--cwd` for another one), which must
  exist on every server.
- Rule 1 holds here too: a command that was interrupted is run again from the start, and may find
  its own half-written files.

---

## 5. Running: servers, workers, memory

```bash
farmkit run /shared/farm                    # until everything is finished
farmkit run /shared/farm --detach           # the same in the background
farmkit run /shared/farm --only 'lima*'     # only these rows, on this server
```

Run it on every server that should help. It returns when nothing is left; while others are still
working it waits, in case one of them dies.

The exit code is `0` if everything is finished, `1` if something is left (given up, stopped,
reserved), `2` if it could not start.

### How many workers

By default farmkit watches the memory and runs as many workers as fit, at most one per CPU:

```mermaid
flowchart LR
  S["start one<br/>(more, if mem_gb is given)"] --> M["measure<br/>what items really take"]
  M --> Q{"room for<br/>one more?"}
  Q -- yes --> N["start a worker"] --> M
  Q -- no --> W["wait until one ends"] --> M
```

- **Without `mem_gb`**, it runs one item alone until it has finished, or 5 minutes, and then goes
  on from what it saw.
- **With `mem_gb`**, even a rough one, it starts several at once, keeping three times the
  estimate free for each until the first of their kind has finished.
- 10 % of the memory stays free (`--margin-gb`). If memory runs short all the same, the item
  that loses the least work is interrupted and computed again later. That is not a failure.
- What was measured is kept in the folder, for the other servers and the next run.

It does not watch the CPU or the GPU. If your work uses several threads, or a GPU, limit the
workers with `--max-workers N`, or fix their number with `--workers N`. A fixed number is
lowered by one each time a worker is killed for lack of memory.

### In which order

| `row_order` | Which row first |
|---|---|
| `given` | as in the inputs (default) |
| `smallest`, `largest` | by total `cost` |
| `few_first` | rows of up to 16 items first, the longest of them first; then the others, the smallest first. Avoids ending with one long row that few workers can share. |

With `start='spread'` workers begin far from each other within a row, so that each can go on from
its own previous item for as long as possible. Use it if your worker keeps state.

---

## 6. Watching the progress

`farmkit check FOLDER` works on any machine that sees the folder, whether a server is running or
not:

```
Units
        done  running  pending  retrying  given up  per unit  time left
  all  17/18        -        -         -         1     2.0 s  -

Rows not finished
        items done  running  given up  done()
  oslo         5/6        -         1  blocked

Servers: 0 running
  alpha: failures left (2026-12-24 13:06:32)
  beta: failures left (2026-12-24 13:06:27)

GIVEN UP: 1 (run with retry_failed tries them again)
  oslo[2] on beta, 2026-12-24 13:06:27: ValueError: no such file: oslo-02.csv
      details: /shared/stations/problems/oslo-8e016391/000002.json
```

- `oslo[2]` is item 2 of the row `oslo`, counted from 0.
- **retrying**: failed before, and will be tried again.
- The **time left** assumes that time follows `cost`, and that as many workers go on as are busy
  now. Take it as a rough guide.
- `--running` lists what each worker is doing, with its memory (automatic workers only) and
  `report()`. Servers write this every 10 seconds.
- `--json` gives everything to a script.

---

## 7. When things go wrong

| What happens | What farmkit does |
|---|---|
| `run` returns 1 or raises | Tries again once nothing else is left on that server; another one may take it before. Gives up after 2 errors (`max_errors`). |
| A worker is killed or runs out of memory | Tries again. After 2 deaths the item is kept for the end and run alone. Gives up after 3 (`max_deaths`). |
| A server crashes, or is cut off | The others take its items over 5 minutes after its last sign of life; at once if restarted on the same machine. |
| A server freezes and wakes up | It checks which of its items others have taken meanwhile, and drops those. |
| The first 5 items on a server all fail | That server leaves: something is probably wrong with it, not with the items. |
| 5 failures in a row in one row | That server leaves the row to the others. |
| `setup` raises | The server leaves. |
| An item's output is missing or damaged when its row should be finished | It is computed again (needs `validate`). |
| The disk is full | The servers finish what is running and leave. Nothing is counted as a failure. |
| The shared volume has a problem | Tries again for 15 minutes. |

What was given up stays so until you ask: fix the cause, then

```bash
farmkit run /shared/farm --retry-failed
```

If finished outputs were lost later on, `--revalidate` looks at all of them first and computes
again those that `validate` refuses.

---

## 8. Stopping and resuming

```bash
farmkit stop /shared/farm                   # finish the running items, start no more
farmkit stop /shared/farm --now             # drop them; they start over later
farmkit stop /shared/farm --server alpha    # only one server
```

In the terminal of a server, Ctrl-C does the first, and a second Ctrl-C the second.

To resume, `run` again. Finished items are never computed again; interrupted ones start from the
beginning, unless your `run` can pick up its own partial output.

To start all over, delete the farm's folder while no server is running. Your outputs are yours:
farmkit never touches them.

---

## 9. Adding work

```bash
farmkit extend /shared/farm --inputs more.txt
```

or `Farm(folder).extend(rows)`. Running servers pick the new rows up within half a minute or so. If
all have finished already, `run` again. Existing rows never change: give a corrected one another
name.

---

## 10. Changing the code

Two servers with different code would mix two kinds of results without anyone noticing. So a farm
remembers its code: the files given as `version` (with `create --worker`, the worker's own file by
itself), and farmkit itself. A server where they differ is refused, and told which files.

If you changed the code on purpose:

```bash
farmkit stop /shared/farm --wait
farmkit run /shared/farm --new-version      # the first server; the others then need nothing
```

Finished items are kept. If the change affects them, start a new farm instead.

If you edit a file while a server is running, its workers go on with the code they have loaded, but
no new worker starts: the server finishes what is running and leaves.

---

## 11. Machines that don't see the folder

```mermaid
sequenceDiagram
  participant F as farm
  participant Y as you
  participant B as other machine
  Y->>F: reserve
  Note over F: servers here skip these items
  Y->>B: copy what is needed
  B->>B: compute
  Y->>F: copy the results into place
  Y->>F: adopt
  Note over F: validated, then done
  Y->>F: release what is missing
```

<!-- run -->
```bash
cd /shared && printf 'a\nb\nc\n' > names.txt
farmkit create /shared/away --inputs names.txt --creates {}.out -- touch {}.out
farmkit reserve /shared/away laptop a b
touch a.out                                 # "computed on the laptop, and copied back"
farmkit adopt /shared/away a
farmkit release /shared/away laptop         # b was not computed after all
farmkit run /shared/away --workers 1        # b and c
```

Copying the files is up to you. `adopt` needs a way to tell whether a result is usable: `validate`,
or `--creates`. A reservation never expires; servers don't wait for reserved items, and end with
code 1 if only those are left.

---

## 12. Questions

**Which shared volumes work?** farmkit relies on one property: renaming a folder is atomic. NFS and
local Linux file systems have it. Object stores mounted as folders often don't.

**Do the clocks of the servers have to agree?** No. Ages are measured with the clock of the
volume.

**How much does farmkit itself cost?** About twenty small file operations per item, half of
them in the background. On a busy network volume each can take tens of milliseconds, so items
should take seconds or more.

**Can I run two servers on one machine?** Yes, with different names (`--name`). With automatic
workers, both would count on the same free memory: better one server.

**Can one server work on several farms?** Yes, with one `run` for each.

**Does a detached server survive a reboot?** No. Run it again.

**`a server named X is already working on this farm`?** Either it is, or it was killed on another
machine less than 5 minutes ago (in a container, also on the same one). Wait, or use `--name`.

**The workers print errors about `__main__` or start again and again.** The script lacks
`if __name__ == '__main__':`.

**Where are the messages?** In the terminal, or for detached servers in `logs/` in the farm's
folder. In Python they go to the logger `farmkit`.
