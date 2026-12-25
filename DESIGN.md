# farmkit: design

farmkit runs one piece of work over many inputs, on as many servers as you like, at the
same time. The servers share nothing but a folder on a shared volume (NFS or similar): no
daemon, no network ports, no scheduler. A server can join or leave at any time, and the
others take over the work of a server that crashed.

This document is for those who work on farmkit: what it promises, how it works inside, and why.
To use it, read the [user guide](docs/guide.md). Keep this up to date: a change of behaviour starts
here. The comments in the code refer to its section numbers, so do not renumber them.

---

## 1. Goals and non-goals

Goals

- The user supplies three things: **inputs**, a **shared folder**, and a **worker class**
  whose `run(item)` does one unit of work. farmkit handles claims, heartbeats, crash
  recovery, retries, stopping, progress, and (optionally) the number of workers.
- Four high-level operations: `create` (often fused with the first `run`), `run`, `check`,
  `stop`.
- `check` and `stop` need only the folder: no user code, no inputs.
- Self-contained: Python standard library only, no third-party dependencies, nothing
  outside this folder. It must be possible to copy (vendor) farmkit into a project.

Non-goals

- No compatibility with earlier farms: every farm is created fresh.
- No cluster scheduler integration (SLURM etc.), no network transport, no Windows.
  Linux only, because liveness and memory readings come from `/proc` and cgroups.
- farmkit does not know what a unit of work is, what its outputs are, or where they go.

---

## 2. Vocabulary

| Term | Meaning |
|---|---|
| **farm** | one set of work, defined by its folder |
| **row** | an ordered list of items that may share worker state (e.g. the kernels of one benchmark). A row has a name. |
| **item** | one cell of a row: the argument of `run`. JSON-serialisable. |
| **done step** | the optional per-row unit that runs once every item of the row is done (e.g. an export) |
| **unit** | anything a worker can be given: an item, or a row's done step |
| **server** | one machine (or container) taking part, running one **master** process |
| **master** | the farmkit process on a server: schedules, claims, watches, never runs user code itself |
| **worker** | a process spawned by the master that runs user code, one unit at a time |
| **claim** | a server's mark, in the folder, that it is computing a unit |

```mermaid
flowchart TB
  subgraph S1["server 1"]
    M1["master"] --> W1["worker"] & W2["worker"]
  end
  subgraph S2["server 2"]
    M2["master"] --> W3["worker"]
  end
  M1 <--> F[("shared folder")]
  M2 <--> F
  C["farmkit check / farmkit stop<br/>(any machine)"] --> F
```

---

## 3. Inputs

### 3.1 Shape

Inputs are a **2D list**: rows of items.

- The first dimension holds independent rows (e.g. benchmarks). Rows can run in any order
  and on any server at the same time.
- The second dimension holds the items of a row, in order (e.g. kernels). Consecutive items
  of a row are where worker state can be reused.
- A **flat list** is accepted and means: every item is a row of its own (rows of length 1).
  There is therefore no `ordered=` flag: order within a row is the order given.
- The user sorts the rows and items before passing them; farmkit does not sort by a key.
- Accepted forms: a list of values (flat, **even if the values are lists**: a list of lists
  is ambiguous, so it is always flat); a dict `{row name: [items]}`; a list of `Row(items,
  name=, group=)`. Any item can be an `Item(value, cost=, mem_gb=)`.
- Items go through JSON: `run()` receives the value as decoded from the folder (tuples come
  back as lists, dict keys as strings).

### 3.2 Written once, read by every server

At `create`, the inputs are written into the folder. Every other server reads them from
there instead of building them again, so servers cannot disagree about the work, and
expensive enumeration happens once. Consequence: anything inside an item (paths in
particular) must mean the same thing on every server.

### 3.3 Appending rows later

Rows can be added after `create` (`extend`), also while servers are running; they pick
the new rows up. Rules:

- Inputs are **append-only**, stored as numbered generations (`inputs/0001.json`,
  `inputs/0002.json`, ...), one `extend` at a time (a lock). Masters look for new ones
  whenever they look at what the others did, and once more before they leave.
- Servers that have finished do not come back for rows added later: `run` again.
- Existing rows never change: no items added to, removed from or edited in a row. A row
  that is wrong is added again under another name.

### 3.4 Identity

Done markers, claims and failures are filed under a stable identity, which must be the same
on every server and survive restarts.

- Each row has a **name**, unique in the farm. The user gives it (e.g. the benchmark name);
  by default a row of one short string or number is named after it (`'bfs'`), any other
  row by a short hash of its canonical JSON.
- An item is identified by `(row name, index in the row)`. Since rows never change (3.3),
  this is stable.
- On disk, a row's folder name is the name made file-safe, plus a short hash of the exact
  name, for names that look alike after sanitising. If that is taken by an earlier row all the
  same (likely among 100 000 long names with a common beginning), the hash gets longer.

### 3.5 Metadata

Each row (and optionally each item) can carry metadata that the master uses without any
user code, and that `check` can show:

| Field | On | Used for |
|---|---|---|
| `group` | row | grouping in `check`, separate time estimates, default memory-learning group |
| `cost` | item | relative amount of work: row ordering and time estimates (default 1) |
| `mem_gb` | item | prior estimate of peak memory, for automatic workers (default: unknown) |

Keeping these in the inputs means the master never imports or calls user code to schedule.

---

## 4. The user's side

### 4.1 Worker class

```python
from farmkit import FarmWorker

class Worker(FarmWorker):
    def setup(self, **args):
        """Once per worker process, after spawn. Build persistent state here."""

    def run(self, item) -> int:
        """One item. Return 0 (done, fine) or 1 (error). Raising counts as 1."""

    def validate(self, item) -> bool:          # optional
        """Is this item's output usable? Cheap, no side effects, deterministic."""

    def done(self, row) -> int:                # optional
        """Once every item of the row is done and valid. 0 or 1."""

    def cleanup(self):                         # optional
        """Best effort, when the worker is sent home. Never runs if it is killed."""
```

- `setup(**args)` receives arguments given once for the whole farm. They must be
  JSON-serialisable: they are stored in the folder (`args.json`) like the inputs, so that
  nothing in the folder is Python-only by design.
- The class must be importable at module level: workers are started with the `spawn`
  method, which imports it by name.
- Optional methods that are not overridden are simply skipped (no validation; no done step).
- `run` must return exactly 0 or 1 (`True`, `False`, `None` or anything else is an error:
  a forgotten `return` must not count as success). `self.farm_folder` is the farm's folder, as
  this server sees it. Before each call farmkit sets
  `self.unit`, the `(row name, index)` being computed, and `self.previous` (4.2).
- Workers are not `multiprocessing` daemons, so `run()` may itself use `multiprocessing`.

### 4.2 Worker state is a cache

farmkit **cannot guarantee** that item i+1 of a row goes to the worker that computed item
i: other workers may have started it, and a worker that crashed comes back empty. So:

> `run(item)` must give the same result whether the worker is warm or cold.

To make reuse explicit rather than hopeful, farmkit sets `self.previous` before each call:
the item this worker last finished successfully (`(row, index)`), or `None` after spawn or
after an error. The user reuses state only when `self.previous` is the item's predecessor.

farmkit maximises reuse at no cost to utilisation: a worker that finishes item i is the
idle one asking for work, and it gets i+1 if i+1 is still free (affinity, section 7.3).

### 4.3 Reporting progress

`check` runs without user code, so it cannot ask an item how far it is. Instead a worker
can call `self.report("1234/5678 kernels")` while it runs; the master stores the latest
text in the server's status file and `check` shows it next to the running item.

### 4.4 Running commands instead of Python

For work that is a program or script, `Command` runs one command per item, so that the command
line (10.2) needs no Python at all:

```
farmkit create /shared/farm --inputs files.txt --creates {}.gz -- gzip -k {}
```

- `{}` is the item, `{key}` a field of an item that is a dict; `{{}}` and `{{key}}` stand for
  themselves, any other brace is left alone. Every item is checked for its fields at create.
- **No shell** in between: an item with spaces or `$` in it cannot do harm. Who needs a shell calls
  one, with the item as its argument. The item is also in the environment (`FARMKIT_ITEM` as
  JSON, `FARMKIT_ROW`, `FARMKIT_INDEX`).
- Exit code 0 is done, another one an error, shown with the last line of output. Killed by
  SIGKILL is a death (5.1), as that is usually the system running out of memory.
- Output goes to `output/<row>/<index>.log` in the farm folder; its last line is the progress
  that `check` shows.
- The command runs in the worker's process group, so stopping or losing the worker stops it too
  (9.3). It runs in the folder where the farm was created, on every server. A server without
  that folder or without the program leaves instead of failing every item.
- With `--creates PATH` (`CheckedCommand`) an item is done only if that file exists; `revalidate`
  and `adopt` need it.

### 4.5 The contract

What farmkit assumes. Breaking it gives wrong results, not errors.

1. **Idempotent and restartable.** `run(item)` can be interrupted at any point and run
   again from the start; its outputs after the second run are those of a clean run.
2. **Rarely, twice at once.** A server stalled for longer than the stale limit (5 min)
   loses its claims, and another server starts the same item while the first may still
   finish it. Outputs must therefore be written atomically (write a temporary file, then
   rename); farmkit exports `atomic_open` for this.
3. **State is a cache** (4.2).
4. **`validate` is cheap**, changes nothing, and answers the same on every server.
5. **`validate` also holds after `done`.** `run(revalidate=True)` and `adopt` may ask about any
   finished item. If `done` removes the items' outputs, `validate` must say `True` from then on.
6. **Same meaning everywhere.** Items, paths and the code are the same on every server
   (code is checked, section 11).

---

## 5. States

### 5.1 What a unit can be

The user's code reports two outcomes; farmkit infers the rest.

```mermaid
stateDiagram-v2
  [*] --> pending
  pending --> running: claimed
  pending --> reserved: reserve()
  reserved --> pending: release()
  reserved --> done: adopt() + validate
  running --> done: returned 0 (and valid)
  running --> error: returned 1 / raised / invalid
  running --> crashed: worker died / server silent
  running --> pending: stop --now (not counted)
  error --> pending: below the error limit
  crashed --> pending: below the death limit
  error --> given_up: error limit
  crashed --> given_up: death limit
  given_up --> pending: run(retry_failed=True)
  done --> pending: invalidated (validate false)
  done --> [*]
```

- **crashed** covers two cases with different detection: a worker that dies on this
  server (seen at once from its exit status: out of memory, segfault, killed), and a whole
  server that stops sending heartbeats (seen after the stale limit).
- An item killed by `stop --now`, or given back because memory ran short (7.5), is
  **released**, not counted as a failure.
- A unit **given up** stays given up until `run(retry_failed=True)`; the rest goes on.
- A unit that **failed on a server** is tried again by that server only once nothing else is
  left for it there: a passing problem gets time to pass, and other servers go first.

### 5.2 Limits

| | default | |
|---|---|---|
| errors before giving up | 2 | per farm; e.g. 1 for deterministic simulations |
| deaths before giving up | 3 | |
| deaths after which a unit **runs alone** | 2 | kept for the end, then run with no other worker on that server (one death can be bad luck: the kernel picks its victim) |

### 5.3 Validation

`validate(item)` answers "can the outputs of this item be used?". It is called:

- before a row's done step, on every item of the row (5.4);
- right after `run` returns 0: an item that returns 0 but does not validate is an error;
- on every finished item at start-up with `run(revalidate=True)`, for outputs deleted or
  written by older code. Opt-in, as it may read thousands of files;
- on units computed elsewhere, by `adopt` (10.4).

`revalidate` runs in worker processes, before the server takes any work. What it refuses is
looked at again after 65 s, then computed again **without counting an error**: the item was
fine once, and this happens once per run, so it cannot loop (and with `max_errors=1` an error
would give it up). The done step of its row is undone first, under its claim: it was made from
that item. Other servers that are running may take the row for finished and not help with it.

`validate` must answer `True` or `False`; no answer (a forgotten `return`) is an error. If it
raises, the output is unusable, except for errors of the file system other than a missing
file: those mean "cannot tell", and count as an error of the unit being run (the item, or the
done step) without touching finished items.

An item found invalid loses its done marker, goes back to pending, and **counts as one
error on that item**, so a validation that keeps failing ends in given up instead of a
loop. That count survives the item's next success (which clears ordinary errors) and is
cleared when the row's done step succeeds: otherwise an item that `run` always finishes and
the row's validation always refuses would be computed forever.

### 5.4 The done step of a row

The done step is a unit like any other (claimed, run in a worker, can crash or fail, has
its own memory estimate), with one dependency: it becomes claimable only when every item
of its row is done.

```mermaid
flowchart LR
  A["every item<br/>of the row done"] --> V["validate(item)<br/>each item, in a worker"]
  V --> Q{"all valid?"}
  Q -- yes --> D["done(row)<br/>once"]
  Q -- no --> R["re-queue invalid items<br/>(one error each)"]
  R --> A
```

- Validation runs as the first phase of the done unit, in a worker, not in the master: a
  slow or buggy `validate` cannot stall scheduling.
- Items that look invalid are looked at **again after 65 s** before anything is done about
  them: an NFS client may not see for up to a minute a file another server has just written.
- A server that claims a done step first checks that every item is still done: another one may
  have found some invalid since, and validating again would count their errors twice.
- `done(row)` receives a `DoneRow` (name, group, the items' values). Whether a farm has done
  steps is recorded at create, so `check` knows it, and a worker class that disagrees is
  refused. After a done step `self.previous` is `None`.
- Done steps go before items: their row's results are one step away.
- If an item of the row is given up, the done step never runs and the row shows as failed.
- `done` returns 0 or 1 only. It cannot ask for items to be redone: problems it can only
  find while working make the row fail. (A `Redo([items])` escape hatch can be added later
  if a real case appears.)

---

## 6. The shared folder

### 6.1 Layout

```
<folder>/
  farm.json                      settings fixed at create (6.2)
  args.json                      arguments of setup()
  inputs/0001.json ...           input generations, append-only (3.3)
  servers/<server>.lock/         a running server: owner.json, its heartbeat
  servers/<server>.json          what it is doing, for check (written every ~10 s)
  claims/<row>/<index>/          one owned folder per unit being computed, or reserved (10.4)
  claims/<row>/row/              ... the row's done step
  done/<row>/<index>             finished items (small JSON: seconds, server, time)
  done/<row>/row                 the row's done step finished
  problems/<row>/<index>.json    deaths and errors of a unit, last message, server, time
  stop/ALL.json, stop/<server>.json   stop requests
  create.lock/, extend.lock/, version.lock/   held for a moment while those change
  logs/<server>-<time>.log       output of detached servers
  output/<row>/<index>.log       output of commands (4.4)
```

What is finished is what is in `done/`. Claims only prevent computing a unit twice; if it
happens anyway (contract 2), nothing breaks.

### 6.2 Settings fixed at create

`farm.json` holds what must be the same on every server: protocol version, farmkit
version, code version (section 11), limits (5.2), ordering (7.2), the import path of the
worker class (`module:Class`, used to refuse a different class) and its file (where `farmkit
run` looks for it), creation time and host.
A server whose farmkit or code differs is refused. Only the code version can change later
(`run(new_version=True)`).

Per-server choices are **not** stored there: number of workers, memory margin, filters,
server name.

---

## 7. Scheduling

### 7.1 Who may take what

A master considers a unit claimable when it is not done, not claimed by a live server, not
given up, not reserved, passes this server's filters, and (with automatic workers) its
memory estimate is below this server's total memory minus the margin. A unit that can
never fit here is left to other servers and shown in `check` as needing a larger server
.

### 7.2 Order

- **Which row first** (`row_order`): `given` (default), `smallest`, `largest` by total
  `cost`, or `few_first` (rows of up to 16 items, which cannot use many workers, first, longest first, then
  the rest smallest first: avoids a long single-worker row at the end).
- **Where a new worker starts within a row** (`start`): `sequential` (first free item) or
  `spread` (in the longest stretch of free items: at its start, or in its middle if somebody
  is computing the item just before it, so that workers walking forward collide as late as
  possible; best when state is reused). With `sequential`, several workers on one row take
  turns and rarely get the item after their own.

### 7.3 Affinity

A worker that finishes item i of a row asks first for item i+1 of the same row, if it is
free. Only then does it go through the order above.

### 7.4 Number of workers

`run(workers=N)` fixes the number; `workers="auto"` (the default) adjusts it to
memory, never above the usable CPUs (cgroup limits included). Automatic workers can be
turned off. With a fixed number, a worker death that looks like lack of memory (SIGKILL or
`MemoryError`) lowers the number by one for the rest of the run.

### 7.5 Automatic workers

What counts is the memory each unit will need, not the number of workers: so memory is
checked each time a unit is handed out.

1. **Estimate** (`auto.py`). Measurements are kept per kind of unit: the row's `group`; else
   the row itself; rows of one item without a group all together; done steps all together.
   - With `mem_gb`: estimate × the largest measured/estimated ratio of its kind, × **1.1**.
     While nothing comparable was measured to its end, at least **3x** the estimate.
     Estimates under 0.25 GB count as 0.25: a worker takes some memory anyway, and a tiny
     estimate would make the ratio of the whole kind huge.
   - Without: **1.1x** the largest peak of its kind. While nothing was measured, the unit
     starts only when nothing else runs on the server; once it was watched for 5 min,
     others of its kind may start with **3x** its peak so far. So `mem_gb`, even rough,
     makes a farm with many kinds start much faster.
   - Comparable: at most twice the `cost` and 1.5x the `mem_gb` of what was measured.
   - Running units count as soon as they exceed what was measured.
   - A done step: 1.1x the largest done step measured, at least 1 GB.
2. **Room.** A unit starts only if its need fits into: free memory − margin − what the
   running units may still grow by (their need minus what they use now). After 5 min on a
   unit, its own peak so far × 1.1 is its need. Margin default: 10 % of the server's memory.
3. **Measure.** Resident memory of each worker **and its child processes** (a `run()` that
   starts a program does its real work in a child), read from `/proc` every 2 s, plus the
   kernel's own peak of the worker and of its ended children. Shared pages count once per
   process, so a `run()` that forks is overestimated (the safe side). Measurements are
   shared through the status files and survive restarts.
4. **Shed.** If free memory falls below a quarter of the margin anyway, idle workers go
   home, then the unit whose loss costs least (time spent per GB freed) is released (not a
   failure), and no workers are added until the units of that kind are finished.
5. **After a death** that looks like lack of memory, the same cap.
6. **One worker always runs**, whatever its unit needs, unless its estimate exceeds the
   server's memory minus the margin: such units are left to larger servers (7.1).
7. A worker idle for more than a minute, refused for lack of memory, or holding far more
   than its next unit needs (Python does not give memory back), is sent home and replaced
   when needed.

### 7.6 Leaving instead of failing everything

- If the first 5 units on a server all fail, the server leaves: something is probably
  wrong with it (missing library, wrong path), not with the units.
- If 5 units of one row fail in a row on a server, that server leaves the row to others.
- If the disk is full, the server stops starting units and leaves once the running ones
  end; this is not counted against any unit.
- An error of the shared volume (an `OSError` from the folder) interrupts one scheduling
  step, which is retried every 5 s for up to 15 min before the server gives up.

---

## 8. Coordination over the shared folder

Everything relies on one guarantee that NFS and other shared volumes give: **rename is
atomic.**

- **Atomic files.** Write to a temporary name unique to this writer (host, pid, random),
  `fsync`, rename into place. Readers see the old file or the new one.
- **Owned folders.** A claim or lock is a folder containing `owner.json` (token, host, pid,
  pid namespace, server, time). It is built under a temporary name and renamed into place,
  so exactly one creator wins, and a process killed half-way leaves nothing nameless. If
  the rename's answer is lost (NFS retry), the creator checks whether the folder holds its
  token.
- **Removal with a token.** A folder is renamed away first, then checked: if it turned out
  to be someone else's by then, it is put back.
- **Volume clock.** Ages are measured with the shared volume's clock (mtime of a file just
  written), so servers whose clocks differ still agree.
- **Server lock and heartbeat.** Each master holds `servers/<name>.lock/` and touches it
  every 15 s from a thread. It is **stale** when not touched for 5 min, or immediately when
  its owner is on this host, in this pid namespace, and its process is gone. A process is
  identified by its pid **and its start time** (`/proc/<pid>/stat`), so a pid reused by an
  unrelated process does not keep a dead owner alive; a zombie (dead, not yet reaped by
  its parent) counts as gone.
- **Claims follow their server.** A claim records its server's lock token. It is dead when
  that server's lock is stale or held under another token. One heartbeat per server, not
  per claim.
- **Takeover gate.** Removing a dead holder's lock is itself guarded by an owned folder,
  and the holder is checked again after taking the gate, so two servers never both take
  over, and a slow one never removes a lock a fast one has just taken.
- **Decide on one owner, act through its token.** A takeover reads the owner first, judges
  *that* owner stale, and removes the folder only if it still carries that owner's token.
  If a live holder took the lock in between, its token differs and it is left alone.
- **Identity cannot be forged.** Extra fields recorded in `owner.json` (e.g. the server
  name of a claim) cannot replace the token or the identity fields.
- **Nothing blocks forever.** A folder at a lock's path without `owner.json` (not made by
  farmkit) ages from its own modification time and can be taken over.
- **Temporary names** are `<name>.<host>.<pid>.<8 hex>.tmp`, shortened with a hash when
  needed to stay within 255 bytes; clean-up removes only names of that form.
- **After a stall.** A master that was frozen or cut off from the volume may have lost its
  units to other servers although its own lock is intact, so it checks the claims of its
  running units: every 30 s, and before anything else after a gap of half the stale limit
  or an error of the volume. A unit that another server claimed is abandoned at once (its
  worker is killed) and not counted as a failure. If its lock is gone too, it signs in
  again and re-claims what its workers are computing; if another server took its name
  meanwhile, it leaves. A failure is only ever counted by the holder of the claim.
- **Stale views.** NFS clients remember for up to a minute which names exist. Before a
  verdict that costs something (recomputing a unit that may be done, declaring a server
  dead) farmkit changes the folder and looks again, which makes the client ask the volume.
- **Recording in the background.** A master marks a unit done, then releases its claim, in
  background threads, so that workers do not wait for these many small operations on a busy
  volume. To the other servers a unit is always either taken or done. If recording fails,
  the unit is taken for not done and computed again.
- **Few reads.** A refresh lists `claims/`, `done/` and `problems/` once, then reads only
  the rows that have something there and are not finished, 16 at a time. Its cost follows
  the rows being worked on, not the size of the farm.
- **Abandoned claims** are looked for every minute, not only when there is nothing else to
  do, so a row does not wait for its last items until the whole farm is over.

---

## 9. Processes

### 9.1 Master and workers

```mermaid
sequenceDiagram
  participant M as master
  participant W as worker
  M->>W: spawn (spawn method, own session)
  W->>W: check code version, setup(**args)
  W-->>M: ready
  loop until sent home
    M->>W: unit (item, previous)
    W-->>M: report("...") (any number)
    W-->>M: result (0/1, seconds, peak GB, message)
  end
  M->>W: None (go home)
  W->>W: cleanup()
```

- Communication is one pipe per worker. The master waits on all pipes and all worker
  process sentinels at once, so it sees results and deaths immediately.
- User code never runs in the master: a crash of user code cannot take the master (and its
  claims) down, and a death is seen as a death.
- A worker that dies with `MemoryError` exits with a dedicated code, so it is reported as
  out of memory.

### 9.2 Signals and stopping

- `farmkit stop <folder>`: every server finishes its running units and exits (**drain**).
  `--now`: running units are killed and released. `--server NAME`: only that one.
  `--wait`: return when they have stopped (not waiting for servers that went silent).
- A stop request is a file; a server obeys requests written after it started (volume clock).
- Ctrl-C (or SIGTERM / SIGHUP) on a master: once = drain, twice = now. Under `nohup`, SIGHUP
  stays ignored.

### 9.3 Children and orphans

- Each worker runs in its own session and process group, and ignores Ctrl-C (the master
  decides). Killing a worker kills its whole group, so a command it started dies too.
- Each worker watches its master. If the master disappears (killed with SIGKILL), the worker
  kills its own group and exits, so no unit keeps running unclaimed.
- Whenever a worker exits, for any reason (sent home, master gone, setup failed, out of
  memory), it first kills the other processes of its group: children that `run()` left
  behind do not outlive it. If it was killed itself, the master does so, before it frees the unit.

### 9.4 Detached servers

`run(detach=True)` forks the calling process into a new session (double fork), before
the master starts any thread or worker, with output to `<folder>/logs/<server>-<time>.log`.
The caller gets control back after a short check that the master did not exit at once, and
is told how to follow, check and stop it. Detached servers do not survive a reboot.

---

## 10. Commands and API

### 10.1 Python

```python
from farmkit import Farm

farm = Farm.create(folder, inputs=rows, worker=Worker, args={...},
                   version=["analysis.py", "model.py"], max_errors=2,
                   row_order="few_first", start="spread")
farm.run(Worker)                         # this server joins (see run() below)

Farm(folder).run(Worker)                 # another server joins: no inputs needed
Farm(folder).check()                     # anywhere, no user code: prints the report
Farm(folder).status()                    # the same as plain data
Farm(folder).stop(now=False)
Farm(folder).extend(more_rows)           # append rows (3.3)
Farm(folder).reserve(units, "box")    # computed elsewhere (10.4); returns what it got
Farm(folder).reserved("box")          # what it still holds
Farm(folder).adopt(units, Worker)        # validate, then mark done (results copied back)
Farm(folder).release("box")           # give back the rest (or only the units given)
```

`run()` takes the per-server choices:

```python
farm.run(Worker,
         workers="auto",          # or a number (7.4)
         margin_gb=None,          # memory to leave free; default 10 % (7.5)
         max_workers=None,        # cap for "auto"; default the usable CPUs
         name=None,               # server name; default the host name
         only=None,               # row names or shell-style patterns, e.g. ["bfs-*"]
         retry_failed=False,      # given-up units are tried again (5.1)
         revalidate=False,        # validate every finished item first (5.3)
         new_version=False,       # accept code that changed since the last run (11)
         detach=False)            # run in the background (9.4)
```

### 10.2 Command line

`farmkit`, or `python -m farmkit`; `farmkit COMMAND --help` lists the options.

```
farmkit create  FOLDER --inputs FILE [options] -- COMMAND [ARG ...]
farmkit create  FOLDER --inputs FILE [options] --worker FILE.py:Class [--arg KEY=VALUE ...]
farmkit run     FOLDER [--workers N] [--only ROW ...] [--retry-failed] [--detach] ...
farmkit check   FOLDER [--running] [--failed] [--json]
farmkit stop    FOLDER [--now] [--server NAME] [--wait]
farmkit extend  FOLDER --inputs FILE
farmkit reserve FOLDER OWNER ITEM ...          release FOLDER OWNER [ITEM ...]
farmkit adopt   FOLDER ITEM ... | --owner OWNER
```

- **Inputs** come from a file: `.json` (a list, or `{row name: [items]}`), `.jsonl`, `.csv` (a dict
  per line), or text with one item per line (also from standard input, `-`). For items that are
  dicts, `--row-name`, `--group`, `--cost` and `--mem-gb` name the field to use.
- **`run` finds the class by itself**: `farm.json` records its module and the path of its file.
  If that is elsewhere on this server: `--worker`. `create --worker` also records the class's own
  file as code to be checked (11); `--version-file` adds others.
- `create` and `run` are separate, as only one server creates and all run.
- Exit codes of `run`: 0 all finished, 1 something is left (also after a stop), 2 it could not start.

### 10.3 What `check` shows

1. Per group: units total, done, running, pending, retrying, given up; a rough time left
   (average duration of the group's finished units × what is left / units running).
2. Per row not finished: items done / total, workers on it, failures.
3. Servers: alive or silent (no heartbeat for 90 s: crashed?) or gone, workers busy, free
   memory, why no more workers (memory, measuring, capped after a death).
4. Running units (`--running`): server, time so far, latest `report()` text.
5. Given-up units: last line of their error, and the path of the full record.
6. Units that no live server can take (too large for every server seen).
7. Reserved units, per owner.

### 10.4 Reservations: work done elsewhere

For a machine that cannot see the shared folder. `units` is a list of row names, shell-style
patterns and `(row name, index)` pairs.

1. `reserve(units, owner)` keeps units from being computed here. What is done, running or
   reserved by another owner is left out: only what it returns belongs to the owner.
   Reserving the same again is harmless.
2. The project copies what is needed to the other machine, and may run a farm of its own there.
3. When results come back, the project copies them into place and calls `adopt(units, Worker)`.
   It validates each unit in worker processes, marks the usable ones done (whether they were
   reserved, pending or given up), and returns what it adopted, what was done already, and why
   it refused the others, which stay as they were. A class without `validate` is refused.
4. `release(owner)` gives back the rest, and `run` does it, and the done steps.

A reservation is a claim without a server, with the owner's name instead: so it excludes
everybody by the same atomic rename as any claim, and it never goes stale. Servers do not wait
for reserved units: when only those are left they end with code 1 ("reserved units left").
Copying files is the project's job, not farmkit's.

---

## 11. Code version

Servers must run the same code, or results differ silently.

- `farm.json` records a hash of each file given in `version=` (the user lists them: farmkit
  cannot see what a function imports) and one of farmkit's own source. Files are recorded
  relative to the folder of the worker's module, as the project may be somewhere else on
  another server. The message of a refusal names the files that differ.
- A server that differs is refused. `run(new_version=True)` makes its code the farm's, but only
  if no other server is running. What is finished is kept (`revalidate` can look at it). The
  list of files stays the one given at create.
- The check comes **after** signing in, one server at a time (`version.lock`): a server that
  changes the version either sees an older one signed in, and is refused, or has recorded the
  new version before the other looks.
- Every worker checks again when it starts, as it has just imported the files. If they changed
  under a running server, it computes nothing, and the server leaves when its running units
  end. Workers that started before the change go on with what they imported.

---

## 12. Defaults

Chosen by judgement rather than measured: open to tuning.

| Constant | Value |
|---|---|
| heartbeat period | 15 s |
| stale (server presumed dead) | 5 min |
| silent (shown as "crashed?" in `check`) | 90 s |
| status file written every | 10 s |
| other servers' progress read every | 20 s (5 s when idle) |
| abandoned claims looked for every | 60 s |
| idle worker sent home after | 60 s |
| memory read at most every | 0.25 s, watched every 2 s |
| unmeasured units reserved | 3.0 × estimate |
| measured units reserved | 1.1 × measurement |
| memory margin | 10 % of the server's memory |
| volume errors retried for | 15 min, every 5 s |
| failures in a row before leaving | 5 |
| second look at items that seem invalid | after 65 s |

---

## 13. Examples

### 13.1 Trace analysis (rows with state and a done step)

- Rows: benchmarks. Items: kernels, in order. `cost`: bytes of trace of the kernel.
  `mem_gb`: from a formula on the kernel's memory image.
- `setup`: load lookup tables. `run`: replay one kernel; reuse the memory image left by the
  previous kernel when `self.previous` is that kernel, else load it from disk. Several
  granularities are computed in one pass inside `run` (one crash loses all of them).
- `validate`: the kernel's checkpoint loads, its log file exists, it replayed something.
- `done`: export the benchmark's results.
- To spread a benchmark with few but long kernels over more workers, the project can make rows
  of (benchmark, granularity) instead, at the cost of one pass per granularity. Not worth it for
  short ones: every pass repeats the replay, about twice the work in all.
- Order: `few_first`; start: `spread`.

### 13.2 Simulation campaign (independent items, commands)

- Flat list: one item per simulation; `group` = mode and capacity; `mem_gb` = 32 or 90 by
  mode; `max_errors=1` (failures are deterministic and runs are long).
- Worker: `run` removes the previous partial output, then runs the simulation script with
  `subprocess` in the worker's process group, so that the simulator never outlives it. It
  raises with the reason from the simulator's log if that failed, and `MemoryError` if the
  simulator was killed: that is a death, tried again with fewer workers, not an error.
  `report()`: kernels launched so far, counted in what the log gained since the last look.
- `validate`: the simulation's own "finished" marker exists. `run` starts by looking at it too, so
  the farm folder can be thrown away.
- Whether the simulator can load on this server is checked before joining the farm.
- Packing simulations for an offline machine: `reserve`, copy, run there, copy back,
  `adopt` (10.4). This needs a `validate`.
- Adding capacities to a running campaign: `extend`.

---

## 14. The code

| Module | |
|---|---|
| `fs.py` | atomic files, owned folders, locks, the volume's clock (section 8, [reference](docs/fs.md)) |
| `folder.py` | what is where in the farm's folder (section 6) |
| `master.py` | one per server: scheduling, workers, stopping, signals (sections 7 to 9) |
| `worker.py` | the worker process, and `FarmWorker` |
| `auto.py`, `memory.py` | what units need in memory; what the machine has, and processes use (7.5) |
| `bulk.py` | validating many items at once, in worker processes (5.3) |
| `away.py` | units computed elsewhere: reserve, release, adopt (10.4) |
| `version.py` | hashes of the code, and what differs (section 11) |
| `check.py` | the progress report (10.3) |
| `command.py` | workers that run a command per item (4.4) |
| `farm.py`, `cli.py` | the API and the command line (section 10) |

How to test it: [CONTRIBUTING.md](CONTRIBUTING.md).

What has been tried on real work: a trace analysis (13.1) and a simulation campaign (13.2) give the
same results as without farmkit, also with servers killed and frozen, on one machine. Sharing work,
rows and taking over were also run on two servers with a network volume
(`tests/two_servers.py`). Automatic workers, `extend`, reservations and the version check have
only been run on one machine so far.

---

## 15. Decisions

| Point | Decision |
|---|---|
| Creation API | `Farm.create(...)`, a class method; no separate builder object. |
| Minimum Python | 3.10. Raise it only for a concrete reason. |
| Inputs format | One JSON file per generation: `create` writes the first, each `extend` one more (3.3). |
| Done markers | One small file per item (`done/<row>/<index>`): created atomically, no lock and no read-modify-write, so servers finishing items of the same row never contend. |
| Filters | By row name: `run(only=[...])` takes names or shell-style patterns (`bfs-*`). Row `tags` were dropped, as filters were their only use. |
| `setup` arguments | JSON (`args.json`), so the folder is not Python-only by design. |
| `validate` after each `run` | Yes: an item that returns 0 but does not validate is an error (5.3). `validate` is cheap by contract. |
| Default number of workers | `"auto"`. |
| Command worker | No shell between farmkit and the command (4.4): safe with any item, and nothing to quote. |
| Stopped early | `run` ends with 1 if anything is left, also after a normal stop: a script must not take it for finished. |

## 16. Future work

- **`Redo([items])`** from a done step (5.4), if a real case appears.
