# `farmkit.fs`: shared-folder coordination — API reference

`farmkit.fs` provides the primitives that farmkit's servers use to coordinate through a
folder on a shared volume, with no other communication channel. It is self-contained
(standard library only) and can be used on its own.

- **Module:** `farmkit/fs.py` (`atomic_open` is also exported as `farmkit.atomic_open`)
- **Requires:** Python ≥ 3.10, Linux (process liveness and identity are read from `/proc`)
- **Design rationale:** [DESIGN.md](../DESIGN.md), section 8

## Contents

1. [Guarantees and assumptions](#1-guarantees-and-assumptions)
2. [Concepts](#2-concepts)
3. [Examples](#3-examples)
4. [API reference](#4-api-reference)
   - [Atomic files](#41-atomic-files)
   - [Volume clock](#42-volume-clock)
   - [Processes](#43-processes)
   - [Owned folders](#44-owned-folders)
   - [Heartbeats and staleness](#45-heartbeats-and-staleness)
   - [`DirLock`](#46-dirlock)
   - [Clean-up](#47-clean-up)
   - [Constants](#48-constants)
5. [Errors, logging and threads](#5-errors-logging-and-threads)
6. [Limitations](#6-limitations)
7. [Testing](#7-testing)

---

## 1. Guarantees and assumptions

The module relies on a single property of the underlying file system: **`rename` is
atomic.** Local Linux file systems and NFS provide it. Everything else follows from it:

| Guarantee | Provided by |
|---|---|
| A reader never sees a partially written file | `atomic_open`, `write_json` |
| Of several processes creating the same owned folder at once, exactly one succeeds | `create_owned` |
| A process killed at any point leaves no anonymous half-created state | `create_owned`, `atomic_open` (temporary names are recognisable and removable) |
| A folder is removed only by, or on behalf of, the owner it belongs to | `remove_owned` with a token |
| Ages agree across machines whose clocks differ | `fs_now` (the volume's clock) |
| At most one live holder of a lock; a dead holder's lock is recovered | `DirLock` |

Assumptions made by callers' code are listed under [Limitations](#6-limitations).

---

## 2. Concepts

### Owned folder

An **owned folder** is a directory containing a file `owner.json` that names its creator.
Claims and locks are owned folders. Its content is written before the folder becomes
visible under its final name, so an owned folder is never observed without its owner.

```json
{
  "token": "3f2a9c0e5b7d4e1f8a6b2c9d0e4f7a1b",
  "host": "server-a",
  "pid": 81234,
  "pidns": "pid:[4026531836]",
  "pstart": 912873455,
  "since": "2026-12-22 14:03:11",
  "server": "server-a"
}
```

| Field | Meaning |
|---|---|
| `token` | Random identifier of this ownership. Every destructive operation is conditioned on it. |
| `host`, `pid`, `pidns`, `pstart` | The creating process: host name, process id, pid namespace (container), and process start time. A pid is only meaningful together with its namespace and start time. |
| `since` | Local creation time, for humans. |
| other fields | Caller-supplied extras (e.g. `server` above). |

### Heartbeat and staleness

The modification time of `owner.json` is the owner's **heartbeat**. An owner refreshes it
(`touch`) while alive. An owned folder is **stale** — its owner is considered gone — when
either:

- the owner is a process on **this** host, in **this** pid namespace, and that process no
  longer runs (it exited, is a zombie, or its pid now belongs to another process): decided
  immediately; or
- its heartbeat is older than `stale_s` seconds (default 300), measured on the volume's
  clock: the only test available for owners on other machines.

### Volume clock

Machines sharing a volume rarely have exactly synchronised clocks. All ages are therefore
computed against `fs_now(folder)`: the modification time the volume assigns to a file
created there, i.e. the volume's own notion of "now".

### Lock acquisition and takeover

```mermaid
flowchart TD
  A["try_acquire()"] --> B{"create_owned(path)<br/>succeeds?"}
  B -- yes --> H["held: heartbeat thread<br/>touches every beat_s"]
  B -- no --> C{"current holder<br/>stale?"}
  C -- no --> F["False: a live holder"]
  C -- yes --> G["take the gate path.takeover<br/>(an owned folder)"]
  G --> J{"re-read holder:<br/>still that stale owner?"}
  J -- yes --> K["remove_owned(path, its token)"]
  J -- no --> L["leave it alone"]
  K --> M["release gate,<br/>create_owned once more"]
  L --> M
  M --> H2{"succeeds?"}
  H2 -- yes --> H
  H2 -- no --> F
```

The gate serialises takeovers: two processes never both remove the same dead holder's
lock, and a slow process never removes a lock that a faster one has just taken over.
Removal always goes through the stale owner's token, so a live holder that appeared in the
meantime is never removed.

---

## 3. Examples

Write a result atomically:

```python
from farmkit import atomic_open

with atomic_open('/shared/out/result.csv') as f:
    f.write(header)
    for row in rows:
        f.write(row)
# result.csv appears here, complete. If the block raised, nothing changed.
```

Claim a unit of work exactly once across servers:

```python
from farmkit import fs

token = fs.create_owned('/shared/farm/claims/bfs/000012', server='server-a')
if token is None:
    pass                                    # somebody else has it
else:
    try:
        do_work()
    finally:
        fs.remove_owned('/shared/farm/claims/bfs/000012', token)
```

Hold a lock for the duration of a block:

```python
from farmkit import fs

with fs.DirLock('/shared/farm/settings.lock', what='the farm settings'):
    settings = fs.read_json('/shared/farm/farm.json', {})
    settings['servers'] = settings.get('servers', 0) + 1
    fs.write_json('/shared/farm/farm.json', settings)
```

Hold a lock for the lifetime of a long-running process, and react if it is lost:

```python
from farmkit import fs

lock = fs.DirLock('/shared/farm/servers/server-a.lock', server='server-a')
if not lock.try_acquire():
    raise SystemExit('server-a is already running')
try:
    while working:
        step()
        if lock.lost():                     # stalled long enough for others to take over
            handle_lost_lock()
finally:
    lock.release()
```

---

## 4. API reference

Unless stated otherwise, paths are ordinary strings and may be relative.

### 4.1 Atomic files

#### `atomic_open(path, mode='w', **kwargs)`

Context manager that opens a temporary file next to `path` for writing; on normal exit the
data is flushed, `fsync`ed and renamed to `path`.

| Parameter | Description |
|---|---|
| `path` | Final location. Its parent folder must exist. |
| `mode` | `'w'` (text) or `'wb'` (binary); `'wt'` is accepted. |
| `**kwargs` | Passed to `open()` (e.g. `encoding`, `newline`). |

- **Yields:** the open file object.
- **On exception inside the block:** the temporary file is removed, `path` is unchanged,
  and the exception propagates.
- **Raises:** `ValueError` for any other mode (`'a'`, `'x'`, `'r+'`, `'w+'`, …): a rename
  replaces a whole file and cannot append or create exclusively. `OSError` from the file
  system.

#### `write_json(path, obj, indent=1)`

Writes `obj` as JSON to `path` atomically (via `atomic_open`), followed by a newline. Creates
missing parent folders. `indent=None` writes compact JSON.

- **Raises:** `TypeError` if `obj` is not JSON-serialisable (the file is left unchanged); `OSError`.

#### `read_json(path, default=None)`

Returns the parsed content of `path`, or `default` if the file does not exist, a component
of the path is not a folder, or the content is not valid JSON.

- **Raises:** other `OSError`s (permissions, an unresponsive volume). An unreadable file is
  deliberately not reported as missing.

#### `unique_tmp(path, suffix='.tmp')`

Returns a temporary name next to `path`, unique to the calling process and call:
`<name>.<host>.<pid>.<8 hex digits><suffix>`. If the result would exceed 255 bytes, the
name and host parts are shortened and completed with a hash of their full value, so
distinct long names stay distinct. Used internally; exposed for callers that need the same
convention.

### 4.2 Volume clock

#### `fs_now(folder)`

Returns the current time, in seconds since the epoch, according to the volume holding
`folder` (the modification time of a probe file created and immediately removed there).

- **Fallback:** if `folder` is not writable (`PermissionError`, read-only file system),
  returns the local `time.time()`.
- **Raises:** `FileNotFoundError` if `folder` does not exist; other `OSError`s.
- **Cost:** one create, one `stat` and one remove on the volume. Pass the result as `now=` to
  the functions of 4.5 to evaluate many folders against one reading.

#### `see_changes(folder)`

Makes this machine look at the real content of `folder` (created if missing) by changing it.
NFS clients may remember for up to a minute which names exist in a folder; a look at a name
following this call sees what other servers did. Best effort: use it to avoid the cost of a
stale answer, not where a stale answer would be incorrect.

- **Raises:** `OSError` from the file system.

### 4.3 Processes

#### `identity()`

Returns `{'host', 'pid', 'pidns', 'pstart'}` for the calling process. Computed on each call,
so a forked child reports itself, not its parent.

#### `pid_alive(pid, start=None)`

Whether process `pid` is running on this host and in this pid namespace.

| Returns `False` when | Returns `True` when |
|---|---|
| no such process | the process runs (also if owned by another user) |
| the process is a zombie or dead (`/proc/<pid>/stat` state `Z`, `X`) | the answer cannot be determined (invalid `pid`, `/proc` unreadable) |
| `start` is given and differs from the process's start time (pid reused) | |

The bias toward `True` is intentional: concluding wrongly that a process is gone could hand
its claims to another process while it still runs.

#### `process_start(pid)`

The start time of process `pid` in clock ticks since boot (`/proc/<pid>/stat`, field 22), or
`None` if unavailable. With the pid it identifies a process uniquely across pid reuse.

#### `pid_namespace()`

An identifier of the calling process's pid namespace (e.g. `'pid:[4026531836]'`), or `''` if
unavailable. Pids from different namespaces (containers) are not comparable.

#### `gone_here(owner)`

Given an `owner.json` record, returns `True` only if the owner is a process of this host and
pid namespace that is not alive (per `pid_alive`, start time included). Returns `False` if it
is alive, belongs to another host or namespace, or the record lacks a namespace.

### 4.4 Owned folders

#### `create_owned(path, **extra)`

Creates the owned folder `path` atomically and returns the new owner's token, or `None` if
`path` already exists.

| Parameter | Description |
|---|---|
| `path` | Folder to create. Missing parent folders are created. |
| `**extra` | JSON-serialisable fields added to `owner.json`. |

- **Procedure:** builds the folder and its `owner.json` (`fsync`ed) under a temporary name,
  then renames it to `path`. The rename fails if `path` exists and is non-empty, which an
  owned folder always is.
- **Lost replies:** if the rename reports an error but `path` holds the new token (an NFS
  retry of a rename that had succeeded), the token is returned.
- **Transient `ENOENT`** (the temporary folder or a parent removed concurrently) is retried
  up to three times; if it persists, `None` is returned.
- **Raises:** `ValueError` if `extra` contains a reserved field (`RESERVED`: `token`, `host`,
  `pid`, `pidns`, `pstart`, `since`); `NotADirectoryError` if a file is at `path`; other
  `OSError`s; `TypeError` if an extra is not JSON-serialisable (checked before anything is
  created).

#### `remove_owned(path, token=None)`

Removes the owned folder `path` and returns whether it was removed.

- **With `token`:** removes only if `owner.json` carries that token. The token is checked
  before anything is moved, then again after the folder has been renamed to a temporary
  name; if the owner changed in between, the folder is renamed back.
- **Without `token`:** removes unconditionally. Reserve this for folders whose owner is known
  to be gone.
- **Returns** `False` if the folder does not exist or belongs to another token.
- **Atomicity:** the folder disappears from `path` in one rename; its contents are deleted
  afterwards under the temporary name.

#### `read_owner(path, strict=False)`

Returns the `owner.json` record of `path`, or `{}` if the folder or file does not exist.

- **`strict=False`:** any other read or parse failure also returns `{}`.
- **`strict=True`:** other failures raise `OSError`, for callers that must not mistake an
  unreadable volume for an absent owner.

#### `touch(path)`

Refreshes the heartbeat of the owned folder `path` (sets the modification time of its
`owner.json` to now).

- **Raises:** `FileNotFoundError` if the folder is gone; other `OSError`s.

### 4.5 Heartbeats and staleness

#### `heartbeat_age(path, now=None)`

Seconds since the owned folder `path` was last touched, never negative; `None` if it does not
exist.

| Parameter | Description |
|---|---|
| `now` | A `fs_now()` reading of the same volume; if omitted, one is taken in the parent folder of `path`. |

A folder at `path` without `owner.json` ages from the folder's own modification time. If the
parent folder disappears while the age is computed, returns `None`.

#### `stale_owner(path, stale_s=STALE_S, now=None)`

Returns `(owner, stale)`: the `owner.json` record of `path` (`{}` if none) and whether that
owner is gone (see [Heartbeat and staleness](#heartbeat-and-staleness)).

The record is read **before** the heartbeat. If the owner changes between the two reads, the
age measured is the newer owner's, so the result errs toward "alive". Act on a stale owner
only through its token — `remove_owned(path, owner['token'])` — so that an owner who replaced
it in the meantime is not affected.

#### `is_stale(path, stale_s=STALE_S, now=None)`

`stale_owner(path, stale_s, now)[1]`. Returns `False` for a folder that does not exist.

### 4.6 `DirLock`

```python
class DirLock(path, what='', stale_s=STALE_S, beat_s=BEAT_S, poll_s=0.5, **extra)
```

An inter-process, inter-host lock implemented as an owned folder at `path`, kept alive by a
daemon thread that touches it every `beat_s` seconds while held.

| Parameter | Description |
|---|---|
| `path` | Location of the lock folder. Missing parent folders are created. |
| `what` | Human-readable name used in log messages (default: `path`). |
| `stale_s` | Heartbeat age after which a holder on another host is considered dead. |
| `beat_s` | Heartbeat period. Must be smaller than `stale_s`, ideally by a factor of 10 or more. |
| `poll_s` | Interval between attempts in `acquire()`. |
| `**extra` | Fields recorded in the lock's `owner.json` (see `create_owned`). |

- **Raises (constructor):** `ValueError` if `beat_s >= stale_s`.
- **Not re-entrant:** acquiring a `DirLock` object that already holds the lock raises
  `RuntimeError`. Separate `DirLock` objects on the same path exclude each other, also
  within one process.
- **Context manager:** `with DirLock(path) as lock:` acquires (waiting without timeout) and
  releases on exit.

#### `acquire(timeout=None)`

Waits until the lock is held, taking it over from a stale holder when possible. Logs once at
`INFO` level if the wait exceeds 2 seconds. Returns `self`.

- **Raises:** `TimeoutError` after `timeout` seconds; `RuntimeError` if already held by this
  object; `ValueError` if `extra` contains a reserved field (detected at the first attempt).

#### `try_acquire()`

Makes one attempt without waiting for a live holder. If the holder is stale, performs a
takeover first (see [the diagram](#lock-acquisition-and-takeover)). If the lock was released
between the first attempt and the staleness check, attempts once more. Returns whether the
lock is now held.

#### `release()`

Stops the heartbeat thread and removes the lock folder **if it still carries this object's
token**. A lock that was taken over by another process is left untouched. Calling
`release()` on an object that does not hold the lock does nothing.

#### `still_mine()` and `lost()`

Both read the lock's current owner. They differ in how they treat an unreadable volume:

| Method | Returns `True` when | When the volume cannot be read |
|---|---|---|
| `still_mine()` | the lock carries this object's token | `False` — use before destructive actions |
| `lost()` | the lock certainly carries another token, or none | `False` — use to decide to give up |

#### `is_stale()`

`is_stale(self.path, self.stale_s)`: whether the current holder (whoever it is) is gone.

#### Properties

| Property | Description |
|---|---|
| `token` | This object's ownership token while held, else `None`. |
| `held` | Whether this object acquired the lock and has not released it. It may have been taken over since; see `lost()`. |

### 4.7 Clean-up

#### `remove_dead_tmp(folder, min_age_s=STALE_S)`

Removes temporary files and folders left directly in `folder` by processes killed while
writing (only names in the format produced by `unique_tmp`; other files, including other
names ending in `.tmp`, are never touched). Not recursive. Returns the number removed.

| Parameter | Description |
|---|---|
| `min_age_s` | Entries younger than this, on the volume's clock, may still be in use by a live writer and are kept. Pass `0` only if no other process can be writing in `folder`. |

### 4.8 Constants

| Name | Value | Meaning |
|---|---|---|
| `BEAT_S` | `15.0` | Default heartbeat period of a `DirLock` (s). |
| `STALE_S` | `300.0` | Default heartbeat age after which an owner is considered dead (s). |
| `GATE_STALE_S` | `60.0` | Staleness limit of a takeover gate, which is held for milliseconds (s). |
| `OWNER` | `'owner.json'` | Name of the owner record inside an owned folder. |
| `RESERVED` | `('token', 'host', 'pid', 'pidns', 'pstart', 'since')` | `owner.json` fields set by `create_owned`, not overridable. |
| `TMP` | `'.tmp'` | Suffix of temporary names. |
| `TMP_NAME` | compiled regex | Matches temporary names produced by `unique_tmp`. |
| `MAX_NAME` | `255` | Longest file name assumed to be accepted, in bytes. |

---

## 5. Errors, logging and threads

**Error conventions.** "Absent" and "unknown" are distinguished: functions that report a
missing file or owner (`read_json`, `read_owner`, `heartbeat_age`) do so only for genuine
absence; other `OSError`s propagate (or, for `read_owner` without `strict`, are reported as
absent, as documented). Liveness checks resolve doubt toward "alive".

**Logging.** Messages go to the standard `logging` logger named `farmkit`:

| Level | Event |
|---|---|
| `INFO` | `DirLock.acquire` has waited more than 2 s for a live holder |
| `WARNING` | a lock was taken over from a dead holder |
| `WARNING` | `remove_owned` found that the folder changed owner twice during removal (one owner lost its folder and will see `lost()`) |

The module does not configure logging. Without configuration, Python prints warnings to
standard error and drops `INFO` messages.

**Threads and processes.** Each held `DirLock` runs one daemon thread. Do not `fork` while
holding a lock: the child would inherit the lock's token without its heartbeat thread.
Start subprocesses with the `spawn` or `forkserver` method, or with `subprocess`. The
functions of this module hold no global state and are safe to call from several threads.

---

## 6. Limitations

- **Empty folders.** `create_owned` succeeds if an **empty** folder exists at `path`, because
  renaming a directory over an empty one is permitted. farmkit never leaves empty folders at
  owned paths; other code must not create them there.
- **Heartbeat clock.** Ages assume that `touch` stamps `owner.json` with the volume's clock,
  as file creation does. This was verified on the target NFS volume (23 Dec 2026: server
  1625 s ahead of the volume, heartbeat 0 s from it). On another kind of volume, check with
  `test_touch_uses_the_volume_clock`, which only tells on a machine whose clock differs from
  the volume's by more than a few seconds ([Testing](#7-testing)).
- **Stalled holders.** A holder whose process is suspended or cut off from the volume for
  longer than `stale_s` loses its lock to another process without knowing it until it calls
  `lost()` or `still_mine()`. Code protected by a lock must be designed so that, in this rare
  case, a second holder causes no damage (e.g. idempotent work and atomic writes).
- **Same host, other namespace.** A dead owner in another container on the same machine is
  detected only through its heartbeat age, not immediately.
- **Linux only.** Process identity and liveness rely on `/proc`.

---

## 7. Testing

The tests are in `tests/test_fs.py` and use only the standard library:

```bash
cd farmkit
python3 -m unittest -v
```

By default they run in a fresh folder under the system's temporary directory. Set
`FARMKIT_TEST_DIR` to run them on another volume, which is the relevant test for a shared
deployment:

```bash
FARMKIT_TEST_DIR=/path/on/nfs/farmkit-test python3 -m unittest -v
```

The tests do not compare the volume's clock with the machine's and wait for events rather
than fixed times, so they also hold on a busy volume whose clock is minutes away; they then
take several minutes.

Coverage includes: concurrent writers never exposing partial files; exactly one winner in
races between processes to create the same owned folder; mutual exclusion of `DirLock`
across processes; takeover from dead holders on the same host (immediate) and silent holders
elsewhere (after `stale_s`); exactly one winner among concurrent takeovers; a live holder
surviving a takeover that races with it; a lost lock untouched by its former holder's
heartbeat and release; zombie and reused-pid detection; long and non-ASCII names; and a
randomised test in which lock holders and waiters are repeatedly killed with `SIGKILL`
while a marker file verifies that two live holders never overlap.
