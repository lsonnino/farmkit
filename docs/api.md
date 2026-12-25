# Python API

```python
from farmkit import Farm, FarmWorker, Item, Row, atomic_open
```

[`Farm`](#farm) · [`FarmWorker`](#farmworker) · [`Item`, `Row`](#item-row) ·
[`Command`, `CheckedCommand`](#command-checkedcommand) · [`atomic_open`](#atomic_open) ·
[what `status` returns](#status) · [errors](#errors)

---

## Farm

### `Farm.create(folder, inputs, worker, args=None, version=None, max_errors=2, max_deaths=3, row_order='given', start='sequential')`

Writes a new farm and returns it. Everything is checked before anything is written.

| Parameter | |
|---|---|
| `folder` | created if needed. `FileExistsError` if it holds a farm already |
| `inputs` | a list of values or `Item`s, each a row of its own; a dict `{row name: [items]}`; or a list of `Row`s. A list of lists is a list of values |
| `worker` | the `FarmWorker` subclass |
| `args` | dict of keyword arguments for its `setup`; must survive JSON |
| `version` | files the results depend on. Relative paths start at the folder of the worker's module. Servers where one differs are refused. farmkit's own code is always checked |
| `max_errors`, `max_deaths` | errors, and dead workers, before an item is given up |
| `row_order` | `'given'`, `'smallest'`, `'largest'` or `'few_first'` ([guide](guide.md#in-which-order)) |
| `start` | `'sequential'` or `'spread'` |

### `Farm(folder)`

An existing farm. `FileNotFoundError` if there is none. `farm.path` is its folder.

### `farm.run(worker, workers='auto', name=None, only=None, retry_failed=False, detach=False, margin_gb=None, max_workers=None, revalidate=False, new_version=False)`

Works on the farm with this server until nothing is left, or it is stopped. Returns a
`RunResult`.

| Parameter | |
|---|---|
| `worker` | the class the farm was created with |
| `workers` | a number, or `'auto'`: as many as the memory allows |
| `margin_gb`, `max_workers` | for `'auto'`: memory to leave free (10 %), and at most this many workers (the usable CPUs) |
| `name` | of this server; must be unique among those running (the host name) |
| `only` | row names or shell-style patterns: only those, here |
| `retry_failed` | try again what was given up |
| `revalidate` | first validate every finished item; compute again those refused, without counting an error, and the `done` step of their rows |
| `new_version` | go on although the code changed. Refused while another server is running |
| `detach` | run in the background and return at once |

Called from the main thread, it handles Ctrl-C, SIGTERM and SIGHUP: once to finish the running
items and stop, twice to stop now. Under `nohup`, SIGHUP stays ignored.

**`RunResult`**: `code` (0: everything is finished; 1: something is left), `state` (the reason, as
text), `server`, `pid`, and `log` (with `detach`, the path of the log).

### `farm.check(running=False, failed=False, file=None)`

Prints the progress, and returns the text. `running`: also what each worker is doing. `failed`: all
that was given up, not only the first 20.

### `farm.status()`

The same as data: [see below](#status).

### `farm.stop(now=False, server=None, wait=False, timeout=None)`

Asks all servers, or one, to finish their running items and stop; with `now`, to drop them. `wait`:
return when they have stopped, or raise `TimeoutError` after `timeout` seconds. Returns the
names of the servers asked.

### `farm.extend(inputs)`

Adds rows, in any form that `create` takes. Returns their names. `ValueError`, and nothing is
added, if one of them is taken.

### `farm.reserve(units, owner)`, `farm.reserved(owner=None)`, `farm.release(owner, units=None)`

Keep items from being computed here because `owner`, any name, computes them elsewhere; list what
is reserved; give it back. `units` is a list of row names, patterns and `(row name, index)`
pairs. All three return `(row name, index)` pairs; `reserve` only those that `owner` now has: what
is done, running or reserved by others is left out.

### `farm.adopt(units, worker, workers=4)`

Takes over results computed elsewhere and copied into place, reserved or not. Each is validated, in
`workers` processes, and marked done if it is usable. Needs a worker with `validate`. `done` steps
are left to the next `run`.

Returns an **`Adopted`**: `adopted` and `already` (done before), lists of `(row name, index)`, and
`refused`, a dict from such pairs to the reason.

---

## FarmWorker

Extend it at the top level of a module. See the [guide](guide.md#3-writing-a-worker) for an example
and the rules your code must follow.

| Method | |
|---|---|
| `setup(self, **args)` | once per worker process, with the farm's `args`. If it raises, the server leaves |
| `run(self, item)` | **required.** Returns 0 (done) or 1 (error). Raising is an error; `MemoryError` counts as a death of the worker |
| `validate(self, item)` | whether the item's output can be used: `True` or `False`. An exception means no, except an `OSError` other than a missing file, which means "cannot tell" |
| `done(self, row)` | once all items of a row are done and valid. `row` is a **`DoneRow`** with `name`, `group` and `items` (their values). Returns as `run` |
| `cleanup(self)` | when the worker is sent home; not if it is killed |
| `report(self, text)` | call it to tell `check` how far the item is. Cheap; at most 200 characters |

| Attribute | |
|---|---|
| `self.unit` | `(row name, index)` being computed; `(row name, None)` in `done` |
| `self.previous` | `(row name, index)` this worker finished last, or `None` after a start, an error or a `done` |
| `self.farm_folder` | the farm's folder |

---

## Item, Row

**`Item(value, cost=1.0, mem_gb=None)`**: a value with hints: its relative amount of work, and an
estimate of the memory it takes. A plain value is the same as `Item(value)`.

**`Row(items, name=None, group=None)`**: items that belong together, in order. The name must be
unique; by default it is the item, if that is one short text or number, else a hash of the items.

---

## Command, CheckedCommand

Ready-made workers that run a program per item; `farmkit create ... -- COMMAND` uses them.

<!-- file: compress.py -->
```python
from farmkit import CheckedCommand, Farm

if __name__ == '__main__':
    farm = Farm.create('/shared/gz', ['/shared/x.txt', '/shared/y.txt'], CheckedCommand,
                       args=dict(command=['gzip', '-k', '{}'], creates='{}.gz'))
    farm.run(CheckedCommand, workers=2)
```

| `args` | |
|---|---|
| `command` | list of texts: the program and its arguments. `{}` and `{key}` as on the [command line](cli.md#create) |
| `cwd` | folder to run it in (default: where the server was started) |
| `creates` | `CheckedCommand` only, required: the file that must exist afterwards |

---

## atomic_open

**`atomic_open(path, mode='w', **kwargs)`**: as `open`, for writing a whole file. It appears under its
name only when the `with` block ends without an error. See the [reference](fs.md#41-atomic-files).

---

## status

`farm.status()`, and `farmkit check --json`. An `index` is a number, or `'done()'` for a row's final
step.

| Key | |
|---|---|
| `folder`, `settings` | the farm's folder, and what was fixed at `create` |
| `groups` | group name (`''` for none) → numbers of items: `total`, `done`, `running`, `pending`, `retrying`, `given_up`, `reserved`; of rows with a final step: `steps`, `steps_done`; and `average_s`, `left_s` (seconds or `None`), `cost_left` |
| `rows` | the rows not finished: `name`, `group`, `items`, `done`, `running`, `given_up`, `reserved`, and `step` (`waiting`, `running`, `blocked`, `given up`, `done`, or `None` without a final step) |
| `servers` | name → `alive`, `beat` (seconds since its last sign of life), `status` (what it last wrote) |
| `running` | `row`, `index`, `server`, `seconds`, `report`, `gb` |
| `given_up` | `row`, `index`, `last` (the error), `errors`, `deaths`, `server`, `time`, `path` of the record |
| `too_large` | items whose estimate no running server has the memory for: `row`, `index`, `mem_gb` |
| `reserved` | owner → number of items |

---

## Errors

| | |
|---|---|
| `TypeError`, `ValueError` | wrong arguments, a worker that is not the farm's, names that are taken or unknown |
| `FileExistsError`, `FileNotFoundError` | `create` on a farm; `Farm` on none |
| `RuntimeError` | `run`: a server of that name is running, or the code differs; `adopt`: the code differs |

What goes wrong *during* a run is not raised: it is logged (logger `farmkit`), counted, and shown by
`check`.
