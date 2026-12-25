# Command line

`farmkit COMMAND --help` shows the same in short. `python -m farmkit` is the same as `farmkit`.

`FOLDER` is always the farm's folder. An `ITEM` is a row's name, a shell-style pattern (`'bfs-*'`,
in quotes), or `NAME[INDEX]` for one item of a row, counted from 0.

Exit codes: `0` success, `2` wrong use or it could not start; `1` as said below.

| Command | |
|---|---|
| [`create`](#create) | write a new farm |
| [`run`](#run) | work on it with this server |
| [`check`](#check) | show the progress |
| [`stop`](#stop) | stop the servers |
| [`extend`](#extend) | add items |
| [`reserve`, `release`, `adopt`](#reserve-release-adopt) | items computed on other machines |

## create

```
farmkit create FOLDER --inputs FILE [options] -- COMMAND [ARG ...]
farmkit create FOLDER --inputs FILE [options] --worker FILE.py:Class
```

Writes the farm; nothing runs yet. Refused if the folder holds a farm already.

**Inputs**

| `--inputs` | Items |
|---|---|
| `FILE.json` | a list of values, or `{"row name": [items], ...}` |
| `FILE.jsonl` | one JSON value per line |
| `FILE.csv` | one dict per line, with the fields of the header (all texts). Refused if a line has more or fewer |
| any other file | one text per line; empty lines are skipped |
| `-` | standard input, as text |

| About the items | |
|---|---|
| `--row-name KEY` | field that names the item (must be unique). Not for inputs with named rows |
| `--group KEY` | field with its group. Not for inputs with named rows |
| `--cost KEY` | field with its relative amount of work |
| `--mem-gb GB\|KEY` | estimate of its memory: a number for all, or a field |

**What to run: a command**, after `--`

| | |
|---|---|
| `{}` | the item; as JSON if it is not a text |
| `{key}` | a field of an item that is a dict |
| `{{}}`, `{{key}}` | the texts `{}` and `{key}`; other braces need nothing |
| `--creates PATH` | file it leaves, with the same `{}`: an item is done only if it exists |
| `--cwd DIR` | folder to run it in, on every server (default: the current one) |

It finds the item in its environment too: `FARMKIT_ITEM` (JSON), `FARMKIT_ROW`, `FARMKIT_INDEX`.

**or a Python class**

| | |
|---|---|
| `--worker FILE.py:Class` | a `FarmWorker`; also `module:Class`, found from the current folder |
| `--arg KEY=VALUE` | an argument of its `setup`, repeatable. Read as JSON if possible, else as text |
| `--args FILE.json` | several of them, as an object |

**Settings of the farm**

| | |
|---|---|
| `--version-file FILE ...` | files the results depend on: servers where they differ are refused. The class's own file is always one |
| `--max-errors N` | errors before an item is given up (2) |
| `--max-deaths N` | the same for workers that die on it (3) |
| `--row-order` | `given` (default), `smallest`, `largest`, `few_first` |
| `--start` | `sequential` (default), `spread` |

## run

```
farmkit run FOLDER [options]
```

Works until nothing is left, or it is stopped. Run it on every server, and again to resume.
Ctrl-C: finish the running items and stop; twice: stop now. Exit code `1`: something is left.

| | |
|---|---|
| `--workers N` | number of workers, or `auto` (default): as many as the memory allows |
| `--margin-gb GB` | with `auto`: memory to leave free (10 %) |
| `--max-workers N` | with `auto`: at most this many (one per CPU) |
| `--name NAME` | name of this server (its host name) |
| `--only ROW ...` | only these rows, on this server |
| `--retry-failed` | try again what was given up |
| `--revalidate` | first compute again what is finished but not usable any more |
| `--new-version` | go on although the code changed; no other server may be running |
| `--detach` | in the background, with a log in `FOLDER/logs/` |
| `--worker FILE.py:Class` | where the class is on this server, if not where it was at `create` |

## check

```
farmkit check FOLDER [--running] [--failed] [--json]
```

| | |
|---|---|
| `--running` | also what each worker is doing |
| `--failed` | all that was given up, not only the first 20 |
| `--json` | everything, as JSON ([its fields](api.md#status)) |

## stop

```
farmkit stop FOLDER [--now] [--server NAME] [--wait]
```

| | |
|---|---|
| `--now` | drop the running items instead of finishing them |
| `--server NAME` | only this server |
| `--wait` | return when they have stopped |

## extend

```
farmkit extend FOLDER --inputs FILE [--row-name KEY] [--group KEY] [--cost KEY] [--mem-gb GB|KEY]
```

Adds rows, with the options of `create`. Refused as a whole if one of the names is taken.

## reserve, release, adopt

```
farmkit reserve FOLDER OWNER ITEM ...
farmkit release FOLDER OWNER [ITEM ...]
farmkit adopt   FOLDER ITEM ...
farmkit adopt   FOLDER --owner OWNER
```

- `reserve` keeps items from being computed here; `OWNER` is any name for the machine that does
  them. Prints those it got, one per line: what is done, running or reserved by others is left
  out. Exit code `1` if it got none.
- `release` gives back all that `OWNER` has reserved, or only the items given.
- `adopt` takes over results that were copied into place, if they are usable: the items given, or
  with `--owner` all that one has reserved. Exit code `1` if it refused any. `--worker` as for `run`.
