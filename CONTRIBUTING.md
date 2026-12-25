# Contributing

```
git clone <this repository> && cd farmkit
pip install -e .
python -m unittest                      # all tests, about 2 minutes
python -m unittest tests.test_rows      # one file
```

There is nothing else to install: farmkit and its tests use only the standard library. How it works
inside is in [DESIGN.md](DESIGN.md).

## On a network volume

Most of what can go wrong goes wrong there, not on a local disk. Before a release, run the tests on
the kind of volume that farmkit is meant for:

```
FARMKIT_TEST_DIR=/shared/farmkit-test python -m unittest
```

and on two servers at the same time, the same command on both, with a new folder each time:

```
python -m tests.two_servers        /shared/farmkit-two
python -m tests.two_servers --rows /shared/farmkit-rows
```

Each prints `VERDICT: OK` if every unit was computed exactly once and both took part.

## Writing tests

- Don't assume that the volume's clock is this machine's: use `set_age` from `tests/helpers.py`.
  Half an hour of difference has been seen.
- Don't assume that file operations are fast: wait for events, not for a fixed time.
- Servers are processes, with names of their own. Kill and freeze them: that is what farmkit is for.

## What to keep in mind

- **No dependencies**, and Python 3.10.
- **The master never runs the user's code**, and `check` and `stop` need none of it.
- **The folder's layout is a contract** between servers: whoever changes it, or the rules for
  claims, raises `PROTOCOL` in `farmkit/__init__.py`.
- **The documentation is tested** (`tests/test_docs.py`): its marked examples are run, and every
  option and parameter must be described.

## Releasing

1. Set `__version__` in `farmkit/__init__.py`: the package takes it from there.
2. Run the tests, also as above.
3. Merge into `main`, then publish a release on GitHub with a new tag, such as `v0.1.0`. That starts
   `.github/workflows/publish.yml`, which runs the tests, builds the package and uploads it to PyPI.

What is on PyPI can't be replaced, only followed by a new version. PyPI accepts the upload because the
workflow is registered there as a trusted publisher of farmkit (workflow `publish.yml`, environment
`pypi`): there is no token to keep.
