"""Coordination over a shared folder (DESIGN.md, section 8).

Everything here relies on one guarantee that local file systems and shared volumes (NFS
included) give: rename is atomic. On top of it:

atomic_open, write_json, read_json
    A file appears at its path only once it is complete: readers see the old content or
    the new one, never half of one, and two writers never trip over each other.

create_owned, remove_owned, read_owner
    An *owned folder* is a folder holding ``owner.json``: a random token plus who made it
    (host, pid, pid namespace, process start time, and any extra fields). It is built under
    a temporary name and renamed into place, so exactly one of several creators wins, and a
    process killed half-way leaves nothing nameless behind. Claims and locks are owned
    folders.

fs_now, heartbeat_age, is_stale
    Ages are measured with the shared volume's own clock, so servers whose clocks differ
    still agree. An owned folder is stale when its owner is certainly gone (same host, same
    pid namespace, process not there any more) or has not touched ``owner.json`` for
    ``stale_s`` seconds.

DirLock
    A lock that is an owned folder, whose holder touches it every ``beat_s`` seconds from a
    thread. Taken over only when stale; takeovers are serialised by a second owned folder,
    so two servers never both take over, and a slow one never removes a lock that a faster
    one has just taken.

remove_dead_tmp
    Cleans up temporary files and folders left by processes killed half-way.
"""
from __future__ import annotations

import contextlib
import errno
import json
import logging
import hashlib
import os
import re
import shutil
import socket
import threading
import time
import uuid

log = logging.getLogger('farmkit')

BEAT_S = 15.0           # heartbeat period of a held lock (seconds)
STALE_S = 300.0         # no heartbeat for this long: the holder is considered dead
GATE_STALE_S = 60.0     # the same for a takeover gate, which is held for milliseconds

OWNER = 'owner.json'
TMP = '.tmp'            # suffix of every temporary name
# What unique_tmp makes: <name>.<host>.<pid>.<8 hex>.tmp (remove_dead_tmp touches nothing else)
TMP_NAME = re.compile(r'\.[^/]*\.\d+\.[0-9a-f]{8}\.tmp$')
RESERVED = ('token', 'host', 'pid', 'pidns', 'pstart', 'since')     # set by create_owned
MAX_NAME = 255          # longest file name most file systems accept (bytes)


# ------------------------------------------------------------------------------ atomic files
def _short(text: str, limit: int) -> str:
    """``text`` if it fits in ``limit`` bytes, else a prefix plus a hash of the whole."""
    if len(text.encode()) <= limit:
        return text
    digest = hashlib.sha256(text.encode()).hexdigest()[:12]
    return text.encode()[:limit - 13].decode(errors='ignore') + '-' + digest


def unique_tmp(path: str, suffix: str = TMP) -> str:
    """A temporary name next to ``path`` that no other writer uses. The random part is
    needed: containers can share a host name and have equal pids. Long names are shortened
    (with a hash) so that the result stays a legal file name."""
    folder, name = os.path.split(path)
    host = _short(socket.gethostname().replace(os.sep, '_'), 40)
    tail = f'.{host}.{os.getpid()}.{uuid.uuid4().hex[:8]}{suffix}'
    return os.path.join(folder, _short(name, MAX_NAME - len(tail.encode())) + tail)


@contextlib.contextmanager
def atomic_open(path: str, mode: str = 'w', **kwargs):
    """``open()`` for writing whose result appears at ``path`` only when complete.

    The parent folder must exist. If the block raises, nothing appears and the temporary
    file is removed."""
    if 'w' not in mode or any(c in mode for c in 'ax+r'):
        raise ValueError(f'atomic_open replaces a whole file: mode "w" or "wb", not {mode!r}')
    tmp = unique_tmp(path)
    try:
        with open(tmp, mode, **kwargs) as f:
            yield f
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)
    except BaseException:
        with contextlib.suppress(OSError):
            os.remove(tmp)
        raise


def write_json(path: str, obj, indent: int | None = 1) -> None:
    """Write ``obj`` as JSON at ``path`` atomically, creating the parent folder if needed."""
    parent = os.path.dirname(path)
    if parent:
        os.makedirs(parent, exist_ok=True)
    with atomic_open(path) as f:
        json.dump(obj, f, indent=indent)
        f.write('\n')


def read_json(path: str, default=None):
    """The JSON at ``path``, or ``default`` if there is no such file (or it does not parse,
    which atomic writes rule out for files written by farmkit). Other errors (the volume
    does not answer, permissions) are raised: not knowing is not the same as absent."""
    try:
        with open(path) as f:
            return json.load(f)
    except (FileNotFoundError, NotADirectoryError, ValueError):
        return default


# ------------------------------------------------------------------------------ volume clock
def fs_now(folder: str) -> float:
    """The current time on the clock of the volume holding ``folder`` (which must exist):
    the modification time of a file just created there. Where nothing can be created (a
    read-only mount, e.g. for ``check``), this machine's clock is the best there is."""
    probe = unique_tmp(os.path.join(folder, '.clock'))
    try:
        with open(probe, 'w'):
            pass
    except OSError as e:
        if isinstance(e, PermissionError) or e.errno == errno.EROFS:
            return time.time()
        raise
    try:
        return os.stat(probe).st_mtime
    finally:
        with contextlib.suppress(OSError):
            os.remove(probe)


def see_changes(folder: str) -> None:
    """Make this machine look at the real content of ``folder``, creating it if needed.

    NFS clients remember for up to a minute which names exist in a folder, and which do
    not. Changing the folder from here makes the client drop what it remembers, so that a
    following look at a name in it sees what other servers did. Best effort: use it where a
    stale answer costs something, not where it would be wrong."""
    try:
        fs_now(folder)
    except FileNotFoundError:
        os.makedirs(folder, exist_ok=True)


# ------------------------------------------------------------------------------ processes
def pid_namespace() -> str:
    """Identifies the set of pids this process can see ('' if unknown): a pid only means
    something inside its own namespace (container)."""
    try:
        return os.readlink('/proc/self/ns/pid')
    except OSError:
        return ''


def _proc_stat(pid) -> list[bytes] | None:
    """Fields 3 onwards of /proc/<pid>/stat (state, ppid, ...), or None if unknown."""
    try:
        with open(f'/proc/{int(pid)}/stat', 'rb') as f:
            data = f.read()
        # (the process name, field 2, is in parentheses and may contain anything)
        return data[data.rindex(b')') + 2:].split()
    except (OSError, ValueError, TypeError):
        return None


def process_start(pid) -> int | None:
    """Start time of a process (clock ticks since boot, /proc/<pid>/stat field 22), or None
    if unknown. Together with the pid it identifies a process: pids are reused."""
    fields = _proc_stat(pid)
    try:
        return int(fields[19])
    except (TypeError, ValueError, IndexError):
        return None


def pid_alive(pid, start: int | None = None) -> bool:
    """Whether process ``pid`` runs on this host and in this namespace, and, if ``start``
    is given, is still the same process. A zombie (dead, not yet reaped by its parent)
    does not count as running. When in doubt: True."""
    try:
        pid = int(pid)
        if pid <= 0:
            return True                     # (not a real pid: do not conclude anything)
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        pass                                # exists, belongs to another user
    except (OSError, TypeError, ValueError):
        return True
    fields = _proc_stat(pid)
    if fields:
        if fields[0] in (b'Z', b'X', b'x'):
            return False                    # dead, only its exit status is left
        if start is not None and len(fields) > 19 and fields[19].isdigit() \
                and int(fields[19]) != start:
            return False                    # the pid was reused
    return True


def identity() -> dict:
    """Who this process is, as recorded in owned folders. (Computed on each call: a forked
    child is somebody else.)"""
    pid = os.getpid()
    return {'host': socket.gethostname(), 'pid': pid, 'pidns': pid_namespace(),
            'pstart': process_start(pid)}


def gone_here(owner: dict) -> bool:
    """True if ``owner`` (from owner.json) is a process of this host and namespace that is
    not running any more. False if it is alive, elsewhere, or cannot be told."""
    return bool(owner.get('pidns')) and owner.get('pidns') == pid_namespace() \
        and owner.get('host') == socket.gethostname() \
        and not pid_alive(owner.get('pid'), owner.get('pstart'))


# ------------------------------------------------------------------------------ owned folders
def read_owner(path: str, strict: bool = False) -> dict:
    """What create_owned recorded in ``path``; {} if the folder is gone. If it cannot be
    read for another reason (the volume has a problem): also {}, or with ``strict`` an
    OSError, for callers who must not take that for "gone"."""
    try:
        with open(os.path.join(path, OWNER)) as f:
            return json.load(f)
    except (FileNotFoundError, NotADirectoryError):
        return {}
    except (OSError, ValueError) as e:
        if strict:
            raise OSError(f'cannot read {path}: {e}') from e
        return {}


def create_owned(path: str, **extra) -> str | None:
    """Create the owned folder ``path`` in one atomic step; parents are created as needed.
    Returns the new owner's token, or None if the folder exists (somebody else won).

    ``extra`` fields (JSON-serialisable) are recorded in owner.json next to the identity;
    they cannot replace it (RESERVED)."""
    clash = sorted(set(extra) & set(RESERVED))
    if clash:
        raise ValueError(f'create_owned sets {", ".join(clash)} itself')
    token = uuid.uuid4().hex
    record = {'token': token, **identity(), 'since': time.strftime('%Y-%m-%d %H:%M:%S'), **extra}
    data = json.dumps(record)               # (TypeError here, before anything is created)
    for _attempt in range(3):
        tmp = unique_tmp(path)
        try:
            os.makedirs(tmp)                # (also creates missing parents)
            with open(os.path.join(tmp, OWNER), 'w') as f:
                f.write(data)
                f.flush()
                os.fsync(f.fileno())
            os.rename(tmp, path)            # fails if path exists: an owned folder is never empty
            return token
        except OSError as e:
            shutil.rmtree(tmp, ignore_errors=True)
            if read_owner(path).get('token') == token:
                return token                # it worked, but the answer got lost (NFS retry)
            if e.errno in (errno.EEXIST, errno.ENOTEMPTY):
                return None
            if e.errno != errno.ENOENT:
                raise
            # ENOENT: our temporary folder or a parent was removed meanwhile: try again
    return None


def remove_owned(path: str, token: str | None = None) -> bool:
    """Remove an owned folder in one atomic step. With ``token``, only if it is (still)
    that owner's. Returns whether it was removed."""
    if token is not None and read_owner(path).get('token') != token:
        return False                        # not (or no longer) that owner's: do not touch it
    grave = unique_tmp(path)
    try:
        os.rename(path, grave)
    except OSError:
        return False                        # gone already (or never there)
    if token is not None and read_owner(grave).get('token') != token:
        try:
            os.rename(grave, path)          # somebody else's by now: put it back
        except OSError:
            # A third owner appeared at path meanwhile. The one we moved has lost its
            # folder; it notices through DirLock.lost() / still_mine().
            log.warning('%s changed owner twice while being removed; an owner lost it', path)
            shutil.rmtree(grave, ignore_errors=True)
        return False
    shutil.rmtree(grave, ignore_errors=True)
    return True


def touch(path: str) -> None:
    """Refresh the heartbeat of an owned folder."""
    os.utime(os.path.join(path, OWNER))


def heartbeat_age(path: str, now: float | None = None) -> float | None:
    """Seconds since the owned folder ``path`` was last touched, on the volume's clock;
    None if it is gone. ``now``: a fs_now() of the same volume, to save one probe.

    A folder at ``path`` without owner.json (not made by create_owned, or left by a crash
    of something else) ages from its own modification time, so it cannot block forever."""
    try:
        beat = os.stat(os.path.join(path, OWNER)).st_mtime
    except (FileNotFoundError, NotADirectoryError):
        try:
            beat = os.stat(path).st_mtime
        except (FileNotFoundError, NotADirectoryError):
            return None
    if now is None:
        try:
            now = fs_now(os.path.dirname(os.path.abspath(path)))
        except (FileNotFoundError, NotADirectoryError):
            return None                     # the parent went away meanwhile: gone
    return max(0.0, now - beat)


def stale_owner(path: str, stale_s: float = STALE_S, now: float | None = None):
    """``(owner, stale)``: who holds ``path`` (owner.json, {} if none) and whether that
    owner is gone, certainly (a dead process of this host) or presumably (no heartbeat for
    ``stale_s`` seconds). ``owner`` is read before the heartbeat, so if the holder changes
    in between, the age is the newer holder's: the answer errs on the side of "alive".
    Act on a stale owner only through its token (remove_owned(path, owner['token']))."""
    owner = read_owner(path)
    if gone_here(owner):
        return owner, True
    age = heartbeat_age(path, now)
    return owner, age is not None and age > stale_s


def is_stale(path: str, stale_s: float = STALE_S, now: float | None = None) -> bool:
    """True if the owned folder ``path`` belongs to an owner who is gone (see stale_owner).
    False if it is alive or if the folder is gone (released meanwhile)."""
    return stale_owner(path, stale_s, now)[1]


# ------------------------------------------------------------------------------ locks
class DirLock:
    """``with DirLock(path): ...`` -- one holder at a time, across processes and servers.

    Not re-entrant. A daemon thread touches the lock every ``beat_s`` seconds while it is
    held. Do not fork while holding it (the child would not have the thread); farmkit
    starts its workers with the spawn method. ``extra`` fields are recorded in owner.json.
    ``what`` names the lock in log messages."""

    def __init__(self, path: str, what: str = '', stale_s: float = STALE_S,
                 beat_s: float = BEAT_S, poll_s: float = 0.5, **extra):
        if beat_s >= stale_s:
            raise ValueError('beat_s must be (much) shorter than stale_s')
        self.path = path
        self.what = what or path
        self.stale_s = stale_s
        self.beat_s = beat_s
        self.poll_s = poll_s
        self.extra = extra
        self._token = None
        self._stop = None
        self._thread = None

    # -- taking and releasing ---------------------------------------------------------- #

    def acquire(self, timeout: float | None = None) -> 'DirLock':
        """Wait until the lock is ours (taking it over from a dead holder if need be).
        Raises TimeoutError after ``timeout`` seconds."""
        if self._token is not None:
            raise RuntimeError(f'{self.what} is already held by this DirLock')
        start = time.monotonic()
        announced = False
        while not self.try_acquire():
            waited = time.monotonic() - start
            if timeout is not None and waited >= timeout:
                raise TimeoutError(f'{self.what} is held by somebody else')
            if not announced and waited > 2:
                o = read_owner(self.path)
                log.info('waiting for %s (held by %s, pid %s)', self.what,
                         o.get('host', 'another server'), o.get('pid', '?'))
                announced = True
            time.sleep(self.poll_s)
        return self

    def try_acquire(self) -> bool:
        """Take the lock if it is free or its holder is gone; never waits for a live
        holder. Returns success."""
        if self._token is not None:
            raise RuntimeError(f'{self.what} is already held by this DirLock')
        if self._try():
            return True
        if self.is_stale():
            self._take_over()
        elif os.path.exists(self.path):
            return False                    # a live holder
        # Taken over, or released meanwhile: one more try (somebody may beat us to it).
        return self._try()

    def release(self) -> None:
        """Stop the heartbeat and remove the lock, if it is still ours."""
        token = self._token
        if self._stop is not None:
            self._stop.set()
            self._thread.join()
        self._token = self._stop = self._thread = None
        if token is not None:
            remove_owned(self.path, token)

    __enter__ = acquire

    def __exit__(self, *exc):
        self.release()

    # -- state ------------------------------------------------------------------------- #

    @property
    def token(self) -> str | None:
        return self._token

    @property
    def held(self) -> bool:
        """Whether this object took the lock and has not released it (it may have been
        taken over since: see still_mine / lost)."""
        return self._token is not None

    def still_mine(self) -> bool:
        """False if this holder was stalled for so long that somebody took the lock over,
        or if that cannot be ruled out: check it before anything destructive."""
        return self._token is not None and read_owner(self.path).get('token') == self._token

    def lost(self) -> bool:
        """True only if the lock is certainly not this holder's any more; False also when
        the volume does not answer (still_mine: the other way round)."""
        if self._token is None:
            return False
        try:
            return read_owner(self.path, strict=True).get('token') != self._token
        except OSError:
            return False

    def is_stale(self) -> bool:
        """True if the lock is held by somebody who is gone."""
        return is_stale(self.path, self.stale_s)

    # -- inside -------------------------------------------------------------------------- #

    def _try(self) -> bool:
        token = create_owned(self.path, **self.extra)
        if token is None:
            return False
        self._token = token
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._beat, args=(self._stop, token), daemon=True,
                                        name=f'farmkit-heartbeat {os.path.basename(self.path)}')
        self._thread.start()
        return True

    def _beat(self, stop: threading.Event, token: str) -> None:
        while not stop.wait(self.beat_s):
            with contextlib.suppress(OSError, ValueError):
                # Never touch a lock somebody took over: if he dies, it must show.
                if read_owner(self.path).get('token') == token:
                    touch(self.path)

    def _take_over(self) -> bool:
        """Remove a dead holder's lock. Only one process at a time may do it, and it looks
        again once it is alone: otherwise a slow one could remove the lock that a faster
        one has already taken over and is using."""
        gate = self.path + '.takeover'
        token = create_owned(gate)
        if token is None:
            if is_stale(gate, GATE_STALE_S):        # somebody died in the middle of a takeover
                remove_owned(gate, read_owner(gate).get('token') or None)
            return False
        try:
            # Decide on one owner and remove only that one (by its token): if a live holder
            # took the lock since, its token differs and it is left alone.
            o, stale = stale_owner(self.path, self.stale_s)
            if not stale:
                return False
            if not remove_owned(self.path, o.get('token')):     # (no token: ownerless folder)
                return False
            log.warning('took over %s from %s pid %s, which is gone', self.what,
                        o.get('host', '?'), o.get('pid', '?'))
            return True
        finally:
            remove_owned(gate, token)


# ------------------------------------------------------------------------------ clean-up
def remove_dead_tmp(folder: str, min_age_s: float = STALE_S) -> int:
    """Delete the temporary files and folders that processes killed half-way left directly
    in ``folder`` (only names made by unique_tmp: a user's ``notes.tmp`` is kept). Those younger than ``min_age_s`` (volume clock) may still be
    in use and are kept; pass 0 only if nobody else can be writing there. Returns how many
    were removed."""
    try:
        names = [n for n in os.listdir(folder) if TMP_NAME.search(n)]
    except OSError:
        return 0
    if not names:
        return 0
    now = fs_now(folder) if min_age_s > 0 else None
    removed = 0
    for n in names:
        path = os.path.join(folder, n)
        try:
            if now is not None and now - os.lstat(path).st_mtime <= min_age_s:
                continue
            if os.path.isdir(path) and not os.path.islink(path):
                shutil.rmtree(path)
            else:
                os.remove(path)
            removed += 1
        except OSError:
            pass                            # removed meanwhile, or not ours to remove
    return removed
