"""Memory and CPUs of this machine, and memory of processes (Linux).

Limits of the container this runs in (cgroup v2 or v1) are taken into account. Automatic
workers (DESIGN.md, 7.5) build on this.
"""
from __future__ import annotations

import contextlib
import os
import resource


def _read(path: str) -> str:
    with open(path) as f:
        return f.read()


def usable_cpus(root: str = '/') -> int:
    """CPUs this process may use: its affinity, capped by a container's CPU quota."""
    n = len(os.sched_getaffinity(0)) if hasattr(os, 'sched_getaffinity') else os.cpu_count() or 1
    cg = os.path.join(root, 'sys/fs/cgroup')
    with contextlib.suppress(OSError, ValueError):
        if os.path.exists(os.path.join(cg, 'cpu.max')):                     # cgroup v2
            quota, period = _read(os.path.join(cg, 'cpu.max')).split()     # 'max': no limit
        else:                                                               # cgroup v1
            quota, period = (_read(os.path.join(cg, 'cpu', x)).strip()
                             for x in ('cpu.cfs_quota_us', 'cpu.cfs_period_us'))
        if int(quota) > 0:                                                  # (v1: -1, no limit)
            n = min(n, max(1, int(quota) // int(period)))
    return max(1, n)


def memory_gb(root: str = '/') -> tuple[float | None, float | None]:
    """(available, total) GB of this machine, or of its container if that has a lower
    limit. File cache counts as available, as in MemAvailable. (None, None) if unknown."""
    try:
        info = {x.split(':')[0]: int(x.split()[1]) * 1024
                for x in _read(os.path.join(root, 'proc/meminfo')).splitlines()}
        avail, total = info['MemAvailable'], info['MemTotal']
    except (OSError, KeyError, ValueError, IndexError):
        return None, None
    cg = os.path.join(root, 'sys/fs/cgroup')
    try:
        if os.path.exists(os.path.join(cg, 'memory.max')):                 # cgroup v2
            limit = int(_read(os.path.join(cg, 'memory.max')))             # 'max': ValueError
            stat = dict(x.split() for x in _read(os.path.join(cg, 'memory.stat')).splitlines())
            used = int(_read(os.path.join(cg, 'memory.current')))
            cache = ('active_file', 'inactive_file', 'slab_reclaimable')
        else:                                                               # cgroup v1
            limit = int(_read(os.path.join(cg, 'memory/memory.limit_in_bytes')))
            stat = dict(x.split() for x in _read(os.path.join(cg, 'memory/memory.stat')).splitlines())
            used = int(_read(os.path.join(cg, 'memory/memory.usage_in_bytes')))
            cache = ('total_active_file', 'total_inactive_file')
        used -= sum(int(stat.get(k, 0)) for k in cache)
    except (OSError, ValueError):
        return avail / 1e9, total / 1e9
    if limit < total:                                       # (no limit: a huge number)
        avail, total = min(avail, max(0, limit - used)), limit
    return avail / 1e9, total / 1e9


def reset_peak() -> None:
    """Make this process's peak resident memory (VmHWM) count from now on."""
    with contextlib.suppress(OSError):
        with open('/proc/self/clear_refs', 'w') as f:
            f.write('5')


def peak_gb(pid='self') -> float | None:
    """Peak resident memory of a process since it started or since reset_peak(), in GB."""
    try:
        with open(f'/proc/{pid}/status') as f:
            for line in f:
                if line.startswith('VmHWM:'):
                    return int(line.split()[1]) * 1024 / 1e9
    except (OSError, ValueError, IndexError):
        pass
    return None


def trees_gb(pids) -> dict:
    """{pid: GB of resident memory now} for each process of ``pids`` together with all its
    descendants and the other processes of its session. One pass over /proc. Pages shared
    between processes count once per process, so forked children are overestimated."""
    page = os.sysconf('SC_PAGE_SIZE')
    procs = {}                                      # pid -> (parent, session, bytes)
    for name in os.listdir('/proc'):
        if name.isdigit():
            try:
                with open(f'/proc/{name}/stat', 'rb') as f:
                    data = f.read()
                x = data[data.rindex(b')') + 2:].split()
                procs[int(name)] = int(x[1]), int(x[3]), int(x[21]) * page
            except (OSError, ValueError, IndexError):
                pass                                # it just ended
    out = dict.fromkeys(pids, 0.0)
    for pid, (parent, session, size) in procs.items():
        root = pid if pid in out else session if session in out else None
        for _ in range(64):                         # else: look for a known ancestor
            if root is not None or parent not in procs:
                break
            root = parent if parent in out else None
            parent = procs[parent][0]
        if root is not None:
            out[root] += size / 1e9
    return out


def children_peak_gb() -> float:
    """Peak memory of the largest child process that has ended so far, in GB."""
    return resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss * 1024 / 1e9
