#!/usr/bin/python3
# coding=utf-8

#   Copyright 2026 EPAM Systems
#
#   Licensed under the Apache License, Version 2.0 (the "License");
#   you may not use this file except in compliance with the License.
#   You may obtain a copy of the License at
#
#       http://www.apache.org/licenses/LICENSE-2.0
#
#   Unless required by applicable law or agreed to in writing, software
#   distributed under the License is distributed on an "AS IS" BASIS,
#   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#   See the License for the specific language governing permissions and
#   limitations under the License.

""" Per-task memory (PSS) and container totals: reporter side """

import os

PROC_ROOT = "/proc"
CLOCK_TICKS = os.sysconf("SC_CLK_TCK") if hasattr(os, "sysconf") else 100
CGROUP_ROOT = "/sys/fs/cgroup"

_GONE = (FileNotFoundError, ProcessLookupError, PermissionError, NotADirectoryError)


def _read(path):
    with open(path, "r", encoding="utf-8") as fh:
        return fh.read()


def _children(pid):
    """ Direct children of pid, across all its threads """
    result = []
    try:
        threads = os.listdir(os.path.join(PROC_ROOT, str(pid), "task"))
    except _GONE:
        return result
    #
    for tid in threads:
        try:
            raw = _read(os.path.join(PROC_ROOT, str(pid), "task", tid, "children"))
        except _GONE:
            continue
        result.extend(int(item) for item in raw.split())
    #
    return result


def process_pss(pid):
    """ PSS of one process in bytes, None if it is gone """
    try:
        raw = _read(os.path.join(PROC_ROOT, str(pid), "smaps_rollup"))
    except _GONE:
        return None
    #
    for line in raw.splitlines():
        if line.startswith("Pss:"):
            return int(line.split()[1]) * 1024
    #
    return None


def process_runtime(pid):
    """ Seconds since pid started, from /proc/<pid>/stat and /proc/uptime; None if gone """
    try:
        stat = _read(os.path.join(PROC_ROOT, str(pid), "stat"))
        uptime = float(_read(os.path.join(PROC_ROOT, "uptime")).split()[0])
    except _GONE + (ValueError, IndexError):
        return None
    # comm (field 2) may contain spaces or ')'; fields after the last ')' are fixed. starttime is field 22.
    try:
        fields = stat[stat.rindex(")") + 2:].split()
        started_ticks = int(fields[19])
    except (ValueError, IndexError):
        return None
    return max(uptime - started_ticks / CLOCK_TICKS, 0.0)


def process_tree_pss(pid):
    """ (PSS bytes, process count) of pid and all descendants """
    total, count = 0, 0
    seen = set()
    stack = [pid]
    #
    while stack:
        current = stack.pop()
        if current in seen:
            continue
        seen.add(current)
        # Children first: a process exiting mid-read must not hide its subtree.
        stack.extend(_children(current))
        pss = process_pss(current)
        if pss is None:
            continue
        total += pss
        count += 1
    #
    return total, count


def _cgroup_base():
    try:
        for line in _read(os.path.join(PROC_ROOT, "self", "cgroup")).splitlines():
            if line.startswith("0::"):
                return CGROUP_ROOT + line[3:].strip().rstrip("/")
    except _GONE:
        pass
    return CGROUP_ROOT


def _read_int(path):
    try:
        raw = _read(path).strip()
    except (OSError, ValueError):
        return None
    if raw == "max":
        return None
    try:
        return int(raw)
    except ValueError:
        return None


def host_memory_total():
    """ Host RAM in bytes from /proc/meminfo (what a container without a limit can use), or None """
    try:
        for line in _read(os.path.join(PROC_ROOT, "meminfo")).splitlines():
            if line.startswith("MemTotal:"):
                return int(line.split()[1]) * 1024
    except (OSError, ValueError, IndexError):
        pass
    return None


def container_totals():
    """ Container memory from cgroup v2; any unreadable field is None """
    base = _cgroup_base()
    used = _read_int(os.path.join(base, "memory.current"))
    limit = _read_int(os.path.join(base, "memory.max"))
    host_total = host_memory_total()
    # No cgroup limit, or one above the host's RAM, means the host's RAM is the real ceiling.
    limit_source = "cgroup"
    if limit is None or (host_total and limit > host_total):
        limit = host_total
        limit_source = "host" if host_total else None
    #
    used_net = None
    if used is not None:
        reclaimable = 0
        try:
            for line in _read(os.path.join(base, "memory.stat")).splitlines():
                key, _, val = line.partition(" ")
                if key in ("inactive_file", "slab_reclaimable"):
                    reclaimable += int(val)
        except (OSError, ValueError):
            pass
        # Same net figure as the SDK sandbox memory gate, so the 85 % lines agree.
        used_net = max(used - reclaimable, 0)
    #
    pressure = None
    try:
        for line in _read(os.path.join(base, "memory.pressure")).splitlines():
            if line.startswith("some "):
                for part in line.split()[1:]:
                    if part.startswith("avg10="):
                        pressure = float(part[6:])
    except (OSError, ValueError):
        pass
    #
    return {
        "used_bytes": used,
        "used_net_bytes": used_net,
        "limit_bytes": limit,
        "limit_source": limit_source,
        "pressure_avg10": pressure,
    }


class WarnTracker:  # pylint: disable=R0903
    """ Remembers which tasks were already logged as over the threshold """

    # No lock: only the reporter thread touches it, and gevent locks are unsafe from a native thread.
    def __init__(self):
        self.warned = set()

    def check(self, task_id, pss_bytes, warn_bytes):
        """ (over threshold, first time over) """
        if not warn_bytes or pss_bytes is None or pss_bytes <= warn_bytes:
            return False, False
        if task_id in self.warned:
            return True, False
        self.warned.add(task_id)
        return True, True

    def prune(self, live_ids):
        """ Forget tasks that have ended """
        self.warned &= set(live_ids)


warn_tracker = WarnTracker()
runtime_warn_tracker = WarnTracker()
