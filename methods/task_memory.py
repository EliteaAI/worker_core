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

""" Method """

import socket
import time

from pylon.core.tools import log  # pylint: disable=E0611,E0401,W0611
from pylon.core.tools import web  # pylint: disable=E0611,E0401,W0611

from tools import context  # pylint: disable=E0401

from ..tools import task_memory
from .stack_dump import LOCAL_TASK_NODES

DEFAULT_WARN_MB = 1024
DEFAULT_RUNTIME_WARN_MIN = 60
REPORT_INTERVAL = 5.0
# Rest after every pass, however long it took, so a slow pass never turns into a busy loop.
MIN_SLEEP = REPORT_INTERVAL / 2
SLOW_PASS_SECONDS = 1.0
SLOW_LOG_EVERY = 60.0
# Stable across a restart in place, unlike the pylon id; lets pylon_main replace the old entry.
HOST = socket.gethostname()


class Method:  # pylint: disable=E1101,R0903,W0201
    """
        Method Resource

        self is pointing to current Module instance

        web.method decorator takes zero or one argument: method name
        Note: web.method decorator must be the last decorator (at top)
    """

    @web.method()
    def task_memory_reporter_start(self):
        """ Start the native-thread memory reporter """
        self.task_memory_reporter = Reporter(self.context.module_manager, self.event_node)
        self.task_memory_reporter.start()

    @web.method()
    def task_memory_reporter_stop(self):
        """ Stop the reporter thread (it exits within a second) """
        reporter = getattr(self, "task_memory_reporter", None)
        if reporter is not None:
            reporter.stop()


class Reporter:
    """ Collects on a native OS thread so a busy gevent hub can't delay sampling """

    def __init__(self, module_manager, event_node):
        self.module_manager = module_manager
        self.event_node = event_node
        self.running = False
        self.publish_pending = False
        self.hub_loop = None
        self.native_sleep = time.sleep
        self.slow_passes = []
        self.last_slow_log = 0.0

    def start(self):
        """ Spawn the thread; falls back to plain threading when gevent is absent """
        start_thread = None
        try:
            import gevent  # pylint: disable=C0415,E0401
            import gevent.monkey  # pylint: disable=C0415,E0401
            if gevent.monkey.is_module_patched("threading"):
                start_thread = gevent.monkey.get_original("_thread", "start_new_thread")
                self.native_sleep = gevent.monkey.get_original("time", "sleep")
                self.hub_loop = gevent.get_hub().loop
        except ImportError:
            pass
        #
        if start_thread is None:
            import _thread  # pylint: disable=C0415
            start_thread = _thread.start_new_thread
        #
        self.running = True
        start_thread(self._run, ())
        log.info("Task memory reporter started (every %.0fs)", REPORT_INTERVAL)

    def stop(self):
        """ Ask the loop to exit and tell pylon_main to drop this indexer """
        self.running = False
        try:
            self.event_node.emit("task_memory_report", {"pylon_id": context.id, "host": HOST, "stopping": True})
        except Exception:  # pylint: disable=W0703
            log.exception("Task memory reporter goodbye failed")

    def _run(self):
        # Native thread: no pylon log, no gevent locks, no sockets here; publishing hops to the hub.
        while self.running:
            started = time.monotonic()
            try:
                report = collect_memory(self.module_manager)
            except Exception as exc:  # pylint: disable=W0703
                report = {"tasks": {}, "error": f"memory report failed: {exc}"}
            elapsed = time.monotonic() - started
            report["pylon_id"] = context.id
            report["host"] = HOST
            report["interval"] = REPORT_INTERVAL
            report["collect_seconds"] = round(elapsed, 3)
            slow_line = self._slow_pass_line(elapsed, len(report.get("tasks") or {}), started)
            if slow_line:
                report.setdefault("warnings", []).append(slow_line)
            self._hand_off(report)
            #
            remaining = max(REPORT_INTERVAL - elapsed, MIN_SLEEP)
            while self.running and remaining > 0:
                self.native_sleep(min(remaining, 0.5))
                remaining -= 0.5

    def _slow_pass_line(self, elapsed, task_count, now):
        """ One summary line per minute while passes are slow, else None """
        if elapsed >= SLOW_PASS_SECONDS:
            self.slow_passes.append((elapsed, task_count))
        if not self.slow_passes or now - self.last_slow_log < SLOW_LOG_EVERY:
            return None
        times = [item[0] for item in self.slow_passes]
        line = (
            f"Task memory reporter: {len(times)} slow pass(es) in the last minute, "
            f"max {max(times):.1f}s, last {times[-1]:.1f}s for {self.slow_passes[-1][1]} tasks"
        )
        self.slow_passes = []
        self.last_slow_log = now
        return line

    def _hand_off(self, report):
        # Skip a cycle rather than queue reports behind a stalled hub.
        if self.publish_pending:
            return
        self.publish_pending = True
        if self.hub_loop is not None:
            self.hub_loop.run_callback_threadsafe(self._publish, report)
        else:
            self._publish(report)

    def _publish(self, report):
        # Runs on the hub, like stop(): a report still in flight after stop() must not undo the goodbye.
        if not self.running:
            self.publish_pending = False
            return
        try:
            for line in report.pop("warnings", []):
                log.warning("%s", line)
            if report.get("error"):
                log.error("Task memory report: %s", report["error"])
            self.event_node.emit("task_memory_report", report)
        except Exception:  # pylint: disable=W0703
            log.exception("Task memory report emit failed")
        finally:
            self.publish_pending = False


def _config_int(module_manager, key, default):
    try:
        worker = module_manager.modules["indexer_worker"].module
        return max(int(worker.descriptor.config.get(key, default) or 0), 0)
    except Exception:  # pylint: disable=W0703
        return default


def _task_pids(module_manager):
    """ ({task_id: (node_label, pid or None)}, runner idents) """
    result = {}
    idents = []
    for plugin_name, node_name in LOCAL_TASK_NODES:
        if plugin_name not in module_manager.modules:
            continue
        plugin = module_manager.modules[plugin_name].module
        task_node = getattr(plugin, node_name, None) if plugin is not None else None
        if task_node is None or not task_node.started:
            continue
        if task_node.ident:
            idents.append(task_node.ident)
        # dict.copy() is one C call under the GIL; task_node.lock is a gevent lock, unsafe here.
        snapshot = task_node.running_tasks.copy()
        for task_id, item in snapshot.items():
            # No process: a threading-mode task sharing this pylon's memory.
            process = item.get("process") if isinstance(item, dict) else None
            result[task_id] = (f"{plugin_name}.{node_name}", getattr(process, "pid", None))
    return result, idents


def collect_memory(module_manager):
    """ Report body: container totals plus PSS per task """
    warn_mb = _config_int(module_manager, "task_memory_warn_mb", DEFAULT_WARN_MB)
    warn_bytes = warn_mb * 1024 * 1024
    runtime_warn_min = _config_int(module_manager, "task_runtime_warn_min", DEFAULT_RUNTIME_WARN_MIN)
    tasks = {}
    warnings = []
    #
    pids, idents = _task_pids(module_manager)
    for task_id, (node_label, pid) in pids.items():
        if pid is None:
            tasks[task_id] = {"mode": "thread", "node": node_label}
            continue
        pss, count = task_memory.process_tree_pss(pid)
        if count == 0:
            continue  # exited between snapshot and read
        over, first = task_memory.warn_tracker.check(task_id, pss, warn_bytes)
        if first:
            warnings.append(
                f"Task {task_id} on {node_label} uses {pss // (1024 * 1024)} MB "
                f"(PSS, {count} processes), above task_memory_warn_mb={warn_mb}"
            )
        runtime = task_memory.process_runtime(pid)
        over_runtime, first_runtime = task_memory.runtime_warn_tracker.check(
            task_id, runtime, runtime_warn_min * 60,
        )
        if first_runtime:
            warnings.append(
                f"Task {task_id} on {node_label} running {int(runtime // 60)} min, "
                f"above task_runtime_warn_min={runtime_warn_min}"
            )
        tasks[task_id] = {
            "runtime_seconds": round(runtime) if runtime is not None else None,
            "over_runtime": over_runtime,
            "pss_bytes": pss,
            "processes": count,
            "node": node_label,
            "mode": "process",
            "over_limit": over,
        }
    #
    task_memory.warn_tracker.prune(pids.keys())
    task_memory.runtime_warn_tracker.prune(pids.keys())
    #
    result = task_memory.container_totals()
    result.update({
        "warn_mb": warn_mb,
        "runtime_warn_min": runtime_warn_min,
        "runner_idents": idents,
        "tasks": tasks,
        "warnings": warnings,
        "collected_at": time.time(),
    })
    return result
