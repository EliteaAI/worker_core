"""Per-task PSS over a process tree and cgroup totals, with /proc and cgroup faked in tmp dirs."""
import pytest


def _proc(root, pid, pss_kb=None, children=(), threads=None):
    base = root / str(pid)
    threads = threads or {pid: list(children)}
    for tid, kids in threads.items():
        tdir = base / "task" / str(tid)
        tdir.mkdir(parents=True, exist_ok=True)
        (tdir / "children").write_text(" ".join(str(k) for k in kids))
    if pss_kb is not None:
        (base / "smaps_rollup").write_text(f"Rss: {pss_kb * 3} kB\nPss: {pss_kb} kB\nShared_Clean: 1 kB\n")


@pytest.fixture
def tm(load_tool, tmp_path):
    module = load_tool("task_memory")
    module.PROC_ROOT = str(tmp_path / "proc")
    module.CGROUP_ROOT = str(tmp_path / "cg")
    (tmp_path / "proc").mkdir()
    (tmp_path / "cg").mkdir()
    return module, tmp_path / "proc", tmp_path / "cg"


def test_pss_sums_three_level_tree(tm):
    module, proc, _ = tm
    # task 100 -> child 101 (e.g. deno) -> grandchild 102; children listed on a second thread too
    _proc(proc, 100, 1000, threads={100: [101], 105: []})
    _proc(proc, 101, 500, children=[102])
    _proc(proc, 102, 250)
    assert module.process_tree_pss(100) == ((1000 + 500 + 250) * 1024, 3)


def test_child_exiting_mid_read_is_skipped(tm):
    module, proc, _ = tm
    # 101 is listed as a child but exited before we read it: no /proc entry, so it is skipped
    # and the reply still carries the live processes.
    _proc(proc, 100, 1000, children=[101, 103])
    _proc(proc, 103, 300)
    assert module.process_tree_pss(100) == (1300 * 1024, 2)


def test_process_gone_entirely(tm):
    module, _, _ = tm
    assert module.process_tree_pss(4242) == (0, 0)


def test_container_totals(tm):
    module, proc, cg = tm
    (proc / "self").mkdir()
    (proc / "self" / "cgroup").write_text("0::/\n")
    (cg / "memory.current").write_text("1000\n")
    (cg / "memory.max").write_text("4000\n")
    (cg / "memory.stat").write_text("anon 500\ninactive_file 100\nslab_reclaimable 50\n")
    (cg / "memory.pressure").write_text(
        "some avg10=1.25 avg60=0.50 avg300=0.10 total=1\nfull avg10=0.75 avg60=0 avg300=0 total=1\n")
    (proc / "meminfo").write_text("MemTotal:       32768000 kB\nMemFree: 1 kB\n")
    assert module.container_totals() == {
        "used_bytes": 1000, "used_net_bytes": 850, "limit_bytes": 4000, "limit_source": "cgroup",
        "pressure_avg10": 1.25}


def test_container_totals_missing_files(tm):
    module, _, cg = tm
    (cg / "memory.max").write_text("max\n")
    totals = module.container_totals()
    # no meminfo either: nothing to fall back to
    assert totals["limit_bytes"] is None and totals["limit_source"] is None
    assert totals["used_bytes"] is None and totals["pressure_avg10"] is None


def _unlimited(tm, max_value, mem_kb="33554432"):
    module, proc, cg = tm
    (proc / "self").mkdir(exist_ok=True)
    (proc / "self" / "cgroup").write_text("0::/\n")
    (cg / "memory.current").write_text("2000\n")
    (cg / "memory.max").write_text(max_value)
    (proc / "meminfo").write_text(f"MemTotal:       {mem_kb} kB\nMemFree:   5 kB\n")
    return module


def test_no_cgroup_limit_falls_back_to_host_ram(tm):
    # container without a limit (as on dev): the host's RAM is the ceiling, like `docker stats` shows
    module = _unlimited(tm, "max\n")
    totals = module.container_totals()
    assert totals["limit_bytes"] == 33554432 * 1024
    assert totals["limit_source"] == "host"


def test_cgroup_limit_above_host_ram_is_capped_to_host_ram(tm):
    module = _unlimited(tm, str(1 << 60) + "\n")
    totals = module.container_totals()
    assert totals["limit_bytes"] == 33554432 * 1024 and totals["limit_source"] == "host"


def test_cgroup_limit_below_host_ram_wins(tm):
    module = _unlimited(tm, str(8 * 1024 ** 3) + "\n")
    totals = module.container_totals()
    assert totals["limit_bytes"] == 8 * 1024 ** 3 and totals["limit_source"] == "cgroup"


def test_host_memory_total_unreadable(tm):
    module, _, _ = tm
    assert module.host_memory_total() is None


def test_warn_tracker_logs_once_and_rearms_after_prune(load_tool):
    tracker = load_tool("task_memory").WarnTracker()
    limit = 100
    assert tracker.check("t1", 50, limit) == (False, False)
    assert tracker.check("t1", 150, limit) == (True, True)
    assert tracker.check("t1", 150, limit) == (True, False)  # stays over: no second log
    tracker.prune(["t2"])  # t1 finished
    assert tracker.check("t1", 150, limit) == (True, True)


def test_warn_tracker_disabled_at_zero(load_tool):
    tracker = load_tool("task_memory").WarnTracker()
    assert tracker.check("t1", 10 ** 12, 0) == (False, False)


def _load_reporter(pylon_log, monkeypatch):
    """Load methods/task_memory.py with its relative imports stubbed (it is not importable outside pylon)."""
    import importlib.util
    import sys
    import types
    from pathlib import Path

    root = Path(__file__).resolve().parent.parent
    pkg = types.ModuleType("_wc")
    pkg.__path__ = [str(root)]
    tools_pkg = types.ModuleType("_wc.tools")
    tools_pkg.__path__ = [str(root / "tools")]
    methods_pkg = types.ModuleType("_wc.methods")
    methods_pkg.__path__ = [str(root / "methods")]
    stack_stub = types.ModuleType("_wc.methods.stack_dump")
    stack_stub.LOCAL_TASK_NODES = [("worker_core", "node")]
    ctx = types.ModuleType("tools")
    ctx.context = types.SimpleNamespace(id="pylon-test")
    for name, mod in {"_wc": pkg, "_wc.tools": tools_pkg, "_wc.methods": methods_pkg,
                      "_wc.methods.stack_dump": stack_stub, "tools": ctx}.items():
        monkeypatch.setitem(sys.modules, name, mod)
    spec = importlib.util.spec_from_file_location("_wc.tools.task_memory", root / "tools" / "task_memory.py")
    tm = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, "_wc.tools.task_memory", tm)
    spec.loader.exec_module(tm)
    spec = importlib.util.spec_from_file_location("_wc.methods.task_memory", root / "methods" / "task_memory.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod, tm


class _Node:
    def __init__(self, running):
        self.started = True
        self.ident = "agents_x"
        self.running_tasks = running


def _manager(running, warn_mb=100):
    import types
    worker = types.SimpleNamespace(descriptor=types.SimpleNamespace(config={"task_memory_warn_mb": warn_mb}))
    core = types.SimpleNamespace(node=_Node(running))
    mods = {"worker_core": types.SimpleNamespace(module=core), "indexer_worker": types.SimpleNamespace(module=worker)}
    return types.SimpleNamespace(modules=mods)


def test_collect_memory_marks_over_limit_once_and_thread_tasks(pylon_log, monkeypatch):
    import types
    mod, tm = _load_reporter(pylon_log, monkeypatch)
    monkeypatch.setattr(tm, "process_tree_pss", lambda pid: (300 * 1024 * 1024, 2))
    monkeypatch.setattr(tm, "container_totals", lambda: {"used_bytes": 1})
    running = {"p": {"process": types.SimpleNamespace(pid=11)}, "t": {"thread": object()}}
    first = mod.collect_memory(_manager(running))
    assert first["tasks"]["p"]["over_limit"] is True and first["tasks"]["p"]["processes"] == 2
    assert first["tasks"]["t"] == {"mode": "thread", "node": "worker_core.node"}
    assert len(first["warnings"]) == 1 and first["runner_idents"] == ["agents_x"]
    # still over on the next cycle: flagged, but no second warning line
    second = mod.collect_memory(_manager(running))
    assert second["tasks"]["p"]["over_limit"] is True and second["warnings"] == []


def test_reporter_skips_cycle_while_publish_pending(pylon_log, monkeypatch):
    mod, _ = _load_reporter(pylon_log, monkeypatch)
    emitted = []
    node = type("EN", (), {"emit": lambda self, name, data: emitted.append((name, data))})()
    reporter = mod.Reporter(_manager({}), node)
    reporter.running = True
    reporter.publish_pending = True  # hub has not run the previous publish yet
    reporter._hand_off({"tasks": {}})
    assert emitted == []
    reporter.publish_pending = False
    reporter._hand_off({"tasks": {}, "warnings": ["w"]})  # no hub: publishes inline
    assert [name for name, _ in emitted] == ["task_memory_report"] and reporter.publish_pending is False
    assert ("warning", "w") in pylon_log.records


def test_reporter_loop_publishes_and_stops(pylon_log, monkeypatch):
    mod, tm = _load_reporter(pylon_log, monkeypatch)
    monkeypatch.setattr(tm, "container_totals", lambda: {})
    emitted = []
    node = type("EN", (), {"emit": lambda self, name, data: emitted.append(data)})()
    reporter = mod.Reporter(_manager({}), node)
    sleeps = []

    def fake_sleep(seconds):
        sleeps.append(seconds)
        reporter.running = False  # stop after the first cycle

    reporter.native_sleep = fake_sleep
    reporter.running = True
    reporter._run()
    assert len(emitted) == 1 and emitted[0]["pylon_id"] == "pylon-test" and emitted[0]["interval"] == 5.0
    assert sleeps and max(sleeps) <= 0.5


def _stat_line(pid, comm, starttime):
    # 52 fields; starttime is field 22 (index 19 after the comm closing paren)
    after = ["S"] + ["0"] * 18 + [str(starttime)] + ["0"] * 30
    return f"{pid} ({comm}) " + " ".join(after) + "\n"


def test_process_runtime_from_stat_and_uptime(tm):
    module, proc, _ = tm
    module.CLOCK_TICKS = 100
    (proc / "uptime").write_text("5000.50 1000.00\n")
    (proc / "42").mkdir()
    # comm with spaces and a ')' must not shift the fields
    (proc / "42" / "stat").write_text(_stat_line(42, "python3 (worker) x", 200000))
    assert module.process_runtime(42) == pytest.approx(5000.50 - 2000.0)


def test_process_runtime_gone(tm):
    module, proc, _ = tm
    (proc / "uptime").write_text("10.0 1.0\n")
    assert module.process_runtime(999) is None


def test_runtime_warns_once_with_its_own_tracker(pylon_log, monkeypatch):
    import types
    mod, tm = _load_reporter(pylon_log, monkeypatch)
    monkeypatch.setattr(tm, "process_tree_pss", lambda pid: (10 * 1024 * 1024, 1))
    monkeypatch.setattr(tm, "container_totals", lambda: {})
    monkeypatch.setattr(tm, "process_runtime", lambda pid: 61 * 60.0)
    running = {"p": {"process": types.SimpleNamespace(pid=11)}}
    manager = _manager(running, warn_mb=1024)
    manager.modules["indexer_worker"].module.descriptor.config["task_runtime_warn_min"] = 60
    first = mod.collect_memory(manager)
    assert first["tasks"]["p"]["over_runtime"] is True and first["tasks"]["p"]["over_limit"] is False
    assert first["tasks"]["p"]["runtime_seconds"] == 3660 and first["runtime_warn_min"] == 60
    assert len(first["warnings"]) == 1 and "running 61 min" in first["warnings"][0]
    # every later 5 s cycle: still flagged, no new log line
    for _ in range(3):
        again = mod.collect_memory(manager)
        assert again["tasks"]["p"]["over_runtime"] is True and again["warnings"] == []


def test_runtime_check_disabled_at_zero(pylon_log, monkeypatch):
    import types
    mod, tm = _load_reporter(pylon_log, monkeypatch)
    monkeypatch.setattr(tm, "process_tree_pss", lambda pid: (1, 1))
    monkeypatch.setattr(tm, "container_totals", lambda: {})
    monkeypatch.setattr(tm, "process_runtime", lambda pid: 10 ** 6)
    manager = _manager({"p": {"process": types.SimpleNamespace(pid=11)}})
    manager.modules["indexer_worker"].module.descriptor.config["task_runtime_warn_min"] = 0
    report = mod.collect_memory(manager)
    assert report["tasks"]["p"]["over_runtime"] is False and report["warnings"] == []


def test_loop_always_rests_after_a_slow_pass(pylon_log, monkeypatch):
    """A pass slower than the interval must still be followed by MIN_SLEEP, never a busy loop."""
    mod, tm = _load_reporter(pylon_log, monkeypatch)
    monkeypatch.setattr(tm, "container_totals", lambda: {})
    clock = {"t": 1000.0}
    monkeypatch.setattr(mod.time, "monotonic", lambda: clock["t"])

    def slow_collect(_manager):
        clock["t"] += 7.0  # pass takes longer than REPORT_INTERVAL (5 s)
        return {"tasks": {}}

    monkeypatch.setattr(mod, "collect_memory", slow_collect)
    emitted = []
    node = type("EN", (), {"emit": lambda self, name, data: emitted.append(data)})()
    reporter = mod.Reporter(_manager({}), node)
    slept = []

    def fake_sleep(seconds):
        slept.append(seconds)
        if sum(slept) >= mod.MIN_SLEEP:
            reporter.running = False

    reporter.native_sleep = fake_sleep
    reporter.running = True
    reporter._run()
    assert sum(slept) == pytest.approx(mod.MIN_SLEEP)
    assert emitted[0]["collect_seconds"] == pytest.approx(7.0)


def test_slow_pass_logged_at_most_once_a_minute(pylon_log, monkeypatch):
    mod, _ = _load_reporter(pylon_log, monkeypatch)
    reporter = mod.Reporter(_manager({}), None)
    first = reporter._slow_pass_line(3.2, 30, now=100.0)
    assert first and "1 slow pass(es)" in first and "max 3.2s" in first and "30 tasks" in first
    # more slow passes inside the same minute: collected, not logged
    assert reporter._slow_pass_line(4.0, 40, now=110.0) is None
    assert reporter._slow_pass_line(2.5, 45, now=150.0) is None
    summary = reporter._slow_pass_line(1.5, 50, now=161.0)
    assert "3 slow pass(es)" in summary and "max 4.0s" in summary and "1.5s for 50 tasks" in summary
    # fast passes never log
    assert reporter._slow_pass_line(0.1, 1, now=300.0) is None


def test_stop_sends_goodbye_and_drops_in_flight_report(pylon_log, monkeypatch):
    """After stop(), a report the thread already handed off must not reach pylon_main."""
    mod, _ = _load_reporter(pylon_log, monkeypatch)
    emitted = []
    node = type("EN", (), {"emit": lambda self, name, data: emitted.append((name, data))})()
    reporter = mod.Reporter(_manager({}), node)
    reporter.running = True
    reporter.stop()
    assert emitted == [("task_memory_report", {"pylon_id": "pylon-test", "host": mod.HOST, "stopping": True})]
    reporter._publish({"tasks": {}})  # in-flight report from the last pass
    assert len(emitted) == 1 and reporter.publish_pending is False


def test_report_carries_host_and_collect_time(pylon_log, monkeypatch):
    mod, tm = _load_reporter(pylon_log, monkeypatch)
    monkeypatch.setattr(tm, "container_totals", lambda: {})
    emitted = []
    node = type("EN", (), {"emit": lambda self, name, data: emitted.append(data)})()
    reporter = mod.Reporter(_manager({}), node)
    reporter.native_sleep = lambda _s: setattr(reporter, "running", False)
    reporter.running = True
    reporter._run()
    assert emitted[0]["host"] == mod.HOST and emitted[0]["collect_seconds"] >= 0
