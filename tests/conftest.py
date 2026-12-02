"""Stub pylon so plugin tool modules import outside the runtime, and load them by path."""
import importlib.util
import sys
import types
from pathlib import Path

import pytest

PLUGIN_ROOT = Path(__file__).resolve().parent.parent


class _Log:
    def __init__(self):
        self.records = []

    def _rec(self, level, msg, *args, **_):
        self.records.append((level, msg % args if args else msg))

    def debug(self, *a, **k): self._rec("debug", *a, **k)
    def info(self, *a, **k): self._rec("info", *a, **k)
    def warning(self, *a, **k): self._rec("warning", *a, **k)
    def error(self, *a, **k): self._rec("error", *a, **k)
    def exception(self, *a, **k): self._rec("exception", *a, **k)


def _install_pylon_stub():
    if "pylon.core.tools" in sys.modules:
        return sys.modules["pylon.core.tools"]
    pylon = types.ModuleType("pylon")
    core = types.ModuleType("pylon.core")
    tools = types.ModuleType("pylon.core.tools")
    tools.log = _Log()
    tools.web = types.SimpleNamespace(method=lambda *a, **k: (lambda f: f))
    pylon.core = core
    core.tools = tools
    sys.modules.update({"pylon": pylon, "pylon.core": core, "pylon.core.tools": tools})
    return tools


@pytest.fixture
def pylon_log():
    tools = _install_pylon_stub()
    tools.log.records.clear()
    return tools.log


@pytest.fixture
def load_tool(pylon_log):
    def _load(name):
        path = PLUGIN_ROOT / "tools" / f"{name}.py"
        spec = importlib.util.spec_from_file_location(f"_under_test_{name}", path)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        return module
    return _load
