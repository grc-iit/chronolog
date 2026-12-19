"""ctest entry for the chrono-mcp fake-backend suite.

The build interpreter usually has no mcp package. Exit 77 so ctest skips the
test. When mcp and pytest are installed, run the plugin pytest suite.
This process does not import py_chronolog_client.
"""
from __future__ import annotations

import importlib.util
import os
import sys


def main() -> int:
    if len(sys.argv) != 2:
        print("usage: ctest_entry.py <chrono-mcp directory>", file=sys.stderr)
        return 2
    if importlib.util.find_spec("mcp") is None or importlib.util.find_spec("pytest") is None:
        print("mcp or pytest is not installed; skipping the chrono-mcp suite", file=sys.stderr)
        return 77
    plugin = os.path.abspath(sys.argv[1])
    os.chdir(plugin)
    src = os.path.join(plugin, "src")
    sys.path.insert(0, src)
    pythonpath = os.environ.get("PYTHONPATH")
    os.environ["PYTHONPATH"] = src + os.pathsep + pythonpath if pythonpath else src
    import pytest

    return int(pytest.main(["-q", "-p", "no:cacheprovider", "tests"]))


if __name__ == "__main__":
    sys.exit(main())
