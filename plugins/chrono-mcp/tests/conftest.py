"""Default pytest run skips tests marked slow. Pass --run-slow to include them."""
from __future__ import annotations

import sys

import pytest


def pytest_addoption(parser):
    parser.addoption("--run-slow", action="store_true", help="run tests marked slow")


def pytest_collection_modifyitems(config, items):
    if config.getoption("--run-slow"):
        return
    skip = pytest.mark.skip(reason="slow; pass --run-slow")
    for item in items:
        if "slow" in item.keywords:
            item.add_marker(skip)


@pytest.fixture(autouse=True)
def reset_sse_stop_flag():
    """Tests that send a stop signal to an HTTP server in this process set this flag, and the library never resets it."""
    yield
    sse = sys.modules.get("sse_starlette.sse")
    if sse is not None:
        sse.AppStatus.should_exit = False
