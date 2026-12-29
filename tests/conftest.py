import json
import logging
import os
import sys

import pytest

from tests import _credential_store_guard
from tests._support import RETIRED_RUNTIME_CONTEXT_ENV_NAMES, reset_sdk_modules

# Before any test module imports the SDK: the suite must not read or change the
# saved sign-in of whoever runs it.
_credential_store_guard.install()

# Importing the SDK restores OpenTelemetry's TRACEPARENT and BAGGAGE carriers as
# the process context (ADR 0040), and a developer's shell may set them for other
# tools. The suite starts without them.
for _carrier in ("TRACEPARENT", "BAGGAGE"):
    os.environ.pop(_carrier, None)


@pytest.fixture(autouse=True)
def os_credential_store_refusals():
    """Fail a test whose code went to the OS credential store.

    The call was refused, so nothing was read or changed. A test that makes such
    a call on purpose takes it with `.take()`.
    """
    refusals = _credential_store_guard.Refusals()
    yield refusals
    stores = refusals.take()
    if stores:
        pytest.fail(
            f"This test went to the OS credential store ({', '.join(sorted(set(stores)))}). "
            "The call was refused. Give the code under test an in-memory store: "
            "`MemoryKeyring` in tests/_support.py.",
            pytrace=False,
        )


def pytest_sessionfinish(session):
    """Fail a run in which the store was called outside a test, as during collection."""
    if _credential_store_guard.refused and session.exitstatus == pytest.ExitCode.OK:
        session.exitstatus = pytest.ExitCode.TESTS_FAILED


def pytest_terminal_summary(terminalreporter):
    if not _credential_store_guard.refused:
        return
    terminalreporter.section("OS credential store", red=True, bold=True)
    for call in _credential_store_guard.refused:
        where = call.test or "while the suite was collected"
        terminalreporter.line(f"{call.store} was called and refused, outside a test: {where}")


@pytest.fixture
def isolated_sdk_imports():
    """Restore package objects after tests that deliberately stub SDK imports."""
    snapshot = {
        name: module
        for name, module in sys.modules.items()
        if name == "mainsequence" or name.startswith("mainsequence.")
    }
    yield
    reset_sdk_modules()
    sys.modules.update(snapshot)


@pytest.fixture
def runtime_log():
    """The lines the runtime layers write, as dicts, in the order they were written."""
    lines = []

    class _Keep(logging.Handler):
        def emit(self, record):
            lines.append(json.loads(record.getMessage()))

    namespace = logging.getLogger("mainsequence_runtime")
    handler = _Keep()
    namespace.addHandler(handler)
    yield lines
    namespace.removeHandler(handler)


@pytest.fixture
def clean_runtime_context_environment(monkeypatch):
    for name in RETIRED_RUNTIME_CONTEXT_ENV_NAMES:
        monkeypatch.delenv(name, raising=False)
    yield
    for name in RETIRED_RUNTIME_CONTEXT_ENV_NAMES:
        os.environ.pop(name, None)
