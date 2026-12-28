import json
import logging
import os
import sys

import pytest

from tests._support import RETIRED_RUNTIME_CONTEXT_ENV_NAMES, reset_sdk_modules

# Importing the SDK restores OpenTelemetry's TRACEPARENT and BAGGAGE carriers as
# the process context (ADR 0040), and a developer's shell may set them for other
# tools. The suite starts without them.
for _carrier in ("TRACEPARENT", "BAGGAGE"):
    os.environ.pop(_carrier, None)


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
