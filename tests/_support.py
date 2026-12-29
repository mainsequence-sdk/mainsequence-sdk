"""Small helpers shared by otherwise independent test domains."""

import base64
import importlib
import json
import sys
import types
from pathlib import Path

from keyring import errors as keyring_errors

REPOSITORY_ROOT = Path(__file__).resolve().parents[1]
_REMOVED_DOMAIN_TOKEN = "PRO" + "JECT"
RETIRED_RUNTIME_CONTEXT_ENV_NAMES = (
    "MAIN_SEQUENCE_" + _REMOVED_DOMAIN_TOKEN + "_UID",
    "MAIN_SEQUENCE_" + _REMOVED_DOMAIN_TOKEN + "_BRANCH_UID",
    "MAINSEQUENCE_REPOSITORY_BRANCH",
    "MAIN_SEQUENCE_ORGANIZATION_" + _REMOVED_DOMAIN_TOKEN + "_ENVIRONMENT_UID",
)


def reset_sdk_modules() -> None:
    for name in tuple(sys.modules):
        if name == "mainsequence" or name.startswith("mainsequence."):
            sys.modules.pop(name, None)


def load_sdk_submodule(module_name: str):
    """Import a submodule without executing package bootstrap code."""
    reset_sdk_modules()
    package_root = REPOSITORY_ROOT / "mainsequence"
    package = types.ModuleType("mainsequence")
    package.__path__ = [str(package_root)]
    sys.modules["mainsequence"] = package

    if module_name.startswith("mainsequence.client."):
        client = types.ModuleType("mainsequence.client")
        client.__path__ = [str(package_root / "client")]
        sys.modules["mainsequence.client"] = client

    return importlib.import_module(module_name)


class MemoryKeyring:
    """An in-memory credential store for the CLI, in place of the one of the system.

    Give it to the code under test as `config._secure_keyring_backend`. The suite
    never reaches the real store: see `tests/_credential_store_guard.py`.
    """

    name = "test keyring"
    priority = 1

    def __init__(self) -> None:
        self.values: dict[tuple[str, str], str] = {}

    def get_password(self, service: str, account: str) -> str | None:
        return self.values.get((service, account))

    def set_password(self, service: str, account: str, password: str) -> None:
        self.values[(service, account)] = password

    def delete_password(self, service: str, account: str) -> None:
        try:
            del self.values[(service, account)]
        except KeyError as exc:
            raise keyring_errors.PasswordDeleteError("missing") from exc


def jwt_with_expiry(expiry: int | None) -> str:
    claims = {} if expiry is None else {"exp": expiry}
    body = base64.urlsafe_b64encode(json.dumps(claims).encode()).decode().rstrip("=")
    return f"e30.{body}.signature"


def platform_runtime_settings(cors_allow_origins: str = "") -> dict[str, str]:
    """The CORS and WebSocket settings the runtime layers read in a hosted application."""
    return {
        "FASTAPI_CORS_ALLOW_ORIGINS": cors_allow_origins,
        "FASTAPI_WEBSOCKET_AUTH_SUBPROTOCOL_PREFIX": "mainsequence.ws-ticket.",
    }
