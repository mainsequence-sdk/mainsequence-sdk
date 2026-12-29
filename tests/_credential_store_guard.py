"""Keeps the test suite away from the developer's OS credential store.

The CLI saves a sign-in in the Secret Service on Linux, in the login Keychain on
macOS and in the keyring library's recommended backend elsewhere. A test that
runs a login, a renewal or a logout without replacing that store changes the
sign-in of whoever runs the suite. CI has no such store, so nothing there shows it.

`install()` runs once, before any test module is imported, and works in two
layers. Both replace names outside the SDK's own modules, looked up when they
are called, so a test that reloads the SDK does not undo them.

1. The CLI finds no store, as on a machine without one. A test that needs a
   store gives the CLI an in-memory one (`MemoryKeyring` in `tests/_support.py`).
2. A call that goes to a store anyway is refused and recorded in `refused`. The
   suite fails the test that made it (`tests/conftest.py`).

Child processes are covered on Linux only, where they inherit an address at
which no session bus answers. Nothing hides the macOS Keychain from a child.
"""

from __future__ import annotations

import errno
import os
import shlex
import subprocess
from typing import NamedTuple

KEYCHAIN_PROGRAM = "/usr/bin/security"
HIDDEN_SESSION_BUS = "unix:path=/nonexistent/mainsequence-sdk-tests/session-bus"

SECRET_SERVICE = "Secret Service"
MACOS_KEYCHAIN = "macOS Keychain"


class RefusedCall(NamedTuple):
    store: str
    # PYTEST_CURRENT_TEST when the call was made; None outside a test.
    test: str | None


refused: list[RefusedCall] = []

_installed = False


def _refuse(store: str) -> None:
    refused.append(RefusedCall(store, os.environ.get("PYTEST_CURRENT_TEST")))


def _program(command) -> str:
    """The program a `subprocess` command starts, or "" when that cannot be told."""
    try:
        if isinstance(command, (str, bytes, os.PathLike)):
            words = shlex.split(os.fsdecode(command))
            return words[0] if words else ""
        return os.fsdecode(next(iter(command), ""))
    except (TypeError, ValueError):
        return ""


def _is_keychain_program(path) -> bool:
    try:
        return os.fsdecode(path) == KEYCHAIN_PROGRAM
    except TypeError:
        return False


def _starts_the_keychain_program(program) -> bool:
    # By its path, or by its name alone, which the system resolves to the same file.
    return _is_keychain_program(program) or program == os.path.basename(KEYCHAIN_PROGRAM)


class _NoSecretService:
    """Stands in for the keyring library's Secret Service backend: never usable."""

    priority = 0

    def __init__(self, *args, **kwargs) -> None:
        _refuse(SECRET_SERVICE)
        raise RuntimeError("The test suite has no Secret Service.")


def _hide_the_keyring_library_backends() -> None:
    import keyring
    from keyring import core
    from keyring.backends import SecretService, fail

    def no_backend(limit=None) -> None:
        core.set_keyring(fail.Keyring())

    # What the CLI asks on Linux, and what it asks on every other system but macOS.
    SecretService.Keyring = _NoSecretService
    core.init_backend = no_backend
    no_backend()
    assert float(keyring.get_keyring().priority) < 1


def _refuse_the_secret_service_library() -> None:
    try:
        import secretstorage
        from secretstorage.exceptions import SecretServiceNotAvailableException
    except ImportError:
        # Installed on Linux only.
        return

    def dbus_init():
        _refuse(SECRET_SERVICE)
        raise SecretServiceNotAvailableException("The test suite has no Secret Service.")

    secretstorage.dbus_init = dbus_init


def _hide_and_refuse_the_keychain_program() -> None:
    real_access = os.access

    def access(path, *args, **kwargs) -> bool:
        # The CLI takes the Keychain as present when this program can be run.
        if _is_keychain_program(path):
            return False
        return real_access(path, *args, **kwargs)

    class Popen(subprocess.Popen):
        def __init__(self, args, *rest, **kwargs) -> None:
            if _starts_the_keychain_program(kwargs.get("executable") or _program(args)):
                _refuse(MACOS_KEYCHAIN)
                raise FileNotFoundError(
                    errno.ENOENT, "The test suite does not run the Keychain program", args
                )
            super().__init__(args, *rest, **kwargs)

    os.access = access
    subprocess.Popen = Popen


def install() -> None:
    global _installed

    if _installed:
        return
    _installed = True
    os.environ["DBUS_SESSION_BUS_ADDRESS"] = HIDDEN_SESSION_BUS
    _hide_the_keyring_library_backends()
    _refuse_the_secret_service_library()
    _hide_and_refuse_the_keychain_program()


class Refusals:
    """The store calls refused since this object was made."""

    def __init__(self) -> None:
        self._start = len(refused)

    def take(self) -> list[str]:
        """Return the stores that were called, and count those calls as expected."""
        stores = [call.store for call in refused[self._start :]]
        del refused[self._start :]
        return stores
