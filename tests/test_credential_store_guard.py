"""The suite cannot read or change the OS credential store of whoever runs it.

`tests/_credential_store_guard.py` says how. These tests fail when that guard no
longer covers a way the CLI reaches a store, or no longer fails the test that
went to one.
"""

from __future__ import annotations

import importlib
import os
import re
import subprocess
import sys

import keyring
import pytest
from keyring import errors as keyring_errors

from tests import _credential_store_guard as guard
from tests._support import REPOSITORY_ROOT, reset_sdk_modules


def _reloaded_config():
    """The CLI's store code as a test that reloads the SDK gets it."""
    reset_sdk_modules()
    return importlib.import_module("mainsequence.cli.config")


@pytest.mark.parametrize("platform", ["linux", "darwin", "win32"])
def test_a_reloaded_sdk_finds_no_credential_store(platform, monkeypatch, isolated_sdk_imports):
    config = _reloaded_config()
    monkeypatch.setattr(sys, "platform", platform)

    assert config._secure_keyring_backend() is None
    assert config.secure_store_available() is False
    assert config._write_secure_tokens(username="ada", access="access", refresh="refresh") is False
    assert config._read_secure_tokens("https://backend.example") == {}
    assert config.store_read_error() is None
    # Nothing was refused either: the autouse fixture fails this test otherwise.


def test_the_guard_names_the_program_the_cli_runs_for_the_keychain(isolated_sdk_imports):
    assert _reloaded_config()._SECURITY_PROGRAM == guard.KEYCHAIN_PROGRAM


def test_the_keychain_program_is_not_started(os_credential_store_refusals):
    with pytest.raises(FileNotFoundError):
        subprocess.run([guard.KEYCHAIN_PROGRAM, "find-generic-password", "-s", "service"])
    with pytest.raises(FileNotFoundError):
        subprocess.check_output(["security", "list-keychains"])
    with pytest.raises(FileNotFoundError):
        subprocess.Popen("security list-keychains", shell=True)

    assert os_credential_store_refusals.take() == [guard.MACOS_KEYCHAIN] * 3


def test_a_keychain_program_that_exists_is_hidden_from_the_cli(
    monkeypatch, isolated_sdk_imports, os_credential_store_refusals
):
    # The interpreter stands in for `security`: a program that exists on this machine.
    monkeypatch.setattr(guard, "KEYCHAIN_PROGRAM", sys.executable)
    config = _reloaded_config()
    monkeypatch.setattr(config, "_SECURITY_PROGRAM", sys.executable)
    monkeypatch.setattr(sys, "platform", "darwin")

    assert os.access(sys.executable, os.X_OK) is False
    assert config._secure_keyring_backend() is None
    assert os_credential_store_refusals.take() == []

    # Code that goes to the Keychain without asking whether it is there.
    with pytest.raises(keyring_errors.KeyringError):
        config._MacOSKeychain().get_password("service", "account")
    assert os_credential_store_refusals.take() == [guard.MACOS_KEYCHAIN]


def test_the_secret_service_library_is_refused(os_credential_store_refusals):
    secretstorage = pytest.importorskip("secretstorage")
    from keyring.backends import SecretService

    with pytest.raises(secretstorage.exceptions.SecretServiceNotAvailableException):
        secretstorage.dbus_init()
    with pytest.raises(RuntimeError):
        SecretService.Keyring()

    assert os_credential_store_refusals.take() == [guard.SECRET_SERVICE] * 2


def test_the_keyring_library_selects_no_backend():
    keyring.core.init_backend(limit=keyring.core.recommended)

    assert float(keyring.get_keyring().priority) < 1
    with pytest.raises(keyring_errors.NoKeyringError):
        keyring.set_password("MainSequenceCLI.auth", "account", "record")
    with pytest.raises(keyring_errors.NoKeyringError):
        keyring.get_password("MainSequenceCLI.auth", "account")


def test_a_child_process_finds_no_session_bus():
    pytest.importorskip("secretstorage")
    script = (
        "import secretstorage\n"
        "try:\n"
        "    secretstorage.dbus_init()\n"
        "except Exception as exc:\n"
        "    print(type(exc).__name__)\n"
        "else:\n"
        "    print('connected')\n"
    )

    assert os.environ["DBUS_SESSION_BUS_ADDRESS"] == guard.HIDDEN_SESSION_BUS
    result = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True)

    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() in {"FileNotFoundError", "SecretServiceNotAvailableException"}


_GOES_TO_THE_STORE = """
import subprocess

def go_to_the_store():
    try:
        subprocess.run(["/usr/bin/security", "find-generic-password", "-s", "service"])
    except FileNotFoundError:
        pass
"""


def _run_a_suite(tmp_path, source: str) -> subprocess.CompletedProcess:
    """Run pytest on one test module, under the suite's own conftest."""
    (tmp_path / "test_module.py").write_text(_GOES_TO_THE_STORE + source)
    (tmp_path / "pytest.ini").write_text("[pytest]\n")
    # The inner run must not take this test's name for one of its own.
    environment = {
        name: value for name, value in os.environ.items() if name != "PYTEST_CURRENT_TEST"
    }
    return subprocess.run(
        [
            sys.executable,
            "-m",
            "pytest",
            "-p",
            "tests.conftest",
            "-p",
            "no:cacheprovider",
            "--rootdir",
            str(tmp_path),
            "-c",
            str(tmp_path / "pytest.ini"),
            str(tmp_path / "test_module.py"),
        ],
        cwd=REPOSITORY_ROOT,
        env=environment,
        capture_output=True,
        text=True,
    )


def test_a_test_that_goes_to_the_store_fails(tmp_path):
    result = _run_a_suite(
        tmp_path,
        "def test_quiet():\n    pass\n\ndef test_login():\n    go_to_the_store()\n",
    )

    assert result.returncode == pytest.ExitCode.TESTS_FAILED, result.stdout + result.stderr
    # The body of `test_login` passes; what it did fails it when it ends. The
    # summary line also counts warnings when an installed package emits one.
    assert re.search(r"2 passed(, \d+ warnings?)?, 1 error", result.stdout), result.stdout
    assert "ERROR at teardown of test_login" in result.stdout
    assert "This test went to the OS credential store (macOS Keychain)" in result.stdout


def test_a_suite_that_goes_to_the_store_while_it_is_collected_fails(tmp_path):
    result = _run_a_suite(tmp_path, "go_to_the_store()\n\ndef test_quiet():\n    pass\n")

    assert result.returncode == pytest.ExitCode.TESTS_FAILED, result.stdout + result.stderr
    assert "1 passed" in result.stdout
    assert (
        "macOS Keychain was called and refused, outside a test: while the suite was collected"
        in result.stdout
    )
