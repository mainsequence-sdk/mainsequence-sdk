"""`mainsequence base-images` commands: list, update, register and remove.

The commands are tested with the CLI's API helpers replaced; the helpers are
tested with the SDK client replaced; and every command also runs the real SDK
client against a mocked `make_request` at the CLI's backend URL, which is where
the routes and the request bodies are asserted.
"""

from __future__ import annotations

import importlib
import json
import re

import pytest
import typer

PLATFORM_IMAGE_UID = "61111111-1111-4111-8111-111111111111"
OTHER_PLATFORM_IMAGE_UID = "62222222-2222-4222-8222-222222222222"
ORGANIZATION_IMAGE_UID = "c2a4f6e8-1b3d-4f5a-8c7e-9d0b1a2c3e4f"
OTHER_ORGANIZATION_IMAGE_UID = "d3b5a7c9-2c4e-4a6b-9d8f-0e1c2b3d4f5a"
CLOUD_TENANCY_UID = "0f9e8d7c-6b5a-4c3d-9e2f-1a0b9c8d7e6f"
OTHER_CLOUD_TENANCY_UID = "1a2b3c4d-5e6f-4a7b-8c9d-0e1f2a3b4c5d"
BRANCH_UID = "81111111-1111-4111-8111-111111111111"
OTHER_BRANCH_UID = "82222222-2222-4222-8222-222222222222"
IMAGE_ADDRESS = "registry.example.test/research/python:3.13"
IMAGE_DIGEST = "sha256:" + "a" * 64
API_ROOT = "https://backend.test/api/v1"
NOT_PYTHON_313 = "The image runs Python 3.11. A base image needs Python 3.13 or newer."
TENANCY_IMAGE_ADDRESS = (
    "registry.example.test/platform-catalog/base_pod_images/node@sha256:" + "b" * 64
)
PYTHON_ONLY = "An image of your own can be registered for Python repositories only."
BRANCHES_BUILD_ON_IT = (
    "This base image cannot be removed while branches build on it: analytics (main)."
)


def _platform_image(**overrides):
    image = {
        "uid": PLATFORM_IMAGE_UID,
        "title": "Python 3.13",
        "description": "Python runtime",
        "code_repository_type": "python",
        "version": "v3.3.28",
        "tenancy_version": "v3.3.27",
        "update_available": True,
        "update_status": "",
        "update_error": "",
    }
    image.update(overrides)
    return image


def _organization_image(**overrides):
    image = {
        "uid": ORGANIZATION_IMAGE_UID,
        "title": "Research Python 3.13",
        "description": "With the vendor's drivers",
        "image": IMAGE_ADDRESS,
        "digest": IMAGE_DIGEST,
        "code_repository_type": "python",
        "runtime": "python",
        "tags": ["3.13"],
        "check_status": "pending",
        "check_detail": "",
        "checked_at": None,
        "creation_date": "2026-12-28T10:00:00Z",
    }
    image.update(overrides)
    return image


def _cloud_tenancy(**overrides):
    tenancy = {
        "uid": CLOUD_TENANCY_UID,
        "provider": "azure",
        "provider_tenancy_id": "11111111-2222-4333-8444-555555555555",
        "name": "research",
        "display_name": "Research",
        "status": "active",
    }
    tenancy.update(overrides)
    return tenancy


_STYLE = re.compile(r"\x1b\[[0-9;]*m")
_BORDER = re.compile(r"[│╭╮╰╯─]")


def _flat(output: str) -> str:
    """The words of a help or error screen, without Rich's colours, borders and line breaks."""

    return " ".join(_BORDER.sub(" ", _STYLE.sub("", output)).split())


@pytest.fixture()
def logged_in(cli_mod, monkeypatch):
    monkeypatch.setattr(cli_mod, "_require_login", lambda: {"username": "u"})


@pytest.fixture()
def rendered(cli_mod, monkeypatch):
    """Capture tables and panels instead of letting Rich wrap them at 80 columns."""

    captured = {"tables": [], "panels": []}
    monkeypatch.setattr(
        cli_mod,
        "print_table",
        lambda title, columns, rows: captured["tables"].append(
            (title, list(columns), [list(row) for row in rows])
        ),
    )
    monkeypatch.setattr(
        cli_mod,
        "print_kv",
        lambda title, items: captured["panels"].append((title, dict(items))),
    )
    return captured


def _fail_on_call(name):
    return lambda *args, **kwargs: pytest.fail(f"{name} must not be called")


# --- the group --------------------------------------------------------------------


def test_the_group_has_the_four_commands(cli_mod, runner):
    assert [command.name for command in cli_mod.base_images_group.registered_commands] == [
        "list",
        "update",
        "register",
        "remove",
    ]

    result = runner.invoke(cli_mod.app, ["base-images", "--help"])

    assert result.exit_code == 0, result.output
    output = _flat(result.output)
    assert "Linux for amd64 processors, a shell, and Python 3.13 or newer with pip" in output
    assert "Registering runs nothing" in output
    assert (
        "registered for one type of repositories, named with `--code-repository-type`: "
        "only `python` can be registered"
    ) in output


# --- list -------------------------------------------------------------------------


def test_list_prints_the_platform_images_and_the_organization_images(
    cli_mod, runner, monkeypatch, logged_in, rendered
):
    calls = []

    def _platform(*, timeout=None):
        calls.append(("platform", timeout))
        return [
            # No copy in the cloud account is told apart from a copy by the address.
            _platform_image(tenancy_image_uri=None),
            _platform_image(
                uid=OTHER_PLATFORM_IMAGE_UID,
                title="Node 22",
                code_repository_type="node",
                version="v1.4.0",
                tenancy_version="v1.4.0",
                tenancy_image_uri=TENANCY_IMAGE_ADDRESS,
                update_available=False,
                update_status="succeeded",
            ),
        ]

    def _organization(*, timeout=None):
        calls.append(("organization", timeout))
        return [
            _organization_image(),
            _organization_image(
                uid=OTHER_ORGANIZATION_IMAGE_UID,
                title="Research Python 3.14",
                image="registry.example.test/research/python:3.14",
                check_status="ready",
            ),
        ]

    monkeypatch.setattr(cli_mod, "list_platform_base_images", _platform)
    monkeypatch.setattr(cli_mod, "list_organization_base_images", _organization)

    result = runner.invoke(cli_mod.app, ["base-images", "list", "--timeout", "8"])

    assert result.exit_code == 0, result.output
    assert calls == [("platform", 8), ("organization", 8)]
    # The copy's address is whole on a line of its own, and only for an image that has one.
    lines = result.output.splitlines()
    assert lines[lines.index("  Node 22") + 1] == f"    {TENANCY_IMAGE_ADDRESS}"
    assert "  Python 3.13" not in lines
    assert rendered["tables"] == [
        (
            "Main Sequence",
            ["UID", "Title", "Type", "Version", "In your cloud account", "Update"],
            [
                [
                    PLATFORM_IMAGE_UID,
                    "Python 3.13",
                    "python",
                    "v3.3.28",
                    "v3.3.27",
                    "Update available",
                ],
                [OTHER_PLATFORM_IMAGE_UID, "Node 22", "node", "v1.4.0", "v1.4.0", "Up to date"],
            ],
        ),
        (
            "Your Organization",
            ["UID", "Title", "Type", "Image", "Status"],
            [
                [
                    ORGANIZATION_IMAGE_UID,
                    "Research Python 3.13",
                    "python",
                    IMAGE_ADDRESS,
                    "Not built on yet",
                ],
                [
                    OTHER_ORGANIZATION_IMAGE_UID,
                    "Research Python 3.14",
                    "python",
                    "registry.example.test/research/python:3.14",
                    "Ready",
                ],
            ],
        ),
    ]
    assert "Total base images: 2 of Main Sequence, 2 of your Organization" in result.output


@pytest.mark.parametrize(
    ("image", "shown"),
    [
        ({"update_status": "pending"}, "Update pending"),
        ({"update_status": "running"}, "Update running"),
        (
            {"update_status": "failed", "update_error": "The copy timed out."},
            "Update failed: The copy timed out.",
        ),
        ({"update_status": "failed", "update_error": ""}, "Update failed"),
        ({"update_status": "succeeded", "update_available": True}, "Update available"),
        ({"update_status": "", "update_available": False}, "Up to date"),
        ({"update_available": False, "tenancy_version": None}, "-"),
        ({"update_available": None, "update_status": None}, "-"),
    ],
)
def test_list_says_how_a_platform_image_compares_with_the_cloud_account(cli_mod, image, shown):
    assert cli_mod._format_platform_base_image_update(_platform_image(**image)) == shown


@pytest.mark.parametrize(
    ("image", "shown"),
    [
        ({"check_status": "pending"}, "Not built on yet"),
        ({"check_status": "ready"}, "Ready"),
        (
            {"check_status": "failed", "check_detail": "The image has no pip."},
            "Failed: The image has no pip.",
        ),
        ({"check_status": "failed", "check_detail": ""}, "Failed"),
        ({"check_status": "checking"}, "checking"),
        ({"check_status": None}, "-"),
    ],
)
def test_list_says_the_state_of_an_organization_image(cli_mod, image, shown):
    assert cli_mod._format_organization_base_image_status(_organization_image(**image)) == shown


def test_list_shows_a_dash_for_an_organization_image_without_a_type(
    cli_mod, runner, monkeypatch, logged_in, rendered
):
    monkeypatch.setattr(cli_mod, "list_platform_base_images", lambda *, timeout=None: [])
    monkeypatch.setattr(
        cli_mod,
        "list_organization_base_images",
        lambda *, timeout=None: [_organization_image(code_repository_type=None)],
    )

    result = runner.invoke(cli_mod.app, ["base-images", "list"])

    assert result.exit_code == 0, result.output
    assert rendered["tables"] == [
        (
            "Your Organization",
            ["UID", "Title", "Type", "Image", "Status"],
            [
                [
                    ORGANIZATION_IMAGE_UID,
                    "Research Python 3.13",
                    "-",
                    IMAGE_ADDRESS,
                    "Not built on yet",
                ]
            ],
        )
    ]


def test_list_says_when_a_group_has_no_image(cli_mod, runner, monkeypatch, logged_in, rendered):
    monkeypatch.setattr(cli_mod, "list_platform_base_images", lambda *, timeout=None: [])
    monkeypatch.setattr(cli_mod, "list_organization_base_images", lambda *, timeout=None: [])

    result = runner.invoke(cli_mod.app, ["base-images", "list"])

    assert result.exit_code == 0, result.output
    assert rendered["tables"] == []
    assert "Main Sequence: no base images." in result.output
    assert "Your Organization: no base images registered." in result.output
    assert "Total base images: 0 of Main Sequence, 0 of your Organization" in result.output


def test_list_json_prints_both_groups(cli_mod, runner, monkeypatch, logged_in):
    monkeypatch.setattr(
        cli_mod, "list_platform_base_images", lambda *, timeout=None: [_platform_image()]
    )
    monkeypatch.setattr(
        cli_mod, "list_organization_base_images", lambda *, timeout=None: [_organization_image()]
    )

    result = runner.invoke(cli_mod.app, ["base-images", "list", "--json"])

    assert result.exit_code == 0, result.output
    assert json.loads(result.output) == {
        "main_sequence": [_platform_image()],
        "organization": [_organization_image()],
    }


def test_list_reports_a_failed_fetch(cli_mod, runner, monkeypatch, logged_in):
    def _platform(*, timeout=None):
        raise cli_mod.ApiError("500 Server Error")

    monkeypatch.setattr(cli_mod, "list_platform_base_images", _platform)
    monkeypatch.setattr(
        cli_mod, "list_organization_base_images", _fail_on_call("list_organization_base_images")
    )

    result = runner.invoke(cli_mod.app, ["base-images", "list"])

    assert result.exit_code == 1
    assert "Base images fetch failed: 500 Server Error" in result.output


# --- update -----------------------------------------------------------------------


def _record_update(cli_mod, monkeypatch, *, started=True, tenancy=None):
    calls = []

    def _update(cloud_tenancy_uid, *, branch_uids=None, timeout=None):
        calls.append((cloud_tenancy_uid, branch_uids, timeout))
        return {
            "started": started,
            "cloud_tenancy": tenancy or _cloud_tenancy(uid=cloud_tenancy_uid),
        }

    monkeypatch.setattr(cli_mod, "update_cloud_tenancy_images", _update)
    return calls


def test_update_uses_the_only_cloud_account(cli_mod, runner, monkeypatch, logged_in):
    listed = []

    def _list(*, timeout=None):
        listed.append(timeout)
        return [_cloud_tenancy()]

    monkeypatch.setattr(cli_mod, "list_cloud_tenancies", _list)
    calls = _record_update(cli_mod, monkeypatch)

    result = runner.invoke(cli_mod.app, ["base-images", "update", "--timeout", "20"])

    assert result.exit_code == 0, result.output
    assert listed == [20]
    assert calls == [(CLOUD_TENANCY_UID, [], 20)]
    output = _flat(result.output)
    assert "Copying the newest Main Sequence base images into Research." in output
    assert "Nothing is rebuilt or redeployed." in output
    assert "Branches that build" not in output


def test_update_refuses_several_cloud_accounts_without_cloud_and_lists_them(
    cli_mod, runner, monkeypatch, logged_in
):
    monkeypatch.setattr(
        cli_mod,
        "list_cloud_tenancies",
        lambda *, timeout=None: [
            _cloud_tenancy(),
            _cloud_tenancy(
                uid=OTHER_CLOUD_TENANCY_UID,
                provider="gcp",
                name="production",
                display_name="",
                status="failed",
            ),
        ],
    )
    monkeypatch.setattr(
        cli_mod, "update_cloud_tenancy_images", _fail_on_call("update_cloud_tenancy_images")
    )

    result = runner.invoke(cli_mod.app, ["base-images", "update"])

    assert result.exit_code == 1
    assert "Your Organization has 2 cloud accounts. Pass --cloud <UID> with one of:" in (
        result.output
    )
    assert f"  {CLOUD_TENANCY_UID}  Research (azure, active)" in result.output
    # An account without a display name shows its name.
    assert f"  {OTHER_CLOUD_TENANCY_UID}  production (gcp, failed)" in result.output


def test_update_with_cloud_does_not_list_the_cloud_accounts(
    cli_mod, runner, monkeypatch, logged_in
):
    monkeypatch.setattr(cli_mod, "list_cloud_tenancies", _fail_on_call("list_cloud_tenancies"))
    calls = _record_update(cli_mod, monkeypatch)

    result = runner.invoke(
        cli_mod.app,
        [
            "base-images",
            "update",
            "--cloud",
            OTHER_CLOUD_TENANCY_UID,
            "--branch",
            BRANCH_UID,
            "--branch",
            OTHER_BRANCH_UID,
            "--branch",
            BRANCH_UID,
        ],
    )

    assert result.exit_code == 0, result.output
    assert calls == [(OTHER_CLOUD_TENANCY_UID, [BRANCH_UID, OTHER_BRANCH_UID], None)]
    output = _flat(result.output)
    assert (
        "Branches that build on the newest version from their next build: "
        f"{BRANCH_UID}, {OTHER_BRANCH_UID}"
    ) in output


def test_update_says_when_there_was_nothing_to_copy(cli_mod, runner, monkeypatch, logged_in):
    monkeypatch.setattr(cli_mod, "list_cloud_tenancies", lambda *, timeout=None: [_cloud_tenancy()])
    _record_update(cli_mod, monkeypatch, started=False)

    result = runner.invoke(cli_mod.app, ["base-images", "update"])

    assert result.exit_code == 0, result.output
    output = _flat(result.output)
    assert "Research already holds the newest Main Sequence base images: nothing to copy." in output
    assert "Copying" not in output


def test_update_without_a_cloud_account_is_refused(cli_mod, runner, monkeypatch, logged_in):
    monkeypatch.setattr(cli_mod, "list_cloud_tenancies", lambda *, timeout=None: [])
    monkeypatch.setattr(
        cli_mod, "update_cloud_tenancy_images", _fail_on_call("update_cloud_tenancy_images")
    )

    result = runner.invoke(cli_mod.app, ["base-images", "update"])

    assert result.exit_code == 1
    assert "Your Organization has no cloud account." in result.output


def test_update_json_prints_the_answer_and_the_branches(cli_mod, runner, monkeypatch, logged_in):
    monkeypatch.setattr(cli_mod, "list_cloud_tenancies", lambda *, timeout=None: [_cloud_tenancy()])
    _record_update(cli_mod, monkeypatch)

    result = runner.invoke(cli_mod.app, ["base-images", "update", "--branch", BRANCH_UID, "--json"])

    assert result.exit_code == 0, result.output
    assert json.loads(result.output) == {
        "started": True,
        "cloud_tenancy": _cloud_tenancy(),
        "branch_uids": [BRANCH_UID],
    }


def test_update_prints_the_platform_message_when_it_refuses(
    cli_mod, runner, monkeypatch, logged_in
):
    monkeypatch.setattr(cli_mod, "list_cloud_tenancies", lambda *, timeout=None: [_cloud_tenancy()])

    def _update(cloud_tenancy_uid, *, branch_uids=None, timeout=None):
        raise cli_mod.ApiError("403 This needs the cloud-tenancies.operate action.")

    monkeypatch.setattr(cli_mod, "update_cloud_tenancy_images", _update)

    result = runner.invoke(cli_mod.app, ["base-images", "update"])

    assert result.exit_code == 1
    assert "Base images update failed: 403 This needs the cloud-tenancies.operate action." in _flat(
        result.output
    )


# --- register ---------------------------------------------------------------------


def test_register_sends_the_address_the_title_the_description_and_the_type(
    cli_mod, runner, monkeypatch, logged_in, rendered
):
    calls = []

    def _register(*, image, title, description="", code_repository_type="", timeout=None):
        calls.append((image, title, description, code_repository_type, timeout))
        return _organization_image()

    monkeypatch.setattr(cli_mod, "register_organization_base_image", _register)

    result = runner.invoke(
        cli_mod.app,
        [
            "base-images",
            "register",
            IMAGE_ADDRESS,
            "--title",
            "Research Python 3.13",
            "--description",
            "With the vendor's drivers",
            "--code-repository-type",
            "python",
            "--timeout",
            "45",
        ],
    )

    assert result.exit_code == 0, result.output
    assert calls == [
        (IMAGE_ADDRESS, "Research Python 3.13", "With the vendor's drivers", "python", 45)
    ]
    assert rendered["panels"] == [
        (
            "Registered Base Image",
            {
                "UID": ORGANIZATION_IMAGE_UID,
                "Title": "Research Python 3.13",
                "Type": "python",
                "Image": IMAGE_ADDRESS,
                "Digest": IMAGE_DIGEST,
                "Status": "Not built on yet",
            },
        )
    ]
    output = _flat(result.output)
    assert "Base image registered: Research Python 3.13" in output
    assert "Nothing ran on the image. The first build made on it checks it." in output


def test_register_without_a_description_or_a_type_sends_an_empty_one_and_python(
    cli_mod, runner, monkeypatch, logged_in, rendered
):
    calls = []

    def _register(*, image, title, description="", code_repository_type="", timeout=None):
        calls.append((image, title, description, code_repository_type, timeout))
        return _organization_image(description="")

    monkeypatch.setattr(cli_mod, "register_organization_base_image", _register)

    result = runner.invoke(
        cli_mod.app, ["base-images", "register", IMAGE_ADDRESS, "--title", "Research Python 3.13"]
    )

    assert result.exit_code == 0, result.output
    assert calls == [(IMAGE_ADDRESS, "Research Python 3.13", "", "python", None)]


def test_register_sends_another_type_as_given_and_prints_the_platform_reason(
    cli_mod, runner, monkeypatch, logged_in, rendered
):
    calls = []

    def _register(*, image, title, description="", code_repository_type="", timeout=None):
        calls.append(code_repository_type)
        raise cli_mod.ApiError(PYTHON_ONLY)

    monkeypatch.setattr(cli_mod, "register_organization_base_image", _register)

    result = runner.invoke(
        cli_mod.app,
        [
            "base-images",
            "register",
            IMAGE_ADDRESS,
            "--title",
            "Research Vite",
            "--code-repository-type",
            "vite_react",
        ],
    )

    assert result.exit_code == 1
    assert calls == ["vite_react"]
    assert rendered["panels"] == []
    assert f"Base image registration failed: {PYTHON_ONLY}" in _flat(result.output)


def test_register_names_the_type_option_as_code_repository_create_does(cli_mod, runner):
    def _type_option(command):
        (option,) = [
            param
            for param in typer.main.get_command(cli_mod.app)
            .commands[command[0]]
            .commands[command[1]]
            .params
            if param.name == "code_repository_type"
        ]
        return option.opts, option.default

    assert _type_option(("base-images", "register")) == (["--code-repository-type"], "python")
    assert _type_option(("base-images", "register")) == _type_option(("code-repository", "create"))

    result = runner.invoke(cli_mod.app, ["base-images", "register", "--help"])

    assert result.exit_code == 0, result.output
    output = _flat(result.output)
    assert "--code-repository-type" in output
    assert "CodeRepository type the image is for. Only python can be registered." in output
    assert "[default: python]" in output
    assert "Only python can be registered: the platform refuses any other type" in output


def test_register_needs_a_title(cli_mod, runner, monkeypatch):
    monkeypatch.setattr(
        cli_mod, "_require_login", lambda: pytest.fail("no session check for a malformed command")
    )
    monkeypatch.setattr(
        cli_mod,
        "register_organization_base_image",
        _fail_on_call("register_organization_base_image"),
    )

    result = runner.invoke(cli_mod.app, ["base-images", "register", IMAGE_ADDRESS])

    assert result.exit_code == 2
    assert "--title" in _flat(result.output)


def test_register_json_prints_the_image(cli_mod, runner, monkeypatch, logged_in):
    monkeypatch.setattr(
        cli_mod,
        "register_organization_base_image",
        lambda *, image, title, description="", code_repository_type="", timeout=None: (
            _organization_image()
        ),
    )

    result = runner.invoke(
        cli_mod.app,
        ["base-images", "register", IMAGE_ADDRESS, "--title", "Research Python 3.13", "--json"],
    )

    assert result.exit_code == 0, result.output
    assert json.loads(result.output) == _organization_image()
    assert json.loads(result.output)["code_repository_type"] == "python"


# --- remove -----------------------------------------------------------------------


def _record_remove(cli_mod, monkeypatch):
    calls = []

    def _get(image_uid, *, timeout=None):
        calls.append(("get", image_uid, timeout))
        return _organization_image(check_status="ready")

    def _remove(image_uid, *, timeout=None):
        calls.append(("remove", image_uid, timeout))

    monkeypatch.setattr(cli_mod, "get_organization_base_image", _get)
    monkeypatch.setattr(cli_mod, "remove_organization_base_image", _remove)
    return calls


def test_remove_shows_the_image_and_removes_it_once_confirmed(
    cli_mod, runner, monkeypatch, logged_in, rendered
):
    calls = _record_remove(cli_mod, monkeypatch)

    result = runner.invoke(
        cli_mod.app, ["base-images", "remove", ORGANIZATION_IMAGE_UID], input="y\n"
    )

    assert result.exit_code == 0, result.output
    assert calls == [
        ("get", ORGANIZATION_IMAGE_UID, None),
        ("remove", ORGANIZATION_IMAGE_UID, None),
    ]
    assert rendered["panels"] == [
        (
            "Base Image Remove Preview",
            {
                "UID": ORGANIZATION_IMAGE_UID,
                "Title": "Research Python 3.13",
                "Type": "python",
                "Image": IMAGE_ADDRESS,
                "Digest": IMAGE_DIGEST,
                "Status": "Ready",
            },
        )
    ]
    output = _flat(result.output)
    assert f"Remove base image {ORGANIZATION_IMAGE_UID} from the platform?" in output
    assert f"Base image removed: uid={ORGANIZATION_IMAGE_UID}" in output
    assert "It stays in your registry, and what was built on it keeps running." in output


def test_remove_does_nothing_when_it_is_not_confirmed(
    cli_mod, runner, monkeypatch, logged_in, rendered
):
    calls = _record_remove(cli_mod, monkeypatch)

    result = runner.invoke(
        cli_mod.app, ["base-images", "remove", ORGANIZATION_IMAGE_UID], input="n\n"
    )

    assert result.exit_code == 0, result.output
    assert calls == [("get", ORGANIZATION_IMAGE_UID, None)]
    assert "Cancelled." in result.output


def test_remove_with_yes_does_not_ask(cli_mod, runner, monkeypatch, logged_in, rendered):
    calls = _record_remove(cli_mod, monkeypatch)

    result = runner.invoke(
        cli_mod.app, ["base-images", "remove", ORGANIZATION_IMAGE_UID, "--yes", "--timeout", "5"]
    )

    assert result.exit_code == 0, result.output
    assert calls == [
        ("get", ORGANIZATION_IMAGE_UID, 5),
        ("remove", ORGANIZATION_IMAGE_UID, 5),
    ]
    assert [title for title, _ in rendered["panels"]] == ["Base Image Remove Preview"]
    assert "from the platform?" not in result.output


def test_remove_json_prints_the_removed_image_alone(cli_mod, runner, monkeypatch, logged_in):
    _record_remove(cli_mod, monkeypatch)

    result = runner.invoke(
        cli_mod.app, ["base-images", "remove", ORGANIZATION_IMAGE_UID, "--yes", "--json"]
    )

    assert result.exit_code == 0, result.output
    assert json.loads(result.output) == _organization_image(check_status="ready")


def test_remove_reports_an_image_that_cannot_be_read(cli_mod, runner, monkeypatch, logged_in):
    def _get(image_uid, *, timeout=None):
        raise cli_mod.ApiError(f"Base image not found: {image_uid}")

    monkeypatch.setattr(cli_mod, "get_organization_base_image", _get)
    monkeypatch.setattr(
        cli_mod, "remove_organization_base_image", _fail_on_call("remove_organization_base_image")
    )

    result = runner.invoke(cli_mod.app, ["base-images", "remove", ORGANIZATION_IMAGE_UID, "--yes"])

    assert result.exit_code == 1
    assert f"Base image fetch failed: Base image not found: {ORGANIZATION_IMAGE_UID}" in _flat(
        result.output
    )


# --- API helpers ------------------------------------------------------------------


def _runner_raising(error):
    def _run_sdk_model_operation(*, module_name, class_name, operation):
        raise error

    return _run_sdk_model_operation


def _runner_reporting_a_refusal(api_mod, refusal):
    def _run_sdk_model_operation(*, module_name, class_name, operation):
        # The CLI's model runner reports a 403 as NotLoggedIn, caused by the SDK error.
        raise api_mod.NotLoggedIn(str(refusal)) from refusal

    return _run_sdk_model_operation


@pytest.mark.parametrize(
    ("detail", "reason"),
    [
        ([NOT_PYTHON_313], NOT_PYTHON_313),
        (
            ["The image is built for arm64.", "A base image needs Linux for amd64 processors."],
            "The image is built for arm64. A base image needs Linux for amd64 processors.",
        ),
        ("The cloud account is not active.", "The cloud account is not active."),
    ],
    ids=["one-reason", "several-reasons", "one-sentence"],
)
def test_a_refused_request_keeps_the_platform_reason_alone(cli_mod, monkeypatch, detail, reason):
    from mainsequence.client.exceptions import BadRequestError

    api_mod = importlib.import_module("mainsequence.cli.api")
    refused = BadRequestError(json.dumps(detail), payload={"detail": detail})
    monkeypatch.setattr(api_mod, "_run_sdk_model_operation", _runner_raising(refused))

    with pytest.raises(api_mod.ApiError) as raised:
        api_mod.register_organization_base_image(image=IMAGE_ADDRESS, title="Research")

    assert str(raised.value) == reason


def test_the_list_helper_asks_for_the_images_of_every_repository_type(cli_mod, monkeypatch):
    api_mod = importlib.import_module("mainsequence.cli.api")
    asked = []

    class _ClientBaseImage:
        @classmethod
        def filter(cls, **kwargs):
            asked.append(kwargs)
            return []

    def _run_sdk_model_operation(*, module_name, class_name, operation):
        assert class_name == "CodeRepositoryBaseImage"
        return operation(_ClientBaseImage)

    monkeypatch.setattr(api_mod, "_run_sdk_model_operation", _run_sdk_model_operation)

    assert api_mod.list_platform_base_images(timeout=7) == []
    assert asked == [{"timeout": 7, "code_repository_type": "all"}]


def test_the_register_helper_passes_the_type_to_the_sdk_client(cli_mod, monkeypatch):
    api_mod = importlib.import_module("mainsequence.cli.api")
    created = []

    class _ClientBaseImage:
        @classmethod
        def create(cls, **kwargs):
            created.append(kwargs)
            return _organization_image()

    def _run_sdk_model_operation(*, module_name, class_name, operation):
        assert class_name == "OrganizationBaseImage"
        return operation(_ClientBaseImage)

    monkeypatch.setattr(api_mod, "_run_sdk_model_operation", _run_sdk_model_operation)

    api_mod.register_organization_base_image(image=IMAGE_ADDRESS, title="Research")
    api_mod.register_organization_base_image(
        image=IMAGE_ADDRESS, title="Research", code_repository_type="vite_react", timeout=4
    )

    assert created == [
        {
            "image": IMAGE_ADDRESS,
            "title": "Research",
            "description": "",
            "code_repository_type": "python",
            "timeout": None,
        },
        {
            "image": IMAGE_ADDRESS,
            "title": "Research",
            "description": "",
            "code_repository_type": "vite_react",
            "timeout": 4,
        },
    ]


def test_a_refusal_without_a_plain_reason_keeps_the_sdk_message(cli_mod, monkeypatch):
    from mainsequence.client.exceptions import BadRequestError

    api_mod = importlib.import_module("mainsequence.cli.api")
    refused = BadRequestError(
        '{"title": ["This field may not be blank."]}',
        payload={"title": ["This field may not be blank."]},
    )
    monkeypatch.setattr(api_mod, "_run_sdk_model_operation", _runner_raising(refused))

    with pytest.raises(api_mod.ApiError) as raised:
        api_mod.register_organization_base_image(image=IMAGE_ADDRESS, title=" ")

    assert str(raised.value) == '{"title": ["This field may not be blank."]}'


@pytest.mark.parametrize(
    ("helper", "arguments", "action", "policies", "expected"),
    [
        (
            "update_cloud_tenancy_images",
            (CLOUD_TENANCY_UID,),
            "cloud-tenancies.operate",
            ["example.policy"],
            "This needs the cloud-tenancies.operate action. Policies that give it: example.policy.",
        ),
        (
            "remove_organization_base_image",
            (ORGANIZATION_IMAGE_UID,),
            "cloud-tenancies.manage_base_images",
            [],
            "This needs the cloud-tenancies.manage_base_images action.",
        ),
    ],
    ids=["with-policies", "without-policies"],
)
def test_a_refused_action_keeps_the_platform_message(
    cli_mod, monkeypatch, helper, arguments, action, policies, expected
):
    from mainsequence.client.exceptions import PermissionDeniedError

    api_mod = importlib.import_module("mainsequence.cli.api")
    refusal = PermissionDeniedError(
        f"This needs the {action} action.",
        payload={
            "detail": f"This needs the {action} action.",
            "code": "missing_action",
            "required_action": action,
            "granting_policies": policies,
        },
    )
    monkeypatch.setattr(
        api_mod, "_run_sdk_model_operation", _runner_reporting_a_refusal(api_mod, refusal)
    )

    with pytest.raises(api_mod.ApiError) as raised:
        getattr(api_mod, helper)(*arguments)

    assert not isinstance(raised.value, api_mod.NotLoggedIn)
    assert str(raised.value) == expected


def test_a_registration_the_platform_could_not_check_says_to_run_it_again(cli_mod, monkeypatch):
    from types import SimpleNamespace

    from mainsequence.client.exceptions import ServerError

    api_mod = importlib.import_module("mainsequence.cli.api")
    unavailable = ServerError(
        "Service Unavailable",
        response=SimpleNamespace(status_code=503, url=None, request=None, headers={}),
    )
    monkeypatch.setattr(api_mod, "_run_sdk_model_operation", _runner_raising(unavailable))

    with pytest.raises(api_mod.ApiError) as raised:
        api_mod.register_organization_base_image(image=IMAGE_ADDRESS, title="Research")

    assert str(raised.value) == (
        "The platform could not check the image right now (503). Run the command again."
    )


def test_another_server_error_keeps_its_message(cli_mod, monkeypatch):
    from types import SimpleNamespace

    from mainsequence.client.exceptions import ServerError

    api_mod = importlib.import_module("mainsequence.cli.api")
    failed = ServerError(
        "Server Error",
        response=SimpleNamespace(status_code=500, url=None, request=None, headers={}),
    )
    monkeypatch.setattr(api_mod, "_run_sdk_model_operation", _runner_raising(failed))

    with pytest.raises(api_mod.ApiError) as raised:
        api_mod.register_organization_base_image(image=IMAGE_ADDRESS, title="Research")

    assert str(raised.value) == "500 Server Error"


@pytest.mark.parametrize(
    ("helper", "arguments", "expected"),
    [
        (
            "get_organization_base_image",
            (ORGANIZATION_IMAGE_UID,),
            f"Base image not found: {ORGANIZATION_IMAGE_UID}",
        ),
        (
            "remove_organization_base_image",
            (ORGANIZATION_IMAGE_UID,),
            f"Base image not found: {ORGANIZATION_IMAGE_UID}",
        ),
        (
            "update_cloud_tenancy_images",
            (CLOUD_TENANCY_UID,),
            f"Cloud account not found: {CLOUD_TENANCY_UID}",
        ),
    ],
)
def test_an_object_the_platform_does_not_show_is_reported_as_not_found(
    cli_mod, monkeypatch, helper, arguments, expected
):
    from mainsequence.client.exceptions import NotFoundError

    api_mod = importlib.import_module("mainsequence.cli.api")
    monkeypatch.setattr(
        api_mod, "_run_sdk_model_operation", _runner_raising(NotFoundError("Not found."))
    )

    with pytest.raises(api_mod.ApiError) as raised:
        getattr(api_mod, helper)(*arguments)

    assert str(raised.value) == expected


# --- Through the real SDK client --------------------------------------------------


class _Response:
    def __init__(self, status_code, body=None):
        self.status_code = status_code
        self._body = body
        self.content = b"" if body is None else json.dumps(body).encode()
        self.text = self.content.decode()
        self.headers = {}

    def json(self):
        return self._body


def _page(*results, next_url=None):
    return {"count": len(results), "next": next_url, "previous": None, "results": list(results)}


@pytest.fixture()
def backend(cli_mod, monkeypatch):
    """Answer the SDK client's requests in order, and record what it sent."""

    import mainsequence.client.base as base_mod
    import mainsequence.client.models_foundry as models_foundry
    from mainsequence.client import utils as client_utils

    api_mod = importlib.import_module("mainsequence.cli.api")
    monkeypatch.setattr(
        api_mod, "get_tokens", lambda: {"access": "acc", "refresh": "ref", "username": "u"}
    )
    monkeypatch.setattr(api_mod, "backend_url", lambda: "https://backend.test")
    monkeypatch.setattr(cli_mod, "_require_login", lambda: {"username": "u"})
    # The operation points the SDK at the CLI's backend and leaves it there; undo it afterwards.
    for name in ("MAINSEQUENCE_ENDPOINT", "API_ENDPOINT", "AUTH_ENDPOINT"):
        monkeypatch.setattr(client_utils, name, getattr(client_utils, name))
    monkeypatch.setattr(base_mod.BaseObjectOrm, "ROOT_URL", base_mod.BaseObjectOrm.ROOT_URL)
    for model in (
        models_foundry.CodeRepositoryBaseImage,
        models_foundry.OrganizationBaseImage,
        models_foundry.CloudTenancy,
    ):
        monkeypatch.setattr(model, "ROOT_URL", model.ROOT_URL)

    def serve(*responses):
        queue = list(responses)
        sent = []

        def fake_make_request(*, s, loaders, r_type, url, payload, time_out=None):
            sent.append((r_type, url, payload))
            return queue.pop(0)

        for module in (base_mod, models_foundry):
            monkeypatch.setattr(module, "make_request", fake_make_request)
        return sent

    return serve


def test_list_reads_both_routes_through_the_sdk_client(cli_mod, runner, backend):
    second_page = f"{API_ROOT}/organization-base-images/?page=2"
    sent = backend(
        _Response(
            200,
            [
                _platform_image(tenancy_image_uri=TENANCY_IMAGE_ADDRESS),
                # A platform that does not send the address yet: the field is read as none.
                _platform_image(uid=OTHER_PLATFORM_IMAGE_UID),
            ],
        ),
        _Response(200, _page(_organization_image(), next_url=second_page)),
        _Response(200, _page(_organization_image(uid=OTHER_ORGANIZATION_IMAGE_UID))),
    )

    result = runner.invoke(cli_mod.app, ["base-images", "list", "--json"])

    assert result.exit_code == 0, result.output
    # `all` asks for the images of every repository type; without it the list is Python's.
    assert sent == [
        (
            "GET",
            f"{API_ROOT}/code-repository-base-images/",
            {"params": {"code_repository_type": "all"}},
        ),
        ("GET", f"{API_ROOT}/organization-base-images/", {}),
        ("GET", second_page, {}),
    ]
    listed = json.loads(result.output)
    assert [image["uid"] for image in listed["main_sequence"]] == [
        PLATFORM_IMAGE_UID,
        OTHER_PLATFORM_IMAGE_UID,
    ]
    assert listed["main_sequence"][0]["version"] == "v3.3.28"
    assert listed["main_sequence"][0]["tenancy_version"] == "v3.3.27"
    assert listed["main_sequence"][0]["tenancy_image_uri"] == TENANCY_IMAGE_ADDRESS
    assert listed["main_sequence"][1]["tenancy_image_uri"] is None
    assert listed["main_sequence"][0]["update_available"] is True
    assert [image["uid"] for image in listed["organization"]] == [
        ORGANIZATION_IMAGE_UID,
        OTHER_ORGANIZATION_IMAGE_UID,
    ]
    assert listed["organization"][0]["check_status"] == "pending"
    assert listed["organization"][0]["digest"] == IMAGE_DIGEST
    assert [image["code_repository_type"] for image in listed["organization"]] == [
        "python",
        "python",
    ]


@pytest.mark.parametrize(
    ("status_code", "started", "message"),
    [
        (202, True, "Copying the newest Main Sequence base images into Research."),
        (
            200,
            False,
            "Research already holds the newest Main Sequence base images: nothing to copy.",
        ),
    ],
    ids=["a-copy-started", "nothing-to-copy"],
)
def test_update_finds_the_only_cloud_account_and_posts_the_branches(
    cli_mod, runner, backend, status_code, started, message
):
    sent = backend(
        _Response(200, _page(_cloud_tenancy())),
        _Response(status_code, _cloud_tenancy()),
    )

    result = runner.invoke(
        cli_mod.app,
        ["base-images", "update", "--branch", BRANCH_UID, "--branch", OTHER_BRANCH_UID],
    )

    assert result.exit_code == 0, result.output
    assert sent == [
        ("GET", f"{API_ROOT}/cloud-tenancies/", {}),
        (
            "POST",
            f"{API_ROOT}/cloud-tenancies/{CLOUD_TENANCY_UID}/update-images/",
            {"json": {"branch_uids": [BRANCH_UID, OTHER_BRANCH_UID]}},
        ),
    ]
    assert message in _flat(result.output)


def test_update_without_a_branch_posts_an_empty_list(cli_mod, runner, backend):
    sent = backend(
        _Response(200, _page(_cloud_tenancy())),
        _Response(202, _cloud_tenancy()),
    )

    result = runner.invoke(cli_mod.app, ["base-images", "update", "--json"])

    assert result.exit_code == 0, result.output
    assert sent[1] == (
        "POST",
        f"{API_ROOT}/cloud-tenancies/{CLOUD_TENANCY_UID}/update-images/",
        {"json": {"branch_uids": []}},
    )
    assert json.loads(result.output) == {
        "started": True,
        "cloud_tenancy": _cloud_tenancy(),
        "branch_uids": [],
    }


def test_update_with_several_cloud_accounts_posts_nothing_without_cloud(cli_mod, runner, backend):
    sent = backend(
        _Response(
            200,
            _page(
                _cloud_tenancy(), _cloud_tenancy(uid=OTHER_CLOUD_TENANCY_UID, display_name="Lab")
            ),
        ),
    )

    result = runner.invoke(cli_mod.app, ["base-images", "update"])

    assert result.exit_code == 1
    assert sent == [("GET", f"{API_ROOT}/cloud-tenancies/", {})]
    assert "Pass --cloud <UID> with one of:" in result.output
    assert f"  {CLOUD_TENANCY_UID}  Research (azure, active)" in result.output
    assert f"  {OTHER_CLOUD_TENANCY_UID}  Lab (azure, active)" in result.output


def test_update_with_cloud_posts_to_that_cloud_account_alone(cli_mod, runner, backend):
    sent = backend(_Response(202, _cloud_tenancy(uid=OTHER_CLOUD_TENANCY_UID, display_name="Lab")))

    result = runner.invoke(
        cli_mod.app, ["base-images", "update", "--cloud", OTHER_CLOUD_TENANCY_UID]
    )

    assert result.exit_code == 0, result.output
    assert sent == [
        (
            "POST",
            f"{API_ROOT}/cloud-tenancies/{OTHER_CLOUD_TENANCY_UID}/update-images/",
            {"json": {"branch_uids": []}},
        )
    ]
    assert "Copying the newest Main Sequence base images into Lab." in _flat(result.output)


def test_update_prints_the_platform_message_for_a_missing_action(cli_mod, runner, backend):
    backend(
        _Response(200, _page(_cloud_tenancy())),
        _Response(
            403,
            {
                "detail": "This needs the cloud-tenancies.operate action.",
                "code": "missing_action",
                "required_action": "cloud-tenancies.operate",
            },
        ),
    )

    result = runner.invoke(cli_mod.app, ["base-images", "update"])

    assert result.exit_code == 1
    output = _flat(result.output)
    assert "Base images update failed: 403 This needs the cloud-tenancies.operate action." in output
    assert "Not logged in" not in output


def test_update_prints_the_platform_reason_for_a_cloud_account_that_is_not_active(
    cli_mod, runner, backend
):
    reason = "Base images can be updated only while the cloud account is active."
    backend(
        _Response(200, _page(_cloud_tenancy(status="removing"))),
        _Response(400, {"detail": [reason]}),
    )

    result = runner.invoke(cli_mod.app, ["base-images", "update"])

    assert result.exit_code == 1
    assert f"Base images update failed: {reason}" in _flat(result.output)


def test_register_posts_the_image_through_the_sdk_client(cli_mod, runner, backend):
    sent = backend(_Response(201, _organization_image()))

    result = runner.invoke(
        cli_mod.app,
        [
            "base-images",
            "register",
            IMAGE_ADDRESS,
            "--title",
            "Research Python 3.13",
            "--description",
            "With the vendor's drivers",
            "--json",
        ],
    )

    assert result.exit_code == 0, result.output
    # Without `--code-repository-type`, the command sends `python`.
    assert sent == [
        (
            "POST",
            f"{API_ROOT}/organization-base-images/",
            {
                "json": {
                    "title": "Research Python 3.13",
                    "description": "With the vendor's drivers",
                    "image": IMAGE_ADDRESS,
                    "code_repository_type": "python",
                }
            },
        )
    ]
    registered = json.loads(result.output)
    assert registered["uid"] == ORGANIZATION_IMAGE_UID
    assert registered["digest"] == IMAGE_DIGEST
    assert registered["code_repository_type"] == "python"
    assert registered["check_status"] == "pending"


def test_register_for_another_type_posts_it_and_prints_the_platform_reason_as_written(
    cli_mod, runner, backend
):
    sent = backend(_Response(400, {"detail": [PYTHON_ONLY]}))

    result = runner.invoke(
        cli_mod.app,
        [
            "base-images",
            "register",
            IMAGE_ADDRESS,
            "--title",
            "Research Vite",
            "--code-repository-type",
            "vite_react",
        ],
    )

    assert result.exit_code == 1
    assert sent == [
        (
            "POST",
            f"{API_ROOT}/organization-base-images/",
            {
                "json": {
                    "title": "Research Vite",
                    "description": "",
                    "image": IMAGE_ADDRESS,
                    "code_repository_type": "vite_react",
                }
            },
        )
    ]
    assert result.output.strip() == f"Base image registration failed: {PYTHON_ONLY}"


def test_register_prints_the_platform_reason_as_written(cli_mod, runner, backend):
    backend(_Response(400, {"detail": [NOT_PYTHON_313]}))

    result = runner.invoke(
        cli_mod.app, ["base-images", "register", IMAGE_ADDRESS, "--title", "Research Python 3.11"]
    )

    assert result.exit_code == 1
    assert result.output.strip() == f"Base image registration failed: {NOT_PYTHON_313}"


def test_register_says_to_run_it_again_when_the_platform_answers_503(cli_mod, runner, backend):
    backend(_Response(503, {"detail": "The registry did not answer in time."}))

    result = runner.invoke(
        cli_mod.app, ["base-images", "register", IMAGE_ADDRESS, "--title", "Research Python 3.13"]
    )

    assert result.exit_code == 1
    assert result.output.strip() == (
        "Base image registration failed: The platform could not check the image right now "
        "(503). Run the command again."
    )


def test_remove_reads_the_image_then_deletes_it_through_the_sdk_client(cli_mod, runner, backend):
    image_url = f"{API_ROOT}/organization-base-images/{ORGANIZATION_IMAGE_UID}/"
    sent = backend(_Response(200, _organization_image()), _Response(204))

    result = runner.invoke(
        cli_mod.app, ["base-images", "remove", ORGANIZATION_IMAGE_UID, "--yes", "--json"]
    )

    assert result.exit_code == 0, result.output
    assert sent == [
        ("GET", image_url, {"params": {}}),
        ("DELETE", image_url, {}),
    ]
    assert json.loads(result.output)["uid"] == ORGANIZATION_IMAGE_UID


def test_remove_prints_the_platform_reason_as_written(cli_mod, runner, backend, rendered):
    backend(
        _Response(200, _organization_image(check_status="ready")),
        _Response(400, {"detail": [BRANCHES_BUILD_ON_IT]}),
    )

    result = runner.invoke(cli_mod.app, ["base-images", "remove", ORGANIZATION_IMAGE_UID, "--yes"])

    assert result.exit_code == 1
    assert result.output.strip() == f"Base image removal failed: {BRANCHES_BUILD_ON_IT}"


def test_remove_of_an_image_the_platform_does_not_show_deletes_nothing(cli_mod, runner, backend):
    image_url = f"{API_ROOT}/organization-base-images/{ORGANIZATION_IMAGE_UID}/"
    sent = backend(_Response(404, {"detail": "No OrganizationBaseImage matches the given query."}))

    result = runner.invoke(cli_mod.app, ["base-images", "remove", ORGANIZATION_IMAGE_UID, "--yes"])

    assert result.exit_code == 1
    assert sent == [("GET", image_url, {"params": {}})]
    assert f"Base image fetch failed: Base image not found: {ORGANIZATION_IMAGE_UID}" in _flat(
        result.output
    )
