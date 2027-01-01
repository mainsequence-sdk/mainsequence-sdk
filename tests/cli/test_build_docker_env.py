"""`mainsequence code-repository build-docker-env`: pull the dependency image the platform
built for the checkout's requirements, or build it with the platform's recipe, with Docker
signed in to the registry by the platform's sign-in."""

from __future__ import annotations

import json
import pathlib
import subprocess

import pytest

DEPENDENCY_IMAGE = "registry.example.azurecr.io/deps/demo@sha256:" + "d" * 64
BASE_IMAGE = "registry.example.azurecr.io/base/python-py313@sha256:" + "b" * 64
BASE_IMAGE_UID = "2ffbe463-f7b5-4612-abac-817319d0603f"
RECIPE = "ARG BASE_IMAGE\nFROM ${BASE_IMAGE} AS dependencies\n"
REGISTRY = "registry.example.azurecr.io"
PULL_USERNAME = "pull-user"
PULL_PASSWORD = "s3cr3t-pull-password"
SIGN_IN = ("login", REGISTRY, PULL_USERNAME)
BLOCKED = (
    "Image pulls are blocked for you in this Organization. An Organization admin can "
    "remove the block under Settings, Image pulls."
)
NOT_SET_UP = "Image pulls are not set up in your Organization's cloud yet."


def _no_sign_in(cli_mod, status, detail):
    """The error the platform's refusal of a sign-in becomes, with the answer as its cause."""

    class _PlatformAnswer(Exception):
        status_code = status
        payload = {"detail": detail}

    error = cli_mod.ApiError(detail)
    error.__cause__ = _PlatformAnswer(detail)
    return error


def _commit_all(target, message="Requirements"):
    for command in (
        ["git", "add", "-A"],
        ["git", "-c", "commit.gpgsign=false", "commit", "-q", "-m", message],
    ):
        subprocess.run(command, cwd=target, check=True, capture_output=True)
    return subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=target, check=True, capture_output=True, text=True
    ).stdout.strip()


@pytest.fixture()
def docker_env(cli_mod, monkeypatch):
    """A branch on the platform and a Docker that records what it is asked to do."""

    state = {
        "images": [],
        "branch": {
            "uid": "branch-uid",
            "default_base_image": {"uid": BASE_IMAGE_UID, "pinned_image_uri": BASE_IMAGE},
            "organization_base_image": None,
        },
        "docker": [],
        "pull_rc": 0,
        "build_rc": 0,
        "recipe_calls": 0,
        "devcontainer": [],
        "credential": {
            "registry": REGISTRY,
            "username": PULL_USERNAME,
            "password": PULL_PASSWORD,
            "expires_at": "2026-12-30T12:30:00Z",
        },
        "no_credential": None,
        "credential_calls": 0,
        "login_ok": True,
        "passwords": [],
    }

    def _credential():
        state["credential_calls"] += 1
        if state["no_credential"] is not None:
            raise state["no_credential"]
        return dict(state["credential"])

    def _login(registry, username, password):
        state["docker"].append(("login", registry, username))
        state["passwords"].append(password)
        return None if state["login_ok"] else "pass not initialized"

    def _recipe():
        state["recipe_calls"] += 1
        return RECIPE

    def _pull(image_uri):
        state["docker"].append(("pull", image_uri))
        return state["pull_rc"]

    def _tag(image_uri, image_ref):
        state["docker"].append(("tag", image_uri, image_ref))
        return 0

    def _build(code_repository_dir, *, recipe, base_image_uri, image_ref):
        state["docker"].append(("build", base_image_uri, image_ref, recipe))
        return state["build_rc"]

    def _devcontainer(code_repository_dir, image_ref):
        state["devcontainer"].append(image_ref)
        return code_repository_dir / ".devcontainer" / "devcontainer.json"

    monkeypatch.setattr(cli_mod, "_require_login", lambda: {"username": "u"})
    monkeypatch.setattr(
        cli_mod, "_resolve_code_repository_branch_uid_for_command", lambda *a, **k: "branch-uid"
    )
    monkeypatch.setattr(cli_mod, "get_code_repository_branch", lambda uid: state["branch"])
    monkeypatch.setattr(
        cli_mod,
        "list_code_repository_images",
        lambda related_code_repository_branch_uid, filters=None, timeout=None: state["images"],
    )
    monkeypatch.setattr(cli_mod, "get_code_repository_dependency_recipe", _recipe)
    monkeypatch.setattr(cli_mod, "compute_docker_image_ref", lambda _: "demo-img:tag")
    monkeypatch.setattr(cli_mod, "get_image_pull_credential", _credential)
    monkeypatch.setattr(cli_mod, "sign_docker_in", _login)
    monkeypatch.setattr(cli_mod, "pull_image", _pull)
    monkeypatch.setattr(cli_mod, "tag_image", _tag)
    monkeypatch.setattr(cli_mod, "build_dependency_image", _build)
    monkeypatch.setattr(cli_mod, "write_devcontainer_config", _devcontainer)
    return state


def _built_image(commit, **overrides):
    image = {
        "uid": "image-uid",
        "code_repository_commit_hash": commit,
        "is_ready": True,
        "dependency_image_uri": DEPENDENCY_IMAGE,
        "base_image": {"uid": BASE_IMAGE_UID},
        "creation_date": "2026-12-30T10:00:00Z",
    }
    image.update(overrides)
    return image


def _run(cli_mod, runner, target, *extra):
    return runner.invoke(
        cli_mod.app, ["code-repository", "build-docker-env", "--path", str(target), *extra]
    )


def test_it_pulls_the_image_the_platform_built_for_these_requirements(
    cli_mod, runner, git_checkout, docker_env
):
    target = git_checkout()
    (target / "requirements.txt").write_text("requests==2.32.3\n", encoding="utf-8")
    commit = _commit_all(target)
    # Code changed since the build; the requirements did not.
    (target / "main.py").write_text("print('changed')\n", encoding="utf-8")
    docker_env["images"] = [_built_image(commit)]

    result = _run(cli_mod, runner, target)

    assert result.exit_code == 0, result.output
    # Docker is signed in to the registry with the platform's sign-in, then pulls.
    assert docker_env["docker"] == [
        SIGN_IN,
        ("pull", DEPENDENCY_IMAGE),
        ("tag", DEPENDENCY_IMAGE, "demo-img:tag"),
    ]
    assert docker_env["credential_calls"] == 1
    assert docker_env["passwords"] == [PULL_PASSWORD]
    assert f"Signed Docker in to {REGISTRY} until " in result.output
    assert PULL_PASSWORD not in result.output
    # Nothing is built, so the recipe is not asked for.
    assert docker_env["recipe_calls"] == 0
    assert docker_env["devcontainer"] == ["demo-img:tag"]
    assert "Docker image pulled: demo-img:tag" in result.output
    assert f"  {DEPENDENCY_IMAGE}" in result.output.splitlines()


def test_it_builds_with_the_recipe_when_the_requirements_changed(
    cli_mod, runner, git_checkout, docker_env
):
    target = git_checkout()
    (target / "requirements.txt").write_text("requests==2.32.3\n", encoding="utf-8")
    commit = _commit_all(target)
    (target / "requirements.txt").write_text("requests==2.32.3\nhttpx\n", encoding="utf-8")
    docker_env["images"] = [_built_image(commit)]

    result = _run(cli_mod, runner, target, "--no-devcontainer")

    assert result.exit_code == 0, result.output
    # The build pulls the base image, so Docker is signed in before it.
    assert docker_env["docker"] == [SIGN_IN, ("build", BASE_IMAGE, "demo-img:tag", RECIPE)]
    assert docker_env["credential_calls"] == 1
    assert f"Signed Docker in to {REGISTRY} until " in result.output
    assert PULL_PASSWORD not in result.output
    assert docker_env["recipe_calls"] == 1
    assert docker_env["devcontainer"] == []
    assert "Docker image built: demo-img:tag" in result.output


def test_it_builds_on_the_organizations_own_base_image(
    cli_mod, runner, git_checkout, docker_env
):
    own = "registry.example.azurecr.io/research/python@sha256:" + "a" * 64
    target = git_checkout()
    (target / "pyproject.toml").write_text("[project]\nname='demo'\n", encoding="utf-8")
    commit = _commit_all(target)
    docker_env["branch"]["organization_base_image"] = {"uid": "own-uid", "image": own}
    # Built before the branch moved to its own image: not the image of this branch now.
    docker_env["images"] = [_built_image(commit)]

    result = _run(cli_mod, runner, target)

    assert result.exit_code == 0, result.output
    assert [call[:3] for call in docker_env["docker"]] == [SIGN_IN, ("build", own, "demo-img:tag")]


def test_a_refused_pull_names_the_registry_and_no_cloud_sign_in(
    cli_mod, runner, git_checkout, docker_env
):
    target = git_checkout()
    (target / "requirements.txt").write_text("requests==2.32.3\n", encoding="utf-8")
    docker_env["images"] = [_built_image(_commit_all(target))]
    docker_env["pull_rc"] = 1

    result = _run(cli_mod, runner, target)

    assert result.exit_code == 1
    assert f"The image could not be pulled from {REGISTRY}." in result.output
    # The person is not sent to their cloud's sign-in, nor to its administrator.
    for gone in ("az acr login", "gcloud auth", "aws ecr", "docker login", "administrator"):
        assert gone not in result.output
    # A refused pull does not fall back to a build: its base image is in the same registry.
    assert docker_env["docker"] == [SIGN_IN, ("pull", DEPENDENCY_IMAGE)]
    assert docker_env["devcontainer"] == []


def test_a_person_whose_pulls_are_blocked_is_told_so_and_nothing_is_pulled(
    cli_mod, runner, git_checkout, docker_env
):
    target = git_checkout()
    (target / "requirements.txt").write_text("requests==2.32.3\n", encoding="utf-8")
    docker_env["images"] = [_built_image(_commit_all(target))]
    docker_env["no_credential"] = _no_sign_in(cli_mod, 403, BLOCKED)

    result = _run(cli_mod, runner, target)

    assert result.exit_code == 1
    assert BLOCKED in " ".join(result.output.split())
    assert docker_env["docker"] == []
    assert docker_env["devcontainer"] == []


def test_a_person_whose_pulls_are_blocked_does_not_build_either(
    cli_mod, runner, git_checkout, docker_env
):
    target = git_checkout()
    (target / "requirements.txt").write_text("requests==2.32.3\n", encoding="utf-8")
    docker_env["no_credential"] = _no_sign_in(cli_mod, 403, BLOCKED)

    result = _run(cli_mod, runner, target)

    assert result.exit_code == 1
    assert BLOCKED in " ".join(result.output.split())
    assert docker_env["docker"] == []


def test_a_cloud_without_the_sign_in_pulls_with_the_sign_in_docker_has(
    cli_mod, runner, git_checkout, docker_env
):
    target = git_checkout()
    (target / "requirements.txt").write_text("requests==2.32.3\n", encoding="utf-8")
    docker_env["images"] = [_built_image(_commit_all(target))]
    docker_env["no_credential"] = _no_sign_in(cli_mod, 409, NOT_SET_UP)

    result = _run(cli_mod, runner, target)

    # The pull worked with the sign-in Docker already had: nothing more is said.
    assert result.exit_code == 0, result.output
    assert docker_env["docker"] == [
        ("pull", DEPENDENCY_IMAGE),
        ("tag", DEPENDENCY_IMAGE, "demo-img:tag"),
    ]
    assert docker_env["credential_calls"] == 1
    assert NOT_SET_UP not in result.output
    assert "Signed Docker in" not in result.output


def test_a_cloud_without_the_sign_in_says_the_platforms_reason_when_the_pull_fails(
    cli_mod, runner, git_checkout, docker_env
):
    target = git_checkout()
    (target / "requirements.txt").write_text("requests==2.32.3\n", encoding="utf-8")
    docker_env["images"] = [_built_image(_commit_all(target))]
    docker_env["no_credential"] = _no_sign_in(cli_mod, 409, NOT_SET_UP)
    docker_env["pull_rc"] = 1

    result = _run(cli_mod, runner, target)

    assert result.exit_code == 1
    said = " ".join(result.output.split())
    refused = f"The image could not be pulled from {REGISTRY}."
    assert refused in said and NOT_SET_UP in said
    assert said.index(refused) < said.index(NOT_SET_UP)
    assert docker_env["docker"] == [("pull", DEPENDENCY_IMAGE)]


def test_a_platform_that_cannot_be_reached_does_not_stop_the_pull(
    cli_mod, runner, git_checkout, docker_env
):
    import requests

    target = git_checkout()
    (target / "requirements.txt").write_text("requests==2.32.3\n", encoding="utf-8")
    docker_env["images"] = [_built_image(_commit_all(target))]
    docker_env["no_credential"] = requests.exceptions.ConnectionError("https://platform.test/x")
    docker_env["pull_rc"] = 1

    result = _run(cli_mod, runner, target)

    assert result.exit_code == 1
    assert docker_env["docker"] == [("pull", DEPENDENCY_IMAGE)]
    said = " ".join(result.output.split())
    assert f"The image could not be pulled from {REGISTRY}." in said
    assert "The platform could not be reached for the sign-in to this registry" in said
    # The transport error itself is not printed.
    assert "platform.test" not in said


def test_docker_is_not_signed_in_to_a_registry_the_sign_in_is_not_for(
    cli_mod, runner, git_checkout, docker_env
):
    own = "registry.elsewhere.test/research/python@sha256:" + "a" * 64
    target = git_checkout()
    (target / "requirements.txt").write_text("requests==2.32.3\n", encoding="utf-8")
    docker_env["branch"]["organization_base_image"] = {"uid": "own-uid", "image": own}
    docker_env["build_rc"] = 1

    result = _run(cli_mod, runner, target)

    assert result.exit_code == 1
    assert [call[:2] for call in docker_env["docker"]] == [("build", own)]
    assert docker_env["passwords"] == []
    assert f"The platform's sign-in is for {REGISTRY}, not for this registry." in " ".join(
        result.output.split()
    )


def test_a_docker_that_refuses_the_sign_in_is_said_when_the_pull_fails(
    cli_mod, runner, git_checkout, docker_env
):
    target = git_checkout()
    (target / "requirements.txt").write_text("requests==2.32.3\n", encoding="utf-8")
    docker_env["images"] = [_built_image(_commit_all(target))]
    docker_env["login_ok"] = False
    docker_env["pull_rc"] = 1

    result = _run(cli_mod, runner, target)

    assert result.exit_code == 1
    assert docker_env["docker"] == [SIGN_IN, ("pull", DEPENDENCY_IMAGE)]
    said = " ".join(result.output.split())
    assert f"Docker could not be signed in to {REGISTRY} with the platform's sign-in." in said
    assert "Docker's reason: pass not initialized" in said
    assert "Signed Docker in" not in said
    assert PULL_PASSWORD not in said


def test_a_failed_build_keeps_its_exit_code_and_writes_no_devcontainer(
    cli_mod, runner, git_checkout, docker_env
):
    target = git_checkout()
    (target / "requirements.txt").write_text("requests==2.32.3\n", encoding="utf-8")
    docker_env["build_rc"] = 3

    result = _run(cli_mod, runner, target)

    assert result.exit_code == 3
    assert "Docker build failed (exit 3)." in result.output
    assert docker_env["devcontainer"] == []


def test_it_needs_a_dependency_input(cli_mod, runner, git_checkout, docker_env):
    target = git_checkout()

    result = _run(cli_mod, runner, target)

    assert result.exit_code == 1
    assert "no requirements.txt and no pyproject.toml" in result.output
    assert docker_env["docker"] == []


def test_find_built_dependency_image_compares_the_dependency_input(git_checkout):
    from mainsequence.cli import docker_utils

    target = git_checkout()
    (target / "requirements.txt").write_text("requests==2.32.3\n", encoding="utf-8")
    first = _commit_all(target, "first")
    (target / "requirements.txt").write_text("requests==2.32.4\n", encoding="utf-8")
    second = _commit_all(target, "second")
    older = _built_image(first, uid="older", creation_date="2026-12-29T10:00:00Z")
    newer = _built_image(second, uid="newer", creation_date="2026-12-30T10:00:00Z")

    def found(images, **kwargs):
        image = docker_utils.find_built_dependency_image(target, images, **kwargs)
        return image and image["uid"]

    assert found([older, newer]) == "newer"
    # Not ready, or built with no dependency image: not something to pull.
    assert found([older, {**newer, "is_ready": False}]) is None
    assert found([{**newer, "dependency_image_uri": None}]) is None
    # Built on another base image than the branch builds on now.
    assert found([newer], base_image_uid="another") is None
    assert found([newer], base_image_uid=BASE_IMAGE_UID) == "newer"
    # A commit this checkout does not have cannot be compared.
    assert found([_built_image("f" * 40)]) is None

    # The working tree goes back to the first commit's requirements: that image again.
    (target / "requirements.txt").write_text("requests==2.32.3\n", encoding="utf-8")
    assert found([older, newer]) == "older"

    # requirements.txt wins over pyproject.toml, as on the platform.
    (target / "pyproject.toml").write_text("[project]\nname='demo'\n", encoding="utf-8")
    assert found([older, newer]) == "older"
    (target / "requirements.txt").unlink()
    assert docker_utils.dependency_input(target).name == "pyproject.toml"
    assert found([older, newer]) is None


def test_build_dependency_image_uses_the_recipe_and_only_the_dependency_input(
    git_checkout, monkeypatch
):
    from mainsequence.cli import docker_utils

    target = git_checkout()
    (target / "requirements.txt").write_text("requests==2.32.3\n", encoding="utf-8")
    (target / "main.py").write_text("print('code')\n", encoding="utf-8")
    seen = {}

    def fake_run(cmd, cwd=None, **kwargs):
        context = pathlib.Path(cwd)
        seen["cmd"] = cmd
        seen["files"] = sorted(
            str(path.relative_to(context)) for path in context.rglob("*") if path.is_file()
        )
        seen["recipe"] = (context / "Dockerfile").read_text(encoding="utf-8")
        return subprocess.CompletedProcess(cmd, 0)

    monkeypatch.setattr(docker_utils.subprocess, "run", fake_run)

    rc = docker_utils.build_dependency_image(
        target, recipe=RECIPE, base_image_uri=BASE_IMAGE, image_ref="demo-img:tag"
    )

    assert rc == 0
    # The repository's code does not enter the build.
    assert seen["files"] == ["Dockerfile", "source/requirements.txt"]
    assert seen["recipe"] == RECIPE
    assert seen["cmd"] == [
        "docker", "buildx", "build", "--platform", "linux/amd64", "--load",
        "--target", "dependencies", "--build-arg", f"BASE_IMAGE={BASE_IMAGE}",
        "-t", "demo-img:tag", "-f", "Dockerfile", ".",
    ]  # fmt: skip


def test_devcontainer_config_puts_the_checkout_where_the_platform_puts_the_code(tmp_path):
    from mainsequence.cli import docker_utils

    (tmp_path / ".devcontainer").mkdir()
    (tmp_path / ".devcontainer" / "devcontainer.json").write_text(
        json.dumps({"name": "Mine", "workspaceFolder": "/app", "extensions": ["x"]}),
        encoding="utf-8",
    )

    path = docker_utils.write_devcontainer_config(tmp_path, "demo-img:tag")

    config = json.loads(path.read_text(encoding="utf-8"))
    assert config["image"] == "demo-img:tag"
    assert config["workspaceFolder"] == "/workspace"
    assert "target=/workspace" in config["workspaceMount"]
    # What the person added is kept.
    assert config["name"] == "Mine"
    assert config["extensions"] == ["x"]


def test_sign_docker_in_gives_docker_the_password_on_its_input_only(monkeypatch, capfd):
    from mainsequence.cli import docker_utils

    assert docker_utils.image_registry_host(DEPENDENCY_IMAGE) == REGISTRY
    assert not hasattr(docker_utils, "registry_sign_in_command")
    seen = []
    answer = {"rc": 0, "stdout": "Login Succeeded\n", "stderr": "WARNING! stored unencrypted\n"}

    def fake_run(cmd, **kwargs):
        seen.append((cmd, kwargs))
        return subprocess.CompletedProcess(
            cmd, answer["rc"], stdout=answer["stdout"], stderr=answer["stderr"]
        )

    monkeypatch.setattr(docker_utils.subprocess, "run", fake_run)

    assert docker_utils.sign_docker_in(REGISTRY, PULL_USERNAME, PULL_PASSWORD) is None

    (cmd, kwargs), = seen
    assert cmd == ["docker", "login", REGISTRY, "--username", PULL_USERNAME, "--password-stdin"]
    # The password is Docker's input, never part of the command line.
    assert kwargs["input"] == PULL_PASSWORD
    assert not any(PULL_PASSWORD in part for part in cmd)
    # Docker's own words are kept out of the command's output.
    assert kwargs["capture_output"] is True
    printed = capfd.readouterr()
    assert printed.out == "" and printed.err == ""

    # A refusal gives Docker's reason, on one line and never with the password.
    answer.update(rc=1, stderr=f"error saving credentials:\n  pass not initialized {PULL_PASSWORD}\n")
    assert docker_utils.sign_docker_in(REGISTRY, PULL_USERNAME, PULL_PASSWORD) == (
        "error saving credentials: pass not initialized <password>"
    )
    answer.update(stdout="", stderr="")
    assert docker_utils.sign_docker_in(REGISTRY, PULL_USERNAME, PULL_PASSWORD) == (
        "Docker gave no reason (exit 1)."
    )

    def no_docker(cmd, **kwargs):
        raise FileNotFoundError("docker")

    monkeypatch.setattr(docker_utils.subprocess, "run", no_docker)
    assert docker_utils.sign_docker_in(REGISTRY, PULL_USERNAME, PULL_PASSWORD) == (
        "Docker could not be started (FileNotFoundError)."
    )


def test_the_sign_in_for_image_pulls_is_asked_of_the_platform(monkeypatch):
    import importlib

    api_mod = importlib.import_module("mainsequence.cli.api")

    class _Response:
        def __init__(self, status, body):
            self.status_code = status
            self.ok = status < 400
            self._body = body
            self.text = ""

        def json(self):
            if self._body is None:
                raise ValueError("no JSON")
            return self._body

    sent = []

    def serve(response):
        def fake_authed(method, api_path, body=None):
            sent.append((method, api_path, body))
            return response

        monkeypatch.setattr(api_mod, "authed", fake_authed)

    credential = {
        "registry": REGISTRY,
        "username": PULL_USERNAME,
        "password": PULL_PASSWORD,
        "expires_at": "2026-12-30T12:30:00Z",
    }
    serve(_Response(200, credential))
    assert api_mod.get_image_pull_credential() == credential
    assert sent == [("POST", "/api/v1/image-pull-credentials/", None)]

    # Blocked: the platform's own text, and its answer as the error's cause.
    serve(_Response(403, {"detail": BLOCKED}))
    with pytest.raises(api_mod.ApiError) as blocked:
        api_mod.get_image_pull_credential()
    assert str(blocked.value) == BLOCKED
    assert blocked.value.__cause__.status_code == 403

    serve(_Response(409, {"detail": NOT_SET_UP, "code": "image_pull_not_set_up"}))
    with pytest.raises(api_mod.ApiError) as not_set_up:
        api_mod.get_image_pull_credential()
    assert str(not_set_up.value) == NOT_SET_UP
    assert not_set_up.value.__cause__.status_code == 409
    assert not_set_up.value.__cause__.payload["code"] == "image_pull_not_set_up"

    # No text from the platform: the status is said.
    serve(_Response(503, None))
    with pytest.raises(api_mod.ApiError, match=r"gave no sign-in for image pulls \(503\)"):
        api_mod.get_image_pull_credential()

    # A platform that does not have the route yet.
    serve(_Response(404, {"detail": "Not found."}))
    with pytest.raises(api_mod.ApiError, match="gives no sign-in for image pulls yet"):
        api_mod.get_image_pull_credential()

    # An answer without a password is not a sign-in, and is not printed.
    serve(_Response(200, {"registry": REGISTRY, "username": PULL_USERNAME}))
    with pytest.raises(api_mod.ApiError, match="unexpected form"):
        api_mod.get_image_pull_credential()


def test_the_recipe_is_checked_against_its_checksum(monkeypatch):
    import hashlib
    import importlib

    api_mod = importlib.import_module("mainsequence.cli.api")

    class _Response:
        def __init__(self, status, body):
            self.status_code = status
            self.ok = status < 400
            self._body = body

        def json(self):
            return self._body

    sent = []

    def serve(response):
        def fake_authed(method, api_path, body=None):
            sent.append((method, api_path))
            return response

        monkeypatch.setattr(api_mod, "authed", fake_authed)

    checksum = hashlib.sha256(RECIPE.encode()).hexdigest()
    serve(_Response(200, {"dockerfile": RECIPE, "checksum": checksum}))
    assert api_mod.get_code_repository_dependency_recipe() == RECIPE
    assert sent == [("GET", "/api/v1/code-repository-dependency-recipe/")]

    serve(_Response(200, {"dockerfile": RECIPE, "checksum": "0" * 64}))
    with pytest.raises(api_mod.ApiError, match="does not match its checksum"):
        api_mod.get_code_repository_dependency_recipe()

    serve(_Response(404, {}))
    with pytest.raises(api_mod.ApiError, match=r"Dependency recipe fetch failed \(404\)"):
        api_mod.get_code_repository_dependency_recipe()
