"""`mainsequence code-repository run-locally`: start a Job, an API or an Agent of the
checkout the way the platform says it would start it."""

from __future__ import annotations

import pathlib

import pytest

JOB_START = {
    "key": "daily-prices",
    "kind": "job",
    "command": ["python", "/workspace/jobs/daily_prices.py", "sync"],
    "working_dir": "/workspace",
    "env": {"LOG_LEVEL": "INFO", "PYTHONPATH": "/workspace/src:/workspace"},
    "port": None,
    "health_path": None,
    "cpu_limit": "1000m",
    "memory_limit": "2048Mi",
}
API_START = {
    "key": "prices-api",
    "kind": "fastapi",
    "command": ["python", "-m", "uvicorn", "api.main:app", "--host", "0.0.0.0", "--port", "8000"],
    "working_dir": "/workspace",
    "env": {"FASTAPI_MCP_ENABLED": "false"},
    "port": 8000,
    "health_path": "/ms-health-deployment",
    "cpu_limit": "500m",
    "memory_limit": "1024Mi",
}
WORKFLOW = "api_version: '3.0.0'\nname: demo\nresources: []\n"
SIGN_IN = {
    "MAINSEQUENCE_ENDPOINT": "https://platform.example.test",
    "MAINSEQUENCE_AUTH_MODE": "jwt",
    "MAINSEQUENCE_ACCESS_TOKEN": "access-value",
    "MAINSEQUENCE_REFRESH_TOKEN": "refresh-value",
}
SIGN_IN_NAMES = [flag for name in SIGN_IN for flag in ("-e", name)]


@pytest.fixture()
def local_run(cli_mod, monkeypatch):
    """The platform's answer, and a Docker that records what it is asked to do."""

    state = {
        "answers": {},
        "validated": [],
        "image_exists": True,
        "job_rc": 0,
        "start_rc": 0,
        "start_refusal": "",
        "healthy": True,
        "docker": [],
        "environments": [],
    }

    def _validate(code_repository_branch_uid, *, path, content):
        state["validated"].append((code_repository_branch_uid, path, content))
        return state["answers"].get(
            path, {"valid": True, "errors": [], "starts": [JOB_START, API_START]}
        )

    def _run_job(command, environment=None):
        state["docker"].append(("run", list(command)))
        state["environments"].append(dict(environment or {}))
        return state["job_rc"]

    def _start_server(command, environment=None):
        state["docker"].append(("start", list(command)))
        state["environments"].append(dict(environment or {}))
        return state["start_rc"], state["start_refusal"]

    def _wait(name, url, **kwargs):
        state["docker"].append(("health", name, url))
        return state["healthy"]

    monkeypatch.setattr(cli_mod, "_require_login", lambda: {"username": "ada"})
    monkeypatch.setattr(cli_mod, "session_environment", lambda: dict(SIGN_IN))
    monkeypatch.setattr(
        cli_mod, "_resolve_code_repository_branch_uid_for_command", lambda *a, **k: "branch-uid"
    )
    monkeypatch.setattr(cli_mod, "validate_code_repository_workflow", _validate)
    monkeypatch.setattr(cli_mod, "image_exists", lambda ref: state["image_exists"])
    monkeypatch.setattr(cli_mod, "compute_docker_image_ref", lambda path: "demo-img:tag")
    monkeypatch.setattr(cli_mod, "run_job_locally", _run_job)
    monkeypatch.setattr(cli_mod, "start_server_locally", _start_server)
    monkeypatch.setattr(cli_mod, "wait_until_healthy", _wait)
    monkeypatch.setattr(
        cli_mod, "follow_container", lambda name: state["docker"].append(("follow", name))
    )
    monkeypatch.setattr(
        cli_mod, "stop_container", lambda name: state["docker"].append(("stop", name))
    )
    monkeypatch.setattr(cli_mod, "container_output", lambda name: "Traceback: boom\n")
    return state


def _checkout(git_checkout, *names):
    target = git_checkout()
    folder = target / ".mainsequence" / "workflows"
    folder.mkdir(parents=True)
    for name in names or ("jobs.yaml",):
        (folder / name).write_text(WORKFLOW, encoding="utf-8")
    return target


def _run(cli_mod, runner, target, key, *extra):
    return runner.invoke(
        cli_mod.app, ["code-repository", "run-locally", key, "--path", str(target), *extra]
    )


def test_a_job_runs_to_its_end_and_passes_on_exit_code_zero(
    cli_mod, runner, git_checkout, local_run
):
    target = _checkout(git_checkout)

    result = _run(cli_mod, runner, target, "daily-prices")

    assert result.exit_code == 0, result.output
    # The file is sent as it is on this computer, by its path in the repository.
    assert local_run["validated"] == [
        ("branch-uid", ".mainsequence/workflows/jobs.yaml", WORKFLOW)
    ]
    (kind, command), = local_run["docker"]
    assert kind == "run"
    assert command == [
        "docker", "run", "--platform", "linux/amd64", "--rm",
        "-v", f"{target}:/workspace",
        "-w", "/workspace",
        "--cpus", "1",
        "--memory", "2048m",
        "-e", "LOG_LEVEL=INFO",
        "-e", "PYTHONPATH=/workspace/src:/workspace",
        *SIGN_IN_NAMES,
        "demo-img:tag",
        "python", "/workspace/jobs/daily_prices.py", "sync",
    ]  # fmt: skip
    assert "python /workspace/jobs/daily_prices.py sync" in result.output
    assert "exit code 0" in result.output


def test_the_code_is_signed_in_as_the_person_and_the_command_says_so(
    cli_mod, runner, git_checkout, local_run
):
    target = _checkout(git_checkout)

    for key in ("daily-prices", "prices-api"):
        local_run["docker"].clear()
        local_run["environments"].clear()

        result = _run(cli_mod, runner, target, key)

        assert result.exit_code == 0, result.output
        command = next(entry[1] for entry in local_run["docker"] if entry[0] in ("run", "start"))
        # Docker is given the names; the values are in its environment only,
        # never on the command line, and never in what the command prints.
        assert local_run["environments"] == [SIGN_IN]
        for name in SIGN_IN:
            assert command[command.index(name) - 1] == "-e"
        assert not any("access-value" in part or "refresh-value" in part for part in command)
        assert "access-value" not in result.output
        assert "refresh-value" not in result.output
        assert "Signed in to the platform as ada: the code acts as you" in result.output
        assert "--no-sign-in" in result.output


def test_no_sign_in_gives_the_code_nothing_of_the_session(
    cli_mod, runner, git_checkout, local_run, monkeypatch
):
    target = _checkout(git_checkout)

    def _never():
        raise AssertionError("The session must not be read with --no-sign-in.")

    monkeypatch.setattr(cli_mod, "session_environment", _never)

    result = _run(cli_mod, runner, target, "daily-prices", "--no-sign-in")

    assert result.exit_code == 0, result.output
    command = local_run["docker"][0][1]
    assert not any(part.startswith("MAINSEQUENCE_") for part in command)
    assert local_run["environments"] == [{}]
    assert "Not signed in to the platform" in result.output
    assert "Signed in to the platform as" not in result.output


def test_a_session_that_cannot_be_renewed_starts_nothing(
    cli_mod, runner, git_checkout, local_run, monkeypatch
):
    target = _checkout(git_checkout)

    def _expired():
        raise cli_mod.NotLoggedIn("Not logged in. Run `mainsequence login`.")

    monkeypatch.setattr(cli_mod, "session_environment", _expired)

    result = _run(cli_mod, runner, target, "daily-prices")

    assert result.exit_code == 1
    assert "mainsequence login" in result.output
    assert local_run["docker"] == []


def test_a_job_that_fails_keeps_its_exit_code(cli_mod, runner, git_checkout, local_run):
    target = _checkout(git_checkout)
    local_run["job_rc"] = 3

    result = _run(cli_mod, runner, target, "daily-prices")

    assert result.exit_code == 3
    assert "exit code 3" in result.output


def test_an_api_is_started_and_judged_by_its_health_path(
    cli_mod, runner, git_checkout, local_run
):
    target = _checkout(git_checkout)

    result = _run(cli_mod, runner, target, "prices-api")

    assert result.exit_code == 0, result.output
    name = "mainsequence-prices-api"
    kinds = [entry[0] for entry in local_run["docker"]]
    # A container left by an earlier start is removed first, and this one at the end.
    assert kinds == ["stop", "start", "health", "follow", "stop"]
    command = local_run["docker"][1][1]
    assert command[:3] == ["docker", "run", "--platform"]
    # It stays after it stops, so the end of its output can be read.
    assert "--rm" not in command
    assert command[command.index("--name") + 1] == name
    # The port is published on this computer only.
    assert command[command.index("-p") + 1] == "127.0.0.1:8000:8000"
    assert command[command.index("--cpus") + 1] == "0.5"
    assert command[command.index("--memory") + 1] == "1024m"
    assert command[-8:] == API_START["command"]
    assert local_run["docker"][2] == (
        "health",
        name,
        "http://127.0.0.1:8000/ms-health-deployment",
    )
    assert "/ms-health-deployment answered" in result.output
    assert "http://127.0.0.1:8000" in result.output


def test_a_server_whose_health_path_never_answers_fails_with_its_output(
    cli_mod, runner, git_checkout, local_run
):
    target = _checkout(git_checkout)
    local_run["healthy"] = False

    result = _run(cli_mod, runner, target, "prices-api")

    assert result.exit_code == 1
    assert "/ms-health-deployment did not answer" in result.output
    assert "Traceback: boom" in result.output
    kinds = [entry[0] for entry in local_run["docker"]]
    assert kinds == ["stop", "start", "health", "stop"]


def test_a_taken_port_is_said_and_another_can_be_chosen(
    cli_mod, runner, git_checkout, local_run
):
    target = _checkout(git_checkout)
    local_run["start_rc"] = 125
    local_run["start_refusal"] = "Bind for 127.0.0.1:8000 failed: port is already allocated."

    refused = _run(cli_mod, runner, target, "prices-api")

    assert refused.exit_code == 1
    assert "port is already allocated" in refused.output
    assert "Port 8000 is taken on this computer. Choose another with --port." in refused.output

    local_run["start_rc"] = 0
    local_run["docker"].clear()
    result = _run(cli_mod, runner, target, "prices-api", "--port", "8080")

    assert result.exit_code == 0, result.output
    command = local_run["docker"][1][1]
    # This computer's port changes; the server's own port does not.
    assert command[command.index("-p") + 1] == "127.0.0.1:8080:8000"
    assert command[-1] == "8000"
    assert local_run["docker"][2][2] == "http://127.0.0.1:8080/ms-health-deployment"
    assert "http://127.0.0.1:8080" in result.output


def test_the_key_is_looked_for_in_every_workflow_file(cli_mod, runner, git_checkout, local_run):
    target = _checkout(git_checkout, "a.yaml", "b.yml", "notes.txt")
    local_run["answers"] = {
        ".mainsequence/workflows/a.yaml": {"valid": True, "errors": [], "starts": [API_START]},
        ".mainsequence/workflows/b.yml": {"valid": True, "errors": [], "starts": [JOB_START]},
    }

    result = _run(cli_mod, runner, target, "daily-prices")

    assert result.exit_code == 0, result.output
    assert [path for _uid, path, _content in local_run["validated"]] == [
        ".mainsequence/workflows/a.yaml",
        ".mainsequence/workflows/b.yml",
    ]


def test_an_unknown_key_names_the_keys_that_can_be_started(
    cli_mod, runner, git_checkout, local_run
):
    target = _checkout(git_checkout)

    result = _run(cli_mod, runner, target, "nothing")

    assert result.exit_code == 1
    assert "No Job, API, Agent or site that can be started has the key nothing." in result.output
    assert "daily-prices, prices-api" in result.output
    assert local_run["docker"] == []


def test_a_file_that_is_not_valid_shows_the_platforms_errors(
    cli_mod, runner, git_checkout, local_run
):
    target = _checkout(git_checkout)
    local_run["answers"] = {
        ".mainsequence/workflows/jobs.yaml": {
            "valid": False,
            "errors": [
                {
                    "path": "resources[0].spec.cpu_request",
                    "code": "required",
                    "detail": "cpu_request is required.",
                }
            ],
            "starts": [],
        }
    }

    result = _run(cli_mod, runner, target, "daily-prices")

    assert result.exit_code == 1
    assert (
        "No Job, API, Agent or site that can be started has the key daily-prices." in result.output
    )
    assert "The platform found errors in .mainsequence/workflows/jobs.yaml" in result.output
    assert "resources[0].spec.cpu_request: cpu_request is required." in result.output
    assert local_run["docker"] == []


def test_code_that_is_not_pushed_yet_is_started(cli_mod, runner, git_checkout, local_run):
    target = _checkout(git_checkout)
    # The file cannot be applied, because the API's code is not on the platform;
    # the platform says how it would start all the same.
    local_run["answers"] = {
        ".mainsequence/workflows/jobs.yaml": {
            "valid": False,
            "errors": [
                {
                    "path": "resources[1].spec.source_path",
                    "code": "source_not_indexed",
                    "detail": "source_path is not indexed.",
                }
            ],
            "starts": [JOB_START, API_START],
        }
    }

    result = _run(cli_mod, runner, target, "prices-api")

    assert result.exit_code == 0, result.output
    assert [entry[0] for entry in local_run["docker"]] == [
        "stop", "start", "health", "follow", "stop",
    ]  # fmt: skip


def test_it_needs_the_image_of_build_docker_env(cli_mod, runner, git_checkout, local_run):
    target = _checkout(git_checkout)
    local_run["image_exists"] = False

    result = _run(cli_mod, runner, target, "daily-prices")

    assert result.exit_code == 1
    assert "Docker has no image demo-img:tag" in result.output
    assert "mainsequence code-repository build-docker-env" in result.output
    assert local_run["docker"] == []


def test_another_image_can_be_named(cli_mod, runner, git_checkout, local_run):
    target = _checkout(git_checkout)

    result = _run(cli_mod, runner, target, "daily-prices", "--image-ref", "mine:dev")

    assert result.exit_code == 0, result.output
    command = local_run["docker"][0][1]
    assert command[command.index("python") - 1] == "mine:dev"


def test_it_needs_a_workflow_file(cli_mod, runner, git_checkout, local_run):
    target = git_checkout()

    result = _run(cli_mod, runner, target, "daily-prices")

    assert result.exit_code == 1
    assert "no workflow file" in result.output
    assert local_run["validated"] == []


def test_kubernetes_quantities_become_dockers():
    from mainsequence.cli import docker_utils

    assert docker_utils.docker_cpus("1000m") == "1"
    assert docker_utils.docker_cpus("250m") == "0.25"
    assert docker_utils.docker_cpus("2") == "2"
    assert docker_utils.docker_memory("2048Mi") == "2048m"
    assert docker_utils.docker_memory("4Gi") == "4g"


def test_workflow_files_are_the_yaml_files_of_the_folder(tmp_path):
    from mainsequence.cli import docker_utils

    assert docker_utils.workflow_files(tmp_path) == []
    folder = tmp_path / ".mainsequence" / "workflows"
    folder.mkdir(parents=True)
    for name in ("b.yml", "a.yaml", "readme.md"):
        (folder / name).write_text("x", encoding="utf-8")
    (folder / "nested.yaml").mkdir()

    assert [path.name for path in docker_utils.workflow_files(tmp_path)] == ["a.yaml", "b.yml"]


def test_the_validation_request_sends_the_file_and_reads_the_answer(monkeypatch):
    from mainsequence.cli import api

    calls = []

    class _Response:
        ok = True
        status_code = 200

        def json(self):
            return {"valid": True, "starts": [JOB_START]}

    def _authed(method, path, body=None):
        calls.append((method, path, body))
        return _Response()

    monkeypatch.setattr(api, "authed", _authed)

    answer = api.validate_code_repository_workflow(
        "branch-uid", path=".mainsequence/workflows/jobs.yaml", content=WORKFLOW
    )

    assert answer["starts"] == [JOB_START]
    assert calls == [
        (
            "POST",
            "/api/v1/code-repository-branches/branch-uid/validate-workflow/",
            {"path": ".mainsequence/workflows/jobs.yaml", "content": WORKFLOW},
        )
    ]


def test_a_refused_validation_is_an_error_with_the_platforms_words(monkeypatch):
    from mainsequence.cli import api

    class _Response:
        ok = False
        status_code = 403

        def json(self):
            return {"detail": "You cannot change this branch."}

    monkeypatch.setattr(api, "authed", lambda *a, **k: _Response())

    with pytest.raises(api.ApiError) as raised:
        api.validate_code_repository_workflow("branch-uid", path="p", content="c")

    assert "403" in str(raised.value)
    assert "You cannot change this branch." in str(raised.value)


def test_the_session_environment_is_what_the_sdks_client_reads(monkeypatch):
    from mainsequence.cli import api

    monkeypatch.setattr(api, "current_access_token", lambda: ("fresh-access", 1))
    monkeypatch.setattr(api, "_refresh_token", lambda: "the-refresh")
    monkeypatch.setattr(api, "backend_url", lambda: "https://platform.example.test/")

    assert api.session_environment() == {
        "MAINSEQUENCE_ENDPOINT": "https://platform.example.test",
        "MAINSEQUENCE_AUTH_MODE": "jwt",
        "MAINSEQUENCE_ACCESS_TOKEN": "fresh-access",
        "MAINSEQUENCE_REFRESH_TOKEN": "the-refresh",
    }

    # A session without a refresh token is passed as it is.
    monkeypatch.setattr(api, "_refresh_token", lambda: None)
    assert "MAINSEQUENCE_REFRESH_TOKEN" not in api.session_environment()


def test_docker_gets_the_passed_variables_in_its_environment(monkeypatch):
    from mainsequence.cli import docker_utils

    seen = {}

    class _Done:
        returncode = 0
        stderr = ""

    def _run(command, **kwargs):
        seen["command"] = command
        seen["env"] = kwargs.get("env")
        return _Done()

    monkeypatch.setattr(docker_utils.subprocess, "run", _run)
    monkeypatch.setenv("PATH_MARKER", "kept")

    assert docker_utils.run_job_locally(["docker", "run", "img"], {"A": "1"}) == 0
    assert seen["env"]["A"] == "1"
    # The rest of the environment is kept: Docker needs it.
    assert seen["env"]["PATH_MARKER"] == "kept"

    docker_utils.run_job_locally(["docker", "run", "img"])
    assert seen["env"] is None

    assert docker_utils.start_server_locally(["docker", "run", "img"], {"B": "2"}) == (0, "")
    assert seen["command"][:3] == ["docker", "run", "-d"]
    assert seen["env"]["B"] == "2"


def test_local_run_command_keeps_the_platforms_values(tmp_path):
    from mainsequence.cli import docker_utils

    command = docker_utils.local_run_command(
        pathlib.Path("/home/me/repo"), API_START, image_ref="img:1", name="n", remove=False
    )

    assert command == [
        "docker", "run", "--platform", "linux/amd64",
        "--name", "n",
        "-v", "/home/me/repo:/workspace",
        "-w", "/workspace",
        "--cpus", "0.5",
        "--memory", "1024m",
        "-e", "FASTAPI_MCP_ENABLED=false",
        "-p", "127.0.0.1:8000:8000",
        "img:1",
        "python", "-m", "uvicorn", "api.main:app", "--host", "0.0.0.0", "--port", "8000",
    ]  # fmt: skip
