"""`mainsequence code-repository run-locally <site key>`: build a static site the way the
platform says it would build it, and serve its output folder on this computer."""

from __future__ import annotations

import pathlib
import threading
import urllib.error
import urllib.request

import pytest

REGISTRY = "registry.example.azurecr.io"
BUILDER = f"{REGISTRY}/workload-default/node@sha256:" + "a" * 64
PULL_PASSWORD = "s3cr3t-pull-password"
BLOCKED = (
    "Image pulls are blocked for you in this Organization. An Organization admin can "
    "remove the block under Settings, Image pulls."
)
BUILD = {
    "key": "docs-site",
    "builder_image_uri": BUILDER,
    "node_version": "24",
    "root_directory": "web",
    "install_command": "npm ci",
    "build_command": "npm run build",
    "env": {"VITE_TITLE": "Prices", "HOME": "/tmp/mainsequence-static-site-home"},
    "output_directory": "dist",
    "routing_mode": "spa",
    "spa_entry_file": "/index.html",
}
WORKFLOW = """api_version: "3.0.0"
name: demo
resources:
  - key: docs-site
    kind: static_site
    spec:
      name: Docs
      framework: vite
      root_directory: web
      build_environment:
        VITE_TITLE: Prices
        VITE_API:
          resource_release: {repository: prices, key: prices-api}
"""


@pytest.fixture()
def site_run(cli_mod, monkeypatch):
    """The platform's answer, a Docker that records, and a server that is not started."""

    state = {
        "builds": [dict(BUILD)],
        "image_exists": True,
        "pull_rc": 0,
        "build_rc": 0,
        "makes_output": True,
        "docker": [],
        "served": [],
        "no_credential": None,
        "credential_calls": 0,
    }

    def _credential():
        state["credential_calls"] += 1
        if state["no_credential"] is not None:
            raise state["no_credential"]
        return {
            "registry": REGISTRY,
            "username": "pull-user",
            "password": PULL_PASSWORD,
            "expires_at": "2026-12-30T12:30:00Z",
        }

    def _login(registry, username, password):
        state["docker"].append(("login", registry, username))
        return None

    def _validate(code_repository_branch_uid, *, path, content):
        return {"valid": True, "errors": [], "starts": [], "builds": state["builds"]}

    def _pull(image_uri):
        state["docker"].append(("pull", image_uri))
        return state["pull_rc"]

    def _build(code_repository_dir, build, output_directory):
        state["docker"].append(("build", code_repository_dir, dict(build)))
        if state["build_rc"] != 0:
            return state["build_rc"]
        if not state["makes_output"]:
            raise cli_mod.SiteOutputMissing("no such folder")
        (pathlib.Path(output_directory) / "index.html").write_text("<h1>site</h1>")
        state["output"] = pathlib.Path(output_directory)
        return 0

    class _Server:
        server_address = ("127.0.0.1", 43210)

    def _make_server(directory, *, routing_mode, spa_entry_file, port=None):
        state["served"].append((directory, routing_mode, spa_entry_file, port))
        return _Server()

    monkeypatch.setattr(cli_mod, "_require_login", lambda: {"username": "ada"})
    monkeypatch.setattr(
        cli_mod, "_resolve_code_repository_branch_uid_for_command", lambda *a, **k: "branch-uid"
    )
    monkeypatch.setattr(cli_mod, "validate_code_repository_workflow", _validate)
    monkeypatch.setattr(cli_mod, "image_exists", lambda ref: state["image_exists"])
    monkeypatch.setattr(cli_mod, "get_image_pull_credential", _credential)
    monkeypatch.setattr(cli_mod, "sign_docker_in", _login)
    monkeypatch.setattr(cli_mod, "pull_image", _pull)
    monkeypatch.setattr(cli_mod, "build_site_locally", _build)
    monkeypatch.setattr(cli_mod, "make_site_server", _make_server)
    monkeypatch.setattr(cli_mod, "serve_site", lambda server: state["served"].append("until ctrl+c"))

    def _no_session():
        raise AssertionError("A site's build gets no sign-in.")

    monkeypatch.setattr(cli_mod, "session_environment", _no_session)
    return state


def _checkout(git_checkout):
    target = git_checkout()
    folder = target / ".mainsequence" / "workflows"
    folder.mkdir(parents=True)
    (folder / "site.yaml").write_text(WORKFLOW, encoding="utf-8")
    (target / "web").mkdir()
    return target


def _run(cli_mod, runner, target, *extra):
    return runner.invoke(
        cli_mod.app,
        ["code-repository", "run-locally", "docs-site", "--path", str(target), *extra],
    )


def test_a_site_is_built_with_the_platforms_commands_and_then_served(
    cli_mod, runner, git_checkout, site_run
):
    target = _checkout(git_checkout)

    result = _run(cli_mod, runner, target)

    assert result.exit_code == 0, result.output
    # The image is on this computer already, so nothing is pulled and the
    # platform is not asked for a sign-in to the registry.
    assert site_run["docker"] == [("build", target, BUILD)]
    assert site_run["credential_calls"] == 0
    # What is served is the build's output, in a folder outside the checkout.
    (directory, mode, entry, port), until = site_run["served"]
    assert directory == site_run["output"]
    assert not directory.is_relative_to(target)
    assert (mode, entry, port, until) == ("spa", "/index.html", None, "until ctrl+c")
    assert not (target / "web" / "dist").exists()
    assert "nothing is written into your checkout" in result.output
    assert "npm ci" in result.output and "npm run build" in result.output
    assert "http://127.0.0.1:43210" in result.output
    assert "not inside Command Center" in result.output
    # The variable that names an API is not set, and the command says which.
    assert "VITE_API" in result.output
    assert "VITE_TITLE" not in result.output.split("Not set here")[1].splitlines()[0]


def test_the_builder_image_is_pulled_from_the_persons_registry_when_missing(
    cli_mod, runner, git_checkout, site_run
):
    target = _checkout(git_checkout)
    site_run["image_exists"] = False

    result = _run(cli_mod, runner, target, "--port", "8081")

    assert result.exit_code == 0, result.output
    # Docker is signed in to the registry with the platform's sign-in, then pulls.
    assert [entry[0] for entry in site_run["docker"]] == ["login", "pull", "build"]
    assert site_run["docker"][:2] == [("login", REGISTRY, "pull-user"), ("pull", BUILDER)]
    assert site_run["credential_calls"] == 1
    assert f"Signed Docker in to {REGISTRY} until " in result.output
    assert PULL_PASSWORD not in result.output
    assert site_run["served"][0][3] == 8081


def test_a_refused_pull_names_the_registry_and_builds_nothing(
    cli_mod, runner, git_checkout, site_run
):
    target = _checkout(git_checkout)
    site_run["image_exists"] = False
    site_run["pull_rc"] = 1

    result = _run(cli_mod, runner, target)

    assert result.exit_code == 1
    assert f"The image could not be pulled from {REGISTRY}." in result.output
    # The person is not sent to their cloud's sign-in, nor to its administrator.
    for gone in ("az acr login", "docker login", "administrator"):
        assert gone not in result.output
    assert [entry[0] for entry in site_run["docker"]] == ["login", "pull"]
    assert site_run["served"] == []


def test_a_person_whose_pulls_are_blocked_is_told_so_and_nothing_is_pulled(
    cli_mod, runner, git_checkout, site_run
):
    class _PlatformAnswer(Exception):
        status_code = 403

    blocked = cli_mod.ApiError(BLOCKED)
    blocked.__cause__ = _PlatformAnswer(BLOCKED)
    target = _checkout(git_checkout)
    site_run["image_exists"] = False
    site_run["no_credential"] = blocked

    result = _run(cli_mod, runner, target)

    assert result.exit_code == 1
    assert BLOCKED in " ".join(result.output.split())
    assert site_run["docker"] == []
    assert site_run["served"] == []


def test_a_failed_build_keeps_its_exit_code_and_serves_nothing(
    cli_mod, runner, git_checkout, site_run
):
    target = _checkout(git_checkout)
    site_run["build_rc"] = 2

    result = _run(cli_mod, runner, target)

    assert result.exit_code == 2
    assert "exit code 2" in result.output
    assert site_run["served"] == []


def test_a_build_that_leaves_no_output_folder_fails(cli_mod, runner, git_checkout, site_run):
    target = _checkout(git_checkout)
    site_run["makes_output"] = False

    result = _run(cli_mod, runner, target)

    assert result.exit_code == 1
    assert "The build left no folder dist" in result.output
    assert site_run["served"] == []


def test_docker_refusing_the_build_is_said_in_its_own_words(
    cli_mod, runner, git_checkout, site_run, monkeypatch
):
    target = _checkout(git_checkout)

    def _refused(*args, **kwargs):
        raise RuntimeError("Cannot connect to the Docker daemon.")

    monkeypatch.setattr(cli_mod, "build_site_locally", _refused)

    result = _run(cli_mod, runner, target)

    assert result.exit_code == 1
    assert "Cannot connect to the Docker daemon." in result.output
    assert site_run["served"] == []


def test_no_builder_image_in_the_cloud_yet_is_said(cli_mod, runner, git_checkout, site_run):
    target = _checkout(git_checkout)
    site_run["builds"] = [{**BUILD, "builder_image_uri": None}]

    result = _run(cli_mod, runner, target)

    assert result.exit_code == 1
    assert "holds no builder image for Node 24" in result.output
    assert site_run["docker"] == []


def test_a_site_without_commands_is_served_as_it_is(cli_mod, runner, git_checkout, site_run):
    target = _checkout(git_checkout)
    (target / "web" / "dist").mkdir()
    site_run["builds"] = [
        {
            **BUILD,
            "builder_image_uri": None,
            "node_version": None,
            "install_command": "",
            "build_command": "",
            "routing_mode": "static",
            "spa_entry_file": None,
        }
    ]

    result = _run(cli_mod, runner, target)

    assert result.exit_code == 0, result.output
    assert site_run["docker"] == []
    assert site_run["served"][0] == (target / "web" / "dist", "static", None, None)


def test_a_site_is_among_the_keys_that_can_be_started(cli_mod, runner, git_checkout, site_run):
    target = _checkout(git_checkout)

    result = runner.invoke(
        cli_mod.app, ["code-repository", "run-locally", "nothing", "--path", str(target)]
    )

    assert result.exit_code == 1
    assert "The keys that can be started: docs-site" in result.output


@pytest.fixture()
def site(tmp_path):
    (tmp_path / "index.html").write_text("home")
    (tmp_path / "about.html").write_text("about")
    (tmp_path / "404.html").write_text("missing")
    (tmp_path / "docs").mkdir()
    (tmp_path / "docs" / "index.html").write_text("docs")
    (tmp_path / "assets").mkdir()
    (tmp_path / "assets" / "app.js").write_text("js")
    (tmp_path.parent / "secret.txt").write_text("outside")
    return tmp_path


def _resolve(site, path, mode="spa", entry="/index.html", page=True):
    from mainsequence.cli.site_preview import resolve_site_file

    found, status = resolve_site_file(
        site, path, routing_mode=mode, spa_entry_file=entry, page_request=page
    )
    return (found.relative_to(site).as_posix() if found else None), int(status)


def test_a_site_is_served_in_the_platforms_order(site):
    # The exact file, then the folder's index, then the page without its extension.
    assert _resolve(site, "/assets/app.js") == ("assets/app.js", 200)
    assert _resolve(site, "/") == ("index.html", 200)
    assert _resolve(site, "/docs") == ("docs/index.html", 200)
    assert _resolve(site, "/docs/") == ("docs/index.html", 200)
    assert _resolve(site, "/about") == ("about.html", 200)
    assert _resolve(site, "/about?x=1#top") == ("about.html", 200)
    # A folder is never listed.
    assert _resolve(site, "/assets", page=False) == (None, 404)


def test_spa_routing_answers_an_unknown_page_with_the_entry_file(site):
    assert _resolve(site, "/prices/today") == ("index.html", 200)
    # Only a page request: a missing script is missing.
    assert _resolve(site, "/assets/gone.js", page=False) == (None, 404)


def test_static_routing_answers_an_unknown_path_with_the_sites_404(site):
    assert _resolve(site, "/prices/today", mode="static", entry=None) == ("404.html", 404)
    (site / "404.html").unlink()
    assert _resolve(site, "/prices/today", mode="static", entry=None) == (None, 404)


def test_nothing_outside_the_output_folder_is_served(site):
    for path in ("/../secret.txt", "/%2e%2e/secret.txt", "/docs/../../secret.txt", "/a\\b"):
        found, status = _resolve(site, path, mode="static", entry=None)
        assert found in (None, "404.html"), path
        assert status == 404, path
    (site / "link.txt").symlink_to(site.parent / "secret.txt")
    assert _resolve(site, "/link.txt", mode="static", entry=None) == ("404.html", 404)


def test_the_preview_server_answers_on_this_computer_only(site):
    from mainsequence.cli.site_preview import make_site_server

    server = make_site_server(site, routing_mode="spa", spa_entry_file="/index.html")
    host, port = server.server_address[:2]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        assert host == "127.0.0.1"
        with urllib.request.urlopen(f"http://127.0.0.1:{port}/assets/app.js") as response:
            assert response.status == 200
            assert response.read() == b"js"
            assert "javascript" in response.headers["Content-Type"]
            assert response.headers["X-Content-Type-Options"] == "nosniff"
        page = urllib.request.Request(
            f"http://127.0.0.1:{port}/prices/today", headers={"Accept": "text/html"}
        )
        with urllib.request.urlopen(page) as response:
            assert response.read() == b"home"
        with pytest.raises(urllib.error.HTTPError) as missing:
            urllib.request.urlopen(f"http://127.0.0.1:{port}/assets/gone.js")
        assert missing.value.code == 404
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


def test_declared_build_variables_are_read_from_the_sites_entry():
    from mainsequence.cli import docker_utils

    assert docker_utils.declared_build_variables(WORKFLOW, "docs-site") == ["VITE_TITLE", "VITE_API"]
    assert docker_utils.declared_build_variables(WORKFLOW, "another") == []
    assert docker_utils.declared_build_variables("not: [valid", "docs-site") == []


def test_the_build_container_runs_the_platforms_two_commands_in_the_sites_folder():
    from mainsequence.cli import docker_utils

    assert docker_utils.site_create_command(BUILD) == [
        "docker", "create", "--platform", "linux/amd64",
        "-w", "/workspace/web",
        "-e", "VITE_TITLE=Prices",
        "-e", "HOME=/tmp/mainsequence-static-site-home",
        "--entrypoint", "/bin/sh",
        BUILDER,
        "-ceu", "npm ci\nnpm run build",
    ]  # fmt: skip
    assert docker_utils.site_build_folder({**BUILD, "root_directory": ""}) == "/workspace"


def test_the_build_gets_the_checkouts_files_as_they_are_now(git_checkout):
    import io
    import tarfile

    from mainsequence.cli import docker_utils

    target = git_checkout()
    (target / "web" / "src").mkdir(parents=True)
    (target / ".gitignore").write_text("node_modules\ndist\n")
    (target / "web" / "package.json").write_text("{}")
    (target / "web" / "src" / "main.js").write_text("not committed yet")
    (target / "web" / "node_modules").mkdir()
    (target / "web" / "node_modules" / "big.js").write_text("ignored")
    (target / "web" / "dist").mkdir()
    (target / "web" / "dist" / "old.html").write_text("ignored")

    archive = io.BytesIO()
    count = docker_utils.write_source_archive(target, archive)
    archive.seek(0)
    members = {member.name: member for member in tarfile.open(fileobj=archive)}

    files = {name for name, member in members.items() if member.isfile()}
    assert "workspace/web/package.json" in files
    # A file that is new and not committed is part of the build.
    assert "workspace/web/src/main.js" in files
    assert "workspace/.gitignore" in files
    assert not any("node_modules" in name or "/dist/" in name for name in members)
    assert count == len(files)
    # The image's own user has to write next to the code.
    for folder in ("workspace", "workspace/web", "workspace/web/src"):
        assert members[folder].isdir() and members[folder].mode == 0o777
    assert members["workspace/web/package.json"].mode & 0o666 == 0o666
    assert members["workspace/web/package.json"].uid == 0


def test_the_output_folder_is_inside_the_sites_folder(tmp_path):
    from mainsequence.cli import docker_utils

    assert docker_utils.site_output_directory(tmp_path, BUILD) == tmp_path / "web" / "dist"
    assert (
        docker_utils.site_output_directory(tmp_path, {**BUILD, "root_directory": ""})
        == tmp_path / "dist"
    )


def test_list_prints_every_key_with_its_kind_and_starts_nothing(
    cli_mod, runner, git_checkout, site_run, monkeypatch
):
    target = _checkout(git_checkout)
    (target / ".mainsequence" / "workflows" / "jobs.yaml").write_text("name: jobs\n")
    answers = {
        ".mainsequence/workflows/jobs.yaml": {
            "valid": False,
            "errors": [{"path": "resources[1]", "code": "source_not_indexed"}],
            "starts": [
                {"key": "daily-prices", "kind": "job"},
                {"key": "prices-api", "kind": "fastapi"},
            ],
            "builds": [],
        },
        ".mainsequence/workflows/site.yaml": {
            "valid": True,
            "errors": [],
            "starts": [],
            "builds": [dict(BUILD)],
        },
    }
    monkeypatch.setattr(
        cli_mod,
        "validate_code_repository_workflow",
        lambda uid, *, path, content: answers[path],
    )

    result = runner.invoke(
        cli_mod.app, ["code-repository", "run-locally", "--list", "--path", str(target)]
    )

    assert result.exit_code == 0, result.output
    # Every file is read, a file with errors included, and nothing else is printed.
    assert result.stdout.splitlines() == [
        "daily-prices\tjob",
        "prices-api\tfastapi",
        "docs-site\tstatic_site",
    ]
    assert site_run["docker"] == []
    assert site_run["served"] == []


def test_list_and_a_key_together_are_refused(cli_mod, runner, git_checkout, site_run):
    target = _checkout(git_checkout)

    both = runner.invoke(
        cli_mod.app,
        ["code-repository", "run-locally", "docs-site", "--list", "--path", str(target)],
    )
    neither = runner.invoke(cli_mod.app, ["code-repository", "run-locally", "--path", str(target)])

    assert both.exit_code == 2
    assert neither.exit_code == 2
    assert "--list" in neither.output
    assert site_run["docker"] == []


def test_list_in_a_repository_without_workflow_files_prints_nothing(
    cli_mod, runner, git_checkout, site_run
):
    target = git_checkout()

    result = runner.invoke(
        cli_mod.app, ["code-repository", "run-locally", "--list", "--path", str(target)]
    )

    assert result.exit_code == 0, result.output
    assert result.stdout == ""
