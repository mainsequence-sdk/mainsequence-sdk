"""
mainsequence.cli.cli
====================

MainSequence CLI entrypoint.

Parity with VS Code extension:
- settings set-backend
- logout (clear tokens)
- code-repository build_local_venv (create local .venv from pyproject + uv sync)
- code-repository sync (uv lock + uv sync + requirements.txt export; no Git, no backend request)
- code-repository build-docker-env (pull or build the dependency image + devcontainer config)
- local `.env` provisioning during set-up-locally writes the backend endpoint and no credential
- refresh-token (renew the saved session; it belongs to the machine, not to a checkout)
- auth token / auth status (hand the saved session to other local tools)
- code-repository current (detect current code repository + venv/python info)
- sdk latest + code-repository sdk-status + code-repository update-sdk
- doctor diagnostics

All commands have docstrings so `--help` is useful.
"""

from __future__ import annotations

import dataclasses
import datetime
import difflib
import importlib
import importlib.metadata
import json
import os
import pathlib
import platform
import re
import shlex
import shutil
import subprocess
import sys
import tempfile
import time
import uuid
from enum import Enum as PyEnum
from textwrap import dedent
from typing import NoReturn

import click
import requests
import typer
from packaging.specifiers import InvalidSpecifier, SpecifierSet
from packaging.version import InvalidVersion, Version

from ..code_repository_context import (
    CodeRepositoryContextError,
    get_code_repository_context,
    require_code_repository_branch_context,
)
from ..code_repository_skills import (
    CodeRepositorySkillAssemblyError,
    install_platform_code_repository_skills,
)
from ..scaffold_skills import ScaffoldSkillCopyBlocked, copy_scaffold_skills
from . import config as cfg
from .api import (
    ApiError,
    NotLoggedIn,
    add_code_repository_labels,
    add_deploy_key,
    add_organization_team_member,
    attach_agent_policy,
    attach_code_repository_job_policy,
    attach_code_repository_policy,
    attach_constant_policy,
    attach_organization_team_policy,
    attach_resource_release_policy,
    attach_secret_policy,
    bulk_delete_code_repositories,
    create_code_repository,
    create_constant,
    create_organization_team,
    create_secret,
    current_access_token,
    delete_agent,
    delete_code_repository_image,
    delete_constant,
    delete_organization_team,
    delete_resource_release,
    delete_secret,
    detach_agent_policy,
    detach_code_repository_job_policy,
    detach_code_repository_policy,
    detach_constant_policy,
    detach_organization_team_policy,
    detach_resource_release_policy,
    detach_secret_policy,
    explain_agent_access,
    explain_code_repository_access,
    explain_code_repository_job_access,
    explain_constant_access,
    explain_organization_team_access,
    explain_resource_release_access,
    explain_secret_access,
    fetch_platform_code_repository_skill_catalog,
    get_access_policy,
    get_agent,
    get_agent_access,
    get_agent_logs,
    get_agent_resource_usage,
    get_agent_session,
    get_agent_session_logs,
    get_code_repositories,
    get_code_repository_access,
    get_code_repository_branch,
    get_code_repository_dependency_recipe,
    get_code_repository_image,
    get_code_repository_job,
    get_code_repository_job_access,
    get_code_repository_job_run_logs,
    get_code_repository_job_run_resource_usage,
    get_code_repository_repository,
    get_constant,
    get_constant_access,
    get_current_user_profile,
    get_image_pull_credential,
    get_logged_user_details,
    get_or_create_agent_session,
    get_organization_base_image,
    get_organization_team,
    get_organization_team_access,
    get_resource_release,
    get_resource_release_access,
    get_resource_release_logs,
    get_resource_release_resource_usage,
    get_secret,
    get_secret_access,
    leave_organization_team,
    list_access_policies,
    list_agent_sessions,
    list_agents,
    list_cloud_tenancies,
    list_code_repository_base_images,
    list_code_repository_images,
    list_code_repository_job_runs,
    list_code_repository_jobs,
    list_code_repository_resources,
    list_constants,
    list_github_organizations,
    list_organization_base_images,
    list_organization_team_members,
    list_organization_teams,
    list_platform_base_images,
    list_secrets,
    logout_cli_session,
    refresh_access,
    register_organization_base_image,
    remove_code_repository_labels,
    remove_organization_base_image,
    remove_organization_team_member,
    repo_name_from_git_url,
    resolve_code_repository,
    run_code_repository_job,
    safe_slug,
    search_code_repositories,
    semantic_search_agents,
    send_agent_session_a2a_message,
    session_environment,
    update_cloud_tenancy_images,
    update_code_repository_job_scheduled_command_args,
    update_organization_team,
    validate_code_repository_name,
    validate_code_repository_workflow,
)
from .browser_auth import (
    BrowserAuthError,
    login_via_browser,
    login_via_mcp_handoff,
)
from .code_repository_status import detect_current_code_repository
from .docker_utils import (
    SiteOutputMissing,
    build_dependency_image,
    build_site_locally,
    compute_docker_image_ref,
    container_output,
    declared_build_variables,
    dependency_input,
    find_built_dependency_image,
    follow_container,
    image_exists,
    image_registry_host,
    local_run_command,
    pull_image,
    run_job_locally,
    sign_docker_in,
    site_output_directory,
    start_server_locally,
    stop_container,
    tag_image,
    wait_until_healthy,
    workflow_files,
    write_devcontainer_config,
)
from .doctor import run_doctor
from .local_ops import (
    ensure_uv_installed,
    ensure_venv,
    git_origin,
    normalize_path,
    run_uv,
    uv_export_requirements,
)
from .model_filters import build_cli_model_filter_rows, parse_cli_model_filters
from .pydantic_cli import (
    pydantic_argument,
    pydantic_option,
)
from .sdk_utils import fetch_latest_sdk_version, normalize_version, read_local_sdk_version
from .site_preview import make_site_server, serve_site
from .ssh_utils import (
    ensure_key_for_repo,
    git_ssh_environment,
    open_folder,
    open_signed_terminal,
    repository_ssh_key_paths,
    start_agent_and_add_key,
    verify_git_remote_access,
)
from .ui import error, info, print_kv, print_table, status, success, warn

JSON_OUTPUT_CONTEXT_KEY = "json_output"
_JSON_OUTPUT_REQUESTED = False


def _package_version() -> str:
    """
    Return the installed SDK version for CLI display.
    """
    try:
        return importlib.metadata.version("mainsequence")
    except importlib.metadata.PackageNotFoundError:
        return "unknown"


class MainSequenceGroup(typer.core.TyperGroup):
    """
    Typer group that accepts `--json` anywhere in the command line.

    The flag is stripped before the normal Typer/Click parsing path runs and is
    stored on the root context for later rendering decisions.
    """

    def parse_args(self, ctx: click.Context, args: list[str]) -> list[str]:
        global _JSON_OUTPUT_REQUESTED

        filtered_args: list[str] = []
        json_output = False
        for arg in args:
            if arg == "--json":
                json_output = True
                continue
            filtered_args.append(arg)

        ctx.ensure_object(dict)
        _JSON_OUTPUT_REQUESTED = json_output
        if json_output:
            ctx.obj[JSON_OUTPUT_CONTEXT_KEY] = True
        return super().parse_args(ctx, filtered_args)


def _json_output_enabled() -> bool:
    if _JSON_OUTPUT_REQUESTED:
        return True
    ctx = click.get_current_context(silent=True)
    if ctx is None:
        return False
    root = ctx.find_root()
    obj = getattr(root, "obj", None) or {}
    return bool(obj.get(JSON_OUTPUT_CONTEXT_KEY))


def _to_jsonable(value):
    if hasattr(value, "model_dump_json"):
        try:
            return _to_jsonable(json.loads(value.model_dump_json()))
        except Exception:
            pass
    if hasattr(value, "model_dump"):
        try:
            return _to_jsonable(value.model_dump(mode="json"))
        except Exception:
            pass
    if dataclasses.is_dataclass(value):
        return _to_jsonable(dataclasses.asdict(value))
    if isinstance(value, dict):
        return {str(key): _to_jsonable(item) for key, item in value.items() if key != "orm_class"}
    if isinstance(value, list | tuple | set):
        return [_to_jsonable(item) for item in value]
    if isinstance(value, datetime.datetime | datetime.date | datetime.time):
        return value.isoformat()
    if isinstance(value, pathlib.Path | uuid.UUID):
        return str(value)
    if isinstance(value, PyEnum):
        return value.value
    return value


def _emit_json(payload, *, force: bool = False) -> bool:
    if not force and not _json_output_enabled():
        return False
    typer.echo(json.dumps(_to_jsonable(payload), indent=2, ensure_ascii=False))
    return True


BASE_IMAGES_HELP = """Base images your code repositories build on.

Main Sequence publishes base images, and `update` copies their newest versions
into your Organization's cloud account. Your Organization can also build its
Python repositories on an image of its own, registered with `register`.

An image of your own needs Linux for amd64 processors, a shell, and Python 3.13
or newer with pip. It is registered for one type of repositories, named with
`--code-repository-type`: only `python` can be registered, and `list` shows
the type of every image. Registering runs nothing: the first build made on the
image checks it. A registered image is one digest, so a new build of your image
is registered as a new image, and you move the branches to it yourself. A
repository built on your own image runs whatever that image holds, and needs a
`requirements.txt` or `pyproject.toml` at its root.
"""


app = typer.Typer(
    help="MainSequence CLI (login + code-repository operations)",
    cls=MainSequenceGroup,
    invoke_without_command=True,
)

agent = typer.Typer(help="Agent commands")
agent_access_group = typer.Typer(
    help="Who has access to an Agent: its policies", no_args_is_help=True
)
agent_session_group = typer.Typer(help="Agent session commands")
agent_session_a2a_group = typer.Typer(help="Agent session A2A commands")
constants = typer.Typer(help="Constant commands")
constants_access_group = typer.Typer(
    help="Who has access to a constant: its policies", no_args_is_help=True
)
secrets = typer.Typer(help="Secret commands")
secrets_access_group = typer.Typer(
    help="Who has access to a secret: its policies", no_args_is_help=True
)
organization = typer.Typer(help="Organization commands")
organization_teams_group = typer.Typer(help="Organization team commands")
organization_team_members_group = typer.Typer(help="Team member commands", no_args_is_help=True)
organization_team_access_group = typer.Typer(
    help="Who has access to a team: its policies", no_args_is_help=True
)
code_repository = typer.Typer(help="CodeRepository commands (remote + local operations)")
code_repository_access_group = typer.Typer(
    help="Who has access to a code repository: its policies", no_args_is_help=True
)
code_repository_list_group = typer.Typer(help="List-related CodeRepository commands")
code_repository_resources_group = typer.Typer(help="CodeRepository resource commands")
code_repository_resources_access_group = typer.Typer(
    help="Who has access to a resource release: its policies", no_args_is_help=True
)
code_repository_images_group = typer.Typer(help="CodeRepository image commands")
code_repository_jobs_group = typer.Typer(help="CodeRepository job commands")
code_repository_jobs_access_group = typer.Typer(
    help="Who has access to a Job: its policies", no_args_is_help=True
)
code_repository_job_runs_group = typer.Typer(help="CodeRepository job run commands")
base_images_group = typer.Typer(
    help=BASE_IMAGES_HELP,
    no_args_is_help=True,
)
settings = typer.Typer(help="Settings (base folder, backend, etc.)")
sdk = typer.Typer(help="SDK utilities (latest version, status)")
skills = typer.Typer(help="Installed scaffold skill commands")
auth = typer.Typer(help="Saved session commands for other local tools", no_args_is_help=True)
access = typer.Typer(help="Access catalog commands", no_args_is_help=True)
access_policies_group = typer.Typer(help="Access policies the platform defines")

app.add_typer(auth, name="auth")
app.add_typer(access, name="access")
access.add_typer(access_policies_group, name="policies")
app.add_typer(agent, name="agent")
agent.add_typer(agent_access_group, name="access")
agent.add_typer(agent_session_group, name="session")
agent_session_group.add_typer(agent_session_a2a_group, name="a2a")
app.add_typer(constants, name="constants")
constants.add_typer(constants_access_group, name="access")
app.add_typer(secrets, name="secrets")
secrets.add_typer(secrets_access_group, name="access")
app.add_typer(organization, name="organization")
organization_teams_group.add_typer(organization_team_members_group, name="members")
organization_teams_group.add_typer(organization_team_access_group, name="access")
app.add_typer(skills, name="skills")
app.add_typer(code_repository, name="code-repository")
code_repository.add_typer(code_repository_list_group, name="list")
code_repository.add_typer(code_repository_access_group, name="access")
code_repository.add_typer(code_repository_resources_group, name="resources")
code_repository_resources_group.add_typer(code_repository_resources_access_group, name="access")
code_repository.add_typer(code_repository_images_group, name="images")
code_repository.add_typer(code_repository_jobs_group, name="jobs")
code_repository_jobs_group.add_typer(code_repository_jobs_access_group, name="access")
code_repository_jobs_group.add_typer(code_repository_job_runs_group, name="runs")
app.add_typer(base_images_group, name="base-images")
app.add_typer(settings, name="settings")
app.add_typer(sdk, name="sdk")


@app.callback()
def root_callback(
    version: bool = typer.Option(
        False,
        "--version",
        help="Show installed mainsequence SDK version and exit.",
    ),
):
    """
    MainSequence CLI.
    """
    if version:
        typer.echo(f"mainsequence {_package_version()}")
        raise typer.Exit()


AGENT_MODEL_REF = "mainsequence.client.agent_runtime_models.Agent"
AGENT_SESSION_MODEL_REF = "mainsequence.client.agent_runtime_models.AgentSession"
JOB_MODEL_REF = "mainsequence.client.models_helpers.Job"
JOB_RUN_MODEL_REF = "mainsequence.client.models_helpers.JobRun"
CODE_REPOSITORY_IMAGE_MODEL_REF = "mainsequence.client.models_foundry.CodeRepositoryImage"
CODE_REPOSITORY_RESOURCE_MODEL_REF = "mainsequence.client.models_helpers.CodeRepositoryResource"
RESOURCE_RELEASE_MODEL_REF = "mainsequence.client.models_helpers.ResourceRelease"
CONSTANT_MODEL_REF = "mainsequence.client.models_foundry.Constant"
SECRET_MODEL_REF = "mainsequence.client.models_foundry.Secret"
TEAM_MODEL_REF = "mainsequence.client.models_user.Team"
JOB_RUN_STATUS_PENDING = "PENDING"
JOB_RUN_STATUS_RUNNING = "RUNNING"
RESOURCE_RELEASE_LABEL_MAP = {
    "fastapi": "FastAPI release",
}
LIST_FILTER_OPTION_HELP = (
    "Repeatable filter in KEY=VALUE form. "
    "Use --show-filters to inspect the filters supported by this list command."
)


# ---------- AI instructions utilities (kept) ----------

INSTR_REL_PATH = pathlib.Path("examples") / "ai" / "instructions"


def _mainsequence_ascii_banner() -> str:
    return dedent(
        r"""
         __  __       _
        |  \/  | __ _(_)_ __
        | |\/| |/ _` | | '_ \
        | |  | | (_| | | | | |
        |_|  |_|\__,_|_|_| |_|

         ____
        / ___|  ___  __ _ _   _  ___ _ __   ___ ___
        \___ \ / _ \/ _` | | | |/ _ \ '_ \ / __/ _ \
         ___) |  __/ (_| | |_| |  __/ | | | (_|  __/
        |____/ \___|\__, |\__,_|\___|_| |_|\___\___|
                      |_|
        """
    ).strip("\n")


def _git_root() -> pathlib.Path | None:
    """Return the git repo root (if any), else None."""
    try:
        out = subprocess.check_output(["git", "rev-parse", "--show-toplevel"], text=True).strip()
        return pathlib.Path(out) if out else None
    except Exception:
        return None


def _find_instructions_dir(
    start: pathlib.Path | None = None,
    rel_path: pathlib.Path = INSTR_REL_PATH,
) -> pathlib.Path | None:
    """
    Starting at CWD (or 'start'), walk upward and return the first
    '<ancestor>/examples/ai/instructions' directory.
    """
    start = start or pathlib.Path.cwd()
    for base in [start] + list(start.parents):
        cand = base / rel_path
        if cand.is_dir():
            return cand
    if start.is_dir() and start.name == rel_path.name:
        return start
    return None


def _natural_key(p: pathlib.Path):
    """Natural sort so '10-...' comes after '2-...'."""
    return [int(s) if s.isdigit() else s.lower() for s in re.split(r"(\d+)", p.name)]


def _collect_markdown_files(d: pathlib.Path, recursive: bool = False) -> list[pathlib.Path]:
    """Collect markdown files with optional recursion."""
    patterns = ["*.md", "*.markdown", "*.mdx"]
    files: list[pathlib.Path] = []
    if recursive:
        for pat in patterns:
            files.extend(d.rglob(pat))
    else:
        for pat in patterns:
            files.extend(d.glob(pat))

    seen: set[pathlib.Path] = set()
    uniq: list[pathlib.Path] = []
    for f in files:
        if f not in seen:
            uniq.append(f)
            seen.add(f)
    return sorted(uniq, key=_natural_key)


def _bundle_markdown(
    files: list[pathlib.Path],
    title: str | None = "AI Instructions Bundle",
    repo_root: pathlib.Path | None = None,
) -> str:
    """Bundle markdown files into one document with section headers."""
    repo_root = repo_root or _git_root()
    now = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime())
    parts: list[str] = [f"<!-- Bundle generated {now} -->\n"]
    if title:
        parts.append(f"# {title}\n\n")
    for f in files:
        try:
            rel = f.relative_to(repo_root) if repo_root else f
        except Exception:
            rel = f
        header = "\n\n" + ("-" * 80) + f"\n## {rel}\n" + ("-" * 80) + "\n\n"
        parts.append(header)
        txt = f.read_text(encoding="utf-8", errors="replace")
        parts.append(txt.replace("\r\n", "\n").replace("\r", "\n").rstrip() + "\n")
    return "".join(parts)


def _copy_clipboard(txt: str) -> bool:
    """
    Cross-platform clipboard copy (same spirit as extension).
    Returns True on best-effort success.
    """
    try:
        import shutil

        # Windows
        if sys.platform == "win32":
            for ps in ("powershell.exe", "pwsh.exe"):
                if shutil.which(ps):
                    p = subprocess.run(
                        [
                            ps,
                            "-NoProfile",
                            "-Command",
                            "Set-Clipboard -Value ([Console]::In.ReadToEnd())",
                        ],
                        input=txt,
                        text=True,
                        capture_output=True,
                    )
                    if p.returncode == 0:
                        return True
            if shutil.which("clip.exe"):
                p = subprocess.run(["clip.exe"], input=txt, text=True, capture_output=True)
                return p.returncode == 0
            return False

        # macOS
        if sys.platform == "darwin":
            p = subprocess.run(["pbcopy"], input=txt, text=True, capture_output=True)
            return p.returncode == 0

        # WSL -> Windows clipboard
        if os.environ.get("WSL_DISTRO_NAME") and shutil.which("clip.exe"):
            p = subprocess.run(["clip.exe"], input=txt, text=True, capture_output=True)
            return p.returncode == 0

        wayland = os.environ.get("WAYLAND_DISPLAY")
        x11 = os.environ.get("DISPLAY")

        if wayland and shutil.which("wl-copy"):
            # wl-copy forks a background process that serves the clipboard until
            # something else takes it over. That process inherits any output pipes,
            # so capturing output would wait on it; send output to /dev/null instead.
            def _wl_copy(*args: str) -> bool:
                return (
                    subprocess.run(
                        ["wl-copy", *args],
                        input=txt,
                        text=True,
                        stdout=subprocess.DEVNULL,
                        stderr=subprocess.DEVNULL,
                        close_fds=True,
                        start_new_session=True,
                        timeout=5,
                    ).returncode
                    == 0
                )

            ok1 = _wl_copy()
            _wl_copy("--primary")
            return ok1

        if x11:
            if shutil.which("xclip"):
                for sel in ("clipboard", "primary"):
                    p = subprocess.Popen(
                        ["xclip", "-selection", sel, "-in", "-quiet"],
                        stdin=subprocess.PIPE,
                        stdout=subprocess.DEVNULL,
                        stderr=subprocess.DEVNULL,
                        text=True,
                        close_fds=True,
                        start_new_session=True,
                    )
                    assert p.stdin is not None
                    p.stdin.write(txt)
                    p.stdin.close()
                return True
            if shutil.which("xsel"):
                for args in (["--clipboard", "--input"], ["--primary", "--input"]):
                    p = subprocess.Popen(
                        ["xsel", *args],
                        stdin=subprocess.PIPE,
                        stdout=subprocess.DEVNULL,
                        stderr=subprocess.DEVNULL,
                        text=True,
                        close_fds=True,
                        start_new_session=True,
                    )
                    assert p.stdin is not None
                    p.stdin.write(txt)
                    p.stdin.close()
                return True

        return False
    except Exception:
        return False


def copy_instructions_to_clipboard(
    instructions_dir: str | os.PathLike[str] | None = None,
    recursive: bool = False,
    also_write_to: str | None = None,
) -> bool:
    """
    Bundle all markdowns under examples/ai/instructions and copy to clipboard.

    Returns:
        True if clipboard copy succeeded; False otherwise (bundle still written to disk).
    """
    base = (
        pathlib.Path(instructions_dir).expanduser().resolve()
        if instructions_dir
        else _find_instructions_dir()
    )
    if not base or not base.is_dir():
        raise RuntimeError(
            "Instructions folder not found. Pass --dir PATH or run from inside your repo."
        )

    files = _collect_markdown_files(base, recursive=recursive)
    if not files:
        raise RuntimeError(f"No markdown files found in: {base}")

    bundle = _bundle_markdown(files, title="AI Instructions", repo_root=_git_root())
    if also_write_to:
        pathlib.Path(also_write_to).write_text(bundle, encoding="utf-8")

    ok = _copy_clipboard(bundle)
    if not ok:
        alt = pathlib.Path.cwd() / "ai_instructions.txt"
        alt.write_text(bundle, encoding="utf-8")
    return ok


# ---------- helpers ----------


def _code_repositories_roots(base_dir: str, org_slug: str) -> tuple[pathlib.Path, pathlib.Path]:
    """
    Return the folders of one organization that hold CodeRepository checkouts.

    New checkouts go in the first, `code-repositories`. Checkouts already in the
    second, `projects`, are still recognized, so none is cloned twice.
    """
    organization_dir = pathlib.Path(base_dir).expanduser() / org_slug
    return organization_dir / "code-repositories", organization_dir / "projects"


def _find_local_code_repository(
    roots: tuple[pathlib.Path, pathlib.Path], *, code_repository_uid: str, checkout_name: str
) -> pathlib.Path | None:
    """
    Find the local checkout of a CodeRepository by its UID.

    The folder name ends with the UID, so a checkout is found even when the
    CodeRepository had another name when it was cloned. In `projects`, only a Git
    checkout counts.

    Raises:
        ApiError when several folders match and none has the current name.
    """
    current_root, earlier_root = roots
    for root in (current_root, earlier_root):
        if not root.is_dir():
            continue
        matches = sorted(
            entry
            for entry in root.iterdir()
            if not entry.name.startswith(".")
            and entry.name.endswith(f"-{code_repository_uid}")
            and (root == current_root or (entry / ".git").exists())
        )
        exact = next((entry for entry in matches if entry.name == checkout_name), None)
        if exact is not None:
            return exact
        if len(matches) > 1:
            folders = ", ".join(str(entry) for entry in matches)
            raise ApiError(
                f"Several local folders match CodeRepository {code_repository_uid}: {folders}. "
                "Resolve the duplicate folders first."
            )
        if matches:
            return matches[0]
    return None


def _org_slug_from_profile() -> str:
    prof = get_current_user_profile()
    name = prof.get("organization") or "default"
    if isinstance(name, dict):
        name = name.get("name") or name.get("slug") or "default"
    if not isinstance(name, str):
        name = str(name or "default")
    return re.sub(r"[^a-z0-9-_]+", "-", name.lower()).strip("-") or "default"


def _resolve_code_repository_repository_ssh_url(code_repository: dict) -> str:
    repository_uid = str(code_repository.get("github_repository_binding_uid") or "").strip()
    if not repository_uid:
        raise ApiError("The CodeRepository has no linked GitHubRepositoryBinding.")

    repository = get_code_repository_repository(repository_uid)
    repository_ssh_url = str(repository.get("git_ssh_url") or "").strip()
    if not repository_ssh_url:
        raise ApiError(f"GitHubRepositoryBinding {repository_uid} has no SSH clone URL.")
    return repository_ssh_url


def _ensure_code_repository_repository_ssh_access(
    *,
    origin: str,
    code_repository_ref: str | None,
    verify_access,
) -> tuple[pathlib.Path, str, dict[str, str]]:
    expected_key_path, expected_public_key_path = repository_ssh_key_paths(origin)
    keypair_existed = expected_key_path.is_file() and expected_public_key_path.is_file()
    key_path, _public_key_path, public_key = ensure_key_for_repo(origin)
    env = git_ssh_environment(key_path)

    def register_key() -> None:
        normalized_code_repository_ref = str(code_repository_ref or "").strip()
        if not normalized_code_repository_ref:
            raise ApiError(
                "The repository SSH key is not authorized and the current Git repository "
                "could not be resolved to a platform CodeRepository for deploy-key registration."
            )
        key_title = str(platform.node() or "").strip()
        if not key_title or "\n" in key_title or "\r" in key_title:
            raise ApiError("Local hostname must contain one non-empty line.")
        try:
            add_deploy_key(normalized_code_repository_ref, key_title, public_key)
        except Exception as exc:
            raise ApiError(f"CodeRepository deploy-key registration failed: {exc}") from exc

    if not keypair_existed:
        register_key()
    else:
        try:
            verify_access(env)
            return key_path, public_key, env
        except RuntimeError:
            register_key()

    try:
        verify_access(env)
    except RuntimeError as exc:
        raise ApiError(str(exc)) from exc
    return key_path, public_key, env


def _code_repository_identity_value(code_repository: dict) -> str:
    """Return the logical CodeRepository public UID."""
    return str(code_repository.get("uid") or "").strip()


def _render_code_repositories_table(items: list[dict]) -> str:
    """Return an aligned table with CodeRepository and branch identity."""

    rows = []
    for p in items:
        public_id = _code_repository_identity_value(p)
        name = p.get("code_repository_name") or "(unnamed)"
        branches = (
            ", ".join(
                str(branch.get("repository_branch") or "-")
                for branch in list(p.get("branches") or [])
                if isinstance(branch, dict)
            )
            or "-"
        )

        rows.append((public_id or "-", name, branches))

    header = ["UID", "CodeRepository", "Branches"]
    if not rows:
        return "No CodeRepositories."

    colw = [max(len(str(r[i])) for r in rows + [tuple(header)]) for i in range(len(header))]
    fmt = "  ".join("{:<" + str(colw[i]) + "}" for i in range(len(header)))
    out = [fmt.format(*header), fmt.format(*["-" * len(h) for h in header])]
    for r in rows:
        out.append(fmt.format(*r))
    return "\n".join(out)


def _require_login() -> dict:
    """
    Ensure user is logged in by calling get_current_user_profile().

    Returns:
        profile dict

    Raises typer.Exit(1) with user-friendly message on failure: a missing or
    rejected session, or a backend that could not be reached.
    """
    try:
        prof = get_current_user_profile()
        if not prof or not prof.get("username"):
            raise NotLoggedIn("Not logged in.")
        return prof
    except NotLoggedIn as e:
        error("Not logged in. Run: mainsequence login")
        raise typer.Exit(1) from e
    except ApiError as e:
        error("Not logged in. Run: mainsequence login")
        raise typer.Exit(1) from e
    except (requests.exceptions.ConnectionError, requests.exceptions.Timeout) as e:
        # The backend gave no answer about the session, so this is not "Not logged in".
        # Never echo the exception: a transport error can carry request details.
        error(f"The backend at {cfg.backend_url()} could not be reached ({type(e).__name__}).")
        raise typer.Exit(1) from e


def _runtime_credential_mode_enabled() -> bool:
    return (os.environ.get("MAINSEQUENCE_AUTH_MODE") or "").strip().lower() == "runtime_credential"


def _exchange_runtime_credential_for_cli_login(backend_url: str) -> str:
    try:
        from mainsequence.client.utils import RuntimeCredentialAuthProvider
    except Exception as exc:
        raise ApiError(f"Runtime credential auth is unavailable: {exc}") from exc

    token_url = f"{backend_url.rstrip('/')}/api/v1/runtime-credentials/token/"
    try:
        RuntimeCredentialAuthProvider(token_url=token_url).refresh(force=True)
    except Exception as exc:
        raise ApiError(f"Runtime credential exchange failed: {exc}") from exc

    access = (os.environ.get("MAINSEQUENCE_ACCESS_TOKEN") or "").strip()
    if not access:
        raise ApiError("Runtime credential exchange did not produce MAINSEQUENCE_ACCESS_TOKEN.")
    return access


def _resolve_code_repository_dir(code_repository_id: str | None, path: str | None) -> pathlib.Path:
    """
    Resolve the containing Git worktree from an explicit path or the current directory.

    Raises:
        typer.Exit(1) on failure.
    """
    candidate = normalize_path(path) if path else pathlib.Path.cwd()
    if not candidate.exists():
        error(f"Folder does not exist: {candidate}")
        raise typer.Exit(1)
    if (candidate / ".git").exists():
        p = candidate.resolve()
    else:
        try:
            result = subprocess.run(
                ["git", "rev-parse", "--show-toplevel"],
                cwd=str(candidate),
                capture_output=True,
                text=True,
                timeout=5,
                check=False,
            )
        except (OSError, subprocess.SubprocessError) as exc:
            error("Run this command inside a Git CodeRepository checkout or pass --path.")
            raise typer.Exit(1) from exc
        root = result.stdout.strip() if result.returncode == 0 else ""
        if not root:
            error("Run this command inside a Git CodeRepository checkout or pass --path.")
            raise typer.Exit(1)
        p = pathlib.Path(root).resolve()
    if not p.is_dir():
        error(f"Git CodeRepository root is missing: {p}")
        raise typer.Exit(1)
    if code_repository_id:
        try:
            get_code_repository_context(
                code_repository_uid=code_repository_id, code_repository_dir=p
            )
        except CodeRepositoryContextError as exc:
            error(f"CodeRepository UID assertion failed: {exc}")
            raise typer.Exit(1) from exc
    return p


def _resolve_code_repository_branch(
    code_repository: dict,
    *,
    repository_branch: str | None = None,
    prompt_if_ambiguous: bool = False,
) -> dict:
    branches = [
        item for item in list(code_repository.get("branches") or []) if isinstance(item, dict)
    ]
    if not branches:
        raise ApiError("This CodeRepository has no CodeRepositoryBranches.")

    branch_name = (repository_branch or "").strip()
    if branch_name:
        matches = [
            item for item in branches if str(item.get("repository_branch") or "") == branch_name
        ]
        if len(matches) == 1:
            return get_code_repository_branch(str(matches[0]["uid"]))
        raise ApiError(
            f"Git branch {branch_name!r} is not registered as a CodeRepositoryBranch for this CodeRepository."
        )

    if prompt_if_ambiguous:
        names = [str(item.get("repository_branch") or "") for item in branches]
        selected = typer.prompt(
            "Repository branch",
            type=click.Choice(names, case_sensitive=True),
        )
        match = next(item for item in branches if item.get("repository_branch") == selected)
        return get_code_repository_branch(str(match["uid"]))

    raise ApiError(
        "No repository branch was selected. Run the command from the CodeRepository Git checkout "
        "or pass an explicit repository branch."
    )


def _resolve_git_code_repository_branch_context(
    code_repository_ref: str | None = None,
    *,
    code_repository_dir: pathlib.Path | None = None,
) -> tuple[str, str]:
    """Read the process-lifetime context for a current-CodeRepository CLI workflow."""
    try:
        context = get_code_repository_context(
            code_repository_uid=code_repository_ref,
            code_repository_dir=code_repository_dir,
        )
        context = require_code_repository_branch_context(
            "This current-CodeRepository CLI operation",
            context=context,
        )
    except CodeRepositoryContextError as exc:
        raise ApiError(str(exc)) from exc
    return context.repository_branch, str(context.code_repository_branch_uid)


def _resolve_code_repository_branch_uid_for_command(
    code_repository_ref: str | None = None,
    *,
    code_repository_dir: pathlib.Path | None = None,
) -> str:
    _, uid = _resolve_git_code_repository_branch_context(
        code_repository_ref,
        code_repository_dir=code_repository_dir,
    )
    return uid


def _code_repository_agent_scaffold_bundle_dir(code_repository_dir: pathlib.Path) -> pathlib.Path:
    """
    Resolve the `agent_scaffold` bundle from the target code repository's local `.venv`.
    """
    try:
        vp = ensure_venv(code_repository_dir)
    except Exception as exc:
        error(f"Could not access the target code repository's .venv: {exc}")
        raise typer.Exit(1) from exc

    lookup = subprocess.run(
        [
            str(vp.python),
            "-c",
            (
                "import sys, agent_scaffold; "
                "paths=list(getattr(agent_scaffold, '__path__', [])); "
                "sys.stdout.write(paths[0] if paths else '')"
            ),
        ],
        cwd=str(code_repository_dir),
        capture_output=True,
        text=True,
    )
    if lookup.returncode != 0:
        detail = (lookup.stderr or lookup.stdout or "").strip()
        message = (
            "Could not locate agent_scaffold in the target code repository's .venv. "
            "Run `mainsequence code-repository build-local-venv` or "
            "`mainsequence code-repository update-sdk --path .` first."
        )
        if detail:
            message = f"{message} ({detail})"
        error(message)
        raise typer.Exit(1)

    bundle_dir = pathlib.Path((lookup.stdout or "").strip()).resolve()
    if not bundle_dir.exists() or not bundle_dir.is_dir():
        error(f"Target code repository .venv resolved an invalid agent_scaffold path: {bundle_dir}")
        raise typer.Exit(1)
    return bundle_dir


def _code_repository_installed_package_version(
    code_repository_dir: pathlib.Path, package_name: str
) -> str:
    """
    Resolve an installed package version from the target code repository's local `.venv`.
    """
    try:
        vp = ensure_venv(code_repository_dir)
    except Exception as exc:
        error(f"Could not access the target code repository's .venv: {exc}")
        raise typer.Exit(1) from exc

    lookup = subprocess.run(
        [
            str(vp.python),
            "-c",
            (
                "import importlib.metadata, sys; "
                "sys.stdout.write(importlib.metadata.version(sys.argv[1]))"
            ),
            package_name,
        ],
        cwd=str(code_repository_dir),
        capture_output=True,
        text=True,
    )
    if lookup.returncode != 0:
        detail = (lookup.stderr or lookup.stdout or "").strip()
        message = (
            f"Could not resolve installed {package_name!r} version from the target "
            "CodeRepository's .venv. Run `mainsequence code-repository update-sdk --path .` first."
        )
        if detail:
            message = f"{message} ({detail})"
        error(message)
        raise typer.Exit(1)

    resolved_version = (lookup.stdout or "").strip()
    if not resolved_version:
        error(
            f"Could not resolve installed {package_name!r} version from the target code repository's .venv."
        )
        raise typer.Exit(1)
    return resolved_version


def _mainsequence_source_checkout_root() -> pathlib.Path | None:
    repo_root = pathlib.Path(__file__).resolve().parents[2]
    if (repo_root / "pyproject.toml").is_file() and (
        repo_root / "agent_scaffold" / "skills"
    ).is_dir():
        return repo_root
    return None


def _installed_agent_scaffold_bundle_dir() -> pathlib.Path:
    """
    Resolve the `agent_scaffold` bundle for the currently running CLI install.
    """
    candidates: list[pathlib.Path] = []
    import_error: Exception | None = None
    try:
        module = importlib.import_module("agent_scaffold")
    except Exception as exc:
        import_error = exc
    else:
        paths = [pathlib.Path(p).resolve() for p in getattr(module, "__path__", [])]
        candidates.extend(p for p in paths if p.exists() and p.is_dir())

    sibling_candidate = pathlib.Path(__file__).resolve().parents[2] / "agent_scaffold"
    if sibling_candidate.exists() and sibling_candidate.is_dir():
        candidates.append(sibling_candidate.resolve())

    deduped_candidates: list[pathlib.Path] = []
    seen: set[pathlib.Path] = set()
    for candidate in candidates:
        if candidate in seen:
            continue
        seen.add(candidate)
        deduped_candidates.append(candidate)

    candidates = deduped_candidates
    if not candidates:
        if import_error is not None:
            error(f"Could not import installed agent_scaffold bundle: {import_error}")
            raise typer.Exit(1) from import_error
        error("Installed agent_scaffold bundle path could not be resolved.")
        raise typer.Exit(1)
    return candidates[0]


def _installed_agent_scaffold_skills_dir() -> pathlib.Path:
    skills_dir = _installed_agent_scaffold_bundle_dir() / "skills"
    if not skills_dir.exists() or not skills_dir.is_dir():
        error(f"Installed agent_scaffold skills directory could not be resolved: {skills_dir}")
        raise typer.Exit(1)
    return skills_dir


def _installed_agent_scaffold_skills() -> list[dict[str, pathlib.Path | str]]:
    bundle_dir = _installed_agent_scaffold_bundle_dir()
    skills_dir = _installed_agent_scaffold_skills_dir()
    rows: list[dict[str, pathlib.Path | str]] = []
    for skill_file in sorted(skills_dir.rglob("SKILL.md")):
        skill_dir = skill_file.parent
        skill_name = skill_dir.relative_to(skills_dir).as_posix()
        rows.append(
            {
                "name": skill_name,
                "bundle_dir": bundle_dir,
                "skills_dir": skills_dir,
                "skill_dir": skill_dir,
                "skill_file": skill_file,
            }
        )
    return rows


def _resolve_installed_agent_scaffold_skill(skill_name: str) -> dict[str, pathlib.Path | str]:
    skills = _installed_agent_scaffold_skills()
    if not skills:
        error("No installed agent_scaffold skills were found.")
        raise typer.Exit(1)

    query = skill_name.strip().replace("\\", "/")
    exact_candidates = [row for row in skills if row["name"] == query]
    if len(exact_candidates) == 1:
        return exact_candidates[0]

    dot_query = query.replace(".", "/")
    exact_candidates = [row for row in skills if row["name"] == dot_query]
    if len(exact_candidates) == 1:
        return exact_candidates[0]

    leaf_candidates = [
        row for row in skills if pathlib.PurePosixPath(str(row["name"])).name == query
    ]
    if len(leaf_candidates) == 1:
        return leaf_candidates[0]
    if len(leaf_candidates) > 1:
        error(
            "Skill name is ambiguous. Use one of: "
            + ", ".join(sorted(str(row["name"]) for row in leaf_candidates))
        )
        raise typer.Exit(1)

    suggestions = difflib.get_close_matches(query, [str(row["name"]) for row in skills], n=3)
    detail = f" Did you mean: {', '.join(suggestions)}?" if suggestions else ""
    error(f"Installed agent_scaffold skill not found: {skill_name}.{detail}")
    raise typer.Exit(1)


def _parse_env_var_entries(entries: list[str]) -> dict[str, str]:
    """
    Parse env var entries from repeated KEY=VALUE args and/or comma-separated chunks.
    """
    out: dict[str, str] = {}
    for raw in entries:
        for part in str(raw).split(","):
            item = part.strip()
            if not item:
                continue
            if "=" not in item:
                raise ValueError(f"Invalid env var entry '{item}'. Expected KEY=VALUE.")
            key, value = item.split("=", 1)
            key = key.strip()
            if not key:
                raise ValueError(f"Invalid env var entry '{item}'. Empty key.")
            out[key] = value.strip()
    return out


def _format_cli_filter_value(value: object) -> str:
    if isinstance(value, list):
        return ",".join(str(item) for item in value)
    if isinstance(value, dict):
        return json.dumps(value, sort_keys=True)
    if value is None:
        return "-"
    return str(value)


def _resolve_cli_list_filters(
    *,
    model_ref: type | str | None,
    filter_entries: list[str] | None,
    show_filters: bool,
    command_label: str,
    reserved_filter_descriptions: dict[str, object] | None = None,
) -> dict[str, object]:
    reserved_filter_descriptions = dict(reserved_filter_descriptions or {})

    if show_filters:
        rows = build_cli_model_filter_rows(model_ref)
        if rows:
            print_table(
                f"{command_label} Filters",
                ["Filter", "Lookup", "Value Format", "Normalized As"],
                rows,
            )
        else:
            info(f"No additional model filters exposed by {command_label}.")

        if reserved_filter_descriptions:
            print_table(
                "Always Applied Filters",
                ["Filter", "Value"],
                [
                    [key, _format_cli_filter_value(value)]
                    for key, value in reserved_filter_descriptions.items()
                ],
            )
        raise typer.Exit(0)

    try:
        filters = parse_cli_model_filters(model_ref, filter_entries)
    except ValueError as e:
        error(str(e))
        raise typer.Exit(1) from e

    conflicting = sorted(key for key in filters if key in reserved_filter_descriptions)
    if conflicting:
        error(
            "These filters are already enforced by the command and cannot be overridden: "
            + ", ".join(conflicting)
        )
        raise typer.Exit(1)

    return filters


def _merge_cli_filter_alias(
    filters: dict[str, object],
    *,
    filter_key: str,
    value: object | None,
    option_name: str,
) -> dict[str, object]:
    if value is None:
        return filters

    if filter_key in filters:
        error(f"Do not pass both `--{option_name}` and `--filter {filter_key}=...`. Use only one.")
        raise typer.Exit(1)

    merged = dict(filters)
    merged[filter_key] = str(value)
    return merged


def _require_item_uid(item: dict, *, prompt_label: str) -> str:
    uid = str(item.get("uid") or "").strip()
    if not uid:
        raise RuntimeError(f"Available {prompt_label} option is missing uid.")
    return uid


def _prompt_select_uid(
    *,
    title: str,
    prompt_label: str,
    items: list[dict],
    rows: list[list[str]],
) -> str:
    if not items:
        raise RuntimeError(f"No options available for {prompt_label}.")
    print_table(title, ["UID", "Name", "Details"], rows)
    default_uid = _require_item_uid(items[0], prompt_label=prompt_label)
    picked = typer.prompt(prompt_label, default=default_uid).strip()
    if not picked:
        raise RuntimeError(f"Invalid {prompt_label}: {picked}")
    return picked


def _confirm_delete_action(
    *,
    preview_title: str,
    preview_items: list[tuple[str, str]],
    prompt_text: str,
    yes: bool,
) -> None:
    print_kv(preview_title, preview_items)
    if yes:
        return
    if not typer.confirm(prompt_text, default=False):
        info("Cancelled.")
        raise typer.Exit(0)


def _require_delete_verification(
    *,
    preview_title: str,
    preview_items: list[tuple[str, str]],
    verification_value: str,
    verification_label: str,
) -> None:
    print_kv(preview_title, preview_items)
    typed = typer.prompt(
        f"Type {verification_label} '{verification_value}' to confirm deletion",
        default="",
        show_default=False,
    ).strip()
    if typed != verification_value:
        info("Cancelled.")
        raise typer.Exit(0)


def _format_code_repository_image_delete_preview(image: dict[str, object]) -> list[tuple[str, str]]:
    return [
        ("UID", str(image.get("uid") or "-")),
        ("CodeRepository Repo Hash", str(image.get("code_repository_commit_hash") or "-")),
        ("Base Image", _format_base_image_label(image.get("base_image"))),
        ("Is Ready", str(image.get("is_ready")) if image.get("is_ready") is not None else "-"),
    ]


def _format_resource_release_delete_preview(release: dict[str, object]) -> list[tuple[str, str]]:
    return [
        ("UID", str(release.get("uid") or "-")),
        ("Release Kind", str(release.get("release_kind") or "-")),
        ("Resource", str(release.get("resource") or "-")),
        ("Related Image", _format_related_image_label(release.get("related_image"))),
    ]


def _git_run(
    code_repository_dir: pathlib.Path, args: list[str]
) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["git", "-C", str(code_repository_dir), *args],
        capture_output=True,
        text=True,
    )


def _git_upstream_ref(code_repository_dir: pathlib.Path) -> str | None:
    result = _git_run(
        code_repository_dir, ["rev-parse", "--abbrev-ref", "--symbolic-full-name", "@{upstream}"]
    )
    if result.returncode != 0:
        return None
    upstream = (result.stdout or "").strip()
    return upstream or None


def _get_remote_branch_head_commit(code_repository_dir: pathlib.Path) -> tuple[str, str]:
    upstream = _git_upstream_ref(code_repository_dir)
    if not upstream:
        raise RuntimeError(
            "Current branch has no upstream remote branch. Push with --set-upstream before listing code repository resources."
        )

    result = _git_run(code_repository_dir, ["rev-parse", upstream])
    if result.returncode != 0:
        reason = (result.stderr or result.stdout or "").strip() or "git rev-parse failed"
        raise RuntimeError(f"Could not resolve remote branch head commit: {reason}")

    commit_sha = (result.stdout or "").strip()
    if not commit_sha:
        raise RuntimeError("Remote branch head commit is empty.")
    return upstream, commit_sha


def _format_base_image_label(value) -> str:
    if isinstance(value, dict):
        return str(value.get("title") or value.get("uid") or "-")
    if value is None:
        return "-"
    return str(value)


def _format_related_image_label(value) -> str:
    if isinstance(value, dict):
        return str(value.get("uid") or value.get("title") or "-")
    if value is None:
        return "-"
    return str(value)


def _format_nested_summary(
    value,
    *,
    preferred_fields: tuple[str, ...],
) -> str:
    if isinstance(value, dict):
        for field_name in preferred_fields:
            field_value = value.get(field_name)
            if field_value not in (None, ""):
                return str(field_value)
        return "-"
    if value is None:
        return "-"
    return str(value)


def _format_json_value(value) -> str:
    if value in (None, "", [], {}):
        return "-"
    if isinstance(value, str):
        return value
    try:
        return json.dumps(value, indent=2, sort_keys=True)
    except Exception:
        return str(value)


def _format_job_schedule_summary(task_schedule) -> str:
    if task_schedule is None:
        return "-"

    if not isinstance(task_schedule, dict):
        return str(task_schedule)

    name = str(task_schedule.get("name") or "").strip()
    schedule = task_schedule.get("schedule")
    prefix = f"{name}: " if name else ""

    if isinstance(schedule, dict):
        schedule_type = str(schedule.get("type") or "").strip().lower()
        if schedule_type == "crontab":
            expr = str(schedule.get("expression") or "").strip() or "-"
            return f"{prefix}cron {expr}"
        if schedule_type == "interval":
            every = schedule.get("every")
            period = str(schedule.get("period") or "").strip() or "units"
            if every is not None:
                return f"{prefix}every {every} {period}"
            return f"{prefix}interval"

    task_name = str(task_schedule.get("task") or "").strip()
    if prefix or task_name:
        return f"{prefix}{task_name}".strip() or "-"
    return "-"


def _normalize_python_version_request(spec: str | None) -> str | None:
    if not spec:
        return None
    cleaned = str(spec).strip()
    if not cleaned:
        return None

    normalized = cleaned
    if cleaned == "*":
        normalized = ">=3.13"
    elif cleaned.startswith("^"):
        try:
            lower = Version(cleaned[1:])
        except InvalidVersion:
            return None
        release = lower.release + (0, 0, 0)
        major, minor, patch = release[:3]
        if major:
            upper = f"{major + 1}.0"
        elif minor:
            upper = f"0.{minor + 1}"
        else:
            upper = f"0.0.{patch + 1}"
        normalized = f">={lower},<{upper}"
    elif cleaned.startswith("~") and not cleaned.startswith("~="):
        raw_version = cleaned[1:]
        try:
            lower = Version(raw_version)
        except InvalidVersion:
            return None
        release = lower.release
        if len(release) <= 1:
            upper = f"{release[0] + 1}.0"
        else:
            upper = f"{release[0]}.{release[1] + 1}"
        normalized = f">={lower},<{upper}"
    elif re.fullmatch(r"\d+(?:\.\d+){0,2}(?:\.\*)?", cleaned):
        if cleaned.endswith(".*"):
            normalized = f"=={cleaned}"
        elif cleaned.count(".") < 2:
            normalized = f"=={cleaned}.*"
        else:
            normalized = f"=={cleaned}"

    try:
        SpecifierSet(normalized)
    except InvalidSpecifier:
        return None
    return normalized


def _extract_python_request_from_pyproject_text(pyproject_text: str) -> str | None:
    """Extract and validate the package's Python interpreter request."""

    try:
        import tomllib

        data = tomllib.loads(pyproject_text)
    except Exception:
        data = {}

    candidates: list[str] = []
    if isinstance(data, dict):
        code_repository_data = data.get("project") or {}
        if isinstance(code_repository_data, dict):
            req = code_repository_data.get("requires-python")
            if req:
                candidates.append(str(req))

        tool_data = data.get("tool") or {}
        if isinstance(tool_data, dict):
            poetry_data = tool_data.get("poetry") or {}
            if isinstance(poetry_data, dict):
                deps = poetry_data.get("dependencies") or {}
                if isinstance(deps, dict):
                    py_spec = deps.get("python")
                    if py_spec:
                        candidates.append(str(py_spec))

    for spec in candidates:
        parsed = _normalize_python_version_request(spec)
        if parsed:
            return parsed

    # Fallback regex parsing for partially-invalid TOML or non-standard formatting.
    req_match = re.search(r'(?im)^\s*requires-python\s*=\s*["\']([^"\']+)["\']\s*$', pyproject_text)
    if req_match:
        parsed = _normalize_python_version_request(req_match.group(1))
        if parsed:
            return parsed

    poetry_section = re.search(
        r"(?is)^\s*\[tool\.poetry\.dependencies\]\s*(.*?)(?:^\s*\[|\Z)",
        pyproject_text,
        re.MULTILINE,
    )
    if poetry_section:
        py_match = re.search(
            r'(?im)^\s*python\s*=\s*["\']([^"\']+)["\']\s*$', poetry_section.group(1)
        )
        if py_match:
            return _normalize_python_version_request(py_match.group(1))

    return None


def _venv_python_executable(venv_path: pathlib.Path) -> pathlib.Path | None:
    candidates = (
        venv_path / "Scripts" / "python.exe",
        venv_path / "bin" / "python",
    )
    return next((candidate for candidate in candidates if candidate.is_file()), None)


def _read_venv_python_version(venv_path: pathlib.Path) -> Version | None:
    python_executable = _venv_python_executable(venv_path)
    if python_executable is None:
        return None

    result = subprocess.run(
        [
            str(python_executable),
            "-c",
            "import platform; print(platform.python_version())",
        ],
        capture_output=True,
        text=True,
    )
    if result.returncode != 0:
        return None
    try:
        return Version(result.stdout.strip())
    except InvalidVersion:
        return None


def _python_version_matches_request(version: Version, request: str) -> bool:
    return SpecifierSet(request).contains(version, prereleases=True)


def _resolve_uv_runner() -> tuple[list[str], str] | None:
    uv_bin = shutil.which("uv")
    if uv_bin:
        return [uv_bin], "uv"

    probe = subprocess.run(
        [sys.executable, "-m", "uv", "--version"],
        capture_output=True,
        text=True,
    )
    if probe.returncode == 0:
        return [sys.executable, "-m", "uv"], f"{sys.executable} -m uv"

    return None


def _install_uv() -> tuple[bool, str]:
    attempts = [
        [sys.executable, "-m", "pip", "install", "uv"],
        [sys.executable, "-m", "pip", "install", "--user", "uv"],
    ]
    reasons: list[str] = []
    for cmd in attempts:
        r = subprocess.run(cmd, capture_output=True, text=True)
        if r.returncode == 0:
            return True, ""
        out = (r.stderr or r.stdout or "").strip()
        if out:
            reasons.append(out.splitlines()[-1])
    return False, "; ".join(reasons)


def _code_repository_env_text(backend_url: str) -> str:
    """
    Return the `.env` of a new checkout: the backend endpoint and no credential.

    The session lives in the operating system credential store, and a platform
    runtime receives its credential in its own environment.
    """
    return f"MAINSEQUENCE_ENDPOINT={backend_url}\n"


def _remove_env_credentials(directory: pathlib.Path) -> list[str]:
    """
    Remove credential entries from `directory/.env` and return their names.

    An earlier version, or another tool, may have left tokens there. A tool that
    loads the file would use them instead of the saved session. Values are never
    read out, and a file that cannot be changed is reported and left alone.
    """
    env_path = directory / ".env"
    if not env_path.is_file():
        return []
    try:
        cleaned, removed = cfg.strip_env_credentials(env_path.read_text(encoding="utf-8"))
        if removed:
            env_path.write_text(cleaned, encoding="utf-8")
    except (OSError, UnicodeError) as e:
        warn(f"Could not clean {env_path} ({type(e).__name__}).")
        return []
    return removed


# ---------- top-level commands ----------


@app.command()
def login(
    backend: str | None = typer.Argument(
        None,
        help="Optional backend URL or host[:port], for example 127.0.0.1:8000.",
    ),
    code_repositories_base: str | None = typer.Argument(
        None,
        help="Optional local CodeRepositories base folder, for example mainsequence-dev.",
    ),
    access_token: str | None = typer.Option(None, "--access-token", help="JWT access token."),
    refresh_token: str | None = typer.Option(None, "--refresh-token", help="JWT refresh token."),
    no_open: bool = typer.Option(
        False,
        "--no-open",
        help="Do not auto-open a browser. Print the authorization URL and wait for callback.",
    ),
    mcp: bool = typer.Option(
        False,
        "--mcp",
        help=(
            "Authorize this CLI through the already-authenticated Main Sequence "
            "MCP principal instead of opening a browser."
        ),
    ),
    mcp_timeout_seconds: int = typer.Option(
        300,
        "--mcp-timeout-seconds",
        min=1,
        help="Seconds to wait for the MCP host to authorize the CLI handoff.",
    ),
    backend_option: str | None = typer.Option(
        None,
        "--backend",
        help="Backend URL or host[:port], for example http://127.0.0.1:8000.",
    ),
    code_repositories_base_option: str | None = typer.Option(
        None,
        "--code-repositories-base",
        "--base-folder",
        help="Local CodeRepositories base folder for this terminal session, for example mainsequence-dev.",
    ),
    no_status: bool = typer.Option(
        False,
        "--no-status",
        hidden=True,
        help="Deprecated no-op kept only for backward compatibility.",
    ),
    export: bool = typer.Option(
        False,
        "--export",
        "--export-env",
        help="Print shell export commands for session auth variables.",
    ),
):
    """
    Authenticate to the MainSequence platform.

    Persists auth tokens in the active CLI auth store so subsequent
    CLI invocations can run without re-authentication. Backend/base-folder
    overrides passed to `login` are scoped to the current terminal session.
    When no backend is provided, login uses the currently configured backend.

    Interactive login uses browser-based authentication and finishes with
    standard JWT access/refresh tokens persisted by the CLI.

    When a backend-launched process already has
    `MAINSEQUENCE_AUTH_MODE=runtime_credential`, login exchanges the injected
    runtime credential for a short-lived access token instead of opening the
    browser or persisting CLI JWT tokens. This is not a user branch/runtime
    selection mechanism.

    Parameters
    ----------
    backend:
        Optional positional backend override for backward compatibility.
    code_repositories_base:
        Optional positional CodeRepositories base folder.
    access_token:
        JWT access token for manual token import.
    refresh_token:
        JWT refresh token for manual token import.
    no_open:
        If True, do not auto-open a browser. The CLI prints the auth URL.
    mcp:
        If True, use a backend-issued handoff approved by auth.cli_authorize.
    mcp_timeout_seconds:
        Maximum time to wait for the MCP authorization handoff.
    backend_option:
        Backend override for this terminal session.
    code_repositories_base_option:
        CodeRepositories base-folder override for this terminal session.
    export:
        If True, print shell export lines for auth variables.

    Examples
    --------
    ```bash
    mainsequence login
    mainsequence login 127.0.0.1:8000 mainsequence-dev
    mainsequence login --no-open
    mainsequence login --mcp
    mainsequence login --access-token "$TOKEN" --refresh-token "$REFRESH"
    mainsequence login --access-token "$TOKEN" --refresh-token "$REFRESH" --backend http://127.0.0.1:8000 --code-repositories-base mainsequence-dev
    mainsequence login --export
    ```
    """
    using_jwt = bool((access_token or "").strip() or (refresh_token or "").strip())
    using_runtime_credential = _runtime_credential_mode_enabled()

    if using_runtime_credential and using_jwt:
        error("Runtime credential login cannot be combined with --access-token/--refresh-token.")
        raise typer.Exit(1)
    if using_runtime_credential and mcp:
        error(
            "MCP handoff login cannot be used when "
            "MAINSEQUENCE_AUTH_MODE=runtime_credential. Run `mainsequence login` instead."
        )
        raise typer.Exit(1)

    if mcp and using_jwt:
        error("MCP handoff login cannot be combined with --access-token/--refresh-token.")
        raise typer.Exit(1)
    if mcp and export:
        error("MCP handoff login cannot be combined with --export.")
        raise typer.Exit(1)

    if using_runtime_credential and no_open:
        warn("--no-open is ignored when MAINSEQUENCE_AUTH_MODE=runtime_credential.")
    if mcp and no_open:
        warn("--no-open is ignored during MCP handoff login.")

    if not using_jwt and backend and "@" in backend:
        error(
            "Email/password CLI login was removed. Use `mainsequence login` for browser login "
            "or use --access-token/--refresh-token for manual JWT import."
        )
        raise typer.Exit(1)

    if backend and backend_option:
        if cfg.normalize_backend_url(backend) != cfg.normalize_backend_url(backend_option):
            error("Pass backend either positionally or with --backend, not both.")
            raise typer.Exit(1)
    explicit_backend_input = backend_option if backend_option is not None else backend
    current_backend = cfg.backend_url()
    effective_backend_input = (
        explicit_backend_input if explicit_backend_input is not None else current_backend
    )

    if code_repositories_base and code_repositories_base_option:
        if cfg.normalize_mainsequence_path(
            code_repositories_base
        ) != cfg.normalize_mainsequence_path(code_repositories_base_option):
            error(
                "Pass the CodeRepositories base either positionally or with "
                "--code-repositories-base/--base-folder, not both."
            )
            raise typer.Exit(1)
    effective_code_repositories_base_input = (
        code_repositories_base_option
        if code_repositories_base_option is not None
        else code_repositories_base
    )

    if using_jwt:
        if not (access_token or "").strip() or not (refresh_token or "").strip():
            error("JWT login requires both --access-token and --refresh-token.")
            raise typer.Exit(1)
    elif access_token is not None or refresh_token is not None:
        error("JWT login requires both --access-token and --refresh-token.")
        raise typer.Exit(1)

    normalized_backend = cfg.normalize_backend_url(effective_backend_input)

    if explicit_backend_input is not None and normalized_backend != current_backend:
        if not effective_code_repositories_base_input:
            error(
                "When using a different backend, you must also specify a "
                "CodeRepositories base folder."
            )
            raise typer.Exit(1)

    previous_backend_override = os.environ.get("MAINSEQUENCE_ENDPOINT")
    os.environ["MAINSEQUENCE_ENDPOINT"] = normalized_backend

    try:
        if using_runtime_credential:
            access = _exchange_runtime_credential_for_cli_login(normalized_backend)
            persisted = cfg.save_tokens("", access, "")
            res = {
                "username": "",
                "backend": normalized_backend,
                "access": access,
                "refresh": "",
                "persisted": bool(persisted),
                "auth_mode": "runtime_credential",
            }
        elif using_jwt:
            os.environ.pop(cfg.ENV_USERNAME, None)
            os.environ.pop(cfg.LEGACY_ENV_USERNAME, None)
            persisted = cfg.save_tokens(
                "", (access_token or "").strip(), (refresh_token or "").strip()
            )
            res = {
                "username": "",
                "backend": normalized_backend,
                "access": (access_token or "").strip(),
                "refresh": (refresh_token or "").strip(),
                "persisted": bool(persisted),
                "auth_mode": "jwt",
            }
        elif mcp:

            def _emit_mcp_handoff(handoff: dict) -> None:
                tool_call = {
                    "tool": handoff["mcp_tool"],
                    "arguments": handoff["mcp_arguments"],
                }
                info("Authorize this CLI from the connected Main Sequence MCP session:")
                typer.echo(json.dumps(tool_call, separators=(",", ":")))

            flow = login_via_mcp_handoff(
                timeout_seconds=mcp_timeout_seconds,
                on_handoff=_emit_mcp_handoff,
            )
            access = (flow.get("access") or "").strip()
            refresh = (flow.get("refresh") or "").strip()
            if not access or not refresh:
                raise ApiError("MCP handoff login did not return access and refresh tokens.")

            persisted = cfg.save_tokens("", access, refresh)
            user_payload = flow.get("user")
            username = ""
            if isinstance(user_payload, dict):
                username = str(user_payload.get("username") or "").strip()
            if not username:
                profile = get_current_user_profile()
                if isinstance(profile, dict):
                    username = (profile.get("username") or "").strip()
            if username:
                persisted = bool(cfg.save_tokens(username, access, refresh) and persisted)

            res = {
                "username": username,
                "backend": normalized_backend,
                "access": access,
                "refresh": refresh,
                "persisted": bool(persisted),
                "auth_mode": "jwt",
            }
        else:

            def _emit_auth_url(url: str) -> None:
                info(f"Open this URL to authenticate: {url}")

            flow = login_via_browser(
                no_open=no_open,
                on_authorize_url=_emit_auth_url if no_open else None,
            )
            access = (flow.get("access") or "").strip()
            refresh = (flow.get("refresh") or "").strip()
            if not access or not refresh:
                raise ApiError("Browser login did not return access and refresh tokens.")

            persisted = cfg.save_tokens("", access, refresh)
            username = ""
            profile = get_current_user_profile()
            if isinstance(profile, dict):
                username = (profile.get("username") or "").strip()
            if username:
                persisted = bool(cfg.save_tokens(username, access, refresh) and persisted)

            res = {
                "username": username,
                "backend": normalized_backend,
                "access": access,
                "refresh": refresh,
                "persisted": bool(persisted),
                "auth_mode": "jwt",
            }
    except BrowserAuthError as e:
        login_kind = "MCP handoff" if mcp else "Browser"
        error(f"{login_kind} login failed: {e}")
        raise typer.Exit(1) from e
    except ApiError as e:
        error(f"Login failed: {e}")
        raise typer.Exit(1) from e
    except (requests.exceptions.ConnectionError, requests.exceptions.Timeout) as e:
        # Never echo the exception: a transport error can carry request details.
        error(f"The backend at {normalized_backend} could not be reached ({type(e).__name__}).")
        raise typer.Exit(1) from e
    finally:
        if previous_backend_override is None:
            os.environ.pop("MAINSEQUENCE_ENDPOINT", None)
        else:
            os.environ["MAINSEQUENCE_ENDPOINT"] = previous_backend_override

    cfg.set_session_overrides(
        backend_url=normalized_backend,
        mainsequence_path=effective_code_repositories_base_input,
    )

    if export:
        access = (res.get("access") or "").replace('"', '\\"')
        refresh = (res.get("refresh") or "").replace('"', '\\"')
        username = (res.get("username") or "").replace('"', '\\"')
        auth_mode = (res.get("auth_mode") or "").replace('"', '\\"')
        if auth_mode:
            typer.echo(f'export MAINSEQUENCE_AUTH_MODE="{auth_mode}"')
        typer.echo(f'export MAINSEQUENCE_ACCESS_TOKEN="{access}"')
        if refresh:
            typer.echo(f'export MAINSEQUENCE_REFRESH_TOKEN="{refresh}"')
        if username:
            typer.echo(f'export MAINSEQUENCE_USERNAME="{username}"')
        return

    cfg_obj = cfg.get_config()
    base = cfg_obj["mainsequence_path"]
    typer.echo(_mainsequence_ascii_banner())
    typer.echo("MAIN SEQUENCE")
    if res.get("username"):
        success(f"Signed in as {res['username']} (Backend: {res['backend']})")
    elif res.get("auth_mode") == "runtime_credential":
        success(f"Signed in with runtime credential (Backend: {res['backend']})")
    else:
        success(f"Signed in with JWT tokens (Backend: {res['backend']})")
    info(f"CodeRepositories base folder: {base}")
    auth_store_label = cfg.auth_persistence_label()
    if res.get("auth_mode") == "runtime_credential":
        info(
            f"Runtime credential access token is persisted in {auth_store_label}; no CLI JWT refresh token exists."
        )
        info(
            "When the access token expires, CLI will re-exchange the runtime credential automatically."
        )
    elif res.get("persisted", True):
        info(f"Auth tokens are persisted in {auth_store_label} for subsequent CLI commands.")
    else:
        warn(
            f"Could not persist auth tokens in {auth_store_label}. Use --export for shell-based auth."
        )


@app.command("logout")
def logout(
    export: bool = typer.Option(
        False,
        "--export",
        "--export-env",
        help="Print shell unset commands for session auth variables.",
    ),
):
    """
    Log out by clearing stored/session authentication state.

    Parameters
    ----------
    export:
        If True, print shell `unset` lines for auth variables.

    Examples
    --------
    ```bash
    mainsequence logout
    mainsequence logout --export
    ```
    """
    backend_logout_result = {
        "attempted": False,
        "revoked": False,
        "method": "local_only",
        "detail": "",
    }
    try:
        backend_logout_result = logout_cli_session()
    except Exception as exc:
        backend_logout_result = {
            "attempted": True,
            "revoked": False,
            "method": "error",
            "detail": str(exc),
        }

    ok = cfg.clear_tokens()
    cfg.clear_session_overrides()
    if export:
        typer.echo("unset MAINSEQUENCE_ACCESS_TOKEN")
        typer.echo("unset MAINSEQUENCE_REFRESH_TOKEN")
        typer.echo("unset MAINSEQUENCE_USERNAME")
        typer.echo("unset MAIN_SEQUENCE_USER_TOKEN")
        typer.echo("unset MAIN_SEQUENCE_REFRESH_TOKEN")
        typer.echo("unset MAIN_SEQUENCE_USERNAME")
        return

    if ok:
        if backend_logout_result.get("revoked"):
            success("Signed out (backend session revoked, local tokens cleared).")
        elif backend_logout_result.get("attempted"):
            warn(
                "Signed out locally, but backend session revoke could not be confirmed."
                + (
                    f" Detail: {backend_logout_result.get('detail')}"
                    if backend_logout_result.get("detail")
                    else ""
                )
            )
        else:
            success("Signed out (session tokens cleared).")
    else:
        warn("Signed out, but some session auth variables could not be cleared.")


@app.command("doctor")
def doctor():
    """
    Print a diagnostics report for the CLI environment.

    The report includes config paths, backend URL, auth visibility, and
    external tool availability.

    Examples
    --------
    ```bash
    mainsequence doctor
    ```
    """
    run_doctor()


AUTH_EXIT_NOT_LOGGED_IN = 1
AUTH_EXIT_NO_CREDENTIAL_STORE = 3


def _format_epoch(value: int | None) -> str:
    if value is None:
        return "-"
    return datetime.datetime.fromtimestamp(value, datetime.UTC).strftime("%Y-%m-%d %H:%M UTC")


def _exit_without_session(exc: Exception) -> NoReturn:
    """
    Say why there is no usable session, and exit with the matching code.
    """
    from mainsequence import bootstrap

    if not isinstance(exc, NotLoggedIn):
        # Never echo the exception: a transport error can carry request details.
        error(f"The session could not be renewed ({type(exc).__name__}).")
        raise typer.Exit(AUTH_EXIT_NOT_LOGGED_IN) from exc
    if bootstrap.credential_source() is None and not cfg.secure_store_available():
        error(
            "No credential store is available on this machine, and the environment "
            "carries no credentials. Log in for this shell with: "
            'eval "$(mainsequence login --export)"'
        )
        raise typer.Exit(AUTH_EXIT_NO_CREDENTIAL_STORE) from exc
    store_error = cfg.store_read_error()
    if store_error:
        error(f"The saved session could not be read. {store_error} Run: mainsequence login")
    else:
        error("Not logged in. Run: mainsequence login")
    raise typer.Exit(AUTH_EXIT_NOT_LOGGED_IN) from exc


@app.command("refresh-token")
@app.command("refresh_token", hidden=True)
def refresh_saved_session():
    """
    Renew the saved session and say whether it works.

    The session is one record per backend in the operating system credential
    store, and no CodeRepository holds a copy of it. This command renews the
    access token from the refresh token, or from the runtime credential of a
    platform runtime, saves it, and reports the session. It prints no token
    value, asks nothing and opens no browser.

    When the current directory has a `.env` with credential entries that an
    earlier version or another tool left there, they are removed and named:
    a tool that loads that file would use them instead of the saved session.

    With the global `--json` flag the output is the session report of
    `mainsequence auth status` plus `removed_env_entries`.

    Exit codes: 0 when the session was renewed; 1 when there is no session, the
    credential store could not be read, or the backend refused the session (run
    `mainsequence login`); 3 when this machine has no credential store and the
    environment carries no credentials.

    Examples
    --------
    ```bash
    mainsequence refresh-token
    mainsequence refresh-token --json
    ```
    """
    removed = _remove_env_credentials(pathlib.Path.cwd())

    try:
        refresh_access()
    except Exception as e:
        if removed and not _json_output_enabled():
            info(f"Removed credential entries from ./.env: {', '.join(removed)}")
        _exit_without_session(e)

    report = cfg.session_report()
    report["removed_env_entries"] = removed
    if _emit_json(report):
        return
    if removed:
        info(f"Removed credential entries from ./.env: {', '.join(removed)}")
    who = f" for {report['username']}" if report["username"] else ""
    until = (
        f", valid until {_format_epoch(report['session_expires_at'])}"
        if report["session_expires_at"] is not None
        else ""
    )
    success(f"Session renewed{who} on {report['endpoint']}{until}.")


@auth.command("token")
def auth_token():
    """
    Print a short-lived access token for another local tool.

    The token comes from the session this process would use: credentials set in
    the environment, otherwise the saved CLI session. It is renewed first when
    it would expire within a minute. The refresh token is never printed, nothing
    is asked and no browser is opened: without a usable session the command
    fails.

    With the global `--json` flag the output is one object with `endpoint`,
    `access_token`, `token_type` and `expires_at` (epoch seconds, or null when
    the token carries no expiry). Without it, the access token alone is printed.

    Exit codes: 0 on success; 1 when there is no session, the credential store
    could not be read, or the backend did not renew the session (run
    `mainsequence login`); 3 when this machine has no credential store and the
    environment carries no credentials.

    Examples
    --------
    ```bash
    mainsequence auth token --json
    curl -H "Authorization: Bearer $(mainsequence auth token)" "$MAINSEQUENCE_ENDPOINT/api/v1/users/me/"
    ```
    """
    try:
        access, expires_at = current_access_token()
    except Exception as e:
        _exit_without_session(e)

    payload = {
        "endpoint": cfg.backend_url(),
        "access_token": access,
        "token_type": "Bearer",
        "expires_at": expires_at,
    }
    if _emit_json(payload):
        return
    typer.echo(access)


@auth.command("status")
def auth_status(
    check: bool = typer.Option(
        False,
        "--check",
        help="Also ask the backend whether it accepts the session.",
    ),
):
    """
    Report the session other local tools would use. No token value is printed.

    Without `--check` the answer comes from the tokens' own expiry and needs no
    network. With `--check` the backend is asked as well.

    Exit codes: 0 when a usable session exists, 1 when it does not.

    Examples
    --------
    ```bash
    mainsequence auth status
    mainsequence auth status --check --json
    ```
    """
    report = cfg.session_report()
    if check and report["authenticated"]:
        report["checked_with_backend"] = True
        try:
            profile = get_current_user_profile()
        except Exception:
            profile = None
        username = str((profile or {}).get("username") or "").strip()
        report["authenticated"] = bool(username)
        if username:
            report["username"] = username

    if not _emit_json(report):
        rows = [
            ("Backend", report["endpoint"]),
            ("Authenticated", "yes" if report["authenticated"] else "no"),
            ("Checked with backend", "yes" if report["checked_with_backend"] else "no"),
            ("Auth mode", report["auth_mode"]),
            ("User", report["username"] or "-"),
            ("Credentials from", report["source"] or "-"),
            ("Auth storage", report["storage"]),
            ("Session expires", _format_epoch(report["session_expires_at"])),
            ("Access token expires", _format_epoch(report["access_expires_at"])),
        ]
        if report["store_error"]:
            # A store that cannot be read looks like a machine that is not logged in.
            rows.append(("Credential store error", report["store_error"]))
        print_kv("MainSequence session", rows)
    if not report["authenticated"]:
        raise typer.Exit(AUTH_EXIT_NOT_LOGGED_IN)


@app.command("user")
def user_show():
    """
    Show the authenticated MainSequence user.

    Uses SDK client `User.get_authenticated_user_details()` as the single source of truth.

    Examples
    --------
    ```bash
    mainsequence user
    ```
    """
    try:
        user = get_logged_user_details()
    except NotLoggedIn as e:
        error("Not logged in. Run: mainsequence login")
        raise typer.Exit(1) from e
    except ApiError as e:
        error(str(e))
        raise typer.Exit(1) from e

    if _emit_json(user):
        return

    organization = user.get("organization")
    if isinstance(organization, dict):
        organization_name = str(organization.get("name") or organization.get("uid") or "-")
    else:
        organization_name = str(organization or "-")

    print_kv(
        "MainSequence User",
        [
            ("UID", str(user.get("uid") or "-")),
            ("Username", str(user.get("username") or "-")),
            ("Email", str(user.get("email") or "-")),
            ("Organization", organization_name),
            ("Active", str(user.get("is_active") if user.get("is_active") is not None else "-")),
            (
                "Verified",
                str(user.get("is_verified") if user.get("is_verified") is not None else "-"),
            ),
            (
                "MFA Enabled",
                str(user.get("mfa_enabled") if user.get("mfa_enabled") is not None else "-"),
            ),
            ("Date Joined", str(user.get("date_joined") or "-")),
            ("Last Login", str(user.get("last_login") or "-")),
        ],
    )


@organization.command("github-organizations")
def organization_github_organizations_cmd():
    """
    List GitHub organizations available to the authenticated user.

    Examples
    --------
    ```bash
    mainsequence organization github-organizations
    mainsequence organization github-organizations --json
    ```
    """
    _require_login()

    try:
        organizations = list_github_organizations()
    except ApiError as e:
        error(f"GitHub organizations fetch failed: {e}")
        raise typer.Exit(1) from e

    if _emit_json(organizations):
        return

    if organizations:
        print_table(
            "GitHub Organizations",
            ["UID", "Name", "Login"],
            [
                [
                    str(org.get("uid") or "-"),
                    str(org.get("display_name") or "-"),
                    str(org.get("login") or "-"),
                ]
                for org in organizations
            ],
        )
    else:
        info("No GitHub organizations available.")
    info(f"Total GitHub organizations: {len(organizations)}")


def _organization_teams_list_impl(
    *,
    timeout: int | None,
    filter_entries: list[str] | None,
    show_filters: bool,
) -> None:
    filters = _resolve_cli_list_filters(
        model_ref=TEAM_MODEL_REF,
        filter_entries=filter_entries,
        show_filters=show_filters,
        command_label="Organization Teams",
    )
    _require_login()

    try:
        teams_payload = list_organization_teams(timeout=timeout, filters=filters)
    except ApiError as e:
        error(f"Organization teams fetch failed: {e}")
        raise typer.Exit(1) from e

    if _emit_json(teams_payload):
        return

    rows: list[list[str]] = []
    for team in teams_payload:
        member_count = team.get("member_count")
        if member_count in (None, ""):
            members = team.get("members")
            member_count = len(members) if isinstance(members, list) else "-"
        rows.append(
            [
                str(team.get("uid") or "-"),
                str(team.get("name") or "-"),
                str(team.get("description") or "-"),
                str(member_count),
                str(team.get("is_active")) if team.get("is_active") is not None else "-",
            ]
        )

    if rows:
        print_table("Organization Teams", ["UID", "Name", "Description", "Members", "Active"], rows)
    else:
        info("No organization teams.")
    info(f"Total organization teams: {len(teams_payload)}")


def _organization_teams_create_impl(
    *,
    name: str | None,
    description: str | None,
    timeout: int | None,
) -> None:
    _require_login()

    team_name = (name or "").strip() or typer.prompt("Team name").strip()
    if not team_name:
        error("Team name is required.")
        raise typer.Exit(1)

    team_description = description
    if team_description is None:
        team_description = typer.prompt("Team description", default="", show_default=False)

    try:
        created = create_organization_team(
            name=team_name,
            description=team_description or "",
            timeout=timeout,
        )
    except ApiError as e:
        error(f"Organization team creation failed: {e}")
        raise typer.Exit(1) from e

    if _emit_json(created):
        return

    success(f"Organization team created: {team_name}")
    info("You are its owner and its first member.")
    print_kv("Created Team", _format_team_preview(created))


def _organization_teams_edit_impl(
    *,
    team_uid: str,
    name: str | None,
    description: str | None,
    is_active: bool | None,
    timeout: int | None,
) -> None:
    _require_login()

    try:
        current = get_organization_team(team_uid, timeout=timeout)
    except ApiError as e:
        error(f"Organization team fetch failed: {e}")
        raise typer.Exit(1) from e

    next_name = name
    next_description = description
    next_active = is_active

    if next_name is None and next_description is None and next_active is None:
        next_name = typer.prompt(
            "Team name", default=str(current.get("name") or ""), show_default=True
        ).strip()
        next_description = typer.prompt(
            "Team description",
            default=str(current.get("description") or ""),
            show_default=True,
        )
        current_active = (
            bool(current.get("is_active")) if current.get("is_active") is not None else True
        )
        next_active = typer.confirm("Team is active?", default=current_active)

    try:
        updated = update_organization_team(
            team_uid,
            name=next_name,
            description=next_description,
            is_active=next_active,
            timeout=timeout,
        )
    except ApiError as e:
        error(f"Organization team update failed: {e}")
        raise typer.Exit(1) from e

    if _emit_json(updated):
        return

    success(f"Organization team updated: uid={team_uid}")
    print_kv("Updated Team", _format_team_preview(updated))


def _organization_teams_delete_impl(
    *,
    team_uid: str,
    timeout: int | None,
) -> None:
    _require_login()

    try:
        team = get_organization_team(team_uid, timeout=timeout)
    except ApiError as e:
        error(f"Organization team fetch failed: {e}")
        raise typer.Exit(1) from e

    verification_value = str(team.get("name") or team.get("uid") or team_uid)
    _require_delete_verification(
        preview_title="Organization Team Delete Preview",
        preview_items=_format_team_preview(team),
        verification_value=verification_value,
        verification_label="team name" if team.get("name") else "team UID",
    )

    try:
        deleted = delete_organization_team(team_uid, timeout=timeout)
    except ApiError as e:
        error(f"Organization team deletion failed: {e}")
        raise typer.Exit(1) from e

    if _emit_json(deleted):
        return

    success(f"Organization team deleted: uid={team_uid}")
    print_kv("Deleted Team", _format_team_preview(deleted))


@organization_teams_group.command("list")
def organization_teams_list_cmd(
    timeout: int | None = typer.Option(None, "--timeout", help="Request timeout in seconds"),
    filter_entries: list[str] | None = typer.Option(None, "--filter", help=LIST_FILTER_OPTION_HELP),
    show_filters: bool = typer.Option(
        False, "--show-filters", help="Show supported list filters and exit."
    ),
):
    """
    List organization teams visible to the authenticated user.
    """
    _organization_teams_list_impl(
        timeout=timeout,
        filter_entries=filter_entries,
        show_filters=show_filters,
    )


@organization_teams_group.command("create")
def organization_teams_create_cmd(
    name: str | None = typer.Argument(None, help="Team name."),
    description: str | None = typer.Option(
        None, "--description", help="Optional team description."
    ),
    timeout: int | None = typer.Option(None, "--timeout", help="Request timeout in seconds"),
):
    """
    Create one organization team.

    Any person can create a team. You become its owner and its first member.

    Examples
    --------
    ```bash
    mainsequence organization teams create Research --description "Model validation"
    ```
    """
    _organization_teams_create_impl(name=name, description=description, timeout=timeout)


@organization_teams_group.command("edit")
def organization_teams_edit_cmd(
    team_uid: str = pydantic_argument(TEAM_MODEL_REF, "uid", ..., help="Team UID."),
    name: str | None = typer.Option(None, "--name", help="New team name."),
    description: str | None = typer.Option(None, "--description", help="New team description."),
    is_active: bool | None = typer.Option(None, "--active/--inactive", help="Set active status."),
    timeout: int | None = typer.Option(None, "--timeout", help="Request timeout in seconds"),
):
    """
    Edit one organization team.
    """
    _organization_teams_edit_impl(
        team_uid=team_uid,
        name=name,
        description=description,
        is_active=is_active,
        timeout=timeout,
    )


@organization_teams_group.command("delete")
def organization_teams_delete_cmd(
    team_uid: str = pydantic_argument(TEAM_MODEL_REF, "uid", ..., help="Team UID."),
    timeout: int | None = typer.Option(None, "--timeout", help="Request timeout in seconds"),
):
    """
    Delete one organization team.
    """
    _organization_teams_delete_impl(team_uid=team_uid, timeout=timeout)


def _format_team_member(member: dict[str, object]) -> list[tuple[str, str]]:
    return [
        ("UID", str(member.get("uid") or "-")),
        ("Kind", str(member.get("member_kind") or "-")),
        ("Username", str(member.get("username") or "-")),
        ("Email", str(member.get("email") or "-")),
        ("Name", _render_user_name(member)),
    ]


def _format_access_principal(principal: object) -> str:
    if not isinstance(principal, dict):
        return "-"
    uid = str(principal.get("uid") or "-")
    if principal.get("type") == "team":
        return f"Team {principal.get('name') or uid}"
    if principal.get("identity_type") == "workload":
        return f"Workload {principal.get('name') or uid}"
    return str(principal.get("email") or principal.get("name") or uid)


def _format_access_binding(binding: dict[str, object]) -> list[tuple[str, str]]:
    policy = binding.get("policy") if isinstance(binding.get("policy"), dict) else {}
    principal = binding.get("principal") if isinstance(binding.get("principal"), dict) else {}
    granted_by = binding.get("granted_by") if isinstance(binding.get("granted_by"), dict) else {}
    return [
        ("Binding UID", str(binding.get("uid") or "-")),
        ("Policy", str(policy.get("id") or "-")),
        ("Label", str(policy.get("label") or "-")),
        ("Principal", _format_access_principal(principal)),
        ("Principal UID", str(principal.get("uid") or "-")),
        ("Source", str(binding.get("source") or "-")),
        ("Granted by", str(granted_by.get("email") or granted_by.get("uid") or "-")),
    ]


def _format_computed_access_holder(row: dict[str, object]) -> str:
    """Who a computed access row is about: an inherited row also names its holder."""
    detail = str(row.get("detail") or "-")
    if not isinstance(row.get("principal"), dict):
        return detail
    return f"{_format_access_principal(row.get('principal'))} ({detail})"


def _format_access_explanation_path(path: dict[str, object]) -> str:
    if path.get("team_uid"):
        return f"team {path.get('team_uid')}, binding {path.get('binding_uid') or '-'}"
    if path.get("binding_uid"):
        return f"binding {path.get('binding_uid')}"
    if path.get("relation"):
        return f"{path.get('parent_policy') or '-'} on its {path.get('relation')}"
    return str(path.get("detail") or "-")


def _organization_team_members_list_impl(*, team_uid: str, timeout: int | None) -> None:
    _require_login()

    try:
        members = list_organization_team_members(team_uid, timeout=timeout)
    except ApiError as e:
        error(f"Team members fetch failed: {e}")
        raise typer.Exit(1) from e

    if _emit_json(members):
        return

    rows = [
        [
            str(member.get("uid") or "-"),
            str(member.get("member_kind") or "-"),
            str(member.get("email") or "-"),
            _render_user_name(member),
        ]
        for member in members
    ]
    if rows:
        print_table("Team Members", ["UID", "Kind", "Email", "Name"], rows)
    else:
        info("No team members.")
    info(f"Total team members: {len(members)}")


def _organization_team_members_add_impl(
    *,
    team_uid: str,
    user_uid: str | uuid.UUID,
    timeout: int | None,
) -> None:
    _require_login()

    try:
        member = add_organization_team_member(team_uid, str(user_uid), timeout=timeout)
    except ApiError as e:
        error(f"Team member addition failed: {e}")
        raise typer.Exit(1) from e

    if _emit_json(member):
        return

    who = str(member.get("email") or member.get("uid") or user_uid)
    success(f"{who} is a member of team {team_uid}.")
    print_kv("Team Member", _format_team_member(member))


def _organization_team_members_remove_impl(
    *,
    team_uid: str,
    user_uid: str | uuid.UUID,
    timeout: int | None,
) -> None:
    _require_login()

    try:
        remove_organization_team_member(team_uid, str(user_uid), timeout=timeout)
    except ApiError as e:
        error(f"Team member removal failed: {e}")
        raise typer.Exit(1) from e

    if _emit_json({"team_uid": str(team_uid), "user_uid": str(user_uid), "removed": True}):
        return

    success(f"Removed {user_uid} from team {team_uid}.")


def _organization_teams_leave_impl(*, team_uid: str, timeout: int | None) -> None:
    _require_login()

    try:
        leave_organization_team(team_uid, timeout=timeout)
    except ApiError as e:
        error(f"Leaving the team failed: {e}")
        raise typer.Exit(1) from e

    if _emit_json({"team_uid": str(team_uid), "left": True}):
        return

    success(f"You left team {team_uid}.")


def _object_access_noun(object_label: str) -> str:
    """Name the object in a sentence: `Team` is "team", `CodeRepository` "code repository"."""
    return re.sub(r"(?<=[a-z0-9])(?=[A-Z])", " ", object_label).lower()


def _object_access_list_impl(
    *,
    fetch_fn,
    object_label: str,
    object_uid: str,
    timeout: int | None,
) -> None:
    _require_login()

    try:
        listing = fetch_fn(object_uid, timeout=timeout)
    except ApiError as e:
        error(f"{object_label} access fetch failed: {e}")
        raise typer.Exit(1) from e

    if _emit_json(listing):
        return

    bindings = listing.get("bindings") if isinstance(listing.get("bindings"), list) else []
    computed = listing.get("computed") if isinstance(listing.get("computed"), list) else []

    rows = []
    for binding in bindings:
        policy = binding.get("policy") if isinstance(binding.get("policy"), dict) else {}
        rows.append(
            [
                str(binding.get("uid") or "-"),
                str(policy.get("id") or "-"),
                _format_access_principal(binding.get("principal")),
                str(binding.get("source") or "-"),
            ]
        )
    if rows:
        print_table(
            f"{object_label} Policies", ["Binding UID", "Policy", "Principal", "Source"], rows
        )
    else:
        info(f"No policies are attached to this {_object_access_noun(object_label)}.")

    # Only the Organization admin row stands for every action when it names no
    # policy; a row such as the managers of a creating workload says it in words.
    computed_rows = [
        [
            str(row.get("source") or "-"),
            str(row.get("policy") or ("every action" if row.get("source") == "role" else "-")),
            _format_computed_access_holder(row),
        ]
        for row in computed
    ]
    if computed_rows:
        print_table("Computed Access", ["Source", "Policy", "Who"], computed_rows)
    info(f"Total policy bindings: {len(bindings)}")


def _object_access_grant_impl(
    *,
    attach_fn,
    object_label: str,
    object_uid: str,
    policy: str,
    user_uid: uuid.UUID | None,
    principal_team_uid: uuid.UUID | None,
    timeout: int | None,
) -> None:
    if (user_uid is None) == (principal_team_uid is None):
        error("Pass exactly one of --user or --team.")
        raise typer.Exit(1)
    _require_login()

    principal_type = "user" if user_uid is not None else "team"
    principal_uid = str(user_uid if user_uid is not None else principal_team_uid)
    try:
        binding = attach_fn(
            object_uid,
            policy=policy,
            principal_type=principal_type,
            principal_uid=principal_uid,
            timeout=timeout,
        )
    except ApiError as e:
        error(f"{object_label} access grant failed: {e}")
        raise typer.Exit(1) from e

    if _emit_json(binding):
        return

    details = _format_access_binding(binding)
    labels = dict(details)
    success(
        f"Attached {labels['Policy']} to {labels['Principal']} "
        f"on {_object_access_noun(object_label)} {object_uid}."
    )
    print_kv("Access Binding", details)


def _object_access_revoke_impl(
    *,
    detach_fn,
    object_label: str,
    object_uid: str,
    binding_uid: str | uuid.UUID,
    timeout: int | None,
) -> None:
    _require_login()

    try:
        detach_fn(object_uid, str(binding_uid), timeout=timeout)
    except ApiError as e:
        error(f"{object_label} access revoke failed: {e}")
        raise typer.Exit(1) from e

    detached = {
        f"{_object_access_noun(object_label).replace(' ', '_')}_uid": str(object_uid),
        "binding_uid": str(binding_uid),
        "detached": True,
    }
    if _emit_json(detached):
        return

    success(
        f"Detached binding {binding_uid} from {_object_access_noun(object_label)} {object_uid}."
    )


def _object_access_explain_impl(
    *,
    explain_fn,
    object_label: str,
    object_uid: str,
    action: str,
    user_uid: uuid.UUID | None,
    timeout: int | None,
) -> None:
    _require_login()

    try:
        explanation = explain_fn(
            object_uid,
            action=action,
            principal_uid=str(user_uid) if user_uid is not None else None,
            timeout=timeout,
        )
    except ApiError as e:
        error(f"{object_label} access explanation failed: {e}")
        raise typer.Exit(1) from e

    if _emit_json(explanation):
        return

    granting = explanation.get("granting_policies")
    print_kv(
        "Access Explanation",
        [
            ("Action", str(explanation.get("action") or action)),
            ("Allowed", "yes" if explanation.get("allowed") else "no"),
            ("In scope", "yes" if explanation.get("in_scope") else "no"),
            ("Blocked by a platform rule", "yes" if explanation.get("blocked_by_rule") else "no"),
            (
                "Policies that give it",
                (
                    ", ".join(str(item) for item in granting)
                    if isinstance(granting, list) and granting
                    else "-"
                ),
            ),
        ],
    )
    paths = explanation.get("paths") if isinstance(explanation.get("paths"), list) else []
    rows = [
        [
            str(path.get("source") or "-"),
            str(path.get("policy") or "-"),
            _format_access_explanation_path(path),
        ]
        for path in paths
        if isinstance(path, dict)
    ]
    if rows:
        print_table("What Gives It", ["Source", "Policy", "Through"], rows)
    elif not explanation.get("allowed"):
        info("Nothing gives this action.")


@organization_teams_group.command("leave")
def organization_teams_leave_cmd(
    team_uid: str = pydantic_argument(TEAM_MODEL_REF, "uid", ..., help="Team UID."),
    timeout: int | None = typer.Option(None, "--timeout", help="Request timeout in seconds"),
):
    """
    Leave one team: you stop being a member.

    Policies you hold on the team itself, such as owner, are not membership and stay.

    Examples
    --------
    ```bash
    mainsequence organization teams leave <TEAM_UID>
    ```
    """
    _organization_teams_leave_impl(team_uid=team_uid, timeout=timeout)


@organization_team_members_group.command("list")
def organization_team_members_list_cmd(
    team_uid: str = pydantic_argument(TEAM_MODEL_REF, "uid", ..., help="Team UID."),
    timeout: int | None = typer.Option(None, "--timeout", help="Request timeout in seconds"),
):
    """
    List one team's members, people first and then workload identities.

    Examples
    --------
    ```bash
    mainsequence organization teams members list <TEAM_UID>
    mainsequence organization teams members list <TEAM_UID> --json
    ```
    """
    _organization_team_members_list_impl(team_uid=team_uid, timeout=timeout)


@organization_team_members_group.command("add")
def organization_team_members_add_cmd(
    team_uid: str = pydantic_argument(TEAM_MODEL_REF, "uid", ..., help="Team UID."),
    user_uid: uuid.UUID = typer.Argument(
        ..., help="UID of the person or workload identity to add."
    ),
    timeout: int | None = typer.Option(None, "--timeout", help="Request timeout in seconds"),
):
    """
    Add a person or a workload identity to one team.

    Adding someone who already is a member changes nothing. It needs the team's
    add_member action.

    Examples
    --------
    ```bash
    mainsequence organization teams members add <TEAM_UID> <USER_UID>
    ```
    """
    _organization_team_members_add_impl(team_uid=team_uid, user_uid=user_uid, timeout=timeout)


@organization_team_members_group.command("remove")
def organization_team_members_remove_cmd(
    team_uid: str = pydantic_argument(TEAM_MODEL_REF, "uid", ..., help="Team UID."),
    user_uid: uuid.UUID = typer.Argument(..., help="UID of the member to remove."),
    timeout: int | None = typer.Option(None, "--timeout", help="Request timeout in seconds"),
):
    """
    Remove a member from one team.

    It needs the team's remove_member action. To remove yourself, use
    `mainsequence organization teams leave`.

    Examples
    --------
    ```bash
    mainsequence organization teams members remove <TEAM_UID> <USER_UID>
    ```
    """
    _organization_team_members_remove_impl(team_uid=team_uid, user_uid=user_uid, timeout=timeout)


@organization_team_access_group.command("list")
def organization_team_access_list_cmd(
    team_uid: str = pydantic_argument(TEAM_MODEL_REF, "uid", ..., help="Team UID."),
    timeout: int | None = typer.Option(None, "--timeout", help="Request timeout in seconds"),
):
    """
    List the policies attached to one team, and the access the platform computes.

    It needs the team's read_access action.

    Examples
    --------
    ```bash
    mainsequence organization teams access list <TEAM_UID>
    mainsequence organization teams access list <TEAM_UID> --json
    ```
    """
    _object_access_list_impl(
        fetch_fn=get_organization_team_access,
        object_label="Team",
        object_uid=team_uid,
        timeout=timeout,
    )


@organization_team_access_group.command("grant")
def organization_team_access_grant_cmd(
    team_uid: str = pydantic_argument(TEAM_MODEL_REF, "uid", ..., help="Team UID."),
    policy: str = typer.Argument(
        ...,
        help="Policy name of the team type, for example viewer, or its id, organization-teams.viewer.",
    ),
    user_uid: uuid.UUID | None = typer.Option(
        None, "--user", help="UID of the person or workload identity to give the policy to."
    ),
    principal_team_uid: uuid.UUID | None = typer.Option(
        None, "--team", help="UID of the team to give the policy to."
    ),
    timeout: int | None = typer.Option(None, "--timeout", help="Request timeout in seconds"),
):
    """
    Give a policy on one team to a person, a workload identity or a team.

    Pass exactly one of --user or --team. It needs the team's manage_access
    action and every action of the policy. `mainsequence access policies --type
    organization-teams` lists the policies.

    Examples
    --------
    ```bash
    mainsequence organization teams access grant <TEAM_UID> viewer --user <USER_UID>
    mainsequence organization teams access grant <TEAM_UID> membership_manager --team <OTHER_TEAM_UID>
    ```
    """
    _object_access_grant_impl(
        attach_fn=attach_organization_team_policy,
        object_label="Team",
        object_uid=team_uid,
        policy=policy,
        user_uid=user_uid,
        principal_team_uid=principal_team_uid,
        timeout=timeout,
    )


@organization_team_access_group.command("revoke")
def organization_team_access_revoke_cmd(
    team_uid: str = pydantic_argument(TEAM_MODEL_REF, "uid", ..., help="Team UID."),
    binding_uid: uuid.UUID = typer.Argument(
        ..., help="UID of the binding to detach, from `access list`."
    ),
    timeout: int | None = typer.Option(None, "--timeout", help="Request timeout in seconds"),
):
    """
    Detach one policy binding from one team.

    It needs the team's manage_access action; removing your own binding is
    always allowed.

    Examples
    --------
    ```bash
    mainsequence organization teams access revoke <TEAM_UID> <BINDING_UID>
    ```
    """
    _object_access_revoke_impl(
        detach_fn=detach_organization_team_policy,
        object_label="Team",
        object_uid=team_uid,
        binding_uid=binding_uid,
        timeout=timeout,
    )


@organization_team_access_group.command("explain")
def organization_team_access_explain_cmd(
    team_uid: str = pydantic_argument(TEAM_MODEL_REF, "uid", ..., help="Team UID."),
    action: str = typer.Argument(
        ..., help="Action id of the team type, for example organization-teams.update."
    ),
    user_uid: uuid.UUID | None = typer.Option(
        None, "--user", help="UID of the User to explain for. Without it, you."
    ),
    timeout: int | None = typer.Option(None, "--timeout", help="Request timeout in seconds"),
):
    """
    Explain why you, or another User, may or may not perform an action on one team.

    Asking about someone else needs the team's read_access action.

    Examples
    --------
    ```bash
    mainsequence organization teams access explain <TEAM_UID> organization-teams.update
    mainsequence organization teams access explain <TEAM_UID> organization-teams.add_member --user <USER_UID>
    ```
    """
    _object_access_explain_impl(
        explain_fn=explain_organization_team_access,
        object_label="Team",
        object_uid=team_uid,
        action=action,
        user_uid=user_uid,
        timeout=timeout,
    )


# ---------- access group ----------


def _format_access_policy_principals(policy: dict[str, object]) -> str:
    if policy.get("attachable") is False:
        return "computed, never attached"
    kinds = policy.get("principal_kinds")
    if isinstance(kinds, list) and kinds:
        return ", ".join(str(kind) for kind in kinds)
    return "-"


def _format_access_policy_details(policy: dict[str, object]) -> list[tuple[str, str]]:
    actions = policy.get("actions")
    return [
        ("Policy", str(policy.get("id") or "-")),
        ("UID", str(policy.get("uid") or "-")),
        ("Label", str(policy.get("label") or "-")),
        ("Resource type", str(policy.get("resource_type") or "-")),
        ("Given to", _format_access_policy_principals(policy)),
        ("Summary", str(policy.get("summary") or "-")),
        ("Impact", str(policy.get("impact") or "-")),
        ("Not included", str(policy.get("not_included") or "-")),
        (
            "Actions",
            (
                ", ".join(str(action) for action in actions)
                if isinstance(actions, list) and actions
                else "-"
            ),
        ),
    ]


def _access_policies_list_impl(
    *,
    resource_type: str | None,
    timeout: int | None,
) -> None:
    _require_login()

    try:
        policies = list_access_policies(resource_type=resource_type, timeout=timeout)
    except ApiError as e:
        error(f"Access policies fetch failed: {e}")
        raise typer.Exit(1) from e

    if _emit_json(policies):
        return

    rows = [
        [
            str(policy.get("id") or "-"),
            str(policy.get("label") or "-"),
            _format_access_policy_principals(policy),
            str(policy.get("summary") or "-"),
        ]
        for policy in policies
    ]
    if rows:
        print_table("Access Policies", ["Policy", "Label", "Given to", "Summary"], rows)
    elif resource_type:
        info(f"No access policies for resource type {resource_type}.")
    else:
        info("No access policies.")
    info(f"Total access policies: {len(policies)}")


def _access_policies_show_impl(
    *,
    policy_ref: str,
    timeout: int | None,
) -> None:
    _require_login()

    try:
        policy = get_access_policy(policy_ref, timeout=timeout)
    except ApiError as e:
        error(f"Access policy fetch failed: {e}")
        raise typer.Exit(1) from e

    if _emit_json(policy):
        return

    print_kv("Access Policy", _format_access_policy_details(policy))


@access_policies_group.callback(invoke_without_command=True)
def access_policies_cb(
    ctx: typer.Context,
    resource_type: str | None = typer.Option(
        None,
        "--type",
        help="Resource type key, for example secrets. Without it, every type's policies are listed.",
    ),
    timeout: int | None = typer.Option(None, "--timeout", help="Request timeout in seconds"),
):
    """
    List the access policies the platform defines.

    Without a subcommand, lists the policies of every resource type, or of the
    one given with `--type`. `show` prints one policy in full. The catalog says
    what each policy allows; it does not change who has access.

    Examples
    --------
    ```bash
    mainsequence access policies
    mainsequence access policies --type secrets
    mainsequence access policies --type secrets --json
    mainsequence access policies show secrets.reader
    ```
    """
    if ctx.invoked_subcommand is None:
        _access_policies_list_impl(resource_type=resource_type, timeout=timeout)


@access_policies_group.command("show")
def access_policies_show_cmd(
    policy: str = typer.Argument(
        ...,
        help="Policy id, for example secrets.reader, or the policy's UID.",
    ),
    timeout: int | None = typer.Option(None, "--timeout", help="Request timeout in seconds"),
):
    """
    Show one access policy: what it allows, its impact, what it does not include and its actions.

    Examples
    --------
    ```bash
    mainsequence access policies show secrets.reader
    mainsequence access policies show <POLICY_UID> --json
    ```
    """
    _access_policies_show_impl(policy_ref=policy, timeout=timeout)


@app.command("copy-llm-instructions")
def copy_llm_instructions(
    dir: str | None = typer.Option(
        None,
        "--dir",
        "-d",
        help="Path to examples/ai/instructions. If omitted, search upward from CWD.",
    ),
    recursive: bool = typer.Option(False, "--recursive", "-r", help="Include nested subfolders."),
    out: str | None = typer.Option(None, "--out", "-o", help="Also write the bundle to this file."),
    print_: bool = typer.Option(
        False, "--print", help="Print the bundle to stdout instead of copying."
    ),
):
    """
    Bundle markdown instructions and copy them to clipboard or print them.

    Parameters
    ----------
    dir:
        Explicit path to instructions directory.
    recursive:
        Include nested markdown files.
    out:
        Optional output file path for the generated bundle.
    print_:
        Print bundle to stdout instead of copying.

    Examples
    --------
    ```bash
    mainsequence copy-llm-instructions
    mainsequence copy-llm-instructions --recursive
    mainsequence copy-llm-instructions --dir ./examples/ai/instructions --print
    mainsequence copy-llm-instructions --out ./ai_instructions.txt
    ```
    """
    try:
        base = pathlib.Path(dir).expanduser().resolve() if dir else None
        if print_:
            found = base or _find_instructions_dir()
            if not found:
                error(
                    "Instructions folder not found. Pass --dir PATH or run from inside your repo."
                )
                raise typer.Exit(1)
            files = _collect_markdown_files(found, recursive=recursive)
            if not files:
                error(f"No markdown files found in: {found}")
                raise typer.Exit(1)
            bundle = _bundle_markdown(files, title="AI Instructions", repo_root=_git_root())
            if out:
                pathlib.Path(out).write_text(bundle, encoding="utf-8")
                info(f"Wrote bundle to: {out}")
            typer.echo(bundle)
            return

        ok = copy_instructions_to_clipboard(
            instructions_dir=str(base) if base else None,
            recursive=recursive,
            also_write_to=out,
        )
        if ok:
            success("Instructions copied to clipboard.")
        else:
            alt = out or (pathlib.Path.cwd() / "ai_instructions.txt")
            warn(f"Clipboard unavailable. Wrote bundle to: {alt}")
            raise typer.Exit(2)

    except RuntimeError as e:
        error(str(e))
        raise typer.Exit(1) from e


# ---------- settings group ----------


@settings.callback(invoke_without_command=True)
def settings_cb(ctx: typer.Context):
    """
    Settings command group callback.

    When invoked without a subcommand, defaults to `settings show`.

    Examples
    --------
    ```bash
    mainsequence settings
    mainsequence settings show
    ```
    """
    if ctx.invoked_subcommand is None:
        settings_show()
        raise typer.Exit()


@settings.command("show")
def settings_show():
    """
    Show current CLI configuration.

    Prints the backend URL and CodeRepositories base path as JSON.

    Examples
    --------
    ```bash
    mainsequence settings show
    ```
    """
    c = cfg.get_persistent_config()
    typer.echo(
        json.dumps(
            {
                "backend_url": c.get("backend_url"),
                "mainsequence_path": c.get("mainsequence_path"),
            },
            indent=2,
        )
    )


@settings.command("set-base")
def settings_set_base(path: str = typer.Argument(..., help="New CodeRepositories base folder")):
    """
    Set the base folder where CodeRepositories are cloned locally.

    Parameters
    ----------
    path:
        New base path for local CodeRepository folders.

    Examples
    --------
    ```bash
    mainsequence settings set-base ~/mainsequence
    ```
    """
    out = cfg.set_mainsequence_path(path)
    if _emit_json(out):
        return
    success(f"CodeRepositories base folder set to: {out['mainsequence_path']}")


@settings.command("set-backend")
def settings_set_backend(
    url: str = typer.Argument(..., help=f"Backend base URL, e.g. {cfg.STANDARD_BACKEND_URL}"),
):
    """
    Set backend base URL used by CLI API calls.

    Parameters
    ----------
    url:
        Backend base URL.

    Examples
    --------
    ```bash
    mainsequence settings set-backend <backend-url>
    ```
    """
    out = cfg.set_backend_url(url)
    if _emit_json(out):
        return
    success(f"Backend URL set to: {out.get('backend_url')}")


def _settings_reset_impl() -> dict:
    """
    Reset persistent CLI settings to standard defaults and clear session overrides.
    """
    standard_backend = cfg.normalize_backend_url(cfg.STANDARD_BACKEND_URL)
    standard_base = cfg.normalize_mainsequence_path(cfg.DEFAULTS.get("mainsequence_path"))
    pathlib.Path(standard_base).mkdir(parents=True, exist_ok=True)
    out = cfg.set_config(
        {
            "backend_url": standard_backend,
            "mainsequence_path": standard_base,
        }
    )
    cfg.clear_session_overrides()
    return out


@settings.command("reset")
def settings_reset():
    """
    Reset CLI settings to standard defaults.

    Resets backend URL to the standard production backend, base folder to the
    default `~/mainsequence`, and clears current terminal session overrides.

    Examples
    --------
    ```bash
    mainsequence settings reset
    ```
    """
    out = _settings_reset_impl()
    if _emit_json(out):
        return
    success("Settings reset to standard defaults.")
    info(f"Backend URL: {out.get('backend_url')}")
    info(f"CodeRepositories base folder: {out.get('mainsequence_path')}")


@settings.command("refresh")
def settings_refresh():
    """
    Alias for `settings reset`.

    Examples
    --------
    ```bash
    mainsequence settings refresh
    ```
    """
    settings_reset()


# ---------- sdk group ----------


@sdk.command("latest")
def sdk_latest():
    """
    Print latest available MainSequence SDK version from GitHub.

    Examples
    --------
    ```bash
    mainsequence sdk latest
    ```
    """
    with status("Checking GitHub for latest SDK version..."):
        try:
            v = fetch_latest_sdk_version()
        except Exception as e:
            error(f"Failed to fetch latest SDK version: {e}")
            raise typer.Exit(1) from e

    if _emit_json({"latest": v}):
        return

    if v:
        success(f"Latest SDK (GitHub): {v}")
    else:
        warn("Latest SDK version unavailable.")


def _constant_category(name: object) -> str:
    text = str(name or "").strip()
    if "__" not in text:
        return "-"
    return text.split("__", 1)[0].strip() or "-"


def _format_constant_delete_preview(constant: dict[str, object]) -> list[tuple[str, str]]:
    return [
        ("UID", str(constant.get("uid") or "-")),
        ("Category", _constant_category(constant.get("name"))),
        ("Name", str(constant.get("name") or "-")),
        ("Value", _format_json_value(constant.get("value"))),
    ]


def _format_secret_preview(secret: dict[str, object]) -> list[tuple[str, str]]:
    return [
        ("UID", str(secret.get("uid") or "-")),
        ("Name", str(secret.get("name") or "-")),
    ]


def _format_team_preview(team: dict[str, object]) -> list[tuple[str, str]]:
    organization = team.get("organization")
    if isinstance(organization, dict):
        organization_label = str(organization.get("name") or organization.get("id") or "-")
    else:
        organization_label = str(organization or "-")

    member_count = team.get("member_count")
    if member_count in (None, ""):
        members = team.get("members")
        member_count = len(members) if isinstance(members, list) else "-"

    return [
        ("UID", str(team.get("uid") or "-")),
        ("Name", str(team.get("name") or "-")),
        ("Description", str(team.get("description") or "-")),
        ("Organization", organization_label),
        ("Members", str(member_count)),
        ("Active", str(team.get("is_active")) if team.get("is_active") is not None else "-"),
    ]


def _render_user_name(user: dict[str, object]) -> str:
    first_name = str(user.get("first_name") or "").strip()
    last_name = str(user.get("last_name") or "").strip()
    full_name = " ".join(part for part in (first_name, last_name) if part)
    return full_name or "-"


def _parse_constant_value(raw_value: str) -> object:
    text = raw_value.strip()
    if text == "":
        return ""
    try:
        return json.loads(text)
    except Exception:
        return raw_value


def _parse_json_dict_option(raw_value: str, *, field_label: str) -> dict[str, object]:
    text = (raw_value or "").strip()
    if text == "":
        return {}
    try:
        parsed = json.loads(text)
    except Exception as e:
        raise ValueError(f"{field_label} must be valid JSON: {e}") from e
    if not isinstance(parsed, dict):
        raise ValueError(f"{field_label} must be a JSON object.")
    return parsed


def _parse_text_option_or_file(
    *,
    raw_value: str | None,
    file_path: pathlib.Path | None,
    field_label: str,
) -> str | None:
    if raw_value is not None and file_path is not None:
        raise ValueError(f"Provide either {field_label} text or {field_label} file, not both.")
    if file_path is None:
        return raw_value
    try:
        return file_path.read_text(encoding="utf-8")
    except FileNotFoundError as e:
        raise ValueError(f"{field_label} file not found: {file_path}") from e
    except Exception as e:
        raise ValueError(f"Could not read {field_label} file {file_path}: {e}") from e


def _format_agent_preview(agent_payload: dict[str, object]) -> list[tuple[str, str]]:
    return [
        ("UID", str(agent_payload.get("uid") or "-")),
        ("Name", str(agent_payload.get("name") or "-")),
        ("Description", str(agent_payload.get("description") or "-")),
        ("Repository Branch", str(agent_payload.get("repository_branch") or "-")),
        ("Runtime Release UID", str(agent_payload.get("runtime_release_uid") or "-")),
        ("LLM Provider", str(agent_payload.get("llm_provider") or "-")),
        ("LLM Model", str(agent_payload.get("llm_model") or "-")),
        ("LLM Thinking", str(agent_payload.get("llm_thinking") or "-")),
        ("Last Session At", str(agent_payload.get("last_session_at") or "-")),
    ]


def _format_agent_details(agent_payload: dict[str, object]) -> list[tuple[str, str]]:
    return [
        ("Agent Card", _format_json_value(agent_payload.get("agent_card"))),
        ("Runtime Config", _format_json_value(agent_payload.get("runtime_config"))),
        ("Configuration", _format_json_value(agent_payload.get("configuration"))),
    ]


def _format_agent_session_preview(
    agent_session_payload: dict[str, object],
) -> list[tuple[str, str]]:
    return [
        ("UID", str(agent_session_payload.get("uid") or "-")),
        ("Agent UID", str(agent_session_payload.get("agent_uid") or "-")),
        ("Status", str(agent_session_payload.get("status") or "-")),
        ("Started At", str(agent_session_payload.get("started_at") or "-")),
        ("Ended At", str(agent_session_payload.get("ended_at") or "-")),
        ("LLM Provider", str(agent_session_payload.get("llm_provider") or "-")),
        ("LLM Model", str(agent_session_payload.get("llm_model") or "-")),
        ("Engine", str(agent_session_payload.get("engine_name") or "-")),
    ]


def _format_agent_session_details(
    agent_session_payload: dict[str, object],
) -> list[tuple[str, str]]:
    return [
        ("Created By User UID", str(agent_session_payload.get("created_by_user_uid") or "-")),
        ("Parent Session UID", str(agent_session_payload.get("parent_session_uid") or "-")),
        ("Spawned By Step", str(agent_session_payload.get("spawned_by_step") or "-")),
        ("External Session ID", str(agent_session_payload.get("external_session_id") or "-")),
        ("Runtime Session ID", str(agent_session_payload.get("runtime_session_id") or "-")),
        ("Thread ID", str(agent_session_payload.get("thread_id") or "-")),
        ("Input Text", str(agent_session_payload.get("input_text") or "-")),
        ("Output Text", str(agent_session_payload.get("output_text") or "-")),
        ("Error Detail", str(agent_session_payload.get("error_detail") or "-")),
        (
            "Runtime Config Snapshot",
            _format_json_value(agent_session_payload.get("runtime_config_snapshot")),
        ),
        ("Usage Summary", _format_json_value(agent_session_payload.get("usage_summary"))),
        ("Session Metadata", _format_json_value(agent_session_payload.get("session_metadata"))),
        ("Bound Handle", _format_json_value(agent_session_payload.get("bound_handle"))),
    ]


def _render_owner_logs(payload: dict[str, object], *, title: str) -> None:
    if _emit_json(payload):
        return
    rows = payload.get("rows") or []
    if not isinstance(rows, list):
        rows = [rows]
    print_kv(
        title,
        [
            ("Environment UID", str(payload.get("organization_environment_uid") or "-")),
            ("Start", str(payload.get("start") or "-")),
            ("End", str(payload.get("end") or "-")),
            ("Truncated", str(bool(payload.get("truncated"))).lower()),
            ("Next Cursor", str(payload.get("next_cursor") or "-")),
        ],
    )
    for row in rows:
        typer.echo(_format_job_run_log_row(row))
    if not rows:
        info("No logs matched the requested window and filters.")


def _render_owner_resource_usage(payload: dict[str, object], *, title: str) -> None:
    if _emit_json(payload):
        return
    summary = payload.get("summary")
    summary = summary if isinstance(summary, dict) else {}
    print_kv(
        title,
        [
            ("Start", str(payload.get("start") or "-")),
            ("End", str(payload.get("end") or "-")),
            ("Step Seconds", str(payload.get("step_seconds") or "-")),
            ("CPU Current", str(summary.get("cpu_cores_current") or "-")),
            ("CPU Peak", str(summary.get("cpu_cores_peak") or "-")),
            ("Memory GiB Current", str(summary.get("memory_gib_current") or "-")),
            ("Memory GiB Peak", str(summary.get("memory_gib_peak") or "-")),
            ("Disk GiB Current", str(summary.get("disk_gib_current") or "-")),
            ("Disk GiB Peak", str(summary.get("disk_gib_peak") or "-")),
        ],
    )
    rows = payload.get("rows") or []
    if isinstance(rows, list) and rows:
        print_table(
            "Usage Samples",
            ["Time", "CPU Cores", "Memory GiB", "Disk GiB"],
            [
                [
                    str(row.get("time") or "-"),
                    str(row.get("cpu_cores") or "-"),
                    str(row.get("memory_gib") or "-"),
                    str(row.get("disk_gib") or "-"),
                ]
                for row in rows
                if isinstance(row, dict)
            ],
        )


def _agent_list_impl(
    timeout: int | None,
    filter_entries: list[str] | None,
    show_filters: bool,
) -> None:
    filters = _resolve_cli_list_filters(
        model_ref=AGENT_MODEL_REF,
        filter_entries=filter_entries,
        show_filters=show_filters,
        command_label="Agents",
    )
    _require_login()

    try:
        agents = list_agents(
            timeout=timeout,
            filters=filters,
        )
    except ApiError as e:
        error(f"Agents fetch failed: {e}")
        raise typer.Exit(1) from e

    if _emit_json(agents):
        return

    rows: list[list[str]] = []
    for agent_payload in agents:
        labels = agent_payload.get("labels")
        rows.append(
            [
                str(agent_payload.get("uid") or "-"),
                str(agent_payload.get("name") or "-"),
                str(agent_payload.get("status") or "-"),
                (
                    ", ".join(str(item) for item in labels)
                    if isinstance(labels, list) and labels
                    else "-"
                ),
                str(agent_payload.get("llm_provider") or "-"),
                str(agent_payload.get("llm_model") or "-"),
                str(agent_payload.get("engine_name") or "-"),
                str(agent_payload.get("last_run_at") or "-"),
            ]
        )

    if rows:
        print_table(
            "Agents",
            [
                "UID",
                "Name",
                "Status",
                "Labels",
                "Provider",
                "Model",
                "Engine",
                "Last Run",
            ],
            rows,
        )
    else:
        info("No agents.")
    info(f"Total agents: {len(agents)}")


def _agent_detail_impl(
    *,
    agent_uid: str,
    timeout: int | None,
) -> None:
    _require_login()

    try:
        agent_payload = get_agent(agent_uid, timeout=timeout)
    except ApiError as e:
        error(f"Agent fetch failed: {e}")
        raise typer.Exit(1) from e

    if _emit_json(agent_payload):
        return

    print_kv("Agent", _format_agent_preview(agent_payload))
    print_kv("Agent Details", _format_agent_details(agent_payload))


def _agent_search_impl(
    *,
    q: str,
    limit: int,
    timeout: int | None,
) -> None:
    _require_login()

    try:
        results = semantic_search_agents(
            q,
            limit=limit,
            timeout=timeout,
        )
    except ApiError as e:
        error(f"Agent search failed: {e}")
        raise typer.Exit(1) from e

    if _emit_json(results):
        return

    rows: list[list[str]] = []
    for result in results:
        rows.append(
            [
                str(result.get("uid") or "-"),
                str(result.get("name") or "-"),
                str(
                    result.get("combined_score")
                    if result.get("combined_score") is not None
                    else "-"
                ),
                str(
                    result.get("semantic_score")
                    if result.get("semantic_score") is not None
                    else "-"
                ),
                str(result.get("text_score") if result.get("text_score") is not None else "-"),
                str(result.get("description") or "-"),
            ]
        )

    if rows:
        print_table(
            "Agent Search Results",
            ["UID", "Name", "Combined", "Semantic", "Text", "Description"],
            rows,
        )
    else:
        info("No agents matched the search.")
    info(f'Agent search matches for "{q}": {len(results)}')


def _agent_delete_impl(
    *,
    agent_uid: str,
    timeout: int | None,
) -> None:
    _require_login()

    try:
        agent_payload = get_agent(agent_uid, timeout=timeout)
    except ApiError as e:
        error(f"Agent fetch failed: {e}")
        raise typer.Exit(1) from e

    verification_value = str(agent_payload.get("name") or agent_payload.get("uid") or agent_uid)
    _require_delete_verification(
        preview_title="Agent Delete Preview",
        preview_items=_format_agent_preview(agent_payload),
        verification_value=verification_value,
        verification_label="agent name" if agent_payload.get("name") else "agent uid",
    )

    try:
        deleted = delete_agent(agent_uid, timeout=timeout)
    except ApiError as e:
        error(f"Agent deletion failed: {e}")
        raise typer.Exit(1) from e

    if _emit_json(deleted):
        return

    success(f"Agent deleted: agent_uid={agent_payload.get('uid') or agent_uid}")
    print_kv("Deleted Agent", _format_agent_preview(deleted))


def _extract_standard_a2a_message_text(payload: dict[str, object]) -> str:
    response_message = payload.get("message")
    if not isinstance(response_message, dict):
        return ""
    parts = response_message.get("parts")
    if not isinstance(parts, list):
        return ""
    chunks: list[str] = []
    for part in parts:
        if isinstance(part, dict) and isinstance(part.get("text"), str):
            chunks.append(str(part["text"]))
    return "".join(chunks)


def _looks_like_uuid(value: str) -> bool:
    try:
        uuid.UUID(str(value))
        return True
    except (TypeError, ValueError):
        return False


def _resolve_agent_session_uid_or_handle(
    target: str,
    *,
    target_agent_uid: str | None,
    name: str | None,
    parent_session_uid: str | None,
    timeout: int | None,
) -> str:
    resolved_target = str(target or "").strip()
    if not resolved_target:
        error("agent session UID or handle is required.")
        raise typer.Exit(1)
    if _looks_like_uuid(resolved_target):
        return resolved_target

    resolved_agent_uid = str(target_agent_uid or "").strip()
    if not resolved_agent_uid:
        cached = cfg.get_a2a_handle_cache(resolved_target)
        cached_session_uid = str((cached or {}).get("agent_session_uid") or "").strip()
        if cached_session_uid:
            return cached_session_uid
        error(
            f"No cached A2A session for handle '{resolved_target}'. "
            "Pass --target-agent-uid once to create or resolve it."
        )
        raise typer.Exit(1)

    try:
        agent_session_payload = get_or_create_agent_session(
            resolved_agent_uid,
            handle_unique_id=resolved_target,
            name=name,
            parent_session_uid=parent_session_uid,
            timeout=timeout,
        )
    except ApiError as e:
        error(f"Agent session handle resolution failed: {e}")
        raise typer.Exit(1) from e

    agent_session_uid = str(agent_session_payload.get("uid") or "").strip()
    if not agent_session_uid:
        error("Agent session handle resolution did not return a session UID.")
        raise typer.Exit(1)

    cfg.save_a2a_handle_cache(
        resolved_target,
        agent_uid=resolved_agent_uid,
        agent_session_uid=agent_session_uid,
        name=name,
    )
    return agent_session_uid


def _agent_session_a2a_send_impl(
    *,
    agent_session_uid_or_handle: str,
    target_agent_uid: str | None,
    name: str | None,
    parent_session_uid: str | None,
    message: str | None,
    message_file: pathlib.Path | None,
    files: list[pathlib.Path] | None,
    media_types: list[str] | None,
    strict_dictionary: bool,
    json_repair_attempts: int,
    message_id: str | None,
    response_kind: str,
    timeout: int | None,
) -> None:
    try:
        resolved_message = _parse_text_option_or_file(
            raw_value=message,
            file_path=message_file,
            field_label="message",
        )
    except ValueError as e:
        error(str(e))
        raise typer.Exit(1) from e
    if resolved_message is None or not resolved_message.strip():
        error("message is required.")
        raise typer.Exit(1)
    if json_repair_attempts < 1:
        error("--json-repair-attempts must be greater than 0.")
        raise typer.Exit(1)
    if response_kind not in {"message", "task"}:
        error("--response-kind must be 'message' or 'task'.")
        raise typer.Exit(1)
    attachment_paths = list(files or [])
    attachment_media_types = list(media_types or [])
    if attachment_media_types and len(attachment_media_types) != len(attachment_paths):
        error("--media-type must be provided once per --file when used.")
        raise typer.Exit(1)
    attachments = [
        {
            "path": str(path),
            "media_type": (
                attachment_media_types[index] if attachment_media_types else "application/pdf"
            ),
        }
        for index, path in enumerate(attachment_paths)
    ]
    effective_message_id = str(message_id).strip() if message_id is not None else ""
    if not effective_message_id:
        effective_message_id = f"msg-{uuid.uuid4()}"

    _require_login()
    agent_session_uid = _resolve_agent_session_uid_or_handle(
        agent_session_uid_or_handle,
        target_agent_uid=target_agent_uid,
        name=name,
        parent_session_uid=parent_session_uid,
        timeout=timeout,
    )

    try:
        response_payload = send_agent_session_a2a_message(
            agent_session_uid,
            message=resolved_message,
            files=attachments,
            message_id=effective_message_id,
            strict_dictionary=strict_dictionary,
            json_repair_attempts=json_repair_attempts,
            response_kind=response_kind,
            timeout=timeout,
        )
    except ApiError as e:
        error(str(e))
        error(f"A2A message id for request retry: {effective_message_id}")
        raise typer.Exit(1) from e

    typer.echo(json.dumps(response_payload, indent=2))


def _agent_session_get_or_create_impl(
    *,
    agent_uid: str,
    session_uid: str | None,
    handle_unique_id: str | None,
    name: str | None,
    parent_session_uid: str | None,
    llm_provider: str | None,
    llm_model: str | None,
    llm_thinking: str | None,
    timeout: int | None,
) -> None:
    resolved_session_uid = str(session_uid or "").strip() if session_uid is not None else ""
    resolved_handle_unique_id = (
        str(handle_unique_id or "").strip() if handle_unique_id is not None else ""
    )
    if bool(resolved_session_uid) == bool(resolved_handle_unique_id):
        error("Provide exactly one of --session-uid or --handle-unique-id.")
        raise typer.Exit(1)

    creation_options = {
        "--name": name,
        "--parent-session-uid": parent_session_uid,
        "--llm-provider": llm_provider,
        "--llm-model": llm_model,
        "--llm-thinking": llm_thinking,
    }
    if resolved_session_uid and any(value is not None for value in creation_options.values()):
        provided = ", ".join(key for key, value in creation_options.items() if value is not None)
        error(f"Creation options require --handle-unique-id, not --session-uid: {provided}.")
        raise typer.Exit(1)

    _require_login()

    try:
        agent_session_payload = get_or_create_agent_session(
            agent_uid,
            session_uid=resolved_session_uid or None,
            handle_unique_id=resolved_handle_unique_id or None,
            name=name,
            parent_session_uid=parent_session_uid,
            llm_provider=llm_provider,
            llm_model=llm_model,
            llm_thinking=llm_thinking,
            timeout=timeout,
        )
    except ApiError as e:
        error(f"Agent session get-or-create failed: {e}")
        raise typer.Exit(1) from e

    if _emit_json(agent_session_payload):
        return

    success(f"Agent session resolved: uid={agent_session_payload.get('uid') or '-'}")
    print_kv("Agent Session", _format_agent_session_preview(agent_session_payload))
    print_kv("Agent Session Details", _format_agent_session_details(agent_session_payload))


def _agent_session_list_impl(
    *,
    agent_uid: str | None,
    timeout: int | None,
    filter_entries: list[str] | None,
    show_filters: bool,
) -> None:
    filters = _resolve_cli_list_filters(
        model_ref=AGENT_SESSION_MODEL_REF,
        filter_entries=filter_entries,
        show_filters=show_filters,
        command_label="Agent Sessions",
    )
    if agent_uid and any(key in filters for key in ("agent_uid", "agent_uid__in")):
        error("Do not pass `--filter agent_uid=...` with `--agent-uid`. Use only one agent scope.")
        raise typer.Exit(1)

    _require_login()

    try:
        agent_sessions = list_agent_sessions(
            timeout=timeout,
            filters=filters,
            agent_uid=agent_uid,
        )
    except ApiError as e:
        error(f"Agent sessions fetch failed: {e}")
        raise typer.Exit(1) from e

    if _emit_json(agent_sessions):
        return

    rows: list[list[str]] = []
    for agent_session_payload in agent_sessions:
        rows.append(
            [
                str(agent_session_payload.get("uid") or "-"),
                str(agent_session_payload.get("agent_uid") or "-"),
                str(agent_session_payload.get("agent_name") or "-"),
                str(agent_session_payload.get("status") or "-"),
                str(
                    agent_session_payload.get("runtime_state")
                    or agent_session_payload.get("engine_name")
                    or "-"
                ),
                str(agent_session_payload.get("started_at") or "-"),
                str(agent_session_payload.get("ended_at") or "-"),
                str(agent_session_payload.get("name") or "-"),
            ]
        )

    if rows:
        print_table(
            "Agent Sessions",
            ["UID", "Agent UID", "Agent", "Status", "Runtime", "Started At", "Ended At", "Name"],
            rows,
        )
    else:
        info("No agent sessions.")
    info(f"Total agent sessions: {len(agent_sessions)}")


def _agent_session_detail_impl(
    *,
    agent_session_uid: str,
    timeout: int | None,
) -> None:
    _require_login()

    try:
        agent_session_payload = get_agent_session(agent_session_uid, timeout=timeout)
    except ApiError as e:
        error(f"Agent session fetch failed: {e}")
        raise typer.Exit(1) from e

    if _emit_json(agent_session_payload):
        return

    print_kv("Agent Session", _format_agent_session_preview(agent_session_payload))
    print_kv("Agent Session Details", _format_agent_session_details(agent_session_payload))


def _constants_list_impl(
    timeout: int | None,
    filter_entries: list[str] | None,
    show_filters: bool,
) -> None:
    filters = _resolve_cli_list_filters(
        model_ref=CONSTANT_MODEL_REF,
        filter_entries=filter_entries,
        show_filters=show_filters,
        command_label="Constants",
    )
    _require_login()

    try:
        constants_payload = list_constants(timeout=timeout, filters=filters)
    except ApiError as e:
        error(f"Constants fetch failed: {e}")
        raise typer.Exit(1) from e

    if _emit_json(constants_payload):
        return

    rows: list[list[str]] = []
    for constant in constants_payload:
        rows.append(
            [
                str(constant.get("uid") or "-"),
                _constant_category(constant.get("name")),
                str(constant.get("name") or "-"),
                _format_json_value(constant.get("value")),
            ]
        )

    if rows:
        print_table("Constants", ["UID", "Category", "Name", "Value"], rows)
    else:
        info("No constants.")
    info(f"Total constants: {len(constants_payload)}")


def _constants_create_impl(
    *,
    name: str | None,
    value: str | None,
    timeout: int | None,
) -> None:
    _require_login()

    constant_name = (name or "").strip() or typer.prompt(
        "Constant name (double underscore creates a display category, example: ASSETS__MASTER)"
    ).strip()
    if not constant_name:
        error("Constant name is required.")
        raise typer.Exit(1)

    raw_value = value
    if raw_value is None:
        raw_value = typer.prompt(
            "Constant value (JSON parses when valid; otherwise it is stored as a string)",
            default="",
            show_default=False,
        )
    parsed_value = _parse_constant_value(raw_value)

    try:
        created = create_constant(name=constant_name, value=parsed_value, timeout=timeout)
    except ApiError as e:
        error(f"Constant creation failed: {e}")
        raise typer.Exit(1) from e

    if _emit_json(created):
        return

    success(f"Constant created: {constant_name}")
    print_kv("Created Constant", _format_constant_delete_preview(created))


def _constants_delete_impl(
    *,
    constant_uid: str,
    timeout: int | None,
) -> None:
    _require_login()

    try:
        constant = get_constant(constant_uid, timeout=timeout)
    except ApiError as e:
        error(f"Constant fetch failed: {e}")
        raise typer.Exit(1) from e

    verification_value = str(constant.get("name") or constant.get("uid") or constant_uid)
    _require_delete_verification(
        preview_title="Constant Delete Preview",
        preview_items=_format_constant_delete_preview(constant),
        verification_value=verification_value,
        verification_label="constant name" if constant.get("name") else "constant uid",
    )

    try:
        deleted = delete_constant(constant_uid, timeout=timeout)
    except ApiError as e:
        error(f"Constant deletion failed: {e}")
        raise typer.Exit(1) from e

    if _emit_json(deleted):
        return

    success(f"Constant deleted: uid={constant_uid}")
    print_kv("Deleted Constant", _format_constant_delete_preview(deleted))


def _format_labelable_label_change(payload: dict[str, object]) -> list[tuple[str, str]]:
    labels_payload = payload.get("labels") if isinstance(payload, dict) else []
    if not isinstance(labels_payload, list):
        labels_payload = []

    label_names: list[str] = []
    for label in labels_payload:
        if isinstance(label, dict):
            value = label.get("name") or label.get("slug") or label.get("id")
        else:
            value = label
        if value is None:
            continue
        label_names.append(str(value))

    return [
        ("Total Labels", str(len(labels_payload))),
        ("Labels", ", ".join(label_names) if label_names else "-"),
    ]


def _labelable_object_labels_update_impl(
    *,
    action_fn,
    object_label: str,
    action_label: str,
    object_uid: int | str,
    labels: list[str] | None,
    timeout: int | None,
) -> None:
    parsed_labels = _parse_cli_csv_list(labels)
    if not parsed_labels:
        error("Provide at least one --label value.")
        raise typer.Exit(2)

    _require_login()

    try:
        payload = action_fn(object_uid, parsed_labels, timeout=timeout)
    except ApiError as e:
        error(f"{object_label} {action_label} failed: {e}")
        raise typer.Exit(1) from e

    if _emit_json(payload):
        return

    success(f"{object_label} {action_label} completed.")
    print_kv(f"{object_label} Labels", _format_labelable_label_change(payload))


def _secrets_list_impl(
    timeout: int | None,
    filter_entries: list[str] | None,
    show_filters: bool,
) -> None:
    filters = _resolve_cli_list_filters(
        model_ref=SECRET_MODEL_REF,
        filter_entries=filter_entries,
        show_filters=show_filters,
        command_label="Secrets",
    )
    _require_login()

    try:
        secrets_payload = list_secrets(timeout=timeout, filters=filters)
    except ApiError as e:
        error(f"Secrets fetch failed: {e}")
        raise typer.Exit(1) from e

    if _emit_json(secrets_payload):
        return

    rows: list[list[str]] = []
    for secret in secrets_payload:
        rows.append(
            [
                str(secret.get("uid") or "-"),
                str(secret.get("name") or "-"),
            ]
        )

    if rows:
        print_table("Secrets", ["UID", "Name"], rows)
    else:
        info("No secrets.")
    info(f"Total secrets: {len(secrets_payload)}")


def _secrets_create_impl(
    *,
    name: str | None,
    value: str | None,
    timeout: int | None,
) -> None:
    _require_login()

    secret_name = (name or "").strip() or typer.prompt("Secret name").strip()
    if not secret_name:
        error("Secret name is required.")
        raise typer.Exit(1)

    secret_value = value
    if secret_value is None:
        secret_value = typer.prompt(
            "Secret value",
            default="",
            show_default=False,
            hide_input=True,
        )
    if secret_value == "":
        error("Secret value is required.")
        raise typer.Exit(1)

    try:
        created = create_secret(name=secret_name, value=secret_value, timeout=timeout)
    except ApiError as e:
        error(f"Secret creation failed: {e}")
        raise typer.Exit(1) from e

    if _emit_json(created):
        return

    success(f"Secret created: {secret_name}")
    print_kv("Created Secret", _format_secret_preview(created))


def _secrets_delete_impl(
    *,
    secret_uid: str,
    timeout: int | None,
) -> None:
    _require_login()

    try:
        secret = get_secret(secret_uid, timeout=timeout)
    except ApiError as e:
        error(f"Secret fetch failed: {e}")
        raise typer.Exit(1) from e

    verification_value = str(secret.get("name") or secret.get("uid") or secret_uid)
    _require_delete_verification(
        preview_title="Secret Delete Preview",
        preview_items=_format_secret_preview(secret),
        verification_value=verification_value,
        verification_label="secret name" if secret.get("name") else "secret uid",
    )

    try:
        deleted = delete_secret(secret_uid, timeout=timeout)
    except ApiError as e:
        error(f"Secret deletion failed: {e}")
        raise typer.Exit(1) from e

    if _emit_json(deleted):
        return

    success(f"Secret deleted: uid={secret_uid}")
    print_kv("Deleted Secret", _format_secret_preview(deleted))


def _parse_cli_csv_list(values: list[str] | None) -> list[str]:
    items: list[str] = []
    for raw in values or []:
        for part in str(raw).split(","):
            value = part.strip()
            if value:
                items.append(value)
    return items


@agent.command("list")
def agent_list_cmd(
    filter_entries: list[str] | None = typer.Option(None, "--filter", help=LIST_FILTER_OPTION_HELP),
    show_filters: bool = typer.Option(
        False, "--show-filters", help="Show the filters supported by this list command and exit."
    ),
    timeout: int | None = typer.Option(None, "--timeout", help="Request timeout in seconds"),
):
    """
    List agents visible to the authenticated user.
    """
    _agent_list_impl(
        timeout=timeout,
        filter_entries=filter_entries,
        show_filters=show_filters,
    )


@agent.command("detail")
def agent_detail_cmd(
    agent_uid: str = pydantic_argument(
        AGENT_MODEL_REF,
        "uid",
        ...,
        help="Agent UID.",
    ),
    timeout: int | None = typer.Option(None, "--timeout", help="Request timeout in seconds"),
):
    """
    Show one agent in detail.
    """
    _agent_detail_impl(agent_uid=agent_uid, timeout=timeout)


@agent.command("logs")
def agent_logs_cmd(
    agent_uid: str = pydantic_argument(AGENT_MODEL_REF, "uid", ..., help="Agent UID."),
    start: float | None = typer.Option(
        None, "--start", help="Window start as epoch seconds or milliseconds."
    ),
    end: float | None = typer.Option(
        None, "--end", help="Window end as epoch seconds or milliseconds."
    ),
    cursor: str | None = typer.Option(None, "--cursor", help="Opaque continuation cursor."),
    limit: int | None = typer.Option(None, "--limit", min=1, max=500),
    severity: str | None = typer.Option(None, "--severity"),
    request_id: str | None = typer.Option(None, "--request-id"),
    event: str | None = typer.Option(None, "--event"),
    outcome: str | None = typer.Option(None, "--outcome"),
    agent_session_uid: str | None = typer.Option(None, "--agent-session-uid"),
    timeout: int | None = typer.Option(None, "--timeout"),
):
    """Read application logs owned by an Agent."""
    _require_login()
    try:
        payload = get_agent_logs(
            agent_uid,
            start=start,
            end=end,
            cursor=cursor,
            limit=limit,
            severity=severity,
            request_id=request_id,
            event=event,
            outcome=outcome,
            agent_session_uid=agent_session_uid,
            timeout=timeout,
        )
    except ApiError as e:
        error(f"Agent logs fetch failed: {e}")
        raise typer.Exit(1) from e
    _render_owner_logs(payload, title="Agent Logs")


@agent.command("resource-usage")
def agent_resource_usage_cmd(
    agent_uid: str = pydantic_argument(AGENT_MODEL_REF, "uid", ..., help="Agent UID."),
    start: float | None = typer.Option(
        None, "--start", help="Window start as epoch seconds or milliseconds."
    ),
    end: float | None = typer.Option(
        None, "--end", help="Window end as epoch seconds or milliseconds."
    ),
    timeout: int | None = typer.Option(None, "--timeout"),
):
    """Read aggregate CPU, memory, and disk usage owned by an Agent."""
    _require_login()
    try:
        payload = get_agent_resource_usage(agent_uid, start=start, end=end, timeout=timeout)
    except ApiError as e:
        error(f"Agent resource usage fetch failed: {e}")
        raise typer.Exit(1) from e
    _render_owner_resource_usage(payload, title="Agent Resource Usage")


@agent.command("search")
def agent_search_cmd(
    q: str = typer.Argument(..., help="Natural-language query to match against agents."),
    limit: int = typer.Option(
        20, "--limit", min=1, max=100, help="Maximum number of ranked agent matches to return."
    ),
    timeout: int | None = typer.Option(None, "--timeout", help="Request timeout in seconds"),
):
    """
    Search agents.

    Uses SDK client `Agent.semantic_search()` as the single source of truth.

    Examples
    --------
    ```bash
    mainsequence agent search "data research copilot"
    mainsequence agent search "pricing assistant" --limit 10
    ```
    """
    _agent_search_impl(
        q=q,
        limit=limit,
        timeout=timeout,
    )


@agent.command("delete")
def agent_delete_cmd(
    agent_uid: str = pydantic_argument(
        AGENT_MODEL_REF,
        "uid",
        ...,
        help="Agent UID.",
    ),
    timeout: int | None = typer.Option(None, "--timeout", help="Request timeout in seconds"),
):
    """
    Delete one agent.
    """
    _agent_delete_impl(agent_uid=agent_uid, timeout=timeout)


@agent_session_group.command("list")
def agent_session_list_cmd(
    agent_uid: str | None = pydantic_option(
        AGENT_SESSION_MODEL_REF,
        "agent_uid",
        None,
        "--agent-uid",
        help="Agent UID to scope the session list.",
    ),
    filter_entries: list[str] | None = typer.Option(None, "--filter", help=LIST_FILTER_OPTION_HELP),
    show_filters: bool = typer.Option(
        False, "--show-filters", help="Show the filters supported by this list command and exit."
    ),
    timeout: int | None = typer.Option(None, "--timeout", help="Request timeout in seconds"),
):
    """
    List agent sessions, optionally scoped to one agent.

    Uses SDK client `AgentSession.filter()` as the single source of truth.

    Examples
    --------
    ```bash
    mainsequence agent session list
    mainsequence agent session list --agent-uid e0e75693-4110-464c-93e0-82c7fd9c9a23
    mainsequence agent session list --agent-uid e0e75693-4110-464c-93e0-82c7fd9c9a23 --filter status=running
    ```
    """
    _agent_session_list_impl(
        agent_uid=agent_uid,
        timeout=timeout,
        filter_entries=filter_entries,
        show_filters=show_filters,
    )


@agent_session_group.command("get_or_create")
def agent_session_get_or_create_cmd(
    agent_uid: str = pydantic_argument(
        AGENT_MODEL_REF,
        "uid",
        ...,
        help="Agent UID.",
    ),
    session_uid: str | None = pydantic_option(
        AGENT_SESSION_MODEL_REF,
        "uid",
        None,
        "--session-uid",
        help="Existing agent session UID to resolve for this agent.",
    ),
    handle_unique_id: str | None = typer.Option(
        None,
        "--handle-unique-id",
        help="Reusable session handle key to get or create a session.",
    ),
    name: str | None = typer.Option(
        None,
        "--name",
        help="Human-readable session display name used when creating a handle-backed session.",
    ),
    parent_session_uid: str | None = typer.Option(
        None,
        "--parent-session-uid",
        help="Parent or origin agent session UID used when creating a handle-backed session.",
    ),
    llm_provider: str | None = typer.Option(
        None,
        "--llm-provider",
        help="Session LLM provider override used when creating a handle-backed session.",
    ),
    llm_model: str | None = typer.Option(
        None,
        "--llm-model",
        help="Session LLM model override used when creating a handle-backed session.",
    ),
    llm_thinking: str | None = typer.Option(
        None,
        "--llm-thinking",
        help="Session thinking/reasoning override used when creating a handle-backed session.",
    ),
    timeout: int | None = typer.Option(None, "--timeout", help="Request timeout in seconds"),
):
    """
    Get an existing agent session by UID, or get/create one by handle.

    Sends exactly one lookup key to the backend: `session_uid` or `handle_unique_id`.

    Examples
    --------
    ```bash
    mainsequence agent session get_or_create e0e75693-4110-464c-93e0-82c7fd9c9a23 --session-uid 3f1cc452-43ec-49cb-b2ba-87dbac164d29
    mainsequence agent session get_or_create e0e75693-4110-464c-93e0-82c7fd9c9a23 --handle-unique-id portfolio-review-q2-2026 --name "Quarterly portfolio review"
    ```
    """
    _agent_session_get_or_create_impl(
        agent_uid=agent_uid,
        session_uid=session_uid,
        handle_unique_id=handle_unique_id,
        name=name,
        parent_session_uid=parent_session_uid,
        llm_provider=llm_provider,
        llm_model=llm_model,
        llm_thinking=llm_thinking,
        timeout=timeout,
    )


@agent_session_a2a_group.command("send")
def agent_session_a2a_send_cmd(
    agent_session_uid_or_handle: str = pydantic_argument(
        AGENT_SESSION_MODEL_REF,
        "uid",
        ...,
        help="Agent session UID, or cached A2A handle.",
    ),
    target_agent_uid: str | None = typer.Option(
        None,
        "--target-agent-uid",
        help="Target agent UID used to create or resolve a handle on first use.",
    ),
    name: str | None = typer.Option(
        None,
        "--name",
        help="Optional session name used only when resolving a handle with --target-agent-uid.",
    ),
    parent_session_uid: str | None = typer.Option(
        None,
        "--parent-session-uid",
        help="Optional parent session UID used only when resolving a handle with --target-agent-uid.",
    ),
    message: str | None = typer.Option(
        None,
        "--message",
        help="Plain text message to send using the standard A2A message protocol.",
    ),
    message_file: pathlib.Path | None = typer.Option(
        None,
        "--message-file",
        help="Path to a UTF-8 text file containing the A2A message.",
    ),
    files: list[pathlib.Path] | None = typer.Option(
        None,
        "--file",
        help="Inline file attachment to send as an A2A raw part.",
    ),
    media_types: list[str] | None = typer.Option(
        None,
        "--media-type",
        help="Media type for each --file. Defaults to application/pdf.",
    ),
    strict_dictionary: bool = typer.Option(
        False,
        "--strict-dictionary",
        help="Request a strict JSON dictionary response through the standard A2A output contract.",
    ),
    json_repair_attempts: int = typer.Option(
        3,
        "--json-repair-attempts",
        help="JSON repair attempts for --strict-dictionary.",
    ),
    message_id: str | None = typer.Option(
        None,
        "--message-id",
        help="Stable A2A message.messageId to preserve request identity across a retry.",
    ),
    response_kind: str = typer.Option(
        "message",
        "--response-kind",
        help=(
            "Select the A2A result contract. message: wait for the Agent's answer "
            "within the platform's Message limit; a Message that reaches the limit "
            "fails and is not retried. task: get a Task back for longer work, when "
            "the Agent advertises it."
        ),
    ),
    timeout: int | None = typer.Option(
        None,
        "--timeout",
        help=(
            "Total time budget in seconds for the A2A send: waiting for the Agent "
            "runtime to become ready, the request and the response. "
            "Resolving a handle first is a separate request with the same budget. "
            "It can only shorten waits; it cannot extend the platform's limits."
        ),
    ),
):
    """
    Send one standard A2A message to an existing session UID or cached handle.
    """
    _agent_session_a2a_send_impl(
        agent_session_uid_or_handle=agent_session_uid_or_handle,
        target_agent_uid=target_agent_uid,
        name=name,
        parent_session_uid=parent_session_uid,
        message=message,
        message_file=message_file,
        files=files,
        media_types=media_types,
        strict_dictionary=strict_dictionary,
        json_repair_attempts=json_repair_attempts,
        message_id=message_id,
        response_kind=response_kind,
        timeout=timeout,
    )


@agent_session_group.command("detail")
def agent_session_detail_cmd(
    agent_session_uid: str = pydantic_argument(
        AGENT_SESSION_MODEL_REF, "uid", ..., help="Agent session UID."
    ),
    timeout: int | None = typer.Option(None, "--timeout", help="Request timeout in seconds"),
):
    """
    Show one agent session in detail by agent session UID.

    Uses SDK client `AgentSession.get()` as the single source of truth.

    Examples
    --------
    ```bash
    mainsequence agent session detail 3f1cc452-43ec-49cb-b2ba-87dbac164d29
    mainsequence agent session detail 3f1cc452-43ec-49cb-b2ba-87dbac164d29 --timeout 60
    ```
    """
    _agent_session_detail_impl(agent_session_uid=agent_session_uid, timeout=timeout)


@agent_session_group.command("logs")
def agent_session_logs_cmd(
    agent_session_uid: str = pydantic_argument(
        AGENT_SESSION_MODEL_REF,
        "uid",
        ...,
        help="Agent session UID.",
    ),
    start: float | None = typer.Option(
        None, "--start", help="Window start as epoch seconds or milliseconds."
    ),
    end: float | None = typer.Option(
        None, "--end", help="Window end as epoch seconds or milliseconds."
    ),
    cursor: str | None = typer.Option(None, "--cursor", help="Opaque continuation cursor."),
    limit: int | None = typer.Option(None, "--limit", min=1, max=500),
    severity: str | None = typer.Option(None, "--severity"),
    request_id: str | None = typer.Option(None, "--request-id"),
    event: str | None = typer.Option(None, "--event"),
    outcome: str | None = typer.Option(None, "--outcome"),
    timeout: int | None = typer.Option(None, "--timeout"),
):
    """Read logs fixed to one AgentSession owner path."""
    _require_login()
    try:
        payload = get_agent_session_logs(
            agent_session_uid,
            start=start,
            end=end,
            cursor=cursor,
            limit=limit,
            severity=severity,
            request_id=request_id,
            event=event,
            outcome=outcome,
            timeout=timeout,
        )
    except ApiError as e:
        error(f"Agent session logs fetch failed: {e}")
        raise typer.Exit(1) from e
    _render_owner_logs(payload, title="Agent Session Logs")


@agent_access_group.command("list")
def agent_access_list_cmd(
    agent_uid: str = typer.Argument(..., help="Agent UID."),
    timeout: int | None = typer.Option(None, "--timeout", help="Request timeout in seconds"),
):
    """
    List the policies attached to one Agent, and the access the platform computes.

    It needs the Agent's read_access action, which editor and owner hold.

    Examples
    --------
    ```bash
    mainsequence agent access list <AGENT_UID>
    mainsequence agent access list <AGENT_UID> --json
    ```
    """
    _object_access_list_impl(
        fetch_fn=get_agent_access,
        object_label="Agent",
        object_uid=agent_uid,
        timeout=timeout,
    )


@agent_access_group.command("grant")
def agent_access_grant_cmd(
    agent_uid: str = typer.Argument(..., help="Agent UID."),
    policy: str = typer.Argument(
        ...,
        help="Policy name of the Agent type, for example user, or its id, agents.user.",
    ),
    user_uid: uuid.UUID | None = typer.Option(
        None, "--user", help="UID of the person or workload identity to give the policy to."
    ),
    principal_team_uid: uuid.UUID | None = typer.Option(
        None, "--team", help="UID of the team to give the policy to."
    ),
    timeout: int | None = typer.Option(None, "--timeout", help="Request timeout in seconds"),
):
    """
    Give a policy on one Agent to a person, a workload identity or a team.

    The policies are viewer (talks to the Agent, gives it Tasks and sees all its
    Tasks), user (talks to it and gives it Tasks, seeing only the Tasks they
    asked for), operator (also stops any Task or session run), editor (also
    configures the Agent and its runtime, deletes it and manages what its
    workload can reach) and owner. They also decide the Agent's runtime release.
    Pass exactly one of --user or --team. It needs the Agent's manage_access
    action, which owner holds, and every action of the policy. `mainsequence
    access policies --type agents` lists the policies.

    Examples
    --------
    ```bash
    mainsequence agent access grant <AGENT_UID> user --user <USER_UID>
    mainsequence agent access grant <AGENT_UID> viewer --team <TEAM_UID>
    ```
    """
    _object_access_grant_impl(
        attach_fn=attach_agent_policy,
        object_label="Agent",
        object_uid=agent_uid,
        policy=policy,
        user_uid=user_uid,
        principal_team_uid=principal_team_uid,
        timeout=timeout,
    )


@agent_access_group.command("revoke")
def agent_access_revoke_cmd(
    agent_uid: str = typer.Argument(..., help="Agent UID."),
    binding_uid: uuid.UUID = typer.Argument(
        ..., help="UID of the binding to detach, from `access list`."
    ),
    timeout: int | None = typer.Option(None, "--timeout", help="Request timeout in seconds"),
):
    """
    Detach one policy binding from one Agent.

    It needs the Agent's manage_access action; removing your own binding is
    always allowed.

    Examples
    --------
    ```bash
    mainsequence agent access revoke <AGENT_UID> <BINDING_UID>
    ```
    """
    _object_access_revoke_impl(
        detach_fn=detach_agent_policy,
        object_label="Agent",
        object_uid=agent_uid,
        binding_uid=binding_uid,
        timeout=timeout,
    )


@agent_access_group.command("explain")
def agent_access_explain_cmd(
    agent_uid: str = typer.Argument(..., help="Agent UID."),
    action: str = typer.Argument(..., help="Action id of the Agent type, for example agents.use."),
    user_uid: uuid.UUID | None = typer.Option(
        None, "--user", help="UID of the User to explain for. Without it, you."
    ),
    timeout: int | None = typer.Option(None, "--timeout", help="Request timeout in seconds"),
):
    """
    Explain why you, or another User, may or may not perform an action on one Agent.

    Asking about someone else needs the Agent's read_access action.
    agents.set_acts_for_requester is in no policy: only Organization admins turn
    on acting for the requester.

    Examples
    --------
    ```bash
    mainsequence agent access explain <AGENT_UID> agents.use
    mainsequence agent access explain <AGENT_UID> agents.read_tasks --user <USER_UID>
    ```
    """
    _object_access_explain_impl(
        explain_fn=explain_agent_access,
        object_label="Agent",
        object_uid=agent_uid,
        action=action,
        user_uid=user_uid,
        timeout=timeout,
    )


@constants.command("list")
def constants_list_cmd(
    filter_entries: list[str] | None = typer.Option(None, "--filter", help=LIST_FILTER_OPTION_HELP),
    show_filters: bool = typer.Option(
        False, "--show-filters", help="Show the filters supported by this list command and exit."
    ),
    timeout: int | None = typer.Option(None, "--timeout", help="Request timeout in seconds"),
):
    """
    List constants visible to the authenticated user.

    Uses SDK client `Constant.filter()` as the single source of truth.
    Names containing a double underscore display the prefix before `__`
    as the terminal `Category`, for example `ASSETS__MASTER` => `ASSETS`.

    Examples
    --------
    ```bash
    mainsequence constants list
    mainsequence constants list --show-filters
    mainsequence constants list --filter name__in=ASSETS__MASTER,APP__MODE
    ```
    """
    _constants_list_impl(
        timeout=timeout,
        filter_entries=filter_entries,
        show_filters=show_filters,
    )


@constants.command("create")
def constants_create_cmd(
    name: str | None = typer.Argument(None, help="Constant name, for example ASSETS__MASTER."),
    value: str | None = typer.Argument(
        None,
        help="Constant value. JSON is parsed when valid; otherwise it is stored as a string.",
    ),
    timeout: int | None = typer.Option(None, "--timeout", help="Request timeout in seconds"),
):
    """
    Create one constant.

    Only `name` and `value` are accepted by this CLI flow.
    Names containing a double underscore display the prefix before `__`
    as the terminal `Category`, for example `ASSETS__MASTER` => `ASSETS`.

    Examples
    --------
    ```bash
    mainsequence constants create APP__MODE production
    mainsequence constants create ASSETS__MASTER '{"dataset":"bloomberg"}'
    ```
    """
    _constants_create_impl(name=name, value=value, timeout=timeout)


@constants.command("delete")
def constants_delete_cmd(
    constant_uid: str = typer.Argument(..., help="Constant UID."),
    timeout: int | None = typer.Option(None, "--timeout", help="Request timeout in seconds"),
):
    """
    Delete one constant.

    The command always requires typed verification before the delete call is executed.

    Examples
    --------
    ```bash
    mainsequence constants delete 498d499f-b74c-43f7-acf1-2e2955ad0e6b
    ```
    """
    _constants_delete_impl(constant_uid=constant_uid, timeout=timeout)


@constants_access_group.command("list")
def constants_access_list_cmd(
    constant_uid: str = typer.Argument(..., help="Constant UID."),
    timeout: int | None = typer.Option(None, "--timeout", help="Request timeout in seconds"),
):
    """
    List the policies attached to one constant, and the access the platform computes.

    It needs the constant's read_access action, which editor and owner hold.

    Examples
    --------
    ```bash
    mainsequence constants access list <CONSTANT_UID>
    mainsequence constants access list <CONSTANT_UID> --json
    ```
    """
    _object_access_list_impl(
        fetch_fn=get_constant_access,
        object_label="Constant",
        object_uid=constant_uid,
        timeout=timeout,
    )


@constants_access_group.command("grant")
def constants_access_grant_cmd(
    constant_uid: str = typer.Argument(..., help="Constant UID."),
    policy: str = typer.Argument(
        ...,
        help="Policy name of the constant type, for example reader, or its id, constants.reader.",
    ),
    user_uid: uuid.UUID | None = typer.Option(
        None, "--user", help="UID of the person or workload identity to give the policy to."
    ),
    principal_team_uid: uuid.UUID | None = typer.Option(
        None, "--team", help="UID of the team to give the policy to."
    ),
    timeout: int | None = typer.Option(None, "--timeout", help="Request timeout in seconds"),
):
    """
    Give a policy on one constant to a person, a workload identity or a team.

    The policies are reader, editor and owner. Pass exactly one of --user or
    --team. It needs the constant's manage_access action, which owner holds, and
    every action of the policy. `mainsequence access policies --type constants`
    lists the policies.

    Examples
    --------
    ```bash
    mainsequence constants access grant <CONSTANT_UID> reader --user <USER_UID>
    mainsequence constants access grant <CONSTANT_UID> editor --team <TEAM_UID>
    ```
    """
    _object_access_grant_impl(
        attach_fn=attach_constant_policy,
        object_label="Constant",
        object_uid=constant_uid,
        policy=policy,
        user_uid=user_uid,
        principal_team_uid=principal_team_uid,
        timeout=timeout,
    )


@constants_access_group.command("revoke")
def constants_access_revoke_cmd(
    constant_uid: str = typer.Argument(..., help="Constant UID."),
    binding_uid: uuid.UUID = typer.Argument(
        ..., help="UID of the binding to detach, from `access list`."
    ),
    timeout: int | None = typer.Option(None, "--timeout", help="Request timeout in seconds"),
):
    """
    Detach one policy binding from one constant.

    It needs the constant's manage_access action; removing your own binding is
    always allowed.

    Examples
    --------
    ```bash
    mainsequence constants access revoke <CONSTANT_UID> <BINDING_UID>
    ```
    """
    _object_access_revoke_impl(
        detach_fn=detach_constant_policy,
        object_label="Constant",
        object_uid=constant_uid,
        binding_uid=binding_uid,
        timeout=timeout,
    )


@constants_access_group.command("explain")
def constants_access_explain_cmd(
    constant_uid: str = typer.Argument(..., help="Constant UID."),
    action: str = typer.Argument(
        ..., help="Action id of the constant type, for example constants.update."
    ),
    user_uid: uuid.UUID | None = typer.Option(
        None, "--user", help="UID of the User to explain for. Without it, you."
    ),
    timeout: int | None = typer.Option(None, "--timeout", help="Request timeout in seconds"),
):
    """
    Explain why you, or another User, may or may not perform an action on one constant.

    Asking about someone else needs the constant's read_access action.

    Examples
    --------
    ```bash
    mainsequence constants access explain <CONSTANT_UID> constants.update
    mainsequence constants access explain <CONSTANT_UID> constants.read --user <USER_UID>
    ```
    """
    _object_access_explain_impl(
        explain_fn=explain_constant_access,
        object_label="Constant",
        object_uid=constant_uid,
        action=action,
        user_uid=user_uid,
        timeout=timeout,
    )


@secrets.command("list")
def secrets_list_cmd(
    filter_entries: list[str] | None = typer.Option(None, "--filter", help=LIST_FILTER_OPTION_HELP),
    show_filters: bool = typer.Option(
        False, "--show-filters", help="Show the filters supported by this list command and exit."
    ),
    timeout: int | None = typer.Option(None, "--timeout", help="Request timeout in seconds"),
):
    """
    List secrets visible to the authenticated user.

    Uses SDK client `Secret.filter()` as the single source of truth.

    Examples
    --------
    ```bash
    mainsequence secrets list
    mainsequence secrets list --show-filters
    mainsequence secrets list --filter name__in=API_KEY,DB_PASSWORD
    ```
    """
    _secrets_list_impl(
        timeout=timeout,
        filter_entries=filter_entries,
        show_filters=show_filters,
    )


@secrets.command("create")
def secrets_create_cmd(
    name: str | None = typer.Argument(None, help="Secret name."),
    value: str | None = typer.Argument(None, help="Secret value."),
    timeout: int | None = typer.Option(None, "--timeout", help="Request timeout in seconds"),
):
    """
    Create one secret.

    Only `name` and `value` are accepted by this CLI flow.

    Examples
    --------
    ```bash
    mainsequence secrets create API_KEY super-secret-value
    ```
    """
    _secrets_create_impl(name=name, value=value, timeout=timeout)


@secrets.command("delete")
def secrets_delete_cmd(
    secret_uid: str = typer.Argument(..., help="Secret UID."),
    timeout: int | None = typer.Option(None, "--timeout", help="Request timeout in seconds"),
):
    """
    Delete one secret.

    The command always requires typed verification before the delete call is executed.
    It reads the secret first, for the preview. Reading needs the secret's
    read_value action and deleting its delete action, which editor and owner
    hold; a secret the platform manages cannot be deleted.

    Examples
    --------
    ```bash
    mainsequence secrets delete 498d499f-b74c-43f7-acf1-2e2955ad0e6b
    ```
    """
    _secrets_delete_impl(secret_uid=secret_uid, timeout=timeout)


@secrets_access_group.command("list")
def secrets_access_list_cmd(
    secret_uid: str = typer.Argument(..., help="Secret UID."),
    timeout: int | None = typer.Option(None, "--timeout", help="Request timeout in seconds"),
):
    """
    List the policies attached to one secret, and the access the platform computes.

    It needs the secret's read_access action, which editor and owner hold.

    Examples
    --------
    ```bash
    mainsequence secrets access list <SECRET_UID>
    mainsequence secrets access list <SECRET_UID> --json
    ```
    """
    _object_access_list_impl(
        fetch_fn=get_secret_access,
        object_label="Secret",
        object_uid=secret_uid,
        timeout=timeout,
    )


@secrets_access_group.command("grant")
def secrets_access_grant_cmd(
    secret_uid: str = typer.Argument(..., help="Secret UID."),
    policy: str = typer.Argument(
        ...,
        help="Policy name of the secret type, for example reader, or its id, secrets.reader.",
    ),
    user_uid: uuid.UUID | None = typer.Option(
        None, "--user", help="UID of the person or workload identity to give the policy to."
    ),
    principal_team_uid: uuid.UUID | None = typer.Option(
        None, "--team", help="UID of the team to give the policy to."
    ),
    timeout: int | None = typer.Option(None, "--timeout", help="Request timeout in seconds"),
):
    """
    Give a policy on one secret to a person, a workload identity or a team.

    The policies are reader (sees the secret, never its value), value_reader
    (also reads its current value), editor and owner. Pass exactly one of
    --user or --team. It needs the secret's manage_access action, which owner
    holds, and every action of the policy. `mainsequence access policies --type
    secrets` lists the policies.

    Examples
    --------
    ```bash
    mainsequence secrets access grant <SECRET_UID> value_reader --user <USER_UID>
    mainsequence secrets access grant <SECRET_UID> editor --team <TEAM_UID>
    ```
    """
    _object_access_grant_impl(
        attach_fn=attach_secret_policy,
        object_label="Secret",
        object_uid=secret_uid,
        policy=policy,
        user_uid=user_uid,
        principal_team_uid=principal_team_uid,
        timeout=timeout,
    )


@secrets_access_group.command("revoke")
def secrets_access_revoke_cmd(
    secret_uid: str = typer.Argument(..., help="Secret UID."),
    binding_uid: uuid.UUID = typer.Argument(
        ..., help="UID of the binding to detach, from `access list`."
    ),
    timeout: int | None = typer.Option(None, "--timeout", help="Request timeout in seconds"),
):
    """
    Detach one policy binding from one secret.

    It needs the secret's manage_access action; removing your own binding is
    always allowed.

    Examples
    --------
    ```bash
    mainsequence secrets access revoke <SECRET_UID> <BINDING_UID>
    ```
    """
    _object_access_revoke_impl(
        detach_fn=detach_secret_policy,
        object_label="Secret",
        object_uid=secret_uid,
        binding_uid=binding_uid,
        timeout=timeout,
    )


@secrets_access_group.command("explain")
def secrets_access_explain_cmd(
    secret_uid: str = typer.Argument(..., help="Secret UID."),
    action: str = typer.Argument(
        ..., help="Action id of the secret type, for example secrets.read_value."
    ),
    user_uid: uuid.UUID | None = typer.Option(
        None, "--user", help="UID of the User to explain for. Without it, you."
    ),
    timeout: int | None = typer.Option(None, "--timeout", help="Request timeout in seconds"),
):
    """
    Explain why you, or another User, may or may not perform an action on one secret.

    Asking about someone else needs the secret's read_access action.

    Examples
    --------
    ```bash
    mainsequence secrets access explain <SECRET_UID> secrets.read_value
    mainsequence secrets access explain <SECRET_UID> secrets.update_value --user <USER_UID>
    ```
    """
    _object_access_explain_impl(
        explain_fn=explain_secret_access,
        object_label="Secret",
        object_uid=secret_uid,
        action=action,
        user_uid=user_uid,
        timeout=timeout,
    )


# ---------- Base images group ----------


def _format_cloud_tenancy_label(tenancy: dict[str, object]) -> str:
    return str(tenancy.get("display_name") or tenancy.get("name") or tenancy.get("uid") or "-")


def _format_platform_base_image_update(image: dict[str, object]) -> str:
    update_status = str(image.get("update_status") or "")
    if update_status == "pending":
        return "Update pending"
    if update_status == "running":
        return "Update running"
    if update_status == "failed":
        detail = str(image.get("update_error") or "").strip()
        return f"Update failed: {detail}" if detail else "Update failed"
    if image.get("update_available") is True:
        return "Update available"
    if image.get("update_available") is False and image.get("tenancy_version"):
        return "Up to date"
    return "-"


def _format_organization_base_image_status(image: dict[str, object]) -> str:
    check_status = str(image.get("check_status") or "")
    if check_status == "pending":
        return "Not built on yet"
    if check_status == "ready":
        return "Ready"
    if check_status == "failed":
        detail = str(image.get("check_detail") or "").strip()
        return f"Failed: {detail}" if detail else "Failed"
    return check_status or "-"


def _format_organization_base_image_preview(image: dict[str, object]) -> list[tuple[str, str]]:
    return [
        ("UID", str(image.get("uid") or "-")),
        ("Title", str(image.get("title") or "-")),
        ("Type", str(image.get("code_repository_type") or "-")),
        ("Image", str(image.get("image") or "-")),
        ("Digest", str(image.get("digest") or "-")),
        ("Status", _format_organization_base_image_status(image)),
    ]


def _base_images_list_impl(*, timeout: int | None) -> None:
    _require_login()

    try:
        platform_images = list_platform_base_images(timeout=timeout)
        organization_images = list_organization_base_images(timeout=timeout)
    except ApiError as e:
        error(f"Base images fetch failed: {e}")
        raise typer.Exit(1) from e

    if _emit_json({"main_sequence": platform_images, "organization": organization_images}):
        return

    if platform_images:
        print_table(
            "Main Sequence",
            ["UID", "Title", "Type", "Version", "In your cloud account", "Update"],
            [
                [
                    str(image.get("uid") or "-"),
                    str(image.get("title") or "-"),
                    str(image.get("code_repository_type") or "-"),
                    str(image.get("version") or "-"),
                    str(image.get("tenancy_version") or "-"),
                    _format_platform_base_image_update(image),
                ]
                for image in platform_images
            ],
        )
        # An address is printed on a line of its own, never in a table cell: a table folds
        # a long address over several lines, and a folded address cannot be copied.
        held = [image for image in platform_images if image.get("tenancy_image_uri")]
        if held:
            info(
                "Where each image is in the registry of your cloud account. "
                "The commands that pull from it sign Docker in for you:"
            )
            for image in held:
                typer.echo(f"  {image.get('title') or image.get('uid') or '-'}")
                typer.echo(f"    {image.get('tenancy_image_uri')}")
    else:
        info("Main Sequence: no base images.")

    if organization_images:
        print_table(
            "Your Organization",
            ["UID", "Title", "Type", "Image", "Status"],
            [
                [
                    str(image.get("uid") or "-"),
                    str(image.get("title") or "-"),
                    str(image.get("code_repository_type") or "-"),
                    str(image.get("image") or "-"),
                    _format_organization_base_image_status(image),
                ]
                for image in organization_images
            ],
        )
    else:
        info("Your Organization: no base images registered.")
    info(
        f"Total base images: {len(platform_images)} of Main Sequence, "
        f"{len(organization_images)} of your Organization"
    )


def _base_images_update_impl(
    *,
    cloud_uid: str | None,
    branch_uids: list[str] | None,
    timeout: int | None,
) -> None:
    _require_login()

    named_branch_uids = list(
        dict.fromkeys(uid.strip() for uid in (branch_uids or []) if uid.strip())
    )
    target_uid = (cloud_uid or "").strip()
    if not target_uid:
        try:
            tenancies = list_cloud_tenancies(timeout=timeout)
        except ApiError as e:
            error(f"Cloud accounts fetch failed: {e}")
            raise typer.Exit(1) from e

        if not tenancies:
            error("Your Organization has no cloud account.")
            raise typer.Exit(1)
        if len(tenancies) > 1:
            lines = "\n".join(
                f"  {tenancy.get('uid') or '-'}  {_format_cloud_tenancy_label(tenancy)} "
                f"({tenancy.get('provider') or '-'}, {tenancy.get('status') or '-'})"
                for tenancy in tenancies
            )
            error(
                f"Your Organization has {len(tenancies)} cloud accounts. "
                f"Pass --cloud <UID> with one of:\n{lines}"
            )
            raise typer.Exit(1)
        target_uid = str(tenancies[0].get("uid") or "").strip()
        if not target_uid:
            error("The cloud account has no UID.")
            raise typer.Exit(1)

    try:
        update = update_cloud_tenancy_images(
            target_uid,
            branch_uids=named_branch_uids,
            timeout=timeout,
        )
    except ApiError as e:
        error(f"Base images update failed: {e}")
        raise typer.Exit(1) from e

    if _emit_json({**update, "branch_uids": named_branch_uids}):
        return

    tenancy = update.get("cloud_tenancy")
    label = _format_cloud_tenancy_label(tenancy) if isinstance(tenancy, dict) else target_uid
    if update.get("started"):
        success(f"Copying the newest Main Sequence base images into {label}.")
        info("Nothing is rebuilt or redeployed. `mainsequence base-images list` shows the copy.")
    else:
        info(f"{label} already holds the newest Main Sequence base images: nothing to copy.")
    if named_branch_uids:
        info(
            "Branches that build on the newest version from their next build: "
            f"{', '.join(named_branch_uids)}"
        )


def _base_images_register_impl(
    *,
    image: str,
    title: str,
    description: str,
    code_repository_type: str,
    timeout: int | None,
) -> None:
    _require_login()

    image_address = (image or "").strip()
    if not image_address:
        error("The image's address is required.")
        raise typer.Exit(1)
    image_title = (title or "").strip()
    if not image_title:
        error("A title is required.")
        raise typer.Exit(1)

    try:
        registered = register_organization_base_image(
            image=image_address,
            title=image_title,
            description=description or "",
            code_repository_type=code_repository_type,
            timeout=timeout,
        )
    except ApiError as e:
        error(f"Base image registration failed: {e}")
        raise typer.Exit(1) from e

    if _emit_json(registered):
        return

    success(f"Base image registered: {image_title}")
    print_kv("Registered Base Image", _format_organization_base_image_preview(registered))
    info("Nothing ran on the image. The first build made on it checks it.")


def _base_images_remove_impl(
    *,
    image_uid: str,
    yes: bool,
    timeout: int | None,
) -> None:
    _require_login()

    try:
        image = get_organization_base_image(image_uid, timeout=timeout)
    except ApiError as e:
        error(f"Base image fetch failed: {e}")
        raise typer.Exit(1) from e

    # With --yes and --json nothing is asked, so the output stays the JSON alone.
    if not (yes and _json_output_enabled()):
        _confirm_delete_action(
            preview_title="Base Image Remove Preview",
            preview_items=_format_organization_base_image_preview(image),
            prompt_text=f"Remove base image {image_uid} from the platform?",
            yes=yes,
        )

    try:
        remove_organization_base_image(image_uid, timeout=timeout)
    except ApiError as e:
        error(f"Base image removal failed: {e}")
        raise typer.Exit(1) from e

    if _emit_json(image):
        return

    success(f"Base image removed: uid={image_uid}")
    info("It stays in your registry, and what was built on it keeps running.")


@base_images_group.command("list")
def base_images_list_cmd(
    timeout: int | None = typer.Option(None, "--timeout", help="Request timeout in seconds"),
):
    """
    List the base images your code repositories can build on.

    Prints two groups. "Main Sequence" has the base images the platform
    publishes, of every repository type: the newest published version, the
    version your Organization's cloud account holds, and whether an update can
    be copied with `update`. "Your Organization" has the images your
    Organization registered with `register`, each with the type of repositories
    it is for and its state: "Not built on yet" until a build is made on it,
    then "Ready", or "Failed" with the reason.

    Uses SDK client `CodeRepositoryBaseImage.filter()` and
    `OrganizationBaseImage.filter()` as the single source of truth.

    Examples
    --------
    ```bash
    mainsequence base-images list
    mainsequence base-images list --json
    ```
    """
    _base_images_list_impl(timeout=timeout)


@base_images_group.command("update")
def base_images_update_cmd(
    cloud_uid: str | None = typer.Option(
        None,
        "--cloud",
        metavar="UID",
        help="UID of the cloud account to update. Needed when your Organization has several.",
    ),
    branch_uids: list[str] | None = typer.Option(
        None,
        "--branch",
        metavar="UID",
        help="UID of a branch that builds on the new version from its next build. Repeatable.",
    ),
    timeout: int | None = typer.Option(None, "--timeout", help="Request timeout in seconds"),
):
    """
    Copy the newest Main Sequence base images into your Organization's cloud account.

    Copies the newest published version of every base image the platform
    publishes. Nothing is rebuilt or redeployed. A branch named with `--branch`
    builds on the new version from its next build; every other branch keeps
    the version it builds on.

    When your Organization has one cloud account, it is used. When it has
    several, the command lists them and asks for `--cloud`. The cloud account
    has to be active; otherwise the platform refuses and the command prints its
    message. It needs the cloud-tenancies.operate action.

    Examples
    --------
    ```bash
    mainsequence base-images update
    mainsequence base-images update --branch <BRANCH_UID> --branch <OTHER_BRANCH_UID>
    mainsequence base-images update --cloud <CLOUD_ACCOUNT_UID> --json
    ```
    """
    _base_images_update_impl(cloud_uid=cloud_uid, branch_uids=branch_uids, timeout=timeout)


@base_images_group.command("register")
def base_images_register_cmd(
    image: str = typer.Argument(
        ...,
        metavar="IMAGE",
        help=(
            "The image's address in the registry of your Organization's cloud account, "
            "with a tag or a digest."
        ),
    ),
    title: str = typer.Option(..., "--title", help="Name to show for the image."),
    description: str = typer.Option("", "--description", help="What the image is for."),
    code_repository_type: str = typer.Option(
        "python",
        "--code-repository-type",
        help="CodeRepository type the image is for. Only python can be registered.",
    ),
    timeout: int | None = typer.Option(None, "--timeout", help="Request timeout in seconds"),
):
    """
    Register an image of your Organization's own as a base image.

    Your Organization can build its Python repositories on an image of its own.
    The image needs Linux for amd64 processors, a shell, and Python 3.13 or
    newer with pip. Registering runs nothing: the platform reads the image in
    your registry, which can take several seconds, and the first build made on
    the image checks it.

    --code-repository-type is the type of repositories the image is for, and
    python when it is not passed. Only python can be registered: the platform
    refuses any other type, and the command prints its reason. A branch can
    build on the image only when its repository is of that type.

    A registered image is one digest. A new build of your image is registered
    as a new image, and you move the branches to it yourself. A repository
    built on your own image runs whatever that image holds, and needs a
    requirements.txt or pyproject.toml at its root.

    When the platform refuses the image, the command prints its reason. It
    needs the cloud-tenancies.manage_base_images action, which Organization
    administrators hold.

    Examples
    --------
    ```bash
    mainsequence base-images register <REGISTRY>/<REPOSITORY>:<TAG> --title "Research Python 3.13"
    mainsequence base-images register <REGISTRY>/<REPOSITORY>:<TAG> --title "Research Python 3.13" --code-repository-type python
    mainsequence base-images register <REGISTRY>/<REPOSITORY>@sha256:<DIGEST> --title "Research Python 3.13" --description "With the vendor's drivers"
    ```
    """
    _base_images_register_impl(
        image=image,
        title=title,
        description=description,
        code_repository_type=code_repository_type,
        timeout=timeout,
    )


@base_images_group.command("remove")
def base_images_remove_cmd(
    image_uid: str = typer.Argument(..., help="UID of the registered base image."),
    yes: bool = typer.Option(False, "--yes", help="Remove without confirmation."),
    timeout: int | None = typer.Option(None, "--timeout", help="Request timeout in seconds"),
):
    """
    Remove one of your Organization's own base images from the platform.

    Removing takes the image off the platform only: it stays in your registry,
    and what was built on it keeps running. The command reads the image first,
    for the preview, and asks for confirmation. The platform refuses while
    branches build on the image, and the command prints its reason.

    Examples
    --------
    ```bash
    mainsequence base-images remove <BASE_IMAGE_UID>
    mainsequence base-images remove <BASE_IMAGE_UID> --yes
    ```
    """
    _base_images_remove_impl(image_uid=image_uid, yes=yes, timeout=timeout)


# ---------- CodeRepository group ----------


@code_repository_list_group.callback(invoke_without_command=True)
def code_repository_list(
    ctx: typer.Context,
    filter_entries: list[str] | None = typer.Option(None, "--filter", help=LIST_FILTER_OPTION_HELP),
    show_filters: bool = typer.Option(
        False, "--show-filters", help="Show the filters supported by this list command and exit."
    ),
):
    """
    List CodeRepositories visible to the authenticated user.

    The output includes platform CodeRepository identity and registered branches.

    Examples
    --------
    ```bash
    mainsequence code-repository list
    ```
    """
    if ctx.invoked_subcommand is not None:
        return

    _resolve_cli_list_filters(
        model_ref=None,
        filter_entries=filter_entries,
        show_filters=show_filters,
        command_label="CodeRepositories",
    )

    _require_login()
    items = get_code_repositories()
    if _emit_json(items):
        return
    typer.echo(_render_code_repositories_table(items))


@code_repository.command("validate-name")
def code_repository_validate_name_cmd(
    code_repository_name: str = typer.Argument(..., help="CodeRepository name to validate."),
    timeout: int | None = typer.Option(None, "--timeout", help="Request timeout in seconds"),
):
    """
    Validate whether a code repository name is available for creation on the platform.

    Examples
    --------
    ```bash
    mainsequence code-repository validate-name "Rates Platform"
    mainsequence code-repository validate-name tutorial-repository --timeout 60
    ```
    """
    _require_login()

    normalized_code_repository_name = (code_repository_name or "").strip()
    if not normalized_code_repository_name:
        error("CodeRepository name is required.")
        raise typer.Exit(1)

    try:
        payload = validate_code_repository_name(
            code_repository_name=normalized_code_repository_name, timeout=timeout
        )
    except ApiError as e:
        error(f"CodeRepository name validation failed: {e}")
        raise typer.Exit(1) from e

    if _emit_json(payload):
        return

    normalized = payload.get("normalized") or {}
    print_kv(
        "CodeRepository Name Validation",
        [
            (
                "CodeRepository Name",
                str(payload.get("code_repository_name") or normalized_code_repository_name),
            ),
            ("Available", "yes" if payload.get("available") else "no"),
            ("Reason", str(payload.get("reason") or "-")),
            (
                "Slugified CodeRepository Name",
                str(normalized.get("slugified_code_repository_name") or "-"),
            ),
            ("CodeRepository Library Name", str(normalized.get("repository_library_name") or "-")),
        ],
    )

    suggestions = [str(item) for item in list(payload.get("suggestions") or []) if item is not None]
    if suggestions:
        print_table(
            "Suggested CodeRepository Names",
            ["CodeRepository Name"],
            [[item] for item in suggestions],
        )

    if payload.get("available"):
        success(f"CodeRepository name is available: {normalized_code_repository_name}")
        return

    warn(f"CodeRepository name is not available: {normalized_code_repository_name}")
    raise typer.Exit(1)


@code_repository.command("search")
def code_repository_search_cmd(
    q: str = typer.Argument(..., help="CodeRepository search query. Minimum 3 characters."),
    limit: int = typer.Option(
        20, "--limit", min=1, max=100, help="Maximum number of matches to return."
    ),
    timeout: int | None = typer.Option(None, "--timeout", help="Request timeout in seconds"),
):
    """
    Search CodeRepositories visible to the authenticated user.

    Uses SDK client `CodeRepository.quick_search()` as the single source of truth.

    Examples
    --------
    ```bash
    mainsequence code-repository search "tutorial"
    mainsequence code-repository search "rates" --limit 10
    mainsequence code-repository search "161"
    ```
    """
    _require_login()

    normalized_query = (q or "").strip()
    if len(normalized_query) < 3:
        error("CodeRepository search failed: Query must contain at least 3 characters.")
        raise typer.Exit(1)

    try:
        code_repositories = search_code_repositories(normalized_query, limit=limit, timeout=timeout)
    except ApiError as e:
        error(f"CodeRepository search failed: {e}")
        raise typer.Exit(1) from e

    if _emit_json(code_repositories):
        return

    if code_repositories:
        print_table(
            "CodeRepository Search Results",
            ["UID", "CodeRepository Name"],
            [
                [
                    _code_repository_identity_value(code_repository) or "-",
                    str(code_repository.get("code_repository_name") or "-"),
                ]
                for code_repository in code_repositories
            ],
        )
    else:
        info("No CodeRepositories matched the search.")
    info(f'CodeRepository search matches for "{normalized_query}": {len(code_repositories)}')


@code_repository.command("create")
def code_repository_create_cmd(
    code_repository_name: str | None = typer.Argument(None, help="CodeRepository name"),
    code_repository_type: str = typer.Option(
        "python", "--code-repository-type", help="CodeRepository type"
    ),
    default_base_image_uid: str | None = typer.Option(
        None, "--default-base-image-uid", help="Default base image UID"
    ),
    github_org_uid: str | None = typer.Option(
        None, "--github-org-uid", "--organization-uid", help="GitHub organization UID"
    ),
    bootstrap_organization_environment_uid: uuid.UUID | None = typer.Option(
        None,
        "--bootstrap-organization-environment-uid",
        "--environment-uid",
        help="Active Organization Environment UID used for initial branch bootstrap.",
    ),
):
    """
    Create a CodeRepository on the platform.

    If required values are omitted, the command prompts interactively and applies defaults.
    CodeRepository creation creates the logical CodeRepository and its initial `main` CodeRepositoryBranch.

    Parameters
    ----------
    code_repository_name:
        CodeRepository name. If omitted, prompt is shown.
    code_repository_type:
        Immutable type of the logical CodeRepository, shared by every CodeRepositoryBranch.
    default_base_image_uid:
        Default base image UID.
    github_org_uid:
        GitHub organization UID.
    bootstrap_organization_environment_uid:
        Optional active Organization Environment UID. The backend derives its required branch.

    Examples
    --------
    ```bash
    mainsequence code-repository create
    mainsequence code-repository create tutorial-repository
    mainsequence code-repository create tutorial-repository --default-base-image-uid <base_image_uid> --github-org-uid <github_org_uid>
    mainsequence code-repository create tutorial-repository --environment-uid <environment_uid>
    ```
    """
    _require_login()

    try:
        if not code_repository_name:
            code_repository_name = typer.prompt("CodeRepository name").strip()
        code_repository_name = (code_repository_name or "").strip()
        if not code_repository_name:
            error("CodeRepository name is required.")
            raise typer.Exit(1)

        name_validation = validate_code_repository_name(code_repository_name=code_repository_name)
        if not name_validation.get("available"):
            normalized = name_validation.get("normalized") or {}
            reason = str(name_validation.get("reason") or "CodeRepository name is not available.")
            error(reason)
            print_kv(
                "CodeRepository Name Validation",
                [
                    (
                        "CodeRepository Name",
                        str(name_validation.get("code_repository_name") or code_repository_name),
                    ),
                    ("Available", "no"),
                    ("Reason", reason),
                    (
                        "Slugified CodeRepository Name",
                        str(normalized.get("slugified_code_repository_name") or "-"),
                    ),
                    (
                        "CodeRepository Library Name",
                        str(normalized.get("repository_library_name") or "-"),
                    ),
                ],
            )
            suggestions = [
                str(item)
                for item in list(name_validation.get("suggestions") or [])
                if item is not None
            ]
            if suggestions:
                print_table(
                    "Suggested CodeRepository Names",
                    ["CodeRepository Name"],
                    [[item] for item in suggestions],
                )
            raise typer.Exit(1)

        if default_base_image_uid is None:
            img_items = list_code_repository_base_images()
            img_rows: list[list[str]] = []
            for item in img_items:
                uid = _require_item_uid(item, prompt_label="default base image uid")
                name = item.get("title") or f"image-{uid}"
                details = item.get("description") or item.get("latest_digest") or "-"
                img_rows.append([uid, str(name), str(details)])
            default_base_image_uid = _prompt_select_uid(
                title="Available Base Images",
                prompt_label="Default base image uid",
                items=img_items,
                rows=img_rows,
            )

        if github_org_uid is None:
            org_items = list_github_organizations()
            if org_items:
                org_rows: list[list[str]] = []
                for item in org_items:
                    uid = _require_item_uid(item, prompt_label="github organization uid")
                    name = item.get("display_name") or item.get("login") or f"org-{uid}"
                    details = item.get("login") or "-"
                    org_rows.append([uid, str(name), str(details)])
                github_org_uid = _prompt_select_uid(
                    title="Available GitHub Organizations",
                    prompt_label="GitHub organization uid",
                    items=org_items,
                    rows=org_rows,
                )
            else:
                warn(
                    "No GitHub organization is linked to your Organization. Sending the request "
                    "without one; the platform refuses it with github_organization_not_connected "
                    "until an Organization admin with billing access links a GitHub organization."
                )

        created = create_code_repository(
            code_repository_name=code_repository_name,
            code_repository_type=code_repository_type,
            default_base_image_uid=default_base_image_uid,
            github_org_uid=github_org_uid,
            bootstrap_organization_environment_uid=(
                str(bootstrap_organization_environment_uid)
                if bootstrap_organization_environment_uid is not None
                else None
            ),
        )
    except ApiError as e:
        error(f"CodeRepository creation failed: {e}")
        raise typer.Exit(1) from e
    except RuntimeError as e:
        error(str(e))
        raise typer.Exit(1) from e

    code_repository_uid = _code_repository_identity_value(created)
    if _emit_json(created):
        return

    success(
        f"CodeRepository created: {created.get('code_repository_name') or code_repository_name} (uid={code_repository_uid or '-'})"
    )

    branch_names = ", ".join(
        str(item.get("repository_branch") or "-")
        for item in list(created.get("branches") or [])
        if isinstance(item, dict)
    )
    print_kv(
        "CodeRepository",
        [
            ("UID", code_repository_uid or "-"),
            (
                "CodeRepository Name",
                str(created.get("code_repository_name") or code_repository_name),
            ),
            ("Branches", branch_names or "-"),
        ],
    )
    if code_repository_uid:
        info(f"Next: mainsequence code-repository set-up-locally {code_repository_uid}")


@code_repository.command("delete")
def code_repository_delete_remote_cmd(
    code_repository_id: str = typer.Argument(..., help="CodeRepository UID"),
    yes: bool = typer.Option(False, "--yes", "-y", help="Do not prompt for confirmation"),
):
    """
    Delete a CodeRepository from the platform.

    This does not delete local files unless you run `code-repository delete-local`.

    Parameters
    ----------
    code_repository_id:
        Platform CodeRepository UID.
    yes:
        Skip interactive confirmation.

    Examples
    --------
    ```bash
    mainsequence code-repository delete code-repository-uid-123
    mainsequence code-repository delete code-repository-uid-123 --yes
    ```
    """
    _require_login()

    code_repository_name = f"code-repository-{code_repository_id}"
    code_repository_uid = str(code_repository_id)
    try:
        found = resolve_code_repository(code_repository_id)
        if found and found.get("code_repository_name"):
            code_repository_name = str(found.get("code_repository_name"))
            code_repository_uid = _code_repository_identity_value(found) or code_repository_uid
    except Exception:
        # Best-effort metadata lookup only.
        pass

    if not yes:
        warning = (
            f"This will permanently delete CodeRepository '{code_repository_name}' "
            f"(uid={code_repository_uid}) from the platform.\n"
            "Its branch workspaces and cascading Main Sequence descendants are removed. "
            "The provider repository and Git branches are preserved.\n"
            "This platform action cannot be undone."
        )
        if not typer.confirm(f"{warning}\n\nContinue?", default=False):
            info("Cancelled.")
            raise typer.Exit(0)

    try:
        resp = bulk_delete_code_repositories(
            uids=[code_repository_uid],
        )
    except NotLoggedIn as e:
        error("Not logged in. Run: mainsequence login")
        raise typer.Exit(1) from e
    except ApiError as e:
        error(f"CodeRepository deletion failed: {e}")
        raise typer.Exit(1) from e

    if _emit_json(resp):
        return

    success(
        f"CodeRepository deleted: {code_repository_name} (uid={code_repository_uid}; "
        f"deleted={resp.get('deleted_count', 0)})"
    )
    if isinstance(resp, dict) and resp:
        detail = resp.get("detail") or resp.get("message")
        if detail:
            info(str(detail))


@code_repository.command("add-label")
def code_repository_add_label_cmd(
    code_repository_id: str = typer.Argument(..., help="CodeRepository UID."),
    labels: list[str] | None = typer.Option(
        None,
        "--label",
        help="Organizational label to add. Repeatable or comma-separated.",
    ),
    timeout: int | None = typer.Option(None, "--timeout", help="Request timeout in seconds"),
):
    """
    Add one or more organizational labels to a CodeRepository.

    Labels are helpers for grouping and discovery only. They do not affect runtime behavior or functionality.
    """
    _labelable_object_labels_update_impl(
        action_fn=add_code_repository_labels,
        object_label="CodeRepository",
        action_label="add-label",
        object_uid=code_repository_id,
        labels=labels,
        timeout=timeout,
    )


@code_repository.command("remove-label")
def code_repository_remove_label_cmd(
    code_repository_id: str = typer.Argument(..., help="CodeRepository UID."),
    labels: list[str] | None = typer.Option(
        None,
        "--label",
        help="Organizational label to remove. Repeatable or comma-separated.",
    ),
    timeout: int | None = typer.Option(None, "--timeout", help="Request timeout in seconds"),
):
    """
    Remove one or more organizational labels from a code repository.

    Labels are helpers for grouping and discovery only. They do not affect runtime behavior or functionality.
    """
    _labelable_object_labels_update_impl(
        action_fn=remove_code_repository_labels,
        object_label="CodeRepository",
        action_label="remove-label",
        object_uid=code_repository_id,
        labels=labels,
        timeout=timeout,
    )


@code_repository_access_group.command("list")
def code_repository_access_list_cmd(
    code_repository_uid: str = typer.Argument(..., help="CodeRepository UID."),
    timeout: int | None = typer.Option(None, "--timeout", help="Request timeout in seconds"),
):
    """
    List the policies attached to one code repository, and the access the platform computes.

    It needs the repository's read_access action, which editor and owner hold.

    Examples
    --------
    ```bash
    mainsequence code-repository access list <CODE_REPOSITORY_UID>
    mainsequence code-repository access list <CODE_REPOSITORY_UID> --json
    ```
    """
    _object_access_list_impl(
        fetch_fn=get_code_repository_access,
        object_label="CodeRepository",
        object_uid=code_repository_uid,
        timeout=timeout,
    )


@code_repository_access_group.command("grant")
def code_repository_access_grant_cmd(
    code_repository_uid: str = typer.Argument(..., help="CodeRepository UID."),
    policy: str = typer.Argument(
        ...,
        help=(
            "Policy name of the code repository type, for example reader, or its id, "
            "code-repositories.reader."
        ),
    ),
    user_uid: uuid.UUID | None = typer.Option(
        None, "--user", help="UID of the person or workload identity to give the policy to."
    ),
    principal_team_uid: uuid.UUID | None = typer.Option(
        None, "--team", help="UID of the team to give the policy to."
    ),
    timeout: int | None = typer.Option(None, "--timeout", help="Request timeout in seconds"),
):
    """
    Give a policy on one code repository to a person, a workload identity or a team.

    The policies are reader (sees the repository and every branch in it), editor
    (also renames or archives it, adds deploy keys, creates branches and edits
    every branch) and owner; they pass down to every branch. A person needs the
    platform's user product role to hold one. Pass exactly one of --user or
    --team. It needs the repository's manage_access action, which owner holds,
    and every action of the policy. `mainsequence access policies --type
    code-repositories` lists the policies.

    Examples
    --------
    ```bash
    mainsequence code-repository access grant <CODE_REPOSITORY_UID> reader --user <USER_UID>
    mainsequence code-repository access grant <CODE_REPOSITORY_UID> editor --team <TEAM_UID>
    ```
    """
    _object_access_grant_impl(
        attach_fn=attach_code_repository_policy,
        object_label="CodeRepository",
        object_uid=code_repository_uid,
        policy=policy,
        user_uid=user_uid,
        principal_team_uid=principal_team_uid,
        timeout=timeout,
    )


@code_repository_access_group.command("revoke")
def code_repository_access_revoke_cmd(
    code_repository_uid: str = typer.Argument(..., help="CodeRepository UID."),
    binding_uid: uuid.UUID = typer.Argument(
        ..., help="UID of the binding to detach, from `access list`."
    ),
    timeout: int | None = typer.Option(None, "--timeout", help="Request timeout in seconds"),
):
    """
    Detach one policy binding from one code repository.

    It needs the repository's manage_access action; removing your own binding is
    always allowed.

    Examples
    --------
    ```bash
    mainsequence code-repository access revoke <CODE_REPOSITORY_UID> <BINDING_UID>
    ```
    """
    _object_access_revoke_impl(
        detach_fn=detach_code_repository_policy,
        object_label="CodeRepository",
        object_uid=code_repository_uid,
        binding_uid=binding_uid,
        timeout=timeout,
    )


@code_repository_access_group.command("explain")
def code_repository_access_explain_cmd(
    code_repository_uid: str = typer.Argument(..., help="CodeRepository UID."),
    action: str = typer.Argument(
        ..., help="Action id of the code repository type, for example code-repositories.update."
    ),
    user_uid: uuid.UUID | None = typer.Option(
        None, "--user", help="UID of the User to explain for. Without it, you."
    ),
    timeout: int | None = typer.Option(None, "--timeout", help="Request timeout in seconds"),
):
    """
    Explain why you, or another User, may or may not perform an action on one code repository.

    Asking about someone else needs the repository's read_access action.
    code-repositories.delete is in no policy: only Organization admins delete a
    repository.

    Examples
    --------
    ```bash
    mainsequence code-repository access explain <CODE_REPOSITORY_UID> code-repositories.update
    mainsequence code-repository access explain <CODE_REPOSITORY_UID> code-repositories.read --user <USER_UID>
    ```
    """
    _object_access_explain_impl(
        explain_fn=explain_code_repository_access,
        object_label="CodeRepository",
        object_uid=code_repository_uid,
        action=action,
        user_uid=user_uid,
        timeout=timeout,
    )


def _code_repository_resources_list_impl(
    code_repository_id: str | None,
    path: str | None,
    filter_entries: list[str] | None,
    show_filters: bool,
    timeout: int | None,
) -> None:
    filters = _resolve_cli_list_filters(
        model_ref=CODE_REPOSITORY_RESOURCE_MODEL_REF,
        filter_entries=filter_entries,
        show_filters=show_filters,
        command_label="CodeRepository Resources",
        reserved_filter_descriptions={
            "code_repository_branch_uid": "always set from the selected CodeRepositoryBranch",
            "repo_commit_sha": "always set from the upstream remote branch head commit",
        },
    )

    _require_login()

    code_repository_dir = _resolve_code_repository_dir(code_repository_id, path)
    try:
        upstream, repo_commit_sha = _get_remote_branch_head_commit(code_repository_dir)
    except RuntimeError as e:
        error(str(e))
        raise typer.Exit(1) from e

    try:
        code_repository_branch_uid = _resolve_code_repository_branch_uid_for_command(
            code_repository_id,
            code_repository_dir=code_repository_dir,
        )
        resources = list_code_repository_resources(
            code_repository_branch_uid=code_repository_branch_uid,
            repo_commit_sha=repo_commit_sha,
            filters=filters,
            timeout=timeout,
        )
    except ApiError as e:
        error(f"CodeRepository resources fetch failed: {e}")
        raise typer.Exit(1) from e

    if _emit_json(resources):
        return

    info(f"Using repo_commit_sha={repo_commit_sha} from {upstream}.")

    rows: list[list[str]] = []
    for resource in resources:
        rows.append(
            [
                str(resource.get("uid") or "-"),
                str(resource.get("name") or "-"),
                str(resource.get("resource_type") or "-"),
                str(resource.get("path") or "-"),
                str(resource.get("filesize") or "-"),
                str(resource.get("last_modified") or "-"),
            ]
        )

    if rows:
        print_table(
            "CodeRepository Resources",
            ["UID", "Name", "Type", "Path", "File Size", "Last Modified"],
            rows,
        )
    else:
        info("No code repository resources found.")
    info(f"Total code repository resources: {len(resources)}")


@code_repository_resources_group.command("list")
def code_repository_code_repository_resource_list_cmd(
    code_repository_id: str | None = typer.Argument(
        None,
        help="Optional CodeRepository UID assertion; Git repository identity is authoritative.",
    ),
    path: str | None = typer.Option(
        None, "--path", help="CodeRepository repository path (default: current code repository)"
    ),
    filter_entries: list[str] | None = typer.Option(None, "--filter", help=LIST_FILTER_OPTION_HELP),
    show_filters: bool = typer.Option(
        False, "--show-filters", help="Show the filters supported by this list command and exit."
    ),
    timeout: int | None = typer.Option(None, "--timeout", help="Request timeout in seconds"),
):
    """
    List code repository resources for the current code repository at the head commit of the remote branch.

    Uses SDK client `CodeRepositoryResource.filter()` as the single source of truth and always applies
    the standard `repo_commit_sha` filter resolved from the current upstream branch head.

    Parameters
    ----------
    code_repository_id:
        Optional CodeRepository UID assertion.
    path:
        Local repository path used for Git context and remote branch head resolution.
    timeout:
        Request timeout in seconds.

    Examples
    --------
    ```bash
    mainsequence code-repository resources list
    mainsequence code-repository resources list code-repository-uid-123
    mainsequence code-repository resources list --path .
    ```
    """
    _code_repository_resources_list_impl(
        code_repository_id=code_repository_id,
        path=path,
        filter_entries=filter_entries,
        show_filters=show_filters,
        timeout=timeout,
    )


def _code_repository_resource_release_delete_impl(
    *,
    release_uid: str,
    expected_release_kind: str,
    yes: bool,
    timeout: int | None,
) -> None:
    _require_login()

    try:
        release = get_resource_release(
            release_uid=release_uid,
            expected_release_kind=expected_release_kind,
            timeout=timeout,
        )
    except ApiError as e:
        error(f"CodeRepository resource release fetch failed: {e}")
        raise typer.Exit(1) from e

    release_label = RESOURCE_RELEASE_LABEL_MAP.get(
        expected_release_kind,
        f"{expected_release_kind} release",
    )
    _confirm_delete_action(
        preview_title="CodeRepository Resource Release Delete Preview",
        preview_items=_format_resource_release_delete_preview(release),
        prompt_text=f"Delete {release_label} {release_uid}?",
        yes=yes,
    )

    try:
        deleted = delete_resource_release(
            release_uid=release_uid,
            expected_release_kind=expected_release_kind,
            timeout=timeout,
        )
    except ApiError as e:
        error(f"CodeRepository resource release deletion failed: {e}")
        raise typer.Exit(1) from e

    if _emit_json(deleted):
        return

    success(f"CodeRepository resource release deleted: uid={release_uid}")
    print_kv(
        "Deleted CodeRepository Resource Release", _format_resource_release_delete_preview(deleted)
    )


@code_repository_resources_group.command("delete_fastapi")
def code_repository_code_repository_resource_delete_fastapi_cmd(
    release_uid: str = pydantic_argument(
        RESOURCE_RELEASE_MODEL_REF, "uid", ..., help="FastAPI resource release UID."
    ),
    yes: bool = typer.Option(False, "--yes", help="Delete without confirmation."),
    timeout: int | None = typer.Option(None, "--timeout", help="Request timeout in seconds"),
):
    """
    Delete a FastAPI resource release.

    Examples
    --------
    ```bash
    mainsequence code-repository resources delete_fastapi <RELEASE_UID>
    mainsequence code-repository resources delete_fastapi <RELEASE_UID> --yes
    ```
    """
    _code_repository_resource_release_delete_impl(
        release_uid=release_uid,
        expected_release_kind="fastapi",
        yes=yes,
        timeout=timeout,
    )


@code_repository_resources_group.command("logs")
def code_repository_resource_logs_cmd(
    release_uid: str = typer.Argument(..., help="ResourceRelease UID."),
    start: float | None = typer.Option(
        None, "--start", help="Window start as epoch seconds or milliseconds."
    ),
    end: float | None = typer.Option(
        None, "--end", help="Window end as epoch seconds or milliseconds."
    ),
    cursor: str | None = typer.Option(None, "--cursor", help="Opaque continuation cursor."),
    limit: int | None = typer.Option(None, "--limit", min=1, max=500),
    severity: str | None = typer.Option(None, "--severity"),
    request_id: str | None = typer.Option(None, "--request-id"),
    event: str | None = typer.Option(None, "--event"),
    outcome: str | None = typer.Option(None, "--outcome"),
    timeout: int | None = typer.Option(None, "--timeout"),
):
    """Read application logs owned by a runtime-backed ResourceRelease."""
    _require_login()
    try:
        payload = get_resource_release_logs(
            release_uid,
            start=start,
            end=end,
            cursor=cursor,
            limit=limit,
            severity=severity,
            request_id=request_id,
            event=event,
            outcome=outcome,
            timeout=timeout,
        )
    except ApiError as e:
        error(f"Resource release logs fetch failed: {e}")
        raise typer.Exit(1) from e
    _render_owner_logs(payload, title="Resource Release Logs")


@code_repository_resources_group.command("resource-usage")
def code_repository_resource_usage_cmd(
    release_uid: str = typer.Argument(..., help="ResourceRelease UID."),
    start: float | None = typer.Option(
        None, "--start", help="Window start as epoch seconds or milliseconds."
    ),
    end: float | None = typer.Option(
        None, "--end", help="Window end as epoch seconds or milliseconds."
    ),
    timeout: int | None = typer.Option(None, "--timeout"),
):
    """Read aggregate runtime usage owned by a ResourceRelease."""
    _require_login()
    try:
        payload = get_resource_release_resource_usage(
            release_uid,
            start=start,
            end=end,
            timeout=timeout,
        )
    except ApiError as e:
        error(f"Resource release usage fetch failed: {e}")
        raise typer.Exit(1) from e
    _render_owner_resource_usage(payload, title="Resource Release Resource Usage")


@code_repository_resources_access_group.command("list")
def code_repository_resources_access_list_cmd(
    release_uid: str = typer.Argument(..., help="ResourceRelease UID."),
    timeout: int | None = typer.Option(None, "--timeout", help="Request timeout in seconds"),
):
    """
    List the policies attached to one resource release, and the access the platform computes.

    It needs the release's read_access action, which editor and owner hold. The
    policies a release takes from its branch, or from the Agent it backs, are
    computed rows.

    Examples
    --------
    ```bash
    mainsequence code-repository resources access list <RELEASE_UID>
    mainsequence code-repository resources access list <RELEASE_UID> --json
    ```
    """
    _object_access_list_impl(
        fetch_fn=get_resource_release_access,
        object_label="ResourceRelease",
        object_uid=release_uid,
        timeout=timeout,
    )


@code_repository_resources_access_group.command("grant")
def code_repository_resources_access_grant_cmd(
    release_uid: str = typer.Argument(..., help="ResourceRelease UID."),
    policy: str = typer.Argument(
        ...,
        help=(
            "Policy name of the resource release type, for example user, or its id, "
            "resource-releases.user."
        ),
    ),
    user_uid: uuid.UUID | None = typer.Option(
        None, "--user", help="UID of the person or workload identity to give the policy to."
    ),
    principal_team_uid: uuid.UUID | None = typer.Option(
        None, "--team", help="UID of the team to give the policy to."
    ),
    timeout: int | None = typer.Option(None, "--timeout", help="Request timeout in seconds"),
):
    """
    Give a policy on one resource release to a person, a workload identity or a team.

    The policies are viewer (sees the release, its revisions and logs, and calls
    it), user (calls it without seeing its logs), editor (also changes its
    configuration, activates static deployments, deletes it and manages what its
    workload can reach) and owner. A release that backs an Agent takes no policy
    of its own: give access on the Agent. Pass exactly one of --user or --team.
    It needs the release's manage_access action, which owner holds, and every
    action of the policy. `mainsequence access policies --type resource-releases`
    lists the policies.

    Examples
    --------
    ```bash
    mainsequence code-repository resources access grant <RELEASE_UID> user --user <USER_UID>
    mainsequence code-repository resources access grant <RELEASE_UID> viewer --team <TEAM_UID>
    ```
    """
    _object_access_grant_impl(
        attach_fn=attach_resource_release_policy,
        object_label="ResourceRelease",
        object_uid=release_uid,
        policy=policy,
        user_uid=user_uid,
        principal_team_uid=principal_team_uid,
        timeout=timeout,
    )


@code_repository_resources_access_group.command("revoke")
def code_repository_resources_access_revoke_cmd(
    release_uid: str = typer.Argument(..., help="ResourceRelease UID."),
    binding_uid: uuid.UUID = typer.Argument(
        ..., help="UID of the binding to detach, from `access list`."
    ),
    timeout: int | None = typer.Option(None, "--timeout", help="Request timeout in seconds"),
):
    """
    Detach one policy binding from one resource release.

    It needs the release's manage_access action; removing your own binding is
    always allowed.

    Examples
    --------
    ```bash
    mainsequence code-repository resources access revoke <RELEASE_UID> <BINDING_UID>
    ```
    """
    _object_access_revoke_impl(
        detach_fn=detach_resource_release_policy,
        object_label="ResourceRelease",
        object_uid=release_uid,
        binding_uid=binding_uid,
        timeout=timeout,
    )


@code_repository_resources_access_group.command("explain")
def code_repository_resources_access_explain_cmd(
    release_uid: str = typer.Argument(..., help="ResourceRelease UID."),
    action: str = typer.Argument(
        ...,
        help="Action id of the resource release type, for example resource-releases.invoke.",
    ),
    user_uid: uuid.UUID | None = typer.Option(
        None, "--user", help="UID of the User to explain for. Without it, you."
    ),
    timeout: int | None = typer.Option(None, "--timeout", help="Request timeout in seconds"),
):
    """
    Explain why you, or another User, may or may not perform an action on one resource release.

    Asking about someone else needs the release's read_access action.
    resource-releases.set_acts_for_requester is in no policy: only Organization
    admins turn on acting for the requester.

    Examples
    --------
    ```bash
    mainsequence code-repository resources access explain <RELEASE_UID> resource-releases.invoke
    mainsequence code-repository resources access explain <RELEASE_UID> resource-releases.read_logs --user <USER_UID>
    ```
    """
    _object_access_explain_impl(
        explain_fn=explain_resource_release_access,
        object_label="ResourceRelease",
        object_uid=release_uid,
        action=action,
        user_uid=user_uid,
        timeout=timeout,
    )


def _code_repository_images_list_impl(
    code_repository_id: str | None,
    path: str | None,
    filter_entries: list[str] | None,
    show_filters: bool,
    timeout: int | None,
) -> None:
    filters = _resolve_cli_list_filters(
        model_ref=CODE_REPOSITORY_IMAGE_MODEL_REF,
        filter_entries=filter_entries,
        show_filters=show_filters,
        command_label="CodeRepository Images",
        reserved_filter_descriptions={
            "related_code_repository_branch_uid": "always set from the selected CodeRepositoryBranch",
        },
    )

    _require_login()

    code_repository_dir = _resolve_code_repository_dir(code_repository_id, path)
    try:
        code_repository_branch_uid = _resolve_code_repository_branch_uid_for_command(
            code_repository_id,
            code_repository_dir=code_repository_dir,
        )
        images = list_code_repository_images(
            related_code_repository_branch_uid=code_repository_branch_uid,
            filters=filters,
            timeout=timeout,
        )
    except ApiError as e:
        error(f"CodeRepository images fetch failed: {e}")
        raise typer.Exit(1) from e

    if _emit_json(images):
        return

    rows: list[list[str]] = []
    for image in images:
        rows.append(
            [
                str(image.get("uid") or "-"),
                str(image.get("code_repository_commit_hash") or "-"),
                _format_base_image_label(image.get("base_image")),
            ]
        )

    if rows:
        print_table(
            "CodeRepository Images", ["UID", "CodeRepository Repo Hash", "Base Image"], rows
        )
    else:
        info("No code repository images.")
    info(f"Total images: {len(images)}")


@code_repository_images_group.command("list")
def code_repository_images_list_cmd(
    code_repository_id: str | None = typer.Argument(
        None,
        help="Optional CodeRepository UID assertion; Git repository identity is authoritative.",
    ),
    path: str | None = typer.Option(
        None, "--path", help="CodeRepository repository path (default: current code repository)"
    ),
    filter_entries: list[str] | None = typer.Option(None, "--filter", help=LIST_FILTER_OPTION_HELP),
    show_filters: bool = typer.Option(
        False, "--show-filters", help="Show the filters supported by this list command and exit."
    ),
    timeout: int | None = typer.Option(None, "--timeout", help="Request timeout in seconds"),
):
    """
    List images for a CodeRepository.

    Uses SDK client `CodeRepositoryImage.filter()` as the single source of truth.

    Parameters
    ----------
    code_repository_id:
        Optional CodeRepository UID assertion.
    path:
        Local repository path used for Git-native context resolution.
    timeout:
        Request timeout in seconds.

    Examples
    --------
    ```bash
    mainsequence code-repository images list
    mainsequence code-repository images list code-repository-uid-123
    mainsequence code-repository images list code-repository-uid-123 --path .
    ```
    """
    _code_repository_images_list_impl(
        code_repository_id=code_repository_id,
        path=path,
        filter_entries=filter_entries,
        show_filters=show_filters,
        timeout=timeout,
    )


def _code_repository_images_delete_impl(
    *,
    image_uid: str,
    yes: bool,
    timeout: int | None,
) -> None:
    _require_login()

    try:
        image = get_code_repository_image(image_uid=image_uid, timeout=timeout)
    except ApiError as e:
        error(f"CodeRepository image fetch failed: {e}")
        raise typer.Exit(1) from e

    _confirm_delete_action(
        preview_title="CodeRepository Image Delete Preview",
        preview_items=_format_code_repository_image_delete_preview(image),
        prompt_text=f"Delete code repository image {image_uid}?",
        yes=yes,
    )

    try:
        deleted = delete_code_repository_image(image_uid=image_uid, timeout=timeout)
    except ApiError as e:
        error(f"CodeRepository image deletion failed: {e}")
        raise typer.Exit(1) from e

    if _emit_json(deleted):
        return

    success(f"CodeRepository image deleted: uid={image_uid}")
    print_kv("Deleted CodeRepository Image", _format_code_repository_image_delete_preview(deleted))


@code_repository_images_group.command("delete")
def code_repository_images_delete_cmd(
    image_uid: str = typer.Argument(..., help="CodeRepository image UID."),
    yes: bool = typer.Option(False, "--yes", help="Delete without confirmation."),
    timeout: int | None = typer.Option(None, "--timeout", help="Request timeout in seconds"),
):
    """
    Delete a code repository image.

    Examples
    --------
    ```bash
    mainsequence code-repository images delete <IMAGE_UID>
    mainsequence code-repository images delete <IMAGE_UID> --yes
    ```
    """
    _code_repository_images_delete_impl(image_uid=image_uid, yes=yes, timeout=timeout)


def _code_repository_jobs_list_impl(
    code_repository_id: str | None,
    path: str | None,
    filter_entries: list[str] | None,
    show_filters: bool,
    timeout: int | None,
) -> None:
    filters = _resolve_cli_list_filters(
        model_ref=JOB_MODEL_REF,
        filter_entries=filter_entries,
        show_filters=show_filters,
        command_label="CodeRepository Jobs",
        reserved_filter_descriptions={
            "code_repository_branch_uid": "always scoped to the selected CodeRepositoryBranch",
        },
    )

    _require_login()

    code_repository_dir = _resolve_code_repository_dir(code_repository_id, path)
    try:
        code_repository_branch_uid = _resolve_code_repository_branch_uid_for_command(
            code_repository_id,
            code_repository_dir=code_repository_dir,
        )
        jobs = list_code_repository_jobs(
            code_repository_branch_uid=code_repository_branch_uid,
            filters=filters,
            timeout=timeout,
        )
    except ApiError as e:
        error(f"CodeRepository jobs fetch failed: {e}")
        raise typer.Exit(1) from e

    if _emit_json(jobs):
        return

    rows: list[list[str]] = []
    for job in jobs:
        rows.append(
            [
                str(job.get("uid") or "-"),
                str(job.get("name") or "-"),
                str(job.get("code_repository_commit_hash") or "-"),
                str(job.get("execution_path") or "-"),
                _format_job_schedule_summary(job.get("task_schedule")),
                _format_related_image_label(job.get("related_image")),
            ]
        )

    if rows:
        print_table(
            "CodeRepository Jobs",
            [
                "UID",
                "Name",
                "Repo Hash",
                "Execution Path",
                "Schedule",
                "Related Image",
            ],
            rows,
        )

        deployment_rows = [
            [
                str(job.get("uid") or "-"),
                str(job.get("code_repository_commit_hash") or "-"),
                str(job.get("related_image_uid") or job.get("related_image") or "-"),
                str(job.get("image_status") or "-"),
                str(bool(job.get("automatic_deployment"))).lower(),
                str(
                    (job.get("automatic_redeployment_policy") or {}).get("tag_regex")
                    or "every qualifying exact event"
                ),
            ]
            for job in jobs
        ]
        print_table(
            "CodeRepository Job Image And Promotion State",
            [
                "Job UID",
                "Exact Commit",
                "Image UID",
                "Image Status",
                "Automatic Deployment",
                "Promotion Tag Regex",
            ],
            deployment_rows,
        )
    else:
        info("No CodeRepository jobs.")
    info(f"Total jobs: {len(jobs)}")


def _code_repository_job_runs_list_impl(
    job_uid: str,
    filter_entries: list[str] | None,
    show_filters: bool,
    timeout: int | None,
) -> None:
    filters = _resolve_cli_list_filters(
        model_ref=JOB_RUN_MODEL_REF,
        filter_entries=filter_entries,
        show_filters=show_filters,
        command_label="CodeRepository Job Runs",
        reserved_filter_descriptions={"job__uid": "always set from JOB_UID"},
    )

    _require_login()

    try:
        runs = list_code_repository_job_runs(job_uid=job_uid, filters=filters, timeout=timeout)
    except ApiError as e:
        error(f"CodeRepository job runs fetch failed: {e}")
        raise typer.Exit(1) from e

    if _emit_json(runs):
        return

    rows: list[list[str]] = []
    for run in runs:
        rows.append(
            [
                str(run.get("uid") or "-"),
                str(run.get("name") or "-"),
                str(run.get("status") or run.get("response_status") or "-"),
                str(run.get("execution_start") or "-"),
                str(run.get("execution_end") or "-"),
                str(run.get("unique_identifier") or "-"),
                str(run.get("commit_hash") or "-"),
            ]
        )

    if rows:
        print_table(
            "CodeRepository Job Runs",
            [
                "UID",
                "Name",
                "Status",
                "Execution Start",
                "Execution End",
                "Unique Identifier",
                "Commit Hash",
            ],
            rows,
        )

        snapshot_rows = [
            [
                str(run.get("uid") or "-"),
                str(run.get("runtime_image_uid") or "-"),
                str(run.get("runtime_image_digest") or "-"),
                str(run.get("commit_hash") or "-"),
            ]
            for run in runs
        ]
        print_table(
            "Immutable Job Run Image Snapshots",
            ["Job Run UID", "Runtime Image UID", "Runtime Image Digest", "Commit Hash"],
            snapshot_rows,
        )
    else:
        info("No job runs.")
    info(f"Total job runs: {len(runs)}")


def _format_job_run_log_row(row) -> str:
    if isinstance(row, str):
        return row
    if not isinstance(row, dict):
        return str(row)

    timestamp = str(row.get("timestamp") or row.get("time") or "").strip()
    level = str(row.get("severity") or row.get("level") or "").strip().upper()
    event = str(row.get("event") or "").strip()
    message = str(row.get("message") or row.get("text") or "").strip()

    parts = [part for part in (timestamp, level, event) if part]
    if parts and message:
        return f"{' | '.join(parts)} | {message}"
    if parts or message:
        return " | ".join([*parts, message] if message else parts)
    return json.dumps(row, default=str, sort_keys=True)


def _print_job_run_logs_rows(rows, *, start_index: int = 0) -> int:
    if not isinstance(rows, list):
        return start_index

    for row in rows[start_index:]:
        typer.echo(_format_job_run_log_row(row))
    return len(rows)


@code_repository_jobs_group.command("list")
def code_repository_jobs_list_cmd(
    code_repository_id: str | None = typer.Argument(
        None,
        help="Optional CodeRepository UID assertion; Git repository identity is authoritative.",
    ),
    path: str | None = typer.Option(
        None, "--path", help="CodeRepository repository path (default: current code repository)"
    ),
    filter_entries: list[str] | None = typer.Option(None, "--filter", help=LIST_FILTER_OPTION_HELP),
    show_filters: bool = typer.Option(
        False, "--show-filters", help="Show the filters supported by this list command and exit."
    ),
    timeout: int | None = typer.Option(None, "--timeout", help="Request timeout in seconds"),
):
    """
    List jobs for a CodeRepository.

    Uses SDK client `Job.filter()` as the single source of truth.

    Examples
    --------
    ```bash
    mainsequence code-repository jobs list
    mainsequence code-repository jobs list code-repository-uid-123
    mainsequence code-repository jobs list code-repository-uid-123 --path .
    ```
    """
    _code_repository_jobs_list_impl(
        code_repository_id=code_repository_id,
        path=path,
        filter_entries=filter_entries,
        show_filters=show_filters,
        timeout=timeout,
    )


@code_repository_jobs_group.command("run")
def code_repository_jobs_run_cmd(
    job_uid: str = pydantic_argument(JOB_MODEL_REF, "uid", ..., help="Job UID to run."),
    passthrough_args: list[str] | None = typer.Argument(
        None,
        help="Additional per-run args after `--`, for example `mainsequence code-repository jobs run <JOB_UID> -- --name demo`.",
    ),
    command_args: list[str] | None = typer.Option(
        None,
        "--arg",
        help="Append one per-run arg to the saved job entrypoint. Repeatable. Does not replace the saved execution_path.",
    ),
    cpu_request: str | None = typer.Option(
        None,
        "--cpu-request",
        help="vCPU for this run only, a decimal from 0.25 to 30 such as 8 or 0.5. Default: the Job's value.",
    ),
    memory_request: str | None = typer.Option(
        None,
        "--memory-request",
        help="Memory in GiB for this run only, a decimal from 0.5 to 110 and 1 to 6.5 times the run's CPU. Default: the Job's value.",
    ),
    gpu_request: str | None = typer.Option(
        None,
        "--gpu-request",
        help="GPUs for this run only, 1 to 8. Needs a GPU type, from --gpu-type or the Job. Default: the Job's value.",
    ),
    gpu_type: str | None = typer.Option(
        None,
        "--gpu-type",
        help="GPU accelerator type for this run only, one the Job's cluster offers. Default: the Job's value.",
    ),
    timeout: int | None = typer.Option(None, "--timeout", help="Request timeout in seconds"),
):
    """
    Run a CodeRepository job immediately.

    Uses SDK client `Job.run_job()` as the single source of truth.
    Per-run args are appended to the saved job entrypoint; they do not replace it.

    The compute options size this run only and leave the Job unchanged; an
    option left out takes the Job's value. The platform checks the values and
    starts no run when it refuses them. Passing one needs the Job's run_sized
    action, which the policies sized_runner, editor and owner hold and runner
    does not. The compute a run got is on the run, not in this command's
    answer.

    Examples
    --------
    ```bash
    mainsequence code-repository jobs run <JOB_UID>
    mainsequence code-repository jobs run <JOB_UID> --arg demo-from-cli
    mainsequence code-repository jobs run <JOB_UID> -- --name demo-from-cli
    mainsequence code-repository jobs run <JOB_UID> --cpu-request 8 --memory-request 52
    mainsequence code-repository jobs run <JOB_UID> --timeout 60
    ```
    """
    _require_login()

    merged_command_args = list(command_args or [])
    if passthrough_args:
        merged_command_args.extend(str(arg) for arg in passthrough_args)

    try:
        job_payload = get_code_repository_job(job_uid, timeout=timeout)
    except ApiError as e:
        error(f"CodeRepository job fetch failed: {e}")
        raise typer.Exit(1) from e

    entrypoint = str(job_payload.get("execution_path") or "").strip()

    if entrypoint:
        effective_tokens = [entrypoint, *merged_command_args]
        info(f"Effective run: {shlex.join(effective_tokens)}")

    try:
        payload = run_code_repository_job(
            job_uid=job_uid,
            command_args=merged_command_args or None,
            cpu_request=cpu_request,
            memory_request=memory_request,
            gpu_request=gpu_request,
            gpu_type=gpu_type,
            timeout=timeout,
        )
    except ApiError as e:
        error(f"CodeRepository job run failed: {e}")
        raise typer.Exit(1) from e

    if _emit_json(payload):
        return

    success(f"CodeRepository job run requested: job_uid={job_uid}")

    if payload:
        preferred_keys = [
            ("Job UID", str(payload.get("job_uid") or payload.get("job") or job_uid)),
            ("Job Run UID", str(payload.get("uid") or payload.get("job_run_uid") or "-")),
            ("Name", str(payload.get("name") or payload.get("job_name") or "-")),
            ("Unique Identifier", str(payload.get("unique_identifier") or "-")),
            ("Status", str(payload.get("status") or "-")),
        ]
        rows = [(label, value) for label, value in preferred_keys if value != "-"]
        remaining = []
        for key, value in payload.items():
            if key in {
                "job",
                "job_uid",
                "id",
                "uid",
                "job_run_uid",
                "name",
                "job_name",
                "unique_identifier",
                "status",
            }:
                continue
            remaining.append(
                (str(key), json.dumps(value) if isinstance(value, dict | list) else str(value))
            )
        print_kv("Job Run", rows + remaining)


@code_repository_jobs_group.command("update")
def code_repository_jobs_update_cmd(
    job_uid: str = pydantic_argument(
        JOB_MODEL_REF,
        "uid",
        ...,
        help="Job UID whose future scheduled-run arguments should be replaced.",
    ),
    scheduled_command_args: list[str] | None = typer.Option(
        None,
        "--scheduled-arg",
        help=(
            "Set one opaque arg for future scheduler-created runs. Repeatable; "
            "use --scheduled-arg=--flag for values beginning with '-'."
        ),
    ),
    clear_scheduled_command_args: bool = typer.Option(
        False,
        "--clear-scheduled-args",
        help="Replace the scheduled argument vector with an empty list.",
    ),
):
    """Replace the arguments copied into future scheduler-created JobRuns."""
    _require_login()

    if scheduled_command_args and clear_scheduled_command_args:
        error("Use --scheduled-arg or --clear-scheduled-args, not both.")
        raise typer.Exit(1)
    if not scheduled_command_args and not clear_scheduled_command_args:
        error("Provide at least one --scheduled-arg or use --clear-scheduled-args.")
        raise typer.Exit(1)

    replacement = [] if clear_scheduled_command_args else list(scheduled_command_args or [])
    try:
        updated = update_code_repository_job_scheduled_command_args(
            job_uid,
            scheduled_command_args=replacement,
        )
    except ApiError as e:
        error(f"CodeRepository job update failed: {e}")
        raise typer.Exit(1) from e

    if _emit_json(updated):
        return

    success(f"CodeRepository job updated: uid={updated.get('uid') or job_uid}")
    print_kv(
        "Scheduled Job Arguments",
        [
            ("Job UID", str(updated.get("uid") or job_uid)),
            (
                "Scheduled Args",
                shlex.join(updated.get("scheduled_command_args") or replacement) or "None",
            ),
        ],
    )


@code_repository_jobs_access_group.command("list")
def code_repository_jobs_access_list_cmd(
    job_uid: str = typer.Argument(..., help="Job UID."),
    timeout: int | None = typer.Option(None, "--timeout", help="Request timeout in seconds"),
):
    """
    List the policies attached to one Job, and the access the platform computes.

    It needs the Job's read_access action, which editor and owner hold. The
    policies a Job takes from its branch, or a backing Job from its release, are
    computed rows.

    Examples
    --------
    ```bash
    mainsequence code-repository jobs access list <JOB_UID>
    mainsequence code-repository jobs access list <JOB_UID> --json
    ```
    """
    _object_access_list_impl(
        fetch_fn=get_code_repository_job_access,
        object_label="Job",
        object_uid=job_uid,
        timeout=timeout,
    )


@code_repository_jobs_access_group.command("grant")
def code_repository_jobs_access_grant_cmd(
    job_uid: str = typer.Argument(..., help="Job UID."),
    policy: str = typer.Argument(
        ...,
        help="Policy name of the Job type, for example runner, or its id, jobs.runner.",
    ),
    user_uid: uuid.UUID | None = typer.Option(
        None, "--user", help="UID of the person or workload identity to give the policy to."
    ),
    principal_team_uid: uuid.UUID | None = typer.Option(
        None, "--team", help="UID of the team to give the policy to."
    ),
    timeout: int | None = typer.Option(None, "--timeout", help="Request timeout in seconds"),
):
    """
    Give a policy on one Job to a person, a workload identity or a team.

    The policies are viewer (sees the Job, its schedule, runs, logs and
    outputs), runner (also runs it and stops its runs), sized_runner (also
    chooses each run's CPU, memory and GPUs), editor (also changes and deletes
    it and manages what its workload can reach) and owner. Pass exactly one of
    --user or --team. It needs the Job's manage_access action, which owner
    holds, and every action of the policy. `mainsequence access policies
    --type jobs` lists the policies.

    Examples
    --------
    ```bash
    mainsequence code-repository jobs access grant <JOB_UID> runner --user <USER_UID>
    mainsequence code-repository jobs access grant <JOB_UID> viewer --team <TEAM_UID>
    ```
    """
    _object_access_grant_impl(
        attach_fn=attach_code_repository_job_policy,
        object_label="Job",
        object_uid=job_uid,
        policy=policy,
        user_uid=user_uid,
        principal_team_uid=principal_team_uid,
        timeout=timeout,
    )


@code_repository_jobs_access_group.command("revoke")
def code_repository_jobs_access_revoke_cmd(
    job_uid: str = typer.Argument(..., help="Job UID."),
    binding_uid: uuid.UUID = typer.Argument(
        ..., help="UID of the binding to detach, from `access list`."
    ),
    timeout: int | None = typer.Option(None, "--timeout", help="Request timeout in seconds"),
):
    """
    Detach one policy binding from one Job.

    It needs the Job's manage_access action; removing your own binding is
    always allowed.

    Examples
    --------
    ```bash
    mainsequence code-repository jobs access revoke <JOB_UID> <BINDING_UID>
    ```
    """
    _object_access_revoke_impl(
        detach_fn=detach_code_repository_job_policy,
        object_label="Job",
        object_uid=job_uid,
        binding_uid=binding_uid,
        timeout=timeout,
    )


@code_repository_jobs_access_group.command("explain")
def code_repository_jobs_access_explain_cmd(
    job_uid: str = typer.Argument(..., help="Job UID."),
    action: str = typer.Argument(..., help="Action id of the Job type, for example jobs.run."),
    user_uid: uuid.UUID | None = typer.Option(
        None, "--user", help="UID of the User to explain for. Without it, you."
    ),
    timeout: int | None = typer.Option(None, "--timeout", help="Request timeout in seconds"),
):
    """
    Explain why you, or another User, may or may not perform an action on one Job.

    Asking about someone else needs the Job's read_access action. A release's
    backing Job is changed, run and deleted with its release: on it, a platform
    rule blocks jobs.update, jobs.run and jobs.delete.

    Examples
    --------
    ```bash
    mainsequence code-repository jobs access explain <JOB_UID> jobs.run
    mainsequence code-repository jobs access explain <JOB_UID> jobs.read_runs --user <USER_UID>
    ```
    """
    _object_access_explain_impl(
        explain_fn=explain_code_repository_job_access,
        object_label="Job",
        object_uid=job_uid,
        action=action,
        user_uid=user_uid,
        timeout=timeout,
    )


@code_repository_job_runs_group.command("list")
def code_repository_job_runs_list_cmd(
    job_uid: str = pydantic_argument(
        JOB_MODEL_REF, "uid", ..., help="Job UID whose runs will be listed."
    ),
    filter_entries: list[str] | None = typer.Option(None, "--filter", help=LIST_FILTER_OPTION_HELP),
    show_filters: bool = typer.Option(
        False, "--show-filters", help="Show the filters supported by this list command and exit."
    ),
    timeout: int | None = typer.Option(None, "--timeout", help="Request timeout in seconds"),
):
    """
    List runs for a specific job.

    Uses SDK client `JobRun.filter(job__uid=job_uid)` as the single source of truth.

    Examples
    --------
    ```bash
    mainsequence code-repository jobs runs list <JOB_UID>
    mainsequence code-repository jobs runs list <JOB_UID> --timeout 60
    ```
    """
    _code_repository_job_runs_list_impl(
        job_uid=job_uid,
        filter_entries=filter_entries,
        show_filters=show_filters,
        timeout=timeout,
    )


@code_repository_job_runs_group.command("logs")
def code_repository_job_runs_logs_cmd(
    job_run_uid: str = pydantic_argument(
        JOB_RUN_MODEL_REF, "uid", ..., help="Job run UID whose logs will be shown."
    ),
    start: float | None = typer.Option(
        None, "--start", help="Window start as epoch seconds or milliseconds."
    ),
    end: float | None = typer.Option(
        None, "--end", help="Window end as epoch seconds or milliseconds."
    ),
    cursor: str | None = typer.Option(None, "--cursor", help="Opaque continuation cursor."),
    limit: int | None = typer.Option(None, "--limit", min=1, max=500),
    severity: str | None = typer.Option(None, "--severity"),
    request_id: str | None = typer.Option(None, "--request-id"),
    event: str | None = typer.Option(None, "--event"),
    outcome: str | None = typer.Option(None, "--outcome"),
    poll_interval: int = typer.Option(
        30,
        "--poll-interval",
        help="Polling interval in seconds while the job run status is PENDING or RUNNING. Set to 0 to disable polling.",
    ),
    max_wait_seconds: int = typer.Option(
        600,
        "--max-wait-seconds",
        help="Maximum total time in seconds to keep polling while the job run status is PENDING or RUNNING. Set to 0 to disable the overall polling timeout.",
    ),
    timeout: int | None = typer.Option(None, "--timeout", help="Request timeout in seconds"),
):
    """
    Show logs for a specific job run.

    Uses SDK client `JobRun.get_logs()` as the single source of truth.
    When the backend reports `PENDING` or `RUNNING`, the CLI polls every 30 seconds by default
    for up to 10 minutes unless `--max-wait-seconds 0` is used.

    Examples
    --------
    ```bash
    mainsequence code-repository jobs runs logs 4c1d77c8-8a42-42b8-a9c1-06be9a336e5d
    mainsequence code-repository jobs runs logs 4c1d77c8-8a42-42b8-a9c1-06be9a336e5d --poll-interval 10
    mainsequence code-repository jobs runs logs 4c1d77c8-8a42-42b8-a9c1-06be9a336e5d --max-wait-seconds 900
    mainsequence code-repository jobs runs logs 4c1d77c8-8a42-42b8-a9c1-06be9a336e5d --poll-interval 0
    ```
    """
    _require_login()

    if max_wait_seconds < 0:
        error("--max-wait-seconds must be >= 0.")
        raise typer.Exit(2)

    seen_rows: set[str] = set()
    request_cursor = cursor
    header_printed = False
    poll_started_at = time.monotonic()

    while True:
        try:
            payload = get_code_repository_job_run_logs(
                job_run_uid=job_run_uid,
                start=start,
                end=end,
                cursor=request_cursor,
                limit=limit,
                severity=severity,
                request_id=request_id,
                event=event,
                outcome=outcome,
                timeout=timeout,
            )
        except ApiError as e:
            error(f"CodeRepository job run logs fetch failed: {e}")
            raise typer.Exit(1) from e

        if _emit_json(payload):
            return

        status_value = str(payload.get("status") or "-")
        rows = payload.get("rows") or []
        if not isinstance(rows, list):
            rows = [rows]

        if not header_printed:
            print_kv(
                "Job Run Logs",
                [
                    (
                        "Job Run UID",
                        str(payload.get("job_run_uid") or payload.get("uid") or job_run_uid),
                    ),
                    ("Status", status_value),
                ],
            )
            header_printed = True
        else:
            info(f"Job run status: {status_value}")

        printed_rows = 0
        for row in rows:
            row_key = json.dumps(row, default=str, sort_keys=True)
            if row_key in seen_rows:
                continue
            seen_rows.add(row_key)
            typer.echo(_format_job_run_log_row(row))
            printed_rows += 1
        if printed_rows == 0 and not seen_rows:
            info("No logs yet.")

        next_cursor = str(payload.get("next_cursor") or "").strip()
        if next_cursor:
            request_cursor = next_cursor
            continue
        request_cursor = None

        if status_value not in {JOB_RUN_STATUS_PENDING, JOB_RUN_STATUS_RUNNING}:
            break
        if poll_interval <= 0:
            break
        if max_wait_seconds > 0:
            elapsed = time.monotonic() - poll_started_at
            remaining = max_wait_seconds - elapsed
            if remaining <= 0:
                warn(
                    f"Stopping log polling after {max_wait_seconds}s while job run is still {status_value}."
                )
                break
            sleep_for = min(float(poll_interval), remaining)
        else:
            sleep_for = float(poll_interval)

        info(f"Job run is still {status_value}. Polling again in {sleep_for:g}s...")
        time.sleep(sleep_for)


@code_repository_job_runs_group.command("resource-usage")
def code_repository_job_runs_resource_usage_cmd(
    job_run_uid: str = pydantic_argument(
        JOB_RUN_MODEL_REF,
        "uid",
        ...,
        help="Job run UID whose aggregate resource usage will be shown.",
    ),
    start: float | None = typer.Option(
        None, "--start", help="Window start as epoch seconds or milliseconds."
    ),
    end: float | None = typer.Option(
        None, "--end", help="Window end as epoch seconds or milliseconds."
    ),
    timeout: int | None = typer.Option(None, "--timeout"),
):
    """Read aggregate CPU, memory, and disk usage owned by a JobRun."""
    _require_login()
    try:
        payload = get_code_repository_job_run_resource_usage(
            job_run_uid,
            start=start,
            end=end,
            timeout=timeout,
        )
    except ApiError as e:
        error(f"CodeRepository job run resource usage fetch failed: {e}")
        raise typer.Exit(1) from e
    _render_owner_resource_usage(payload, title="Job Run Resource Usage")


@code_repository.command("set-up-locally")
def code_repository_set_up_locally(
    code_repository_id: str = typer.Argument(..., help="CodeRepository UID from the platform"),
    branch: str | None = typer.Option(
        None,
        "--branch",
        help="Repository branch to check out; prompted when omitted.",
    ),
    base_dir: str | None = typer.Option(
        None, "--base-dir", help="Override base dir (default from settings)"
    ),
    scaffold_docker: bool = typer.Option(
        True,
        "--scaffold-docker/--no-scaffold-docker",
        help="Deprecated compatibility flag. Docker scaffolding is no longer derived during set-up-locally.",
    ),
):
    """
    Clone a CodeRepository locally and provision runtime `.env`.

    Workflow:
    - ensure, register when needed, and verify a repository-specific SSH key,
    - clone the repository into `<base>/<organization>/code-repositories/`,
    - write `.env` with the backend endpoint.

    `.env` receives no credential. The SDK reads the saved CLI session when it is
    imported, and other local tools obtain a token with `mainsequence auth token`.

    A CodeRepository that already has a checkout, there or in
    `<base>/<organization>/projects/`, is not cloned again: the command reports the
    path of that checkout and exits with code 2.

    Parameters
    ----------
    code_repository_id:
        Platform CodeRepository UID.
    base_dir:
        Override the local CodeRepositories base directory.
    scaffold_docker:
        Deprecated compatibility flag. No effect.

    Examples
    --------
    ```bash
    mainsequence code-repository set-up-locally code-repository-uid-123
    mainsequence code-repository set-up-locally code-repository-uid-123 --base-dir ~/mainsequence
    mainsequence code-repository set-up-locally code-repository-uid-123 --no-scaffold-docker
    ```
    """
    _require_login()

    cfg_obj = cfg.get_config()
    base = base_dir or cfg_obj["mainsequence_path"]
    org_slug = _org_slug_from_profile()

    try:
        p = resolve_code_repository(code_repository_id)
    except ApiError as e:
        error(f"CodeRepository not found/visible: {e}")
        raise typer.Exit(1) from e

    code_repository_uid = _code_repository_identity_value(p) or str(code_repository_id).strip()
    try:
        code_repository_branch = _resolve_code_repository_branch(
            p,
            repository_branch=branch,
            prompt_if_ambiguous=True,
        )
    except ApiError as e:
        error(str(e))
        raise typer.Exit(1) from e

    repository_branch = str(code_repository_branch.get("repository_branch") or "").strip()
    is_initialized = code_repository_branch.get("is_initialized")

    if is_initialized is not True:
        error(
            "CodeRepository has not finished initializing yet. "
            "Wait until is_initialized=true and try again."
        )
        raise typer.Exit(1)

    try:
        repo = _resolve_code_repository_repository_ssh_url(p)
    except ApiError as e:
        error(str(e))
        raise typer.Exit(1) from e

    name = safe_slug(p.get("code_repository_name") or f"code-repository-{code_repository_uid}")
    roots = _code_repositories_roots(base, org_slug)
    code_repositories_root = roots[0]
    target_dir = code_repositories_root / f"{name}-{code_repository_uid}"

    try:
        existing_dir = _find_local_code_repository(
            roots, code_repository_uid=code_repository_uid, checkout_name=target_dir.name
        )
    except (ApiError, OSError) as e:
        error(str(e))
        raise typer.Exit(1) from e
    if existing_dir is not None:
        warn(f"Target already exists: {existing_dir}")
        raise typer.Exit(2)

    code_repositories_root.mkdir(parents=True, exist_ok=True)

    try:
        key_path, pub, _git_env = _ensure_code_repository_repository_ssh_access(
            origin=repo,
            code_repository_ref=code_repository_uid,
            verify_access=lambda env: verify_git_remote_access(repo, env),
        )
    except (ApiError, RuntimeError, ValueError) as exc:
        error(f"Repository SSH key setup failed: {exc}")
        raise typer.Exit(1) from exc

    copied = _copy_clipboard(pub)
    agent_env = start_agent_and_add_key(key_path)

    env = git_ssh_environment(key_path, base_env=os.environ.copy() | agent_env)

    with status(f"Cloning repo into {target_dir}..."):
        rc = subprocess.call(
            ["git", "clone", "--branch", repository_branch, repo, str(target_dir)],
            env=env,
            cwd=str(code_repositories_root),
        )
    if rc != 0:
        try:
            import shutil

            if target_dir.exists():
                shutil.rmtree(target_dir, ignore_errors=True)
        except Exception:
            pass
        error("git clone failed")
        raise typer.Exit(3)

    # The checkout gets the backend endpoint and no credential: the SDK reads the
    # saved CLI session on import, and other tools ask `mainsequence auth token`.
    (target_dir / ".env").write_text(_code_repository_env_text(cfg.backend_url()), encoding="utf-8")

    success(f"Local folder: {target_dir}")
    info(f"Repo URL: {repo}")
    info(f"Repository branch: {repository_branch}")
    if copied:
        info("Public key copied to clipboard.")


@code_repository.command("open")
def code_repository_open(
    code_repository_id: str | None = typer.Argument(
        None, help="Optional CodeRepository UID assertion against the current Git worktree"
    ),
    path: str | None = typer.Option(
        None, "--path", help="Open an explicit path instead of resolving by id"
    ),
):
    """
    Open a mapped CodeRepository folder in the OS file manager.

    Parameters
    ----------
    code_repository_id:
        Optional CodeRepository UID assertion against the current Git worktree.
    path:
        Explicit local path to open.

    Examples
    --------
    ```bash
    mainsequence code-repository open code-repository-uid-123
    mainsequence code-repository open --path .
    ```
    """
    p = _resolve_code_repository_dir(code_repository_id, path)
    open_folder(str(p))
    success(f"Opened: {p}")


@code_repository.command("delete-local")
def code_repository_delete_local(
    code_repository_id: str | None = typer.Argument(
        None, help="Optional CodeRepository UID assertion against the current Git worktree"
    ),
    path: str | None = typer.Option(
        None, "--path", help="Delete an explicit path instead of resolving by id"
    ),
    yes: bool = typer.Option(False, "--yes", "-y", help="Do not prompt for confirmation"),
):
    """
    Delete a local CodeRepository folder.

    Safety checks prevent deletion outside the organization's `code-repositories`
    and `projects` folders.

    Parameters
    ----------
    code_repository_id:
        Optional CodeRepository UID assertion against the current Git worktree.
    path:
        Explicit local path to delete.
    yes:
        Skip confirmation prompt.

    Examples
    --------
    ```bash
    mainsequence code-repository delete-local code-repository-uid-123
    mainsequence code-repository delete-local --path ./my-repository --yes
    ```
    """
    p = _resolve_code_repository_dir(code_repository_id, path)

    # Determine the CodeRepositories roots for the safety check.
    cfg_obj = cfg.get_config()
    base = cfg_obj["mainsequence_path"]
    org_slug = "default"
    try:
        prof = get_current_user_profile()
        if prof and prof.get("organization"):
            org_slug = _org_slug_from_profile()
    except Exception:
        pass

    roots = _code_repositories_roots(base, org_slug)
    if not any(p.resolve().is_relative_to(root.resolve()) for root in roots):
        error(f"Refusing to delete outside the CodeRepositories roots: {p}")
        raise typer.Exit(1)

    warning_text = (
        "This will permanently delete the local CodeRepository folder.\n"
        "Your CodeRepository will remain on the platform.\n"
    )
    if not yes:
        if not typer.confirm(f"{warning_text}\nDelete: {p} ?", default=False):
            info("Cancelled.")
            raise typer.Exit(0)

    import shutil

    shutil.rmtree(str(p), ignore_errors=True)
    warn(f"Deleted: {p}")


@code_repository.command("open-signed-terminal")
def code_repository_open_signed_terminal(
    code_repository_id: str | None = typer.Argument(
        None, help="Optional CodeRepository UID assertion against the current Git worktree"
    ),
    path: str | None = typer.Option(
        None, "--path", help="Open in a specific CodeRepository directory"
    ),
):
    """
    Open a terminal with `ssh-agent` and the CodeRepository key preloaded.

    Parameters
    ----------
    code_repository_id:
        Optional CodeRepository UID assertion against the current Git worktree.
    path:
        Explicit local path.

    Examples
    --------
    ```bash
    mainsequence code-repository open-signed-terminal code-repository-uid-123
    mainsequence code-repository open-signed-terminal --path .
    ```
    """
    code_repository_dir = _resolve_code_repository_dir(code_repository_id, path)

    origin = git_origin(code_repository_dir)
    name = repo_name_from_git_url(origin) or code_repository_dir.name
    try:
        context = get_code_repository_context(
            code_repository_uid=code_repository_id, code_repository_dir=code_repository_dir
        )
        code_repository_ref = str(context.code_repository_uid or "").strip()
        key_path, _public_key, _git_env = _ensure_code_repository_repository_ssh_access(
            origin=origin,
            code_repository_ref=code_repository_ref or None,
            verify_access=lambda env: verify_git_remote_access(origin, env),
        )
    except (ApiError, RuntimeError, ValueError) as exc:
        error(f"Repository SSH key setup failed: {exc}")
        raise typer.Exit(1) from exc
    open_signed_terminal(str(code_repository_dir), key_path, name)


@code_repository.command("build-local-venv")
def code_repository_build_local_venv(
    code_repository_id: str | None = typer.Argument(
        None, help="Optional CodeRepository UID assertion against the current Git worktree"
    ),
    path: str | None = typer.Option(None, "--path", help="CodeRepository directory"),
    recreate: bool = typer.Option(
        False,
        "--recreate",
        help="Replace an existing .venv after validating the package Python requirement",
    ),
):
    """
    Build local `.venv` and sync dependencies using `uv`.

    Reads Python requirement from `pyproject.toml`, creates `.venv`, then runs `uv sync`.

    Parameters
    ----------
    code_repository_id:
        Optional CodeRepository UID assertion. The current Git worktree selects the folder.
    path:
        Explicit local path.

    Examples
    --------
    ```bash
    mainsequence code-repository build-local-venv
    mainsequence code-repository build-local-venv code-repository-uid-123
    mainsequence code-repository build-local-venv --path .
    mainsequence code-repository build-local-venv --path . --recreate
    ```
    """
    code_repository_dir = _resolve_code_repository_dir(code_repository_id, path)
    pyproject_path = code_repository_dir / "pyproject.toml"
    if not pyproject_path.is_file():
        error("pyproject.toml not found in the CodeRepository root.")
        raise typer.Exit(1)

    try:
        pyproject_text = pyproject_path.read_text(encoding="utf-8")
    except Exception as e:
        error("Could not read pyproject.toml from the CodeRepository root.")
        raise typer.Exit(1) from e

    python_request = _extract_python_request_from_pyproject_text(pyproject_text)
    if not python_request:
        error(
            "Could not determine a valid Python requirement from pyproject.toml "
            "(requires-python or Poetry python spec)."
        )
        raise typer.Exit(1)

    venv_path = code_repository_dir / ".venv"
    replace_existing_venv = False
    if venv_path.exists():
        existing_version = _read_venv_python_version(venv_path)
        if not recreate:
            if existing_version is not None and _python_version_matches_request(
                existing_version, python_request
            ):
                info(
                    f"Skipped: {venv_path} already uses compatible Python "
                    f"{existing_version} ({python_request})."
                )
                return

            actual = str(existing_version) if existing_version is not None else "unreadable"
            error(
                f"Existing {venv_path} uses Python {actual}, which does not satisfy "
                f"{python_request}."
            )
            info("Re-run with --recreate to replace the incompatible environment.")
            raise typer.Exit(1)

        replace_existing_venv = True

    with status("Building local .venv..."):
        uv_runner = _resolve_uv_runner()
        if not uv_runner:
            info("uv not found. Installing uv...")
            ok, reason = _install_uv()
            if not ok:
                details = f": {reason}" if reason else ""
                error(
                    f"uv is not installed and automatic install failed{details}. Install manually with: pip install uv"
                )
                raise typer.Exit(1)

            uv_runner = _resolve_uv_runner()
            if not uv_runner:
                error(
                    "uv install completed but uv is still not available. Restart your shell and try again."
                )
                raise typer.Exit(1)

        uv_cmd, uv_display = uv_runner

        if replace_existing_venv:
            info(f"Replacing existing {venv_path}.")
            shutil.rmtree(venv_path)

        info(f"Creating .venv with Python requirement {python_request}...")
        venv_result = subprocess.run(
            [*uv_cmd, "venv", ".venv", "--python", python_request],
            cwd=str(code_repository_dir),
            env=os.environ.copy(),
            capture_output=True,
            text=True,
        )
        if venv_result.returncode != 0:
            reason = (venv_result.stderr or venv_result.stdout or "").strip()
            error(
                f"Failed to create local .venv via {uv_display}: {reason or f'exit {venv_result.returncode}'}"
            )
            raise typer.Exit(1)

        info("Running uv sync with .venv...")
        sync_env = os.environ.copy()
        sync_env["UV_PROJECT_ENVIRONMENT"] = ".venv"
        sync_result = subprocess.run(
            [*uv_cmd, "sync"],
            cwd=str(code_repository_dir),
            env=sync_env,
            capture_output=True,
            text=True,
        )
        if sync_result.returncode != 0:
            reason = (sync_result.stderr or sync_result.stdout or "").strip()
            error(
                f"Failed to run uv sync for local .venv via {uv_display}: {reason or f'exit {sync_result.returncode}'}"
            )
            raise typer.Exit(1)

    success(f"Local .venv built for Python requirement {python_request}.")


@code_repository.command("sync")
def code_repository_sync(
    path: str | None = typer.Option(
        None,
        "--path",
        help="Project root that holds pyproject.toml (default: the current directory)",
    ),
):
    """
    Refresh the project's dependency files after a dependency change.

    Runs three `uv` steps in the project root:

    1. `uv lock`
    2. `uv sync`
    3. `uv export --locked --no-dev --no-hashes` into `requirements.txt`

    The command changes local files only. It sends no request to the platform,
    creates no SSH or deploy key, changes no version, and runs no Git command.
    Review the changed files, then commit and push them yourself. Release tags,
    when a repository uses them, are created by the repository's own CI.

    The committed `requirements.txt` decides the dependencies of the deployed
    image, and the platform reuses that image until the file changes. Deployed
    code runs from the repository's files; the project itself is not installed.

    Parameters
    ----------
    path:
        Project root. Defaults to the current directory.

    Examples
    --------
    ```bash
    mainsequence code-repository sync
    mainsequence code-repository sync --path .
    ```
    """
    project_dir = normalize_path(path) if path else pathlib.Path.cwd()
    if not project_dir.is_dir():
        error(f"Folder does not exist: {project_dir}")
        raise typer.Exit(1)
    if not (project_dir / "pyproject.toml").is_file():
        error(
            f"pyproject.toml not found in {project_dir}. "
            "Run this command in the project root or pass --path."
        )
        raise typer.Exit(1)

    try:
        uv = ensure_uv_installed(project_dir)
        with status("Locking, syncing and exporting dependencies via uv..."):
            run_uv(uv, ["lock"], cwd=project_dir)
            run_uv(uv, ["sync"], cwd=project_dir)
            # `uv sync` can prune ad hoc packages from `.venv`, including a `uv`
            # executable that was installed there by hand.
            uv = ensure_uv_installed(project_dir)
            uv_export_requirements(
                uv,
                cwd=project_dir,
                locked=True,
                no_dev=True,
                no_hashes=True,
                output_file="requirements.txt",
            )
    except RuntimeError as exc:
        error(f"CodeRepository sync failed: {exc}")
        raise typer.Exit(1) from exc

    success(f"Dependencies synced in {project_dir}.")
    info(
        "Nothing was committed or pushed. Review uv.lock and requirements.txt, "
        "then commit and push them yourself."
    )


@code_repository.command("build-docker-env")
def code_repository_build_docker_env(
    code_repository_id: str | None = typer.Argument(
        None, help="Optional CodeRepository UID assertion against the current Git worktree"
    ),
    path: str | None = typer.Option(None, "--path", help="CodeRepository directory"),
    image_ref: str | None = typer.Option(
        None, "--image-ref", help="Docker image ref to build (default: computed)"
    ),
    devcontainer: bool = typer.Option(
        True,
        "--devcontainer/--no-devcontainer",
        help="Write .devcontainer/devcontainer.json",
    ),
):
    """
    Get the image the platform runs this repository's code on, and optionally write
    devcontainer config.

    The image is the repository's dependency image: its base image with what
    `requirements.txt`, otherwise `pyproject.toml`, asks for installed, and none of
    the repository's code. The platform runs the code from `/workspace` on it.

    - When the platform already built that image for the same requirements as the
      checkout has now, it is pulled from the registry of your Organization's cloud
      account.
    - Otherwise it is built on your computer with the platform's recipe, on the base
      image the branch builds on. The base image is pulled from the same registry.

    Either way the image is for `linux/amd64`, as on the platform.

    The command signs Docker in to that registry for you, with a short-lived
    sign-in the platform gives each person of the Organization. An Organization
    admin can block people or Teams from pulling images.

    Parameters
    ----------
    code_repository_id:
        Optional CodeRepository UID assertion against the current Git worktree.
    path:
        Explicit local path.
    image_ref:
        Local name for the image (default: computed from the folder and the commit).
    devcontainer:
        Write `.devcontainer/devcontainer.json`, with the checkout at `/workspace`.

    Examples
    --------
    ```bash
    mainsequence code-repository build-docker-env
    mainsequence code-repository build-docker-env --path . --image-ref my-repository:dev
    mainsequence code-repository build-docker-env --path . --no-devcontainer
    ```
    """
    _require_login()

    code_repository_dir = _resolve_code_repository_dir(code_repository_id, path)
    source = dependency_input(code_repository_dir)
    if source is None:
        error(
            "The repository has no requirements.txt and no pyproject.toml in its root, "
            "so there are no dependencies to install."
        )
        raise typer.Exit(1)

    try:
        code_repository_branch_uid = _resolve_code_repository_branch_uid_for_command(
            code_repository_id,
            code_repository_dir=code_repository_dir,
        )
        branch = get_code_repository_branch(code_repository_branch_uid)
        images = list_code_repository_images(
            related_code_repository_branch_uid=code_repository_branch_uid,
        )
    except ApiError as e:
        error(f"CodeRepository fetch failed: {e}")
        raise typer.Exit(1) from e

    # The base image the branch builds on: its Organization's own image when it has
    # one, otherwise the copy of the Main Sequence image its cloud account holds.
    own_base = branch.get("organization_base_image") or {}
    default_base = branch.get("default_base_image") or {}
    base_image_uid = str((own_base or default_base).get("uid") or "").strip()
    base_image_uri = str(
        own_base.get("image") or default_base.get("pinned_image_uri") or ""
    ).strip()

    ref = (image_ref or "").strip() or compute_docker_image_ref(code_repository_dir)
    built = find_built_dependency_image(
        code_repository_dir, images, base_image_uid=base_image_uid
    )

    if built is not None:
        dependency_image_uri = str(built.get("dependency_image_uri") or "").strip()
        commit = str(built.get("code_repository_commit_hash") or "")[:12]
        info(
            f"The platform built this image for commit {commit}, "
            f"with the same {source.name} as this checkout. Pulling it:"
        )
        typer.echo(f"  {dependency_image_uri}")
        not_signed_in = _sign_docker_in_to_registry_of(dependency_image_uri)
        if pull_image(dependency_image_uri) != 0:
            _report_registry_refusal(dependency_image_uri, not_signed_in)
            raise typer.Exit(1)
        rc = tag_image(dependency_image_uri, ref)
        if rc != 0:
            error(f"The pulled image could not be named {ref} (exit {rc}).")
            raise typer.Exit(rc)
        success(f"Docker image pulled: {ref}")
    else:
        if not base_image_uri:
            error(
                "The branch's base image has no address in your cloud account yet, "
                "so the image cannot be built here."
            )
            raise typer.Exit(1)
        try:
            recipe = get_code_repository_dependency_recipe()
        except ApiError as e:
            error(str(e))
            raise typer.Exit(1) from e
        info(
            f"The platform has no image for this checkout's {source.name} yet. "
            "Building it here with the platform's recipe, on the base image:"
        )
        typer.echo(f"  {base_image_uri}")
        # The build pulls the base image, so Docker is signed in before it.
        not_signed_in = _sign_docker_in_to_registry_of(base_image_uri)
        rc = build_dependency_image(
            code_repository_dir,
            recipe=recipe,
            base_image_uri=base_image_uri,
            image_ref=ref,
        )
        if rc != 0:
            error(f"Docker build failed (exit {rc}).")
            _report_registry_refusal(base_image_uri, not_signed_in, failed=False)
            raise typer.Exit(rc)
        success(f"Docker image built: {ref}")

    if devcontainer:
        dc_path = write_devcontainer_config(code_repository_dir, ref)
        info(f"Devcontainer updated: {dc_path}")
        info("Next step (VS Code): run 'Dev Containers: Reopen in Container'.")
    info("The image has the dependencies and none of your code: your code goes at /workspace.")


def _sign_docker_in_to_registry_of(image_uri: str) -> str | None:
    """
    Sign Docker in to the registry of an image of the Organization's cloud
    account, with the short-lived sign-in the platform gives each person of the
    Organization.

    It is called right before a pull, or a build that pulls its base image, and
    not where a command finds the image on the computer already: the platform is
    asked once in a command, and only when Docker is about to need the registry.

    - Image pulls are blocked for the person: the platform's text is printed and
      the command stops, without trying the pull.
    - The platform gives no sign-in for another reason, or cannot be reached: the
      command goes on with the sign-in Docker already has. The reason is
      returned, for `_report_registry_refusal` to print if the pull then fails.

    Returns `None` when Docker was signed in.
    """
    host = image_registry_host(image_uri)
    try:
        credential = get_image_pull_credential()
    except NotLoggedIn as e:
        error("Not logged in. Run: mainsequence login")
        raise typer.Exit(1) from e
    except ApiError as e:
        if getattr(e.__cause__, "status_code", None) == 403:
            error(str(e))
            raise typer.Exit(1) from e
        return str(e)
    except (requests.exceptions.ConnectionError, requests.exceptions.Timeout) as e:
        # Never echo the exception: a transport error can carry request details.
        return (
            "The platform could not be reached for the sign-in to this registry "
            f"({type(e).__name__})."
        )
    registry = credential["registry"].strip()
    if registry.lower() != host.lower():
        return f"The platform's sign-in is for {registry}, not for this registry."
    # The password goes to Docker only: it is not printed, logged or kept.
    refusal = sign_docker_in(registry, credential["username"], credential["password"])
    if refusal is not None:
        return (
            f"Docker could not be signed in to {host} with the platform's sign-in. "
            f"Docker's reason: {refusal}"
        )
    until = ""
    try:
        expires_at = datetime.datetime.fromisoformat(str(credential.get("expires_at") or ""))
        if expires_at.tzinfo is not None:
            until = f" until {expires_at.astimezone().strftime('%H:%M')}"
    except ValueError:
        pass
    info(f"Signed Docker in to {host}{until}.")
    return None


def _report_registry_refusal(
    image_uri: str, not_signed_in: str | None, *, failed: bool = True
) -> None:
    """
    Say that an image could not be pulled from its registry and, when the
    platform gave no sign-in for it, the reason: `not_signed_in`, as
    `_sign_docker_in_to_registry_of` returned it.
    """
    if failed:
        error(f"The image could not be pulled from {image_registry_host(image_uri)}.")
    if not_signed_in:
        info(not_signed_in)


def _run_site_locally(
    code_repository_dir: pathlib.Path,
    key: str,
    build: dict,
    *,
    workflow_text: str,
    local_port: int | None,
) -> None:
    """Build a static site with the platform's answer and serve its output folder."""
    commands = [
        str(command)
        for command in (build.get("install_command"), build.get("build_command"))
        if command
    ]
    left_out = sorted(
        set(declared_build_variables(workflow_text, key)) - set(build.get("env") or {})
    )
    with tempfile.TemporaryDirectory(prefix="mainsequence-site-") as built:
        if commands:
            image = str(build.get("builder_image_uri") or "").strip()
            if not image:
                error(
                    "Your cloud's registry holds no builder image for Node "
                    f"{build.get('node_version')} yet, so the site cannot be built here."
                )
                raise typer.Exit(1)
            info(f"Building the site {key} as the platform would:")
            for command in commands:
                typer.echo(f"  {command}")
            where = str(build.get("root_directory") or "").strip("/") or "the repository's root"
            info(
                f"On Node {build.get('node_version')}, in {where}, on a copy of your files: "
                "nothing is written into your checkout."
            )
            if left_out:
                warn(
                    "Not set here, because they name an API and get its identifier at a "
                    "deployment: " + ", ".join(left_out)
                )
            if not image_exists(image):
                info("Pulling the builder image from the registry of your cloud:")
                typer.echo(f"  {image}")
                not_signed_in = _sign_docker_in_to_registry_of(image)
                if pull_image(image) != 0:
                    _report_registry_refusal(image, not_signed_in)
                    raise typer.Exit(1)
            output = pathlib.Path(built)
            try:
                rc = build_site_locally(code_repository_dir, build, output)
            except SiteOutputMissing as e:
                error(
                    f"The build left no folder {build.get('output_directory')}. "
                    "On the platform this deployment fails."
                )
                raise typer.Exit(1) from e
            except RuntimeError as e:
                error(str(e))
                raise typer.Exit(1) from e
            if rc != 0:
                error(
                    f"The build ended with exit code {rc}. On the platform this deployment fails."
                )
                raise typer.Exit(rc)
        else:
            output = site_output_directory(code_repository_dir, build)
            if not output.is_dir():
                error(
                    f"There is no folder {build.get('output_directory')} to serve. "
                    "On the platform this deployment fails."
                )
                raise typer.Exit(1)
        try:
            server = make_site_server(
                output,
                routing_mode=build.get("routing_mode"),
                spa_entry_file=build.get("spa_entry_file"),
                port=local_port,
            )
        except OSError as e:
            error(f"The site could not be served: {e}")
            info("Choose another port with --port.")
            raise typer.Exit(1) from e
        success(
            f"The site is built. It answers at http://127.0.0.1:{server.server_address[1]}. "
            "Press Ctrl+C to stop it."
        )
        info(
            "It is served on its own, not inside Command Center, so what it reads from "
            "Command Center is missing here."
        )
        serve_site(server)


@code_repository.command("run-locally")
def code_repository_run_locally(
    key: str | None = typer.Argument(
        None,
        help="The `key` of a Job, API, Agent or static site in a workflow file of the repository",
    ),
    list_keys: bool = typer.Option(
        False,
        "--list",
        help="Print the keys that can be started, one per line with its kind, and start nothing",
    ),
    path: str | None = typer.Option(None, "--path", help="CodeRepository directory"),
    image_ref: str | None = typer.Option(
        None,
        "--image-ref",
        help="The image to run on (default: the one build-docker-env made for this checkout)",
    ),
    local_port: int | None = typer.Option(
        None,
        "--port",
        help=(
            "The port of this computer an API, an Agent or a site answers on "
            "(default: the platform's; for a site, a free one)"
        ),
    ),
    no_sign_in: bool = typer.Option(
        False,
        "--no-sign-in",
        help="Start the code without your sign-in: what it asks of the platform is refused",
    ),
):
    """
    Start one Job, API or Agent of the repository on this computer, the way the
    platform would start it, or build and serve one static site the way the
    platform would build it.

    The platform reads the workflow file as it is in the checkout and answers how
    it would start the resource: its command, folder, environment, port and limits.
    The command starts that in a container of the image `build-docker-env` made,
    with the checkout at `/workspace`.

    - A Job runs to its end, with its output here. It passed when its exit code is 0,
      as on the platform.
    - An API or an Agent is started and its health path is asked, as the platform
      does before it sends requests to a new deployment. When it answers, the
      address is printed and the output is shown until you press Ctrl+C.

    - A static site is built with the platform's install and build commands, in
      the builder image of your cloud. The command signs Docker in to your
      cloud's registry for you before it pulls that image. Its output folder is
      then served on this computer until you press Ctrl+C. The site's workflow
      entry has to name its `framework`. The build gets no sign-in, as on the
      platform.

    The code is signed in to the platform as you: the container gets the session
    of this command line, so what the code asks of the platform is done with your
    rights. On the platform the resource has its own identity, not yours, so what
    it is allowed there can differ. Pass `--no-sign-in` to start it without a
    sign-in, for code you do not want to act as you.

    Nothing is created or deployed on the platform.

    With `--list` nothing is started: the command prints one line for each
    resource that can be started, its `key`, a tab and its kind (`job`,
    `fastapi`, `harness_agent` or `static_site`), for a tool to read.

    Parameters
    ----------
    key:
        The `key` of the Job, API or Agent in `.mainsequence/workflows/*.yaml`.
    list_keys:
        Print the keys that can be started and start nothing.
    path:
        Explicit local path.
    image_ref:
        The image to run on.
    local_port:
        The port of this computer the server answers on, when the platform's
        port is taken here. Inside the container the server listens on the
        platform's port all the same.
    no_sign_in:
        Start the code without your sign-in.

    Examples
    --------
    ```bash
    mainsequence code-repository build-docker-env
    mainsequence code-repository run-locally daily-prices
    mainsequence code-repository run-locally prices-api --port 8080
    mainsequence code-repository run-locally prices-api --image-ref my-repository:dev
    mainsequence code-repository run-locally daily-prices --no-sign-in
    mainsequence code-repository run-locally --list
    ```
    """
    if list_keys and key:
        error("Give a key or --list, not both.")
        raise typer.Exit(2)
    if not list_keys and not key:
        error("Give the key of the resource to start, or --list to see the keys.")
        raise typer.Exit(2)

    session = _require_login()

    code_repository_dir = _resolve_code_repository_dir(None, path)
    files = workflow_files(code_repository_dir)
    if not files:
        if list_keys:
            return
        error("The repository has no workflow file in .mainsequence/workflows.")
        raise typer.Exit(1)

    try:
        code_repository_branch_uid = _resolve_code_repository_branch_uid_for_command(
            None,
            code_repository_dir=code_repository_dir,
        )
        start = None
        build = None
        build_file_text = ""
        listed: list[tuple[str, str]] = []
        declared: list[str] = []
        not_valid: list[tuple[str, list[dict]]] = []
        for file_path in files:
            relative = file_path.relative_to(code_repository_dir).as_posix()
            answer = validate_code_repository_workflow(
                code_repository_branch_uid,
                path=relative,
                content=file_path.read_text(encoding="utf-8"),
            )
            # A file that cannot be applied yet still says how its resources
            # would start: code that is not pushed is what a local run is for.
            if not answer.get("valid"):
                not_valid.append((relative, list(answer.get("errors") or [])))
            for candidate in answer.get("starts") or []:
                declared.append(str(candidate.get("key")))
                listed.append((str(candidate.get("key")), str(candidate.get("kind"))))
                if start is None and candidate.get("key") == key:
                    start = candidate
            for candidate in answer.get("builds") or []:
                declared.append(str(candidate.get("key")))
                listed.append((str(candidate.get("key")), "static_site"))
                if build is None and candidate.get("key") == key:
                    build = candidate
                    build_file_text = file_path.read_text(encoding="utf-8")
            if not list_keys and (start is not None or build is not None):
                break
    except ApiError as e:
        error(str(e))
        raise typer.Exit(1) from e

    if list_keys:
        # For a tool to read: nothing but `key<TAB>kind` lines on the output.
        for listed_key, kind in listed:
            typer.echo(f"{listed_key}\t{kind}")
        return

    if start is None and build is not None:
        _run_site_locally(
            code_repository_dir,
            key,
            build,
            workflow_text=build_file_text,
            local_port=local_port,
        )
        return

    if start is None:
        error(f"No Job, API, Agent or site that can be started has the key {key}.")
        if declared:
            info("The keys that can be started: " + ", ".join(declared))
        for relative, issues in not_valid:
            warn(f"The platform found errors in {relative}:")
            for issue in issues:
                typer.echo(f"  {issue.get('path') or '-'}: {issue.get('detail') or issue.get('code')}")
        raise typer.Exit(1)

    ref = (image_ref or "").strip() or compute_docker_image_ref(code_repository_dir)
    if not image_exists(ref):
        error(f"Docker has no image {ref} on this computer.")
        info("Get it first with: mainsequence code-repository build-docker-env")
        raise typer.Exit(1)

    kind = str(start.get("kind"))
    info(f"Starting {kind} {key} as the platform would:")
    typer.echo("  " + " ".join(str(part) for part in start["command"]))
    info(
        f"On {ref}, with this checkout at /workspace, "
        f"{start['cpu_limit']} of CPU and {start['memory_limit']} of memory."
    )

    sign_in: dict[str, str] = {}
    if no_sign_in:
        info("Not signed in to the platform: what the code asks of it is refused.")
    else:
        try:
            sign_in = session_environment()
        except NotLoggedIn as e:
            error(str(e))
            raise typer.Exit(1) from e
        who = str((session or {}).get("username") or "").strip()
        info(
            "Signed in to the platform as "
            + (who or "you")
            + ": the code acts as you, with your rights."
        )
        info(
            "On the platform it has its own identity, so what it is allowed there can differ. "
            "Pass --no-sign-in to start it without your sign-in."
        )

    port = start.get("port")
    if not port:
        rc = run_job_locally(
            local_run_command(
                code_repository_dir, start, image_ref=ref, pass_environment=sign_in
            ),
            sign_in,
        )
        if rc != 0:
            error(f"The Job ended with exit code {rc}. On the platform this run fails.")
            raise typer.Exit(rc)
        success("The Job ended with exit code 0. On the platform this run succeeds.")
        return

    name = "mainsequence-" + re.sub(r"[^a-z0-9_.-]+", "-", key.lower()).strip("-")
    stop_container(name)
    published = local_port or port
    command = local_run_command(
        code_repository_dir,
        start,
        image_ref=ref,
        name=name,
        remove=False,
        local_port=published,
        pass_environment=sign_in,
    )
    rc, refusal = start_server_locally(command, sign_in)
    if rc != 0:
        error("Docker could not start the container:")
        typer.echo(refusal)
        if "port is already allocated" in refusal or "address already in use" in refusal:
            info(f"Port {published} is taken on this computer. Choose another with --port.")
        stop_container(name)
        raise typer.Exit(1)
    health_url = f"http://127.0.0.1:{published}{start.get('health_path') or '/'}"
    try:
        with status(f"Waiting for {start.get('health_path')} to answer"):
            healthy = wait_until_healthy(name, health_url)
        if not healthy:
            error(
                f"{start.get('health_path')} did not answer. "
                "On the platform this deployment does not start."
            )
            typer.echo(container_output(name))
            raise typer.Exit(1)
        success(
            f"{start.get('health_path')} answered. On the platform this deployment starts."
        )
        info(f"It answers at http://127.0.0.1:{published}. Press Ctrl+C to stop it.")
        follow_container(name)
    finally:
        stop_container(name)


@code_repository.command("current")
def code_repository_current(
    debug: bool = typer.Option(False, "--debug", help="Show detection debug details"),
):
    """
    Detect and display current code repository context from current directory.

    Includes detected path, logical CodeRepository UID, current Git branch, resolved
    CodeRepositoryBranch UID, virtual environment, Python version, and SDK status when
    available.

    Parameters
    ----------
    debug:
        Include detailed detection diagnostics.

    Examples
    --------
    ```bash
    mainsequence code-repository current
    mainsequence code-repository current --debug
    ```
    """
    cfg_obj = cfg.get_config()
    base = cfg_obj["mainsequence_path"]
    cwd = str(pathlib.Path.cwd())

    code_repository_info, dbg = detect_current_code_repository([cwd], base)
    if not code_repository_info:
        warn(f"No MainSequence code repository detected (reason: {dbg.reason}).")
        if debug and dbg.checks:
            print_kv("Debug", [("checks", json.dumps([c.__dict__ for c in dbg.checks], indent=2))])
        raise typer.Exit(1)

    code_repository_path = pathlib.Path(code_repository_info.path)
    code_repository_uid = ""
    git_branch = None
    code_repository_branch_uid = None
    repository_identity = None
    commit_sha = None
    code_repository_branch_status = "unresolved"
    code_repository_branch_error = None
    try:
        context = get_code_repository_context(code_repository_dir=code_repository_path)
    except CodeRepositoryContextError as exc:
        code_repository_branch_error = str(exc)
    else:
        code_repository_uid = str(context.code_repository_uid or "")
        git_branch = context.repository_branch
        code_repository_branch_uid = context.code_repository_branch_uid
        repository_identity = context.canonical_repository_identity
        commit_sha = context.commit_sha
        code_repository_branch_status = context.status
        code_repository_branch_error = context.detail or None

    current_code_repository_payload = {
        "path": code_repository_info.path,
        "folder": code_repository_info.folder,
        "code_repository_uid": code_repository_uid or None,
        "git_branch": git_branch,
        "github_repository_binding": repository_identity,
        "git_commit": commit_sha,
        "code_repository_branch_uid": code_repository_branch_uid,
        "code_repository_branch_status": code_repository_branch_status,
        "code_repository_branch_error": code_repository_branch_error,
        "venv_path": code_repository_info.venv_path,
        "python_version": code_repository_info.python_version,
    }

    # SDK status (best-effort)
    req = pathlib.Path(code_repository_info.path) / "requirements.txt"
    local = read_local_sdk_version(req)
    latest = None
    try:
        latest = fetch_latest_sdk_version()
    except Exception:
        pass

    sdk_status_payload = None
    if latest or local is not None:
        status_label = "checking"
        if latest and local and local != "unversioned":
            status_label = (
                "match" if normalize_version(local) == normalize_version(latest) else "differs"
            )
        sdk_status_payload = {
            "latest_github": latest or "unavailable",
            "local_requirements_txt": local if local is not None else "not found",
            "status": status_label,
            "hint": "Run: mainsequence code-repository update-sdk --path .  (if differs)",
        }

    debug_payload = None
    if debug and dbg.checks:
        debug_payload = [c.__dict__ for c in dbg.checks]

    if _emit_json(
        {
            "code_repository": current_code_repository_payload,
            "sdk_status": sdk_status_payload,
            "debug": debug_payload,
        }
    ):
        return

    items = [
        ("Path", code_repository_info.path),
        ("Folder", code_repository_info.folder),
        ("CodeRepository UID", code_repository_uid or "-"),
        ("Git Branch", git_branch or "detached/unavailable"),
        ("Git Repository", repository_identity or "-"),
        ("Git Commit", commit_sha or "-"),
        ("CodeRepositoryBranch UID", code_repository_branch_uid or "-"),
        ("Branch Status", code_repository_branch_status),
        ("Venv", code_repository_info.venv_path or "not found"),
        ("Python", code_repository_info.python_version or "unknown"),
    ]
    if code_repository_branch_error:
        items.append(("Branch Detail", code_repository_branch_error))
    print_kv("Current CodeRepository", items)

    if latest or local is not None:
        print_kv(
            "SDK Status",
            [
                ("Latest (GitHub)", sdk_status_payload["latest_github"]),
                ("Local (requirements.txt)", sdk_status_payload["local_requirements_txt"]),
                ("Status", sdk_status_payload["status"]),
                ("Hint", sdk_status_payload["hint"]),
            ],
        )

    if debug and dbg.checks:
        print_kv(
            "Detection Debug", [("details", json.dumps([c.__dict__ for c in dbg.checks], indent=2))]
        )


@code_repository.command("sdk-status")
def code_repository_sdk_status(
    code_repository_id: str | None = typer.Argument(
        None, help="Optional CodeRepository UID assertion against the current Git worktree"
    ),
    path: str | None = typer.Option(None, "--path", help="CodeRepository directory"),
):
    """
    Show the local CodeRepository SDK version versus the latest GitHub release.

    Parameters
    ----------
    code_repository_id:
        Optional CodeRepository UID assertion against the current Git worktree.
    path:
        Explicit local path.

    Examples
    --------
    ```bash
    mainsequence code-repository sdk-status code-repository-uid-123
    mainsequence code-repository sdk-status --path .
    ```
    """
    code_repository_dir = _resolve_code_repository_dir(code_repository_id, path)
    req = code_repository_dir / "requirements.txt"
    local = read_local_sdk_version(req)
    with status("Checking GitHub for latest SDK..."):
        latest = fetch_latest_sdk_version()

    status_label = "unknown"
    if latest and local and local != "unversioned":
        status_label = (
            "match" if normalize_version(local) == normalize_version(latest) else "differs"
        )

    payload = {
        "code_repository": str(code_repository_dir),
        "latest_github": latest or "unavailable",
        "local_requirements_txt": local if local is not None else "not found",
        "status": status_label,
    }

    if _emit_json(payload):
        return

    print_kv(
        "SDK Status",
        [
            ("CodeRepository", payload["code_repository"]),
            ("Latest (GitHub)", payload["latest_github"]),
            ("Local (requirements.txt)", payload["local_requirements_txt"]),
            ("Status", payload["status"]),
        ],
    )


@code_repository.command("update-sdk")
def code_repository_update_sdk(
    code_repository_id: str | None = typer.Argument(
        None, help="Optional CodeRepository UID assertion against the current Git worktree"
    ),
    path: str | None = typer.Option(None, "--path", help="CodeRepository directory"),
    dry_run: bool = typer.Option(False, "--dry-run", help="Print steps but do not execute"),
):
    """
    Upgrade the CodeRepository SDK dependency and refresh its SDK-owned skills.

    After installing with `uv`, run the updated SDK's skill copier in a fresh
    process. Platform skills and AGENTS.md are not changed.

    Parameters
    ----------
    code_repository_id:
        Optional CodeRepository UID assertion against the current Git worktree.
    path:
        Explicit local path.
    dry_run:
        Print update plan without executing.

    Examples
    --------
    ```bash
    mainsequence code-repository update-sdk code-repository-uid-123
    mainsequence code-repository update-sdk --path .
    mainsequence code-repository update-sdk --path . --dry-run
    ```
    """
    code_repository_dir = _resolve_code_repository_dir(code_repository_id, path)
    ensure_venv(code_repository_dir)

    refresh_args = [
        "run",
        "--no-sync",
        "mainsequence",
        "code-repository",
        "update-agent-skills",
        "--path",
        str(code_repository_dir),
    ]
    steps = [
        "resolve uv executable",
        "uv lock --upgrade-package mainsequence",
        "uv sync",
        f"uv {shlex.join(refresh_args)}",
    ]
    print_table("Update SDK plan", ["Step"], [[s] for s in steps])

    if dry_run:
        warn("Dry run: no commands executed.")
        return

    uv = ensure_uv_installed(code_repository_dir)
    with status("Upgrading mainsequence SDK via uv..."):
        run_uv(uv, ["lock", "--upgrade-package", "mainsequence"], cwd=code_repository_dir)
        run_uv(uv, ["sync"], cwd=code_repository_dir)

    # The current process still has the pre-upgrade CLI loaded.
    try:
        run_uv(uv, refresh_args, cwd=code_repository_dir)
    except (OSError, RuntimeError) as exc:
        error(
            f"SDK upgraded, but SDK skill refresh failed: {exc}\n"
            "The SDK upgrade has not been rolled back. "
            f"Retry from {code_repository_dir} with: uv {shlex.join(refresh_args)}"
        )
        raise typer.Exit(1) from exc

    success("SDK update and SDK skill refresh complete.")


@code_repository.command("update-agent-skills")
def code_repository_update_agent_skills(
    code_repository_id: str | None = typer.Option(
        None,
        "--code-repository-uid",
        help="Optional CodeRepository UID assertion against the current Git worktree",
    ),
    path: str | None = typer.Option(None, "--path", help="CodeRepository directory"),
):
    """
    Replace SDK-owned skills with the target checkout's installed SDK bundle.

    No sign-in or backend access is required unless a CodeRepository UID
    assertion is supplied. The SDK owns all of .agents/skills/mainsequence:
    files and folders absent from the installed bundle are deleted. Other
    namespaces and repository-owned AGENTS.md are untouched. SDK instructions
    ship inside the skills. Platform skills use update-platform-skills.

    Examples
    --------
    mainsequence code-repository update-agent-skills --path .
    """
    directory = _resolve_code_repository_dir(code_repository_id, path)
    skills_dir = _code_repository_agent_scaffold_bundle_dir(directory) / "skills"
    version = _code_repository_installed_package_version(directory, "mainsequence")
    source_root = _mainsequence_source_checkout_root()
    try:
        result = copy_scaffold_skills(
            code_repository_dir=directory,
            library_name="mainsequence",
            namespace="mainsequence",
            skills_path=skills_dir,
            pinned_version=version,
            command="mainsequence code-repository update-agent-skills",
            protected_code_repository_roots=(source_root,) if source_root else (),
        )
    except (ScaffoldSkillCopyBlocked, FileNotFoundError, OSError, ValueError) as exc:
        error(str(exc))
        raise typer.Exit(1) from exc
    updated = [
        {"name": item.name, "owner": "sdk", "source": item.source, "destination": item.destination}
        for item in result.copied
    ]
    payload = {
        "code_repository": directory,
        "library_name": result.library_name,
        "namespace": result.namespace,
        "skills_path": result.skills_path,
        "destination_root": result.destination_root,
        "sentinel_path": result.sentinel_path,
        "pinned_version": result.pinned_version,
        "sdk": {
            "library_name": result.library_name,
            "version": version,
            "skills_path": result.skills_path,
        },
        "updated_count": len(updated),
        "updated": updated,
    }
    if _emit_json(payload):
        return
    success("Replaced SDK-owned .agents/skills/mainsequence with the installed bundle.")
    print_kv(
        "CodeRepository Skill Provenance",
        [("SDK Version", version), ("Sentinel", str(result.sentinel_path))],
    )
    print_table(
        "Updated CodeRepository Skills",
        ["Skill", "Owner", "Destination"],
        [[item["name"], item["owner"], str(item["destination"])] for item in updated],
    )


@code_repository.command("update-platform-skills")
def code_repository_update_platform_skills(
    path: str | None = typer.Option(None, "--path", help="CodeRepository directory"),
):
    """Refresh authenticated platform skills in .agents/skills/mainsequence_platform.

    This requires a signed-in session and a reachable backend. The SDK-owned
    mainsequence namespace and other library namespaces remain untouched.
    """
    directory = _resolve_code_repository_dir(None, path)
    source_root = _mainsequence_source_checkout_root()
    try:
        catalog = fetch_platform_code_repository_skill_catalog()
        destination, installed = install_platform_code_repository_skills(
            code_repository_dir=directory,
            platform_catalog=catalog,
            protected_code_repository_roots=(source_root,) if source_root else (),
        )
    except (
        ApiError,
        CodeRepositorySkillAssemblyError,
        ScaffoldSkillCopyBlocked,
        FileNotFoundError,
        OSError,
        ValueError,
    ) as exc:
        error(str(exc))
        raise typer.Exit(1) from exc
    payload = {
        "code_repository": directory,
        "namespace": "mainsequence_platform",
        "destination_root": destination,
        "sentinel_path": destination / "PINNED_FROM.txt",
        "platform": {
            "source_url": catalog.source_url,
            "manifest_version": catalog.manifest_version,
            "manifest_sha256": catalog.manifest_sha256,
            "ontology_uri": catalog.ontology_uri,
            "ontology_sha256": catalog.ontology_sha256,
        },
        "updated_count": len(installed),
        "updated": [dataclasses.asdict(item) for item in installed],
    }
    if _emit_json(payload):
        return
    success("Updated .agents/skills/mainsequence_platform from the authenticated platform catalog.")


@skills.command("list")
def skills_list_cmd():
    """
    List installed scaffold skills from the current CLI installation.

    Examples
    --------
    ```bash
    mainsequence skills list
    mainsequence skills list --json
    ```
    """
    rows = _installed_agent_scaffold_skills()
    payload = [
        {
            "name": row["name"],
            "skill_dir": row["skill_dir"],
            "skill_file": row["skill_file"],
        }
        for row in rows
    ]
    if _emit_json(payload):
        return

    print_table(
        "Installed Skills",
        ["Skill", "SKILL.md"],
        [[str(row["name"]), str(row["skill_file"])] for row in rows],
    )


@skills.command("path")
def skills_path_cmd(
    skill_name: str | None = typer.Argument(
        None,
        help="Optional installed SDK skill name, for example sdk_code_repository_execution",
    ),
):
    """
    Print the installed scaffold skills path or one installed `SKILL.md` path.

    When no skill name is provided, this prints the installed `agent_scaffold/skills`
    directory for the current CLI installation.

    When a skill name is provided, it may be the full relative skill path such as
    `sdk_code_repository_execution` or, when unique, by its leaf folder name.

    Examples
    --------
    ```bash
    mainsequence skills path
    mainsequence skills path sdk_code_repository_execution
    mainsequence skills path sdk_code_repository_execution
    mainsequence skills path builder
    ```
    """
    if skill_name is None:
        skills_dir = _installed_agent_scaffold_skills_dir()
        payload = {"skills_dir": skills_dir}
        if _emit_json(payload):
            return
        typer.echo(str(skills_dir))
        return

    row = _resolve_installed_agent_scaffold_skill(skill_name)
    payload = {
        "name": row["name"],
        "bundle_dir": row["bundle_dir"],
        "skills_dir": row["skills_dir"],
        "skill_dir": row["skill_dir"],
        "skill_file": row["skill_file"],
    }
    if _emit_json(payload):
        return

    typer.echo(str(row["skill_file"]))


organization.add_typer(organization_teams_group, name="teams")
