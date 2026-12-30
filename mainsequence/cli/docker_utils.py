"""
mainsequence.cli.docker_utils
=============================

Docker environment helpers for `mainsequence code-repository build-docker-env`:

- Compute a local image reference for the CodeRepository
- Create/update .devcontainer/devcontainer.json
- Find the dependency image the platform already built for the checkout's
  requirements, and pull it from the registry of the Organization's cloud account
- Otherwise build that image locally with the platform's dependency recipe

A dependency image is a base image with what the repository's requirements ask
for installed, and none of its code. The platform runs the code from
`/workspace` on that image, so the local environment mounts the checkout there.
"""

from __future__ import annotations

import datetime as _dt
import json
import os
import pathlib
import re
import shutil
import subprocess
import tempfile
import time
import urllib.error
import urllib.request
from collections.abc import Iterable, Mapping, Sequence
from typing import Any

# Where the platform puts a repository's code in the image, and so where the
# local checkout is mounted.
WORKSPACE_DIR = "/workspace"
_WORKSPACE_MOUNT = (
    f"source=${{localWorkspaceFolder}},target={WORKSPACE_DIR},type=bind,consistency=cached"
)
# The platform's images are built for this platform only.
IMAGE_PLATFORM = "linux/amd64"
# The files a dependency image is built from, in the order the platform reads them.
DEPENDENCY_INPUT_NAMES = ("requirements.txt", "pyproject.toml")
# Where a repository declares its Jobs, APIs and Agents.
WORKFLOW_DIR = ".mainsequence/workflows"


def _git_short_hash(code_repository_dir: pathlib.Path) -> str | None:
    try:
        r = subprocess.run(
            ["git", "-C", str(code_repository_dir), "rev-parse", "--short", "HEAD"],
            capture_output=True,
            text=True,
        )
        if r.returncode == 0:
            out = (r.stdout or "").strip().split()
            return out[0] if out else None
    except Exception:
        return None
    return None


def _timestamp_tag() -> str:
    now = _dt.datetime.now()
    return now.strftime("%Y%m%d%H%M%S")


def compute_docker_image_ref(code_repository_dir: pathlib.Path) -> str:
    """
    Create an image ref similar to the extension:
      <safe-folder>-img:<git-short-hash-or-timestamp>
    """
    base = code_repository_dir.name
    safe = re.sub(r"[^a-z0-9_.-]+", "", base.lower())
    image_name = f"{safe or 'code-repository'}-img"
    tag = _git_short_hash(code_repository_dir) or _timestamp_tag()
    return f"{image_name}:{tag}"


def write_devcontainer_config(code_repository_dir: pathlib.Path, image_ref: str) -> pathlib.Path:
    """
    Create/update .devcontainer/devcontainer.json with an image reference.

    The checkout is mounted at `/workspace`, where the platform puts the code.
    """
    dev_dir = code_repository_dir / ".devcontainer"
    path = dev_dir / "devcontainer.json"
    config: dict | None = None

    if path.exists():
        try:
            config = json.loads(path.read_text(encoding="utf-8"))
        except Exception as e:
            raise RuntimeError(f"Failed to parse existing devcontainer.json: {e}") from e

    if not config:
        name = code_repository_dir.name
        config = {
            "name": f"{name} (MainSequence)" if name else "MainSequence CodeRepository",
        }
    # The image and where the code is in it are the platform's: the command sets
    # them on every run. Every other key of an existing file is kept.
    config["image"] = image_ref
    config["workspaceFolder"] = WORKSPACE_DIR
    config["workspaceMount"] = _WORKSPACE_MOUNT

    dev_dir.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(config, indent=2) + "\n", encoding="utf-8")
    return path


def dependency_input(code_repository_dir: pathlib.Path) -> pathlib.Path | None:
    """
    The file the repository's dependencies are read from: its root
    `requirements.txt`, otherwise its root `pyproject.toml`, as the platform
    reads them. `None` when it has neither.
    """
    for name in DEPENDENCY_INPUT_NAMES:
        candidate = code_repository_dir / name
        if candidate.is_file():
            return candidate
    return None


def _git_file_at(code_repository_dir: pathlib.Path, commit: str, name: str) -> bytes | None:
    """The bytes of a root file at a commit; `None` when the commit or the file is not there."""
    try:
        r = subprocess.run(
            ["git", "-C", str(code_repository_dir), "show", f"{commit}:{name}"],
            capture_output=True,
        )
    except Exception:
        return None
    return r.stdout if r.returncode == 0 else None


def _dependency_input_at(
    code_repository_dir: pathlib.Path, commit: str
) -> tuple[str, bytes] | None:
    """The dependency input of a commit, chosen as the platform chooses it."""
    for name in DEPENDENCY_INPUT_NAMES:
        content = _git_file_at(code_repository_dir, commit, name)
        if content is not None:
            return name, content
    return None


def find_built_dependency_image(
    code_repository_dir: pathlib.Path,
    images: Iterable[Mapping[str, Any]],
    *,
    base_image_uid: str = "",
) -> Mapping[str, Any] | None:
    """
    The newest image the platform built from the same dependency input as the
    checkout has now, on the base image the branch builds on.

    `images` are the branch's built images as the platform lists them. An image
    counts when it is ready, has a dependency image, its commit is in the local
    repository, and that commit's dependency input is the same file with the same
    bytes as the one in the working tree. Anything that cannot be compared does
    not count: the caller then builds the image itself, which is always right.
    """
    current = dependency_input(code_repository_dir)
    if current is None:
        return None
    try:
        current_bytes = current.read_bytes()
    except OSError:
        return None

    def _created(image: Mapping[str, Any]) -> str:
        return str(image.get("creation_date") or "")

    seen: set[str] = set()
    for image in sorted(images, key=_created, reverse=True):
        commit = str(image.get("code_repository_commit_hash") or "").strip()
        if not commit or commit in seen:
            continue
        seen.add(commit)
        if not image.get("is_ready") or not str(image.get("dependency_image_uri") or "").strip():
            continue
        built_on = str((image.get("base_image") or {}).get("uid") or "").strip()
        if base_image_uid and built_on and built_on != base_image_uid:
            continue
        at_commit = _dependency_input_at(code_repository_dir, commit)
        if at_commit is None:
            continue
        name, content = at_commit
        if name == current.name and content == current_bytes:
            return image
    return None


def image_registry_host(image_uri: str) -> str:
    """The registry an image address is in: everything before the first slash."""
    return image_uri.strip().split("/", 1)[0]


def registry_sign_in_command(host: str) -> str:
    """
    The command that signs Docker in to a registry, by the cloud its name shows.
    A registry of none of the three clouds gets Docker's own sign-in.
    """
    if host.endswith(".azurecr.io"):
        return f"az acr login --name {host[: -len('.azurecr.io')]}"
    if host.endswith("-docker.pkg.dev") or host == "gcr.io" or host.endswith(".gcr.io"):
        return f"gcloud auth configure-docker {host}"
    ecr = re.fullmatch(r"\d+\.dkr\.ecr\.([a-z0-9-]+)\.amazonaws\.com", host)
    if ecr:
        return (
            f"aws ecr get-login-password --region {ecr.group(1)} | "
            f"docker login --username AWS --password-stdin {host}"
        )
    return f"docker login {host}"


def pull_image(image_uri: str) -> int:
    """`docker pull` an image for the platform's processor type; the process return code."""
    p = subprocess.run(["docker", "pull", "--platform", IMAGE_PLATFORM, image_uri])
    return p.returncode


def tag_image(image_uri: str, image_ref: str) -> int:
    """Give a pulled image its local name; the process return code."""
    p = subprocess.run(["docker", "tag", image_uri, image_ref])
    return p.returncode


def build_dependency_image(
    code_repository_dir: pathlib.Path,
    *,
    recipe: str,
    base_image_uri: str,
    image_ref: str,
) -> int:
    """
    Build the repository's dependency image as the platform builds it.

    The context is made in a temporary directory and holds two files only: the
    platform's recipe as `Dockerfile`, and the dependency input under `source/`.
    The repository's code does not enter the build. The target is the recipe's
    `dependencies` stage, on `base_image_uri`, for the platform's processor type.

    Returns:
        int: process return code
    """
    source = dependency_input(code_repository_dir)
    if source is None:
        raise RuntimeError(
            "The repository has no requirements.txt and no pyproject.toml in its root."
        )
    with tempfile.TemporaryDirectory(prefix="mainsequence-dependencies-") as context:
        context_dir = pathlib.Path(context)
        (context_dir / "Dockerfile").write_text(recipe, encoding="utf-8")
        (context_dir / "source").mkdir()
        shutil.copyfile(source, context_dir / "source" / source.name)
        cmd = [
            "docker",
            "buildx",
            "build",
            "--platform",
            IMAGE_PLATFORM,
            "--load",
            "--target",
            "dependencies",
            "--build-arg",
            f"BASE_IMAGE={base_image_uri}",
            "-t",
            image_ref,
            "-f",
            "Dockerfile",
            ".",
        ]
        p = subprocess.run(cmd, cwd=str(context_dir))
    return p.returncode


def workflow_files(code_repository_dir: pathlib.Path) -> list[pathlib.Path]:
    """The workflow files of the checkout, as they are on disk, in name order."""
    folder = code_repository_dir / WORKFLOW_DIR
    if not folder.is_dir():
        return []
    return sorted(
        path for path in folder.iterdir() if path.is_file() and path.suffix in (".yaml", ".yml")
    )


def image_exists(image_ref: str) -> bool:
    """Whether Docker has the image on this computer."""
    p = subprocess.run(["docker", "image", "inspect", image_ref], capture_output=True)
    return p.returncode == 0


def docker_cpus(cpu_limit: str) -> str:
    """A Kubernetes CPU quantity (`1000m`, `2`) as Docker's `--cpus` value."""
    value = str(cpu_limit).strip()
    cores = float(value[:-1]) / 1000 if value.endswith("m") else float(value)
    return f"{cores:g}"


def docker_memory(memory_limit: str) -> str:
    """A Kubernetes memory quantity (`2048Mi`, `2Gi`) as Docker's `--memory` value."""
    value = str(memory_limit).strip()
    for suffix, unit in (("Mi", "m"), ("Gi", "g"), ("Ki", "k")):
        if value.endswith(suffix):
            return f"{value[: -len(suffix)]}{unit}"
    return value


def local_run_command(
    code_repository_dir: pathlib.Path,
    start: Mapping[str, Any],
    *,
    image_ref: str,
    name: str | None = None,
    remove: bool = True,
    local_port: int | None = None,
    pass_environment: Iterable[str] = (),
) -> list[str]:
    """
    The `docker run` that starts a Job, an API or an Agent as the platform would.

    `start` is the platform's own answer: its command, folder, environment,
    port and limits are used as given. The checkout is mounted where the image
    expects the code, and a server's port is published on this computer only,
    on `local_port` when the platform's port is taken here.
    A server's container is not removed when it stops (`remove=False`), so the
    end of its output can still be read; the caller removes it.

    `pass_environment` names variables Docker takes from the environment it is
    started in. A sign-in goes that way, by name only, so that no token is on a
    command line, where every program of the computer can read it.
    """
    cmd = ["docker", "run", "--platform", IMAGE_PLATFORM]
    if remove:
        cmd.append("--rm")
    if name:
        cmd += ["--name", name]
    cmd += [
        "-v",
        f"{code_repository_dir}:{WORKSPACE_DIR}",
        "-w",
        str(start.get("working_dir") or WORKSPACE_DIR),
        "--cpus",
        docker_cpus(str(start["cpu_limit"])),
        "--memory",
        docker_memory(str(start["memory_limit"])),
    ]
    for key, value in (start.get("env") or {}).items():
        cmd += ["-e", f"{key}={value}"]
    for key in pass_environment:
        cmd += ["-e", key]
    port = start.get("port")
    if port:
        cmd += ["-p", f"127.0.0.1:{local_port or port}:{port}"]
    return [*cmd, image_ref, *[str(part) for part in start["command"]]]


def _docker_environment(environment: Mapping[str, str] | None) -> dict[str, str] | None:
    return {**os.environ, **environment} if environment else None


def run_job_locally(command: Sequence[str], environment: Mapping[str, str] | None = None) -> int:
    """Run a Job's container to its end, its output on this terminal; its exit code.

    `environment` is added to the environment Docker is started in, for the
    variables the command passes by name."""
    return subprocess.run(list(command), env=_docker_environment(environment)).returncode


def container_running(name: str) -> bool:
    p = subprocess.run(
        ["docker", "inspect", "--format", "{{.State.Running}}", name],
        capture_output=True,
        text=True,
    )
    return p.returncode == 0 and p.stdout.strip() == "true"


def wait_until_healthy(
    name: str,
    url: str,
    *,
    attempts: int = 60,
    period_seconds: float = 2.0,
) -> bool:
    """
    Ask a started server's health path until it answers, as the platform's
    startup check does: every 2 seconds, up to 60 times. False when the
    container stopped or the path never answered with a success.
    """
    for _ in range(attempts):
        if not container_running(name):
            return False
        try:
            with urllib.request.urlopen(url, timeout=3) as response:  # noqa: S310
                if 200 <= response.status < 400:
                    return True
        except (urllib.error.URLError, OSError, ValueError):
            pass
        time.sleep(period_seconds)
    return False


def start_server_locally(
    command: Sequence[str], environment: Mapping[str, str] | None = None
) -> tuple[int, str]:
    """Start a server's container in the background; Docker's return code and
    what it said when it refused."""
    cmd = list(command)
    cmd.insert(2, "-d")
    p = subprocess.run(
        cmd, capture_output=True, text=True, env=_docker_environment(environment)
    )
    return p.returncode, (p.stderr or "").strip()


def follow_container(name: str) -> None:
    """Show a container's output until it ends or the person presses Ctrl+C."""
    try:
        subprocess.run(["docker", "logs", "-f", name])
    except KeyboardInterrupt:
        pass


def container_output(name: str, *, lines: int = 40) -> str:
    """The end of a container's output."""
    p = subprocess.run(
        ["docker", "logs", "--tail", str(lines), name], capture_output=True, text=True
    )
    return (p.stdout or "") + (p.stderr or "")


def stop_container(name: str) -> None:
    subprocess.run(["docker", "rm", "-f", name], capture_output=True)
