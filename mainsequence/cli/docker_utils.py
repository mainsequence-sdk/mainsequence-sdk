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
import pathlib
import re
import shutil
import subprocess
import tempfile
from collections.abc import Iterable, Mapping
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
