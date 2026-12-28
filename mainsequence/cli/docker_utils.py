"""
mainsequence.cli.docker_utils
=============================

Docker environment helpers for `mainsequence code-repository build-docker-env`:

- Compute a local image reference for the CodeRepository
- Create/update .devcontainer/devcontainer.json
- Build docker image via `docker buildx build ...` from the CodeRepository's Dockerfile
"""

from __future__ import annotations

import datetime as _dt
import json
import pathlib
import re
import subprocess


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
            "image": image_ref,
            "workspaceFolder": "/app",
            "workspaceMount": "source=${localWorkspaceFolder},target=/app,type=bind,consistency=cached",
        }
    else:
        config["image"] = image_ref
        config.setdefault("workspaceFolder", "/app")
        config.setdefault(
            "workspaceMount",
            "source=${localWorkspaceFolder},target=/app,type=bind,consistency=cached",
        )

    dev_dir.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(config, indent=2) + "\n", encoding="utf-8")
    return path


def build_docker_environment(code_repository_dir: pathlib.Path, image_ref: str) -> int:
    """
    Run docker buildx build, streaming output to the current terminal.

    Returns:
        int: process return code
    """
    dockerfile = code_repository_dir / "Dockerfile"
    if not dockerfile.exists():
        raise RuntimeError("Dockerfile not found in the CodeRepository root.")

    cmd = [
        "docker",
        "buildx",
        "build",
        "--platform",
        "linux/amd64",
        "--load",
        "-t",
        image_ref,
        "-f",
        "Dockerfile",
        ".",
    ]
    p = subprocess.run(cmd, cwd=str(code_repository_dir))
    return p.returncode
