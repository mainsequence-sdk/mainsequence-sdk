# MainSequence CLI

This CLI mirrors key functionality from the MainSequence VS Code extension:
- Login / logout
- CodeRepository list + setup locally
- Signed terminal support
- Dependency sync (`uv lock`, `uv sync`, `requirements.txt` export)
- The image the platform runs a repository's code on, pulled or built locally, + devcontainer config
- Current code repository detection
- SDK version status + update
- Diagnostics (`doctor`)

## Installation

Install the `mainsequence-sdk` package (whatever your internal process is).

## Configuration

The CLI stores non-secret configuration in a platform-specific directory:

- **Windows:** `%APPDATA%\\MainSequenceCLI`
- **macOS:** `~/Library/Application Support/MainSequenceCLI`
- **Linux:** `~/.config/mainsequence`

The session is backend-scoped and persisted in the operating system credential
store when one is available: the login Keychain on macOS, Secret Service on
Linux, and Credential Manager on Windows. The CLI does not create a plaintext
token-file fallback, and it does not write a credential into a CodeRepository
`.env`. The SDK reads the saved session when it is imported, so a login made
from one CodeRepository serves every other one on the machine.

### Environment overrides

- `MAINSEQUENCE_ENDPOINT` overrides the configured backend URL.
- `MAINSEQUENCE_ACCESS_TOKEN` and `MAINSEQUENCE_REFRESH_TOKEN` can be used to provide JWT auth for the current process.

Credentials already set in the process environment win over the saved session.
When that pair is rejected, the SDK does not fall back to the saved session,
because the pair may belong to another user or backend; the error says that the
rejected credentials came from the environment. `mainsequence auth status`
shows which of the two a process is using.

### Other local tools

A tool that does not read the credential store itself asks the CLI for a
short-lived access token:

```bash
mainsequence auth token --json
```

The command never prints the refresh token. Its output and exit codes are
described in the [CLI reference](../cli/index.md#handing-the-session-to-another-local-tool).

`mainsequence login`, including `mainsequence login --mcp`, uses this resolved
configured backend unless `--backend` is supplied explicitly. The backend shown
by `mainsequence doctor` is therefore the backend that receives an implicit
login handoff.

For the full authentication model, including runtime credential auth and request-bound auth, see [Authentication](infrastructure/auth.md).

When a backend-launched process has
`MAINSEQUENCE_AUTH_MODE=runtime_credential`, `mainsequence login` exchanges the
injected runtime credential instead of opening browser login. This mode is not
a user-settable branch or runtime selector. Use `mainsequence login --export`
if that process's current shell needs the exchanged
`MAINSEQUENCE_ACCESS_TOKEN`.

When a coding agent already has an authenticated Main Sequence MCP connection,
`mainsequence login --mcp` creates a backend-owned PKCE handoff and prints the
exact `auth.cli_authorize` call. The backend supplies the callback URI and
returns the tracked JWT pair directly to the waiting CLI after approval; the
MCP tool never returns credentials. Runtime-credential mode continues to use
ordinary `mainsequence login`; `--mcp` is rejected in that mode and cannot be
combined with `--export`.

`mainsequence logout` now performs a hard CLI logout when the session came from browser-based CLI login and a refresh token is available. It revokes the tracked CLI login session server-side through `/auth/cli/revoke/`, falls back to JWT logout on older backends that do not implement that endpoint, and otherwise clears only local CLI auth state.

`mainsequence code-repository set-up-locally` writes the backend endpoint into
the CodeRepository `.env` and no credential, in every auth mode. A
backend-launched runtime credential process already has its credential in its
own environment; nothing of it is copied into the checkout. It never writes a
CodeRepositoryBranch UID, repository branch, Organization Environment UID, or another
caller-selected deployed runtime context.

`mainsequence refresh-token` renews the saved session. It is a top-level command
without a path, because the session belongs to the machine and not to a
checkout. When the directory it runs in has a `.env` with an access token, a
refresh token or a runtime credential that an earlier version or another tool
left there, it removes those entries, names them, and changes nothing else in
the file.

Local setup registers a new or inaccessible deploy key against the logical CodeRepository at
`/api/v1/code-repositories/{code_repository_uid}/add-deploy-key/` and verifies repository access with that forced
identity before cloning. The selected CodeRepositoryBranch is only the Git branch to clone and is not the
owner of repository credentials. Adding the key needs the repository's `add_deploy_key` action: repository
`editor` or `owner`, or `editor` of one of its branches, held directly, through a team or through a Project.

Repository keys use the cross-CLI filename
`~/.ssh/mainsequence-<repository-slug>-<first-16-sha256>` derived from the normalized
`host[:non-default-port]/repository/path`. Equivalent SCP and `ssh://` origins select the same key,
while repositories that only share a basename do not. Legacy basename-only files are left
untouched and are not used as a fallback.

## Quickstart

```bash


mainsequence login

mainsequence code-repository list
mainsequence code-repository set-up-locally <CODE_REPOSITORY_UID>
mainsequence code-repository open-signed-terminal <CODE_REPOSITORY_UID>

# CodeRepository operations
mainsequence code-repository add-label <CODE_REPOSITORY_UID> --label rates --label research

# After changing dependencies
mainsequence code-repository sync --path .
# runs uv lock, uv sync and the locked runtime export to requirements.txt (dev group excluded);
# no backend request and no Git command: commit and push the changed files yourself

# The image the platform runs the repository's code on
mainsequence code-repository build-docker-env --path .
# pulls the dependency image the platform built for these requirements, or builds it
# with the platform's recipe, and writes .devcontainer/devcontainer.json (code at /workspace);
# signs Docker in to the registry of the Organization's cloud by itself, with a short-lived
# sign-in from the platform; it stops with the platform's message when an Organization admin
# blocked image pulls for the person

# Start one Job, API or Agent of the workflow files on that image, as the platform would
mainsequence code-repository run-locally <KEY> --path .
# the platform answers the command, environment, port, health path and limits from the
# workflow file in the checkout; a Job is judged by its exit code, an API or an Agent by
# its health path (--port when the platform's port is taken on this computer); the code is
# signed in as you, not as the resource's own identity (--no-sign-in to start it without)
# with the key of a static site that names its framework: the platform answers the builder
# image, the install and build commands, the environment, the output folder and the routing;
# the site is built in that image on a copy of the checkout's files (nothing is written into
# the checkout) and served at http://127.0.0.1:<port> until Ctrl+C; build variables that name
# an API are not set; the site is served on its own, not inside Command Center
mainsequence code-repository run-locally --list --path .
# starts nothing: one line per resource that can be started, `key<TAB>kind`
# (job, fastapi, harness_agent, static_site), for a tool to read

# Current code repository status
mainsequence code-repository current --debug --json
# reports logical CodeRepository UID, current Git branch, resolved CodeRepositoryBranch UID,
# and branch resolution status

# SDK status and update
mainsequence code-repository sdk-status --path .
mainsequence code-repository update-sdk --path .

# Diagnostics
mainsequence doctor
```

`update-sdk` upgrades `mainsequence` in the lockfile and local environment, then
runs the newly installed SDK's `update-agent-skills` in a fresh process against
the same repository. This replaces `.agents/skills/mainsequence/`, removes
retired SDK skills, and updates `PINNED_FROM.txt`. Platform skills, other skill
namespaces, and `AGENTS.md` are not changed. Use `--dry-run` to preview all steps.
The command reports success only after the skill refresh succeeds. If it fails,
the SDK remains upgraded and the command exits with an error and a refresh retry
command. Direct `uv` upgrades do not trigger this refresh.

## Commit, push and release tags

Publish changes with Git as usual: commit, then push. The platform deploys from
the push according to the repository's `.mainsequence/workflows/*.yaml`.

`mainsequence code-repository sync` is only for dependency changes. In the
project root (`--path`, default the current directory) it runs `uv lock`,
`uv sync`, and `uv export --locked --no-dev --no-hashes` into
`requirements.txt`. It sends no request to the platform, creates no SSH or
deploy key, changes no version, and runs no `git add`, `commit`, `tag` or
`push`. Review `uv.lock` and `requirements.txt`, then commit and push them with
the change.

Whether a push deploys is decided by `tag_regex` in the workflow file. When it
is omitted, every push deploys. When it is a regular expression, a matching tag
deploys the commit it points at, whether that is the branch's latest commit or
an older commit on the branch. The Main
Sequence platform does not create tag names; release tags come from the
repository's own CI. See
[Deploy on every push or on release tags](infrastructure/scheduling_jobs.md#deploy-on-every-push-or-on-release-tags)
for an example release workflow.

## Dependencies and the deployed image

The committed `requirements.txt` at the repository root, which
`mainsequence code-repository sync` writes, decides the repository's dependency
image. Without it the platform uses the root `pyproject.toml`; with neither,
the repository runs on its base image alone. The platform builds the dependency
image once for each content of that file and reuses it for every later commit,
on every branch of the repository in the same Environment, until the file or
the base image changes. A commit that changes only code therefore deploys
without installing dependencies again; the first commit that needs a new
dependency image waits for its build.

The repository's own package is not installed in the image. Every Job, FastAPI
release and Agent runs the deployed commit's files from the checkout at
`/workspace`, which is also its working directory, with `/workspace/src` and
`/workspace` on `PYTHONPATH`. Code cannot rely on what only an installed copy
of its own package provides:

- `importlib.metadata` for that package, such as its version or entry points;
- the console scripts its `pyproject.toml` declares;
- extensions compiled from its sources;
- top-level packages that are not directly under `/workspace/src` or
  `/workspace`.

Code that needs one of these belongs in a separate package listed in
`requirements.txt`.

The dependency file follows three rules:

- Every dependency is listed in `requirements.txt`. After changing the
  dependencies in `pyproject.toml`, run `code-repository sync` and commit the
  result: a package missing from `requirements.txt` is not installed, and
  importing it fails when the workload runs.
- The file may name the repository itself, as the `-e .` line that `sync`
  writes does, but no other local path (`-e ./x`, `./x`, `file:`) and no other
  file (`-r`, `-c`). The dependency build fails on such a line with a message
  that points to `code-repository sync`.
- A requirement without an exact version, such as `pandas>=2` or a Git URL that
  names a branch, and a repository with only `pyproject.toml`, are resolved
  once, when the dependency image is built, and stay as resolved until the
  file changes. The file that `sync` writes pins every version.

### Base images

The dependency image is built on the branch's base image. Main Sequence
publishes base images, and `mainsequence base-images update` copies their
newest versions into your Organization's cloud account. Nothing is rebuilt or
redeployed by the copy: a branch builds on the new version from its next build
once it is named with `--branch`.

Your Organization can also build its Python repositories on an image of its
own, registered with `mainsequence base-images register`. The image needs Linux
for amd64 processors, a shell, and Python 3.13 or newer with pip. Registering
runs nothing; the first build made on the image checks it. A registered image
is one digest, so a new build of your image is registered as a new image, and
you move the branches to it yourself.

An image is registered for one type of repositories, named with
`--code-repository-type`. Only `python` can be registered, and it is the value
used when the option is not passed. A branch can select the image only when its
repository is of that type: a `python` image is for `python` and `python_vite`
repositories.

A repository built on your own image runs whatever that image holds. It needs a
`requirements.txt` or `pyproject.toml` at its root: it cannot run on its base
image alone.

`mainsequence base-images list` shows both kinds of image and their state. See
[Base images](../cli/index.md#base-images) in the CLI reference.

---

## Notes on packaging

Because these changes introduce new modules, ensure package discovery includes `mainsequence/cli/*.py` in your build config.

## Labels

Several CLI object groups expose `add-label` and `remove-label`.

Those commands mutate organizational metadata only. Labels are useful for grouping and discovery, but they do not change runtime behavior or functionality.
