# Changelog

All notable changes to this project should be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project follows versioned releases.

## [9.0.60] - Unreleased

**The command line signs Docker in to your cloud's registry for you.**
`mainsequence code-repository build-docker-env`, and `mainsequence code-repository run-locally`
with the key of a static site, pull images from the registry of your Organization's cloud
account. You had to sign Docker in to that registry yourself, with your own access to that
cloud; a refused pull printed your cloud's sign-in command and sent you to the administrator
of your cloud. Now every person of the Organization gets a short-lived sign-in to that registry
from the platform, and the command signs Docker in with it before it pulls or builds:

- Before the pull, and before a local build (which pulls the base image), the command prints
  `Signed Docker in to <registry> until <time>.` The platform is asked once in a command, and
  not at all when `run-locally` finds the builder image on your computer already.
- An Organization admin can block people or Teams from pulling images. For a blocked person the
  command prints the platform's message and stops without pulling.
- When your Organization's cloud does not give this sign-in yet, or the platform cannot be
  reached, the command goes on with the sign-in Docker already has. If the pull then fails, it
  prints `The image could not be pulled from <registry>.` and the platform's reason.
- When Docker refuses the sign-in or cannot save it on your computer, and the pull then fails,
  the command prints Docker's own reason.
- The password of the sign-in goes to `docker login` on its standard input. It is not part of
  a command line, and it is not printed, logged or written to a file by the SDK.
- The cloud sign-in commands (`az acr login`, `gcloud auth configure-docker`,
  `aws ecr get-login-password`) are no longer printed, and `base-images list` no longer says to
  pull with your own access.

It needs a platform that gives the sign-in (`POST /api/v1/image-pull-credentials/`). With an
earlier platform the command pulls with the sign-in Docker already has, as before.

**A log line written inside your own OpenTelemetry span carries that span's ids again.** Since
9.0.54, a line written while a FastAPI release handled a request kept the request's `trace_id`
and `span_id` even inside a span the application records. When the request came without a
`traceparent`, the line's `parent_span_id` was its own `span_id`. All three ids are now the
recorded span's, as in the nested `span` object. Lines outside such a span, and ids a log call
sets itself, are unchanged. An application that records no spans sees no difference.

**A person can list Agent sessions.** `AgentSession.filter()` and
`mainsequence agent session list` sent no Organization Environment, which the platform requires
from a person, so it refused the request with `400`. They now list the sessions of the current
branch's Environment, as `Agent.filter()` does for Agents, and raise
`CodeRepositoryEnvironmentContextRequiredError` when the branch has none. A program with its own
identity sends the same request as before (#313).

**`JobRun`, `DeploymentRun` and `AgentSession` take the `changed_after` filter.** It returns what
is still open or changed at or after a time, given as an ISO 8601 date-time or a `datetime` with a
time zone. `JobRun.filter()` also takes `organization_environment_uid`. The list commands take both
with `--filter`. A platform version without these filters ignores them and returns every row (#312).

## [9.0.59] - 2026-12-30

**`mainsequence base-images list` shows every base image.** The "Main Sequence" group listed the
base image of Python repositories only. It now lists the base images of every repository type,
each with its type, as `base-images update` copies all of them
([#303](https://github.com/mainsequence-sdk/mainsequence-sdk/issues/303)):

- `CodeRepositoryBaseImage.filter(code_repository_type="all")` lists the images of every
  repository type. Without `code_repository_type` the list is still the Python images.

It needs a platform that accepts `all` as a repository type on the base image list. An earlier
platform refuses the request with the values it accepts, and the command prints that reason.

**The SDK says where each image is.** The images your code runs on are in the registry of your
Organization's own cloud account. Their addresses are now read, so you can pull an image with
your own access to that cloud and run it on your computer:

- `mainsequence base-images list` prints, under the "Main Sequence" table, each base image your
  cloud account holds a copy of with the address of that copy, on a line of its own.
  `CodeRepositoryBaseImage.tenancy_image_uri` is the same address, `None` while the cloud
  account holds no copy.
- `CodeRepositoryImage.image_uri` is a built image's address, and
  `CodeRepositoryImage.dependency_image_uri` is the address of the image it was assembled on: the
  base image with the repository's requirements installed and none of its code.
  `mainsequence code-repository images list --json` carries both.

A platform that does not send the addresses yet leaves the three fields as `None`, and
`base-images list` prints no addresses.

**`mainsequence code-repository build-docker-env` gets the image the platform runs your code
on.** It built an image from a `Dockerfile` in the repository and mounted the checkout at
`/app`. The platform does not build from a repository's `Dockerfile`: it installs the
repository's requirements on the branch's base image and runs the code from `/workspace`. The
command now gives you that image:

- When the platform already built it for the same `requirements.txt`, otherwise
  `pyproject.toml`, as the checkout has now, the command pulls that image from the registry of
  your Organization's cloud account.
- Otherwise it asks the platform for its recipe and builds the image on your computer, on the
  base image the branch builds on. Only the dependency file enters the build.
- The image is for `linux/amd64`. When Docker is refused by the registry, the command prints
  the sign-in command for it.
- `.devcontainer/devcontainer.json` mounts the checkout at `/workspace`. The command sets the
  image, the folder and the mount on every run, and keeps every other key of an existing file.

**Changed behaviour.** A repository's own `Dockerfile` is no longer read, and an existing
devcontainer file that mounted the checkout at `/app` is moved to `/workspace`. The command
needs a sign-in, a checkout on a branch the platform knows, and a platform that returns the
recipe; an earlier platform answers the recipe request with 404, and the command prints that.

**`mainsequence code-repository run-locally <KEY>` starts a Job, an API or an Agent on your
computer the way the platform would.** `KEY` is the resource's `key` in
`.mainsequence/workflows/*.yaml`. The platform reads the workflow file of your checkout and
answers how it would start the resource; the command starts that in a container of the image
`build-docker-env` made, with your checkout at `/workspace`:

- The command, the folder, the environment variables, the port, the health path and the CPU and
  memory limits are the platform's own answer. The code does not have to be pushed.
- A Job runs to its end and the command ends with its exit code, which is what decides a run on
  the platform.
- An API or an Agent is started and its health path is asked every 2 seconds, up to 60 times, as
  the platform does. When it answers, the address is printed and the output is shown until
  Ctrl+C; when it does not, the end of the output is printed and the command ends with 1.
- `--port` publishes an API or an Agent on another port of your computer when the platform's is
  taken. `--image-ref` names another image.
- The code is signed in to the platform as you: the container gets the session of your command
  line in the variables the SDK's client reads, and the command says so. On the platform the
  resource has its own identity, so what it is allowed there can differ. `--no-sign-in` starts
  the code without your session. The tokens are passed to Docker by name, never on a command
  line.

Nothing is created or deployed. A local start has no public address, no workload identity and
no Secret values. The command needs a
platform that answers how a resource starts (`starts` on workflow validation); with an earlier
platform it finds no key to start.

**`run-locally <KEY>` also builds and serves a static site.** With the `key` of a static site,
the platform answers how it would build the site (`builds` on workflow validation), and the
command does that build on your computer and serves the result:

- The install command and the build command run in the builder image of your Organization's
  cloud, pulled with your own access to that cloud, with the platform's environment variables.
- The build runs on a copy of the checkout's files (the ones Git tracks and the new ones it
  does not ignore, as they are now). Nothing is written into the checkout.
- The output folder is served at `http://127.0.0.1:<port>` until Ctrl+C, in the platform's
  order, with the site's `spa` or `static` routing. `--port` chooses the port.
- A failed build ends the command with the build's exit code.
- The site's workflow entry has to name its `framework`. Build variables that name an API are
  not set, and the command names them. The build gets no sign-in. The site is served on its
  own, not inside Command Center.

**`run-locally --list` prints the keys that can be started.** One line per resource, its `key`,
a tab and its kind (`job`, `fastapi`, `harness_agent`, `static_site`), and nothing else on the
output, so an editor or another tool can offer them. It starts nothing.

## [9.0.58] - 2026-12-30

**Streaming release requests.** `ResourceRelease.request()` and `arequest()`
accept `stream=True`. Read chunks inside a response context manager under the
original deadline. The SDK handles readiness, token refresh and tracing.
Libraries can pin the expected release address with `expected_rpc_url`, and
read the platform's `retry_after_ms` from readiness errors. See ADR 0044.

## [9.0.57] - 2026-12-29

**Recorded inference with a PDF.** On a `user` message of `InferenceClient.complete()`, the
ordered list of parts may hold a PDF as it is, next to text and image parts, so a model that
reads PDFs takes the original file in one request, with or without `response_schema`:

- The part is `{"type": "document", "media_type": "application/pdf", "data": "<base64>"}`. The
  parts are sent in the order given.
- New `inference_pdf_part()` in `mainsequence.client` builds the part in standard base64, from
  bytes with `inference_pdf_part(data)` or from a file with `inference_pdf_part(path="report.pdf")`.
  The media type is always `application/pdf`, whatever the file is named. The helper does not open
  the PDF.
- The client checks no page count, size or number of PDFs. The platform decides them, and a
  request it refuses raises `BadRequestError` with the platform's reason, after one request. The
  limits are in the platform's API description of the completions request.
- The caller chooses a model that reads PDFs: the client holds no list of models, and the
  platform does not check that the named model reads PDFs. When the model's provider refuses
  the document, the call raises `InferenceExecutionError` (502) with the recorded failure, as for
  any other failure at the provider.
- A result's `input`, and every later read of the request, holds the PDF as its description,
  `{"type": "document", "media_type": "application/pdf", "bytes": ..., "sha256": ...}`, never its
  data.
- The client never turns a PDF into images and never sends a refused PDF again in another form.
  For a model that does not read PDFs, rendered image parts remain the way, chosen by the caller
  before sending.
- PDF data is not written to the SDK's logs or to the messages of the exceptions it raises.
- A call with only text and image parts sends the same request as before. Idempotency is
  unchanged: the same body and key replay the recorded result, and the client does not retry.

It needs a platform that accepts PDF parts. The guide describes it under "PDF parts".

## [9.0.56] - 2026-12-28

**Base images.** New `mainsequence base-images` commands for the images code repositories build
on: the ones Main Sequence publishes, and images of the Organization's own.

- `base-images list` prints two groups: "Main Sequence", the base images the platform publishes
  with their newest version, the version the Organization's cloud account holds and whether an
  update can be copied; and "Your Organization", the images the Organization registered, each
  with the type of repositories it is for, and "Not built on yet", "Ready" or "Failed" with the
  reason.
- `base-images update` copies the newest published versions into the Organization's cloud
  account. Nothing is rebuilt or redeployed; a branch named with `--branch` builds on the new
  version from its next build. With several cloud accounts it asks for `--cloud <UID>`. It needs
  the `cloud-tenancies.operate` action.
- `base-images register IMAGE --title TITLE` registers an image of the Organization's own for
  its Python repositories: Linux for amd64 processors, a shell, and Python 3.13 or newer with
  pip. Registering runs nothing; the first build made on the image checks it. It needs the
  `cloud-tenancies.manage_base_images` action, which Organization administrators hold.
- A registered image says which repositories it is for. `base-images register` sends
  `--code-repository-type`, `python` when it is not passed. Only `python` can be registered: the
  platform refuses any other type, and the command prints its reason. `base-images list` shows
  the type in a "Type" column of "Your Organization", the panels of `register` and `remove` show
  it, and `--json` carries `code_repository_type`. A branch can select a registered image only
  when its repository is of the image's type: a `python` image is for `python` and `python_vite`
  repositories.
- `base-images remove UID` takes a registered image off the platform only: it stays in the
  registry and what was built on it keeps running.
- When the platform refuses a registration or a removal, the command prints its reason as
  written. Every command accepts `--json` and `--timeout`.

In `mainsequence.client`:

- New `OrganizationBaseImage`, with `filter()`, `get_by_uid()`, `create()` and `delete()` on
  `/api/v1/organization-base-images/`, and new `CloudTenancy`, whose `update_images()` posts to
  `/api/v1/cloud-tenancies/{uid}/update-images/` and returns a `CloudTenancyImageUpdate`.
- `OrganizationBaseImage` reads `code_repository_type`, which is optional, and
  `OrganizationBaseImage.create()` takes `code_repository_type`, `python` by default, and sends
  it: the platform requires it when an image is registered.
- `CodeRepositoryBaseImage` reads `version`, `tenancy_version`, `update_available`,
  `update_status` and `update_error`. All five are optional.
- `CodeRepositoryBranch` reads `organization_base_image`, the Organization's own image the
  branch builds on, `None` on a base image the platform publishes. A branch selects one by
  sending `organization_base_image_uid`, for example with `CodeRepositoryBranch.patch_by_uid()`.

The commands need a platform that serves these routes; an earlier platform answers `404`. The
CLI reference describes them under "Base images".

**Recorded inference with one exact credential.** `InferenceClient.complete()` accepts the
optional `model_provider_credential_uid`, the UID of one stored model-provider credential in the
client's Environment:

- The request is bound to that credential. A completed result that names another credential, or
  none, raises `InferenceTransportError` with the same idempotency key.
- The OpenAI Codex provider runs through recorded inference with the UID of its sign-in
  credential.
- A call without the argument sends the same request as before.

It needs a platform that accepts the selector; an earlier platform answers `400`.

**Recorded inference with images.** `InferenceClient.complete()` accepts, on a `user` message,
`content` as an ordered list of parts in place of a string, so one request can hold a question and
several page images, with or without `response_schema`:

- A part is `{"type": "text", "text": "..."}` or
  `{"type": "image", "media_type": "image/png", "data": "<base64>"}`. The parts are sent in the
  order given.
- New `inference_image_part()` in `mainsequence.client` builds an image part in standard base64,
  from bytes with `inference_image_part(data, media_type="image/png")` or from a file with
  `inference_image_part(path="page-1.png")`. For a file, `media_type` may be left out: it is told
  from the file name, and `ValueError` is raised when the name does not tell it.
- The client checks no media type, image count or image size. The platform decides them, and a
  request it refuses raises `BadRequestError` with the platform's reason. The accepted media types
  and the limits are in the platform's API description of the completions request.
- A result's `input`, and every later read of the request, holds each image as its description,
  `{"type": "image", "media_type": ..., "bytes": ..., "sha256": ...}`, never its data.
- Image data is not written to the SDK's logs or to the messages of the exceptions it raises.
- A call whose messages hold only strings sends the same request as before. Idempotency is
  unchanged: the same body and key replay the recorded result, and the client does not retry.

It needs a platform that accepts image parts; an earlier platform answers `400` with the reason
"Not a valid string." on the message's `content`. The guide describes it under "Text and image
parts".

## [9.0.55] - 2026-12-28

**Local CodeRepository checkouts are created in `<base>/<organization>/code-repositories/`.**
`mainsequence code-repository set-up-locally` clones into that folder instead of
`<base>/<organization>/projects/`. Checkouts already in `projects/` keep working where they are,
and nothing is moved:

- `set-up-locally` finds a checkout of the same CodeRepository UID in either folder, also when the
  CodeRepository was renamed after it was cloned, and reports its path instead of cloning a second
  copy. When several folders match the UID and none has the current name, it stops and lists them.
- `delete-local` accepts a checkout in either folder and still refuses any other path.

## [9.0.54] - 2026-12-27

**`install_request_identity(app)` also installs the platform's runtime layers (ADR 0043).** The
platform launcher that wrapped every FastAPI application from the outside is being removed, and
the line clients already write takes over what it added, through the new run-time dependency
`mainsequence-runtime>=0.1.0`:

- `GET /ms-health-deployment` answers `200` with `{"status": "ready"}` once the application has
  started, and `503` before that or after it stops, before the caller check and before any
  middleware of the application.
- A browser request from an origin in `FASTAPI_CORS_ALLOW_ORIGINS` gets the CORS headers, and a
  request from another origin does not.
- A WebSocket handshake from an origin that is not allowed, or with a subprotocol the platform
  reserves, is refused with `403`.
- Every request writes one request-log line to standard output, with the verified caller, and
  names the request's span, which the SDK's calls are children of.

The layers stay outside every middleware the application adds, before or after the call. The
application's code does not change, and the call's arguments, the identity middleware, the
`app.state.mainsequence_request_identity` declaration and the existing errors are unchanged.

The layers read two settings, `FASTAPI_CORS_ALLOW_ORIGINS` and
`FASTAPI_WEBSOCKET_AUTH_SUBPROTOCOL_PREFIX`. Neither is required, in a deployment or on a
developer's computer; one that is set and invalid makes `install_request_identity` raise. The
CORS headers are added when the origin list is not empty. The WebSocket check runs when the list
is not empty or the application is deployed, so a deployed application without an origin list
refuses every browser WebSocket. With nothing set on a developer's computer, both are left out and
the health answer and the request log stay. The server's own limits (WebSocket ping, largest
message) are not read by the SDK. An application the platform launcher still
wraps keeps working; its requests are logged once by the launcher and once by the runtime layers.

**Documentation.** ADR 0036 and the FastAPI guide name the platform's parts by what they do, the
platform backend, the platform gateway and the platform launcher, instead of naming repositories
that are not public (#297). `mainsequence.cli.docker_utils` no longer carries the helpers that
resolved a default base image or a shorthand base-image name, scaffolded a Dockerfile, or listed
registry tags: no command ever reached them, and they could not work outside the organization,
because the registry refuses anonymous access. `code-repository build-docker-env` is unchanged.

## [9.0.53] - 2026-12-18

**Tickets.** New `Ticket` in `mainsequence.client` for the platform's tickets: a problem written
down in an Organization Environment, for the Organization itself or for Main Sequence support.

- `Ticket.create()`, `Ticket.list_tickets()`, `Ticket.get_by_uid()`, `ticket.update()` and
  `ticket.escalate()` call `/api/v1/tickets/`. A Job run or an Agent opens its ticket in its own
  Environment without naming it.
- `ticket.add_comment()` and `ticket.list_comments()` read and write comments with a `visibility`
  of `everyone`, `customer` or `support`, and each comment's `side`.
- `ticket.attach()`, `ticket.list_attachments()` and `ticket.detach()` point a ticket at a
  deployment run, resource release, job run, Job, Agent, Agent session, GitHub issue or Artifact,
  with an optional log window of at most seven days. An attachment whose record the reader cannot
  open shows its type alone.
- `ticket.upload_file()`, `ticket.list_files()` and `ticket.file_download_url()` handle a ticket's
  files, uploaded straight to the Organization's storage in three requests as for an Artifact; a
  failed upload raises `ArtifactStorageUploadError`.
- New models `TicketPage`, `TicketComment`, `TicketAttachment` and `TicketFile`, and the value
  sets `TicketState`, `TicketAddressee`, `TicketCommentVisibility`, `TicketCommentSide` and
  `TicketRecordType`. Response values are open sets: a new value parses.

This needs the platform release that serves tickets; against an earlier platform the ticket routes
answer `404`. The Tickets guide describes them.

**The product role of a seat is `builder` (#287).** The platform's paid seat is the Builder seat:
the product role it gives is `builder`, not `user`, and a `PermissionDeniedError` with `code`
`missing_product_role` carries `builder` in `required_product_roles`, `resolved_product_roles` and
`missing_product_roles`. Docstrings, the Object access, Code repositories, Users and access and
Notifications guides, the CLI reference and the `access_control_and_sharing` skill now say
`builder` and call the seat holder a Builder; the role list names `Builder` instead of `Dev User`.
Documentation and test fixtures only; no request, response field or CLI behaviour changes.

**A deployment run's runtime billing has no `base_cost` (#291).** `DeploymentRunRuntimeBilling`
reports one amount, `total_cost`; the platform no longer sends `base_cost`. A response that still
carries it parses, and the field is ignored. Code that read `runtime_billing.base_cost` reads
`runtime_billing.total_cost`.

## [9.0.52] - 2026-12-15

**An Artifact's file goes straight to the Organization's storage (#288).**
`Artifact.upload_file()` and `Artifact.get_or_create()` keep their arguments and their return
value and now make three requests instead of sending the file to the platform:

1. `POST <artifacts>/upload-address/` with `name`, `bucket_name` and
   `organization_environment_uid` gives a short-lived signed address, its `method` and
   `headers`, and an `upload_uid`.
2. The file is streamed to that address with that method and exactly those headers, by a plain
   HTTP request that carries none of the platform's credentials.
3. `POST <artifacts>/get-or-create/` records the Artifact with `upload_uid` in JSON, where the
   multipart field `content` was.

- The SDK no longer sends the fixed `application/pdf` content type, nor any of its own: the
  storage keeps the one the platform's headers set, or its own default, and the platform records
  the one the storage holds.
- A refused upload raises `PermissionDeniedError` when the address is asked for, with
  `required_action` and `granting_policies` as before, and no file is sent.
- New `ArtifactStorageUploadError` in `mainsequence.client.exceptions`, raised when the file
  does not reach the storage; the Artifact is then not recorded. It is not an `ApiError` and has
  no platform payload: `status_code` is the storage's answer, `None` when it could not be
  reached, and `detail` its text. The signed address is not part of its message.

This needs the platform release that gives upload addresses: against an earlier platform the
address request fails, and against that release an earlier SDK's upload answers `400`. The
Artifacts guide describes the three steps and the new error.

## [9.0.51] - 2026-12-06

**The documentation no longer describes a Light User (#285).** The platform has one kind of
seat: a person who holds it has the `user` product role and can build, and a person without a
seat holds no product role. The Users and access, Notifications and Code repositories guides
now describe a person without a seat instead of a Light User. Such a person, unless an
Organization Admin, can send notifications only to themselves; a person with a seat, and an
Organization Admin with or without a seat, can send to themselves, to members of teams they
can access and to those teams. Documentation only; no request, response field or CLI behaviour
changes.

## [9.0.50] - 2026-12-06

**Platform-managed secrets are described without the hosted database example (#282).** The
platform no longer offers hosted databases, so the `Secret` docstring, the CLI reference, the
constants and secrets guide and the `access_control_and_sharing` skill no longer give "a hosted
database password" as the example of a secret the platform manages. The rule is unchanged: such
a secret cannot get a new value or be deleted, and those requests answer `409`. Documentation
only; no request, response field or CLI behaviour changes.

**Dependency security fix.** The development lockfile upgrades filelock, which pre-commit brings in
through virtualenv, from 4.2.4 to 4.3.3 for the advisories fixed in 4.3.0 and
4.2.12. The SDK's own requirements are unchanged.

## [9.0.49] - 2026-12-01

**A Job run can be stopped from the SDK (#276).** New `JobRun.abort()` and
`JobRun.abort_by_uid(uid)`, which needs no read first, send
`POST /job-runs/{uid}/abort-run/` with no body. The run's process gets `SIGTERM` and 30
seconds; the call does not wait for it to exit. The answer holds `message`, `job_run_uid`
and `status`: `ABORTED` when the call stopped the run, or the run's own status when it had
already finished, which does not raise.

- New `JobRunAbortFailedError`, a `ServerError` for the platform's `503`
  `job_run_abort_failed`: the run could not be stopped, nothing was recorded, and abort can
  be called again. The SDK sends the request once and does not retry it.
- `403` raises `PermissionDeniedError` (`missing_action`, the run's Job's `jobs.abort`
  action) and `404` `NotFoundError`, a `DoesNotExist`.
- The Jobs guide has a "Stop a run" section: which policies may stop a run, and that a run
  holding `runner` on another Job can stop the runs it started there. The
  `orchestration_and_releases` skill follows.

**`JobRun.job_run_status()` sends its fields in the JSON body.** It passed `status` and
`git_hash` to `requests` as keyword arguments, so every call raised `TypeError` before
anything was sent. It now posts `{"status": ..., "git_hash": ...}`, leaving out a field
that is `None`.

## [9.0.48] - 2026-12-01

**The access models declare the sources `own_workload` and `runtime_environment` (#274).**
`AccessComputedRow.source` declares `own_workload`: a standalone Job's own workload identity,
named in `principal`, holds `jobs.viewer` on that Job. It is the first computed row besides
`inherited` with a `principal`. `AccessExplanationPath.source` declares `own_workload` and
`runtime_environment` (a workload identity on its own Environment,
`organization-environments.observer`), and `membership` now also covers a person's own
Organization (`organizations.member`). Reading these rows no longer logs a "does not declare"
warning.

- The Jobs guide says a standalone Job's runs read their own Job, its runs and their outputs
  without an `access` entry, and what they still cannot do: write to or abort another run,
  reach another Job, or cover a release's backing Job. Who Has Access to an Object describes the
  new values.

## [9.0.47] - 2026-11-27

**A FastAPI application can call another release for the person whose request it serves
(ADR 0041 and ADR 0036, amended; #272).** `ResourceRelease.request`, `arequest`, `call`,
`resolve_runtime_access` and `wait_for_runtime_access` take `act_for_requester=True`. The SDK
sends the request's verified caller assertion to the platform when it asks for the release's
access, never to the called release, and the called application sees the person in
`User.get_requester()`.

- The person's token is kept for the rest of the request, per release, and never in the
  process's kept access, so no other request, person or application call receives it.
- Every ask for the person sends the assertion again; none falls back to the application's own
  access. A wait that would outlast the assertion (at most 300 seconds) ends first.
- New `ReleaseRequesterError`, a `ReleaseCallError` raised before anything is sent: the platform
  refused the person (`requester_binding_invalid`, for example a workload caller), or the
  assertion expired (`expired=True`). Outside an authenticated request, in local mode, on a
  WebSocket or in a requester-bound request the option raises `RequestIdentityError` before
  asking the platform.

**An existing Agent session's model can be changed, and is no longer ignored silently (#268).**
New `AgentSession.select_model(provider, model, thinking=None)` changes a session's LLM provider,
model and thinking level, and raises `AgentSessionBusyError`, a `ConflictError` (409), while one
of the session's turns is running. `Agent.get_or_create_session` documents that its creation
options apply only when it creates the session, and logs `agent.session.model_not_applied` when
it returns an existing session on another model than the one requested.

**A `waking` answer without a retry hint no longer waits (ADR 0041, amended).** The release
call's wait asks again only when the platform's answer carries `retry_after_ms`, which the
current platform gives every `waking` answer; the fallback for a platform that did not is
removed.

**Reading the directory as the request's caller is a per-call option (ADR 0036, amended).**
`User.filter`, `User.iter_filter`, `User.get`, `User.get_by_uid` and the same reads on `Team`
take `as_caller=True`: that one read presents the request's caller assertion and answers with
what the caller may see. `mainsequence.server.fastapi.reads_as_caller()` is removed. Inside its
block every directory read answered as the caller, including the reads of library code that
did not know it was inside one. Replace

```python
with reads_as_caller():
    people = User.filter(search=q)
```

with `people = User.filter(search=q, as_caller=True)`. The checks are unchanged and run before
the read is sent: an authenticated, signed HTTP request that is not requester-bound and has not
ended, and only the configured platform endpoint. A later page of `iter_filter` reached after
the request ended raises `RequestIdentityError`.

## [9.0.46] - 2026-11-27

**An application can read and narrow the time its caller will still wait (ADR 0041, amended;
#270).** `mainsequence.client.remaining_request_seconds()` returns the seconds the current
request's caller will still wait. It is set by `install_request_identity` from a verified
caller's `Mainsequence-Request-Timeout-Ms`, is zero or less once that time has passed, and is
`None` without a limit. `mainsequence.client.request_deadline(seconds)` bounds a block by
`seconds` or by the caller's time, whichever is shorter, and never extends it. A handler can
now bound its own work, such as a SQL statement, by the shorter of its own limit and its
caller's, and apply its own limit to the release and Agent calls it makes inside the block.
Both were private (`mainsequence._request_deadline`); they are the same functions the SDK's
calls use.

- The FastAPI guide has a new section, "Bounding your own work", with an example. It and the
  Resource releases guide now say that `ResourceRelease.call` and A2A sends respect the
  deadline too, not only `ResourceRelease.request`. The `api_surfaces` and `release_calls`
  agent skills show how a handler bounds its own work.

**A release call waits whenever the platform asks it to, and survives a failed ask (ADR 0041,
amended; #269).** The readiness wait of `ResourceRelease.request`, `ResourceRelease.call` and
`wait_for_runtime_access()` waited only while the platform answered `waking`, so an
`unavailable` answer the platform meant as temporary ended the call at once. It now asks again
whenever the answer carries `retry_after_ms`, whatever its state or phase, within
`ready_timeout` and the caller's deadline, and stops at once on an answer without one. This is
the platform's rule: a release whose runtime the platform is still checking answers
`unavailable` with a retry hint, and a serving release stays `ready` through a rollout.
AgentSession message send follows the same rule.

- A platform ask that fails with a `TransportError` (a timeout, an unreachable platform) is
  made again after 2 seconds, up to three times in a row, within the same limits.
- New `ReleaseNotDeployedError`, a `ReleaseUnavailableError`, when the release has no active
  revision: it was created but has not been deployed yet.
- `ReleaseReadinessTimeoutError` now also ends a wait on an answer other than `waking`, and its
  message carries the platform's notice.

**The release-call guidance tells code to let `ReleaseCallError` through (#267).** The
`release_calls` agent skill, the Resource releases guide and the Caller context guide
described the five release-call errors but never said what code calling a release should do
with them, so a client library could catch them and raise its own error instead. The caller
then lost whether the request was sent, the release's UID and phase, and `TimeoutError`. They
now say to let these errors reach the caller unchanged, to keep a library's own errors for its
own failures and the target's answers, to put `except ReleaseCallError: raise` before any
`except ApiError` (a `ReleaseCallError` is an `ApiError`), and to add context with
`error.add_note()`. With `ResourceRelease.call`, an exception from the library's own client
inside the block means the request may have been sent and must not become an error that says
nothing was. The skill's checks include it, and a test keeps the rule in the skill.

## [9.0.45] - 2026-11-27

**`Constant.filter()` and `Constant.get()` work with cachetools 8.** In 9.0.44 and earlier they raised
`TypeError: Cannot call @cachedmethod descriptor directly` with cachetools 8, which refuses
`@cachedmethod` under `@classmethod` (cachetools 7 only warned). The SDK declares `cachetools`
without an upper bound, so a fresh install could resolve 8. `Constant.get_value()`,
`Constant.get_by_uid()` and `create_constants_if_not_exist()` failed with it. The ten-minute
cache now looks up and stores its answers itself, as `cachedmethod` did: one API call for the
same arguments, in any order, and the call runs outside the cache's lock.

**A library's own HTTP client can call a release as `request` does (ADR 0041, amended;
#265).** `ResourceRelease.call(method, path, timeout=...)` prepares one request that a client
library sends with its own `requests` or `httpx` client, for its connection pool, streaming or
test seams:

```python
with release.call("GET", "/v1/prices", timeout=30) as call:
    response = client.get(call.url, headers=call.headers, timeout=call.timeout)
    call.record(response)
```

Entering the block reuses the address and token this process keeps while the release is warm,
or waits while the release starts, and raises `ReleaseReadinessTimeoutError`,
`ReleaseUnavailableError` or `ReleaseDeadlineTooShortError` with nothing sent, as `request`
does. `call.timeout` is cut to the time the current request's caller will still wait, and
`call.headers` carry it on in `Mainsequence-Request-Timeout-Ms`, with `Authorization` and the
call's `traceparent` and `baggage`. Leaving the block records an answer below 500 for
`runtime_status()` and later calls, `request`'s included; a `401` to the kept access, an
exception or no recorded answer makes the next call ask the platform. `async with` works too.
Before, such a library's call skipped its caller's deadline and either asked the platform before
every call or kept a token past a release's idle window, and `runtime_status()` never showed it.
Resending after a refused token, and telling a start from a hang after a timeout, stay with the
library. `dependency_call` stays the span alone, for platform calls that are not to a release.

- `ReleaseCall` is exported from `mainsequence.client`.
- The Caller context guide, the Resource releases guide and the `release_calls` skill use
  `release.call` for a library's release calls. They also no longer tell a library to read
  `access["expires_at"]`, a field the platform does not always send.

## [9.0.44] - 2026-11-27

**A library's own calls can be spans in the caller's trace (ADR 0042, amended; #263).** A
client library that sends requests to a release with its own `requests` or `httpx` client,
after finding the release with `ResourceRelease.resolve_runtime_access()`, now makes each call
a span with `mainsequence.instrumentation.dependency_call`. The call carries a `traceparent`
that names its own span, a child of the current span, and the current `baggage`, and writes
the same `dependency.call.completed` or `dependency.call.failed` line as the SDK's own calls.
The library keeps its own client, connection pool and streaming. Before, such calls carried no trace context: the release's
request lines started a new trace, the release received no caller context, and the caller's
logs had no line for the call.

- `dependency_call` checks its arguments: `dependency_type` is one of
  `mainsequence.instrumentation.DEPENDENCY_TYPES` (`api`, `release`, `agent`, `inference`),
  and `release` and `agent` need `name`, the target's uid. A wrong value raises
  `ValueError`.
- The span class the SDK uses for its own calls is public as
  `mainsequence.instrumentation.DependencyCall`; `instrumentation.utils._DependencyCall` is
  renamed to it.
- The Caller context guide has a new section, "Calls a library sends itself", with the rules
  and a client-library pattern for `requests` and `httpx`; the Resource releases guide and
  the `release_calls` agent skill say when a library keeps its own client and how it then
  makes its calls spans.

**`code-repository set-up-locally` no longer hangs on Wayland (#240).** Copying the
repository's public key with `wl-copy` waited for the background process `wl-copy` leaves to
serve the clipboard, because that process kept the output pipes the CLI was reading. Setup sat
before `git clone` until something else was copied, or forever in a non-interactive run.
`wl-copy` now writes its output to `/dev/null` in its own session, as `xclip` and `xsel`
already did, with a 5-second timeout as a backstop. A copy that fails or times out is skipped
and setup goes on.

## [9.0.43] - 2026-11-27

**The `dependency.call.*` events use the platform's field names (ADR 0042, amended).** The
events 9.0.42 introduced now write the platform's dependency-call fields, because one of the
platform's log stores keeps only fields it knows and dropped the 9.0.42 names, so the event did
not say what it called:

- `dependency_kind` is renamed `dependency_type` (same values: `api`, `release`, `agent`,
  `inference`).
- `target_release_uid` and `target_agent_session_uid` are replaced by `dependency_name`:
  `mainsequence_backend` for API and inference calls, the release's uid for a release call,
  the Agent session's uid for an A2A call.
- `outcome` is `success` below status 400, `rejected` from 400 to 499 and `failed` from 500 or
  without an answer, instead of `ok` and `error`.

The three old field names are no longer written, with no compatibility period: 9.0.42 was out
for hours only. Code or queries that read them must read the new names. `trace_id`, `span_id`,
`parent_span_id`, `http_method`, `route`, `status_code`, `duration_ms` and `error_type` are
unchanged.

**Log rows type the dependency-call fields.** `OwnerLogRow`, and so `EnvironmentLogSearchRow`,
declare `dependency_type`, `dependency_name`, `dependency_operation`, `dependency_attempt`,
`dependency_duration_ms`, `dependency_outcome`, `dependency_status_code`,
`dependency_error_type` and `circuit_breaker_state`. Rows without them read `None`, as before.
The Caller context and Owner observability guides describe the fields.

## [9.0.42] - 2026-11-26

**The SDK's hops are spans in a platform trace (ADR 0042).** A trace is the set of runtime
log lines that share one W3C trace id, and the SDK now writes its part of it as log lines.

- **Importing the SDK configures no OpenTelemetry.** `import mainsequence` no longer sets a
  global `TracerProvider`, so a provider the application sets, before or after the import, is
  the one used. With `OTLP_ENDPOINT` set the import no longer raises `AttributeError`; the
  variable is not read. `TracerInstrumentator().build_tracer()` stays and returns a tracer from
  whatever provider is set, a no-op one while none is; it never sets a provider or adds a span
  processor. `mainsequence.instrumentation.tracer` stays, as the same kind of tracer. The
  tracer is named `mainsequence` instead of `tdag`. Without a provider, spans opened through it
  record nothing, which is cheaper than the recorded-and-dropped spans before.
- **A release request's span is its own.** `install_request_identity` makes the request's span,
  as the platform's launcher names it in `scope["state"]`, the current non-recording span.
  Without it, in local development for example, the request's `traceparent` is its parent as
  before; a span the application's own instrumentation records still wins. Baggage is unchanged.
- **Log lines carry the ids at the top level.** Every JSON log line written through the SDK's
  logger has `trace_id`, `span_id` and `parent_span_id`, from the current span whether or not it
  is recording, and `null` without one; `parent_span_id` is set only for a recording span. A
  Job run's lines therefore carry the run's trace id from `TRACEPARENT`. The nested `span`
  object is still written next to them; it is deprecated and will be removed in a later minor
  release, so read the top-level fields.
- **Each call to the platform is a span.** A call to the Main Sequence API, a release, an Agent
  (A2A send, get or cancel) or inference sends a `traceparent` with a new span id, a child of the
  current span, and writes one log line, `dependency.call.completed` (an answer arrived, at
  `info`) or `dependency.call.failed` (none did, at `warning`), with `dependency_kind`, the
  target release or Agent session uid, `http_method`, `route` (the path, no query, UUIDs as
  `{uid}`), `status_code`, `duration_ms`, `outcome` and, on failure, `error_type`. It never holds
  a URL, query string, header or body. A call made outside any context now starts a new trace
  instead of sending no `traceparent`.
- **The carrier goes only to the platform.** `traceparent` and `baggage` are sent only to the
  origin of `MAINSEQUENCE_ENDPOINT` and to the release and Agent addresses the platform gave.
  A request `make_request` sends to another origin carries neither.
- **Reading a trace.** `get_logs()` on a JobRun, ResourceRelease, Agent or AgentSession, and
  `search_logs()` on those four classes, accept `trace_id`, an exact filter checked by the SDK
  as 32 lowercase hexadecimal characters (`ValueError` otherwise). The filter needs a platform
  that offers it. The Caller context, Owner observability, Jobs and FastAPI guides describe
  traces, the event fields and how to read them.

**Dependency security fix.** The development lockfile upgrades virtualenv, which pre-commit
brings in, to 21.15.13 for PYSEC-2026-4402, fixed in 21.14.13. The SDK's own requirements are
unchanged.

## [9.0.41] - 2026-11-24

**A manual Job run can name its own compute.** `Job.run_job()` takes `cpu_request`,
`memory_request`, `gpu_request` and `gpu_type`, and `mainsequence code-repository jobs run`
the options `--cpu-request`, `--memory-request`, `--gpu-request` and `--gpu-type`. They size
that run only: the Job is not changed, and a field left out takes the Job's value. The fields
are sent only when given, so a call without them sends what it sent before. The platform
checks the values, not the SDK: CPU is a decimal number of vCPU with at most two places, 0.25
to 30; memory is a decimal number of GiB, 0.5 to 110, and 1 to 6.5 times the CPU; CPU and
memory go together; `gpu_request` is 1 to 8 and needs a `gpu_type` the Job's cluster offers.
A refused set raises `BadRequestError` with the errors by field and starts no run. Naming any
of the four needs the Job's `run_sized` action, which the new policy `sized_runner` holds,
with `editor` and `owner`, and `runner` does not; without it the call raises
`PermissionDeniedError` with code `missing_action`. The answer is unchanged, and the compute
a run got is read from the `JobRun`. The fields need a platform that offers per-run compute;
read the `JobRun` to confirm what a run got. The Jobs guide, the CLI reference and the bundled
orchestration and access skills describe the arguments, the rules and `sized_runner`.

**`spot` is described as what it is: always false.** Spot capacity is not offered. `spot`
stays on `Job` and `ResourceRelease` and is always false, and the platform refuses
`spot: true`. Only the field descriptions and the skill text changed.

**Dependency security fixes.** The SDK now requires `opentelemetry-api` 1.45.2
or later for CVE-2026-126360. The development lockfile upgrades Soup Sieve to
4.0 for CVE-2026-126190, CVE-2026-126191, CVE-2026-126192 and CVE-2026-126193.

## [9.0.40] - 2026-11-10

**The existing release waits follow ADR 0041.** `ResourceRelease.wait_for_runtime_access` now runs the same
wait as `request`: it fills the process cache, records the start it waited for and honours the
current request's deadline. It raises `ReleaseReadinessTimeoutError`, still a `TimeoutError`,
and `ReleaseUnavailableError`, still a `RuntimeError`, and an answer without `retry_after_ms`
is retried after 2 seconds instead of failing. Access asked for a static site is never kept as
the release's own. Concurrent first calls to a cold release now share one wait instead of each
asking the platform. `AgentSession.send_a2a_message` sends `Mainsequence-Request-Timeout-Ms`,
what is left of the call's budget and of the current request's caller, so a runtime that reads
it can stop a turn nobody waits for. Its budget is unchanged: waiting for a starting Agent
runtime still spends the call's own timeout (ADR 0029).

## [9.0.39] - 2026-11-10

**A call from one release to another no longer times out because the target was starting.**
`ResourceRelease.request(method, path, timeout=...)`, and `arequest` for asynchronous code,
first make sure the release is ready, asking the platform, which also starts it, and wait
while it is `waking` under a separate readiness limit. Only then is the request sent, so
`timeout` measures the application's work. The limit is `ready_timeout`, or twice the start
time the platform expects (at least 30 seconds), or `MAINSEQUENCE_RELEASE_READY_TIMEOUT_SECONDS`
(300). A process cache, read with `ResourceRelease.runtime_status()`, skips the platform call
while a release is known warm and records the last start waited for. Failures are
`ReleaseCallError`s that name their phase: `ReleaseReadinessTimeoutError`,
`ReleaseUnavailableError`, `ReleaseDeadlineTooShortError`, `ReleaseColdStartTimeoutError` and
`ReleaseRequestTimeoutError`. A request is sent once; `idempotent=True` allows one more send
after a timeout during a start. `prewarm_releases` starts several releases in parallel.
`ResourceRelease.by_uid(uid)` makes a handle for these calls without fetching the release.
`install_request_identity` now adds `Mainsequence-Process-Started-At` to a verified caller's
responses, with `Mainsequence-Cold-Start: true` on a process's first, and reads the caller's
`Mainsequence-Request-Timeout-Ms`, which bounds the release calls the handler makes.
`ResourceReleaseRuntimeAccess` reads an optional `scaling` object (`min_instances`,
`idle_timeout_seconds`, `expected_cold_start_seconds`, `serving_since`); until the platform
returns it, the cache assumes a 60-second idle window
(`MAINSEQUENCE_RELEASE_IDLE_TIMEOUT_SECONDS`). The new scaffold skill
`application_surfaces/release_calls` teaches the routine. `wait_for_runtime_access` and Agent
message send are unchanged. See ADR 0041 and the Resource releases guide.

## [9.0.38] - 2026-11-07

**The Caller context page sets no rule on what goes in baggage.** It no longer says that a
value referring to a person must be an opaque id. What the keys and values mean, including
whether one refers to a person, is up to whoever designs the application. The warning that
baggage is public, passed on downstream and recorded, so it carries no secret, credential or
proof, stays. SDK behavior is unchanged.

## [9.0.37] - 2026-11-07

**A FastAPI application in local mode can reuse who holds a token.** In local mode every
request asked `users/me` before any route ran. `install_request_identity(app,
local_caller_cache_seconds=60)` now reuses that answer for a token across requests, for the
period the application sets and never past the token's `exp`. Only the UID and username are
kept, the `X-User-UID` check still runs on every request, refusals and unavailable checks are
not kept, and concurrent first requests with the same token share one check. Answers are
keyed by an HMAC of the token under a per-process key, at most 10,000 are kept, and no token,
key or hash is logged. A revoked token stays accepted for up to the period. `0`, the default,
keeps asking on every request; hosted mode and WebSockets are unchanged. See #251.

## [9.0.36] - 2026-11-07

**A program outside Main Sequence can sign in with its cloud identity.** The new
`MAINSEQUENCE_AUTH_MODE=workload_identity` obtains a subject token from the source
`MAINSEQUENCE_WORKLOAD_IDENTITY_SOURCE` selects (`environment`, `file`, or
`azure_managed_identity` for the Azure managed identity of the host, for an audience
set in `MAINSEQUENCE_WORKLOAD_IDENTITY_AUDIENCE`), or from a callable given to
`loaders.use_workload_identity()`. It exchanges that token at
`POST /api/v1/workload-identity/token/` as an RFC 8693 token exchange and uses the
returned 900-second access token as the Bearer, exchanging again before it expires.
A refused exchange (`401`) fails at once; `429` and `503` are retried with bounded
backoff that honours `Retry-After`. Neither token is logged or written to the
environment, and in this mode the SDK does not load a saved CLI session. JWT auth
stays the default and runtime credential auth is unchanged. The authentication guide
describes the configuration, with an Azure Container Apps example.

**Applications receive their callers' context and pass it on.** A service user can
send its own context with a call in the W3C `baggage` header: which of its users the
call is for. `install_request_identity` makes each request's `baggage` and
`traceparent` the OpenTelemetry context of that request, and only of a request with
a verified caller; application code reads it with `opentelemetry.baggage`, after
checking the caller. The SDK's calls to Main Sequence and to Agents carry the current
`traceparent` and `baggage`, and `TracerInstrumentator.get_telemetry_carrier()` now
returns both. `import mainsequence` restores a Job run's `TRACEPARENT` and `BAGGAGE`
as its OpenTelemetry context, and log lines carry the `mainsequence.` keys as
`baggage`. Without context nothing changes. The new Caller context page describes the
keys, the trust rule, where context arrives and its limits, and the Users and Access
guide now describes external workloads. See ADR 0040.

## [9.0.35] - 2026-11-06

**`code-repository create` no longer says it creates a repository without a GitHub
organization.** When the Organization has no linked GitHub organization and
`--github-org-uid` is omitted, the command used to warn that the CodeRepository
"will be created without github_org_uid", although the platform refuses that
request. It now warns that it sends the request without one and that the platform
refuses it with `github_organization_not_connected` until an Organization admin with
billing access links a GitHub organization. The request it sends and the exit code
are unchanged.

## [9.0.34] - 2026-11-06

**The CLI reference says where `code-repository create` makes the GitHub
repository.** The platform creates it only in a GitHub organization the
Organization linked through the Main Sequence GitHub App. The reference and the
README say so, that `--github-org-uid` can be left out when exactly one is
linked, and what the HTTP 400 codes `github_organization_not_connected` and
`github_organization_required` mean and how to recover. SDK behavior is
unchanged.

**The inference guide and the bundled `mainsequence-inference` skill cover Meta.**
Recorded inference runs Meta's Model API on Chat Completions: the common thinking
levels `minimal` to `xhigh` map to `reasoning_effort`, a `response_schema` must fit
Meta's strict structured-output subset, and the common storage convenience is not
available for Meta. Both also say that a catalog provider without a
recorded-inference adapter is rejected with HTTP 400 before anything is recorded or
sent to the provider. SDK behavior is unchanged; the native-options contract test
now includes Meta.

**The lock uses patched OpenTelemetry, black, filelock and setuptools releases.**
OpenTelemetry moves to 1.45.1 (semantic conventions 0.66b1, with the two new exporter
dependencies it requires) for CVE-2026-114603, black to 26.10.1 for CVE-2026-114134,
filelock to 4.2.4 for CVE-2026-112907, CVE-2026-112913 and CVE-2026-112940, and
setuptools to 84.2.1 for GHSA-xmj3-9gf7-h52w, so the production and development
dependency audits pass. `requirements.txt` is exported again from the lock, which also
brings its `idna` pin to the locked 3.20. Published dependency ranges and SDK behavior
are unchanged.

## [9.0.33] - 2026-10-25

**Local CodeRepository checkouts are created in `<base>/<organization>/projects/`
again.** `mainsequence code-repository set-up-locally` clones into that folder and
`delete-local` deletes only inside it, the same folder the MainSequence developer tools
and the VS Code extension use, so every tool shares one set of checkouts. Checkouts
already created in `<base>/<organization>/code-repositories/` are ordinary Git
repositories; move them into `projects/` to manage them with the CLI.

## [9.0.32] - 2026-10-22

- Require certifi 2026.10.19 or newer so downstream installs receive the corrected
  CA bundle; refresh the matching lock/export pins.
- Use Python 3.13.17 and patched pip/uv bootstrapping in CI. This release changes
  dependency security requirements without changing application APIs.

## [9.0.31] - 2026-10-22

**The development lock uses corrected certifi and virtualenv releases
([#238](https://github.com/mainsequence-sdk/mainsequence-sdk/issues/238)).** Refresh
certifi to 2026.10.19 and virtualenv to 21.14.12, with its distlib 0.4.4 dependency,
so the production and development dependency audits pass without exclusions.
Published dependency ranges and SDK behavior are unchanged.

**Agent discovery accepts responses without the retired `runtime_update` field
([#236](https://github.com/mainsequence-sdk/mainsequence-sdk/issues/236)).** Agent
list, detail and semantic-search models no longer require that field or export
its obsolete remediation types. The CLI preview no longer displays a manual
runtime update. Agent deployments use the repository workflow, and discovery
reports the active deployed image.

**Docs: `requirements.txt` decides the deployed dependencies, and the repository's own
package is not installed.** The platform now builds a repository's dependency image from
the committed `requirements.txt` that `mainsequence code-repository sync` writes
(otherwise from `pyproject.toml`), once for each content of that file, and reuses it for
every commit on every branch in the same Environment until the file changes, so a commit
that changes only code deploys without installing dependencies again. Every Job, FastAPI
release and Agent runs the repository's files from `/workspace`, with `/workspace/src`
and `/workspace` on `PYTHONPATH`, so code cannot use `importlib.metadata`, console
scripts or compiled extensions of its own package. A dependency missing from
`requirements.txt` fails at import, another local path or a `-r` or `-c` reference fails
the dependency build, and unpinned requirements stay as first resolved until the file
changes. [CLI usage](docs/knowledge/cli.md#dependencies-and-the-deployed-image), the CLI
reference, Scheduling Jobs, the `code-repository sync` help and the maintenance and API
surfaces skills say so. No SDK behaviour changes.

**Docs: a branch or Project policy reaches the repository.** The platform now gives
the holder of a policy on one of a repository's branches, held directly, through a
team or through a Project, two computed repository policies:
`code-repositories.branch_reader` (find and see the repository, with its issues) and,
for a branch `editor` or `owner`, `code-repositories.branch_editor` (also add deploy
keys, as `set-up-locally` does). Neither reaches the repository's other branches,
neither can be granted, and both apply only while the person works in the branch's
environment. [Code Repositories, Branches and Projects](docs/knowledge/infrastructure/code_repositories.md),
the CLI reference and the CLI knowledge page say so. No client code changes.

## [9.0.30] - 2026-10-19

**Docs: the pages, docstrings and skills describe only the policy model.** Every
object's access is decided by policies, so the documentation no longer explains it
through view and edit sharing. The notes that listed the removed sharing methods and
commands, and those that said how earlier view and edit grants were converted, are
removed, and text that spoke of sharing a resource with someone now speaks of the
policies a person, a workload identity or a team holds on it. The `migrated` source of
an `AccessBinding` is described as a binding the platform created when it moved
existing access to policies, and the `OrganizationEnvironment`, `Team` and `Bucket`
docstrings speak of the objects a person has access to.
[Users and Access](docs/knowledge/infrastructure/users_and_access.md),
[Who Has Access to an Object](docs/knowledge/infrastructure/object_access.md), the
Access Policy Catalog, Artifacts, Constants and Secrets, Code Repositories, Branches and
Projects, Agents, Resource releases, Scheduling Jobs, Notifications, the FastAPI page,
the CLI reference, the README and the access-control, API surfaces, orchestration and
CodeRepository execution skills change. No behaviour changes.

**The view and edit sharing types are removed: `ShareableObjectMixin`,
`PermissionManagedObjectMixin`, `ShareableAccessState` and `ShareableTeamSummary`.** No
SDK model has used them since 9.0.29, and the platform serves none of the routes their
methods called, so every call could only fail. Access to an object is read and changed
with the access methods of `AccessManagedObjectMixin`; see
[Who Has Access to an Object](docs/knowledge/infrastructure/object_access.md).

- Removed from `mainsequence.client.base`: `PermissionManagedObjectMixin` and its alias
  `ShareableObjectMixin`, with `can_view()`, `can_edit()`, `users_can_view()`,
  `users_can_edit()`, `list_users_can_view()`, `list_users_can_edit()`, `add_to_view()`,
  `add_to_edit()`, `remove_from_view()`, `remove_from_edit()`, `add_team_to_view()`,
  `add_team_to_edit()`, `remove_team_from_view()` and `remove_team_from_edit()`.
- Removed from `mainsequence.client.models_user`, and so from `mainsequence.client`:
  `ShareableAccessState` and `ShareableTeamSummary`, the answer of the `can-view` and
  `can-edit` routes. `UserSummary`, which team responses carry, stays.

**Docs: logging out ends the release tokens obtained with that login.** The token that
`ResourceRelease.resolve_runtime_access()` returns in `access` belongs to the login that
asked for it. When that is your Main Sequence login (`mainsequence login` or a token pair),
the platform now ends the token within at most 60 seconds after you log out or that login
session is revoked, even before it expires; a token asked for inside a hosted application
with its own credential still lasts until it expires.
[Resource releases](docs/knowledge/infrastructure/resource_releases.md) and
[the CLI reference](docs/cli/index.md) say so. No SDK code changes.

## [9.0.29] - 2026-10-18

**Agents, resource releases, Jobs and Artifacts are decided by policies: `Agent`,
`ResourceRelease`, `Job` and `Artifact` gain the access methods, and the Agent, release
and Artifact sharing calls are removed.** The platform no longer serves view and edit
sharing on any object. An Agent has `viewer`, `user`, `operator`, `editor` and `owner`:
`viewer` talks to it, gives it Tasks, sees all its Tasks and reads your own log lines;
`user` talks to it and gives it Tasks without seeing other people's; `operator` also
stops any Task or session run; `editor` also configures the Agent and its runtime,
deletes it and manages what its workload can reach; `owner` also decides who has access.
A release has `viewer`, `user`, `editor` and `owner`: `viewer` sees its configuration,
revisions and logs and calls it; `user` calls it without its logs; `editor` also changes
its configuration, activates static deployments, deletes it and manages what its
workload can reach. A Job has `viewer`, `runner`, `editor` and `owner`: `viewer` sees it,
its runs, logs and outputs; `runner` also runs it and stops its runs; `editor` also
changes and deletes it and manages what its workload can reach. An Artifact has
`viewer`, `editor` and `owner`: `viewer` sees it and downloads its file; `editor` also
replaces its file and deletes it. The creator of each holds `owner`, except the
Organization's automation identity, which creates the Agents, releases and Jobs of
repository workflows. A release and a standalone Job take the policies of their branch:
`reader` gives `viewer`, and `editor` and `owner` give `editor`. A release that backs an
Agent follows the Agent instead and takes no policy of its own, a release's backing Job
follows the release, and the Jobs whose runs published an Artifact give `viewer` on it.
Existing view grants became `viewer` and edit grants `editor`, and the grants on a
release that backs an Agent became the Agent's.

- Removed from `Agent`, `ResourceRelease` and `Artifact`: `can_view()`, `can_edit()`,
  `users_can_view()`, `users_can_edit()`, `list_users_can_view()`,
  `list_users_can_edit()`, `add_to_view()`, `add_to_edit()`, `remove_from_view()`,
  `remove_from_edit()`, `add_team_to_view()`, `add_team_to_edit()`,
  `remove_team_from_view()` and `remove_team_from_edit()`. No SDK model uses
  `ShareableObjectMixin` any more, so `mainsequence.client` no longer exports it; it is
  still in `mainsequence.client.base`.
- What replaces them: the four models use `AccessManagedObjectMixin`, like `Constant`:
  `get_access()`, `get_my_access()`, `list_access_candidates()`, `attach_policy()`,
  `detach_policy()`, `apply_access_changes()` and `explain_access()`, on
  `/api/v1/agents/{uid}/access/...`, `/api/v1/resource-releases/{uid}/access/...`,
  `/api/v1/jobs/{uid}/access/...` and `/api/v1/artifacts/{uid}/access/...`.
  `attach_policy("viewer", ...)` gives what `add_to_view()` gave and
  `attach_policy("editor", ...)` what `add_to_edit()` gave, to a user or a team;
  `detach_policy()` replaces the `remove_*` methods, and `get_access()` replaces
  `can_view()` and `can_edit()`. `Job` had no sharing methods and gains the access
  methods.
- The access methods of the four address the object by its UID alone and send no
  Environment; with a workload's runtime credentials they reach only the objects of that
  workload's Environment. A refusal raises `PermissionDeniedError`, whose `payload` names
  the `required_action` and the `granting_policies`. Attaching a policy to a release
  that backs an Agent raises `BadRequestError` with `code` `sharing_managed_by_owner`:
  give access on the Agent.
- `Artifact.upload_file()` and `Artifact.get_or_create()` replace the file of an Artifact
  of that name that you can see, which now needs its `editor` or `owner` policy: with
  `viewer` alone they raise `PermissionDeniedError` with `required_action`
  `artifacts.overwrite`. Their docstrings now say they replace the file.
- CLI: `mainsequence agent access list|grant|revoke|explain` replace `agent can_view`,
  `can_edit`, `add_to_view`, `add_to_edit`, `remove_from_view`, `remove_from_edit`,
  `add_team_to_view`, `add_team_to_edit`, `remove_team_from_view` and
  `remove_team_from_edit`, which are removed. New:
  `mainsequence code-repository resources access list|grant|revoke|explain <RELEASE_UID>`
  and `mainsequence code-repository jobs access list|grant|revoke|explain <JOB_UID>`. The
  commands need no registered branch, and a refused command prints the platform's
  message and the policies that would allow it. The CLI has no Artifact commands.
- The `workload_user_uid` descriptions of `Agent`, `ResourceRelease` and `Job` say to
  pass it as the `principal_uid` of `attach_policy()`.
- Docs: a new page, [Agents](docs/knowledge/infrastructure/agents.md), and "Who can use"
  sections on [Resource releases](docs/knowledge/infrastructure/resource_releases.md),
  [Scheduling Jobs](docs/knowledge/infrastructure/scheduling_jobs.md) and
  [Artifacts](docs/knowledge/infrastructure/artifacts.md) say who can use each;
  [Who Has Access to an Object](docs/knowledge/infrastructure/object_access.md),
  [Users and Access](docs/knowledge/infrastructure/users_and_access.md), the Access
  Policy Catalog, Constants and Secrets, Code Repositories, Branches and Projects, the CLI
  reference and the access-control and orchestration skills say these types are decided
  by policies.

**Docs: workflow API `3.0.0` names the policy in `access` entries.** The platform's
workflow API `3.0.0` replaces `2.3.0`: each `access` entry of a `.mainsequence/workflows`
file names the policy its workload gets (`policy:`, and `branch:` takes a policy's name)
instead of `level: view` or `level: edit`, and a file of any other version is refused before
anything of it is applied, so a repository switches its workflow files to `3.0.0` before its
next push. The pages and skills that said what a level gives on a secret, a bucket, a code
repository branch or a model provider now say that the entry names the policy, and the
code-repository maintenance examples use `api_version: "3.0.0"`.
[Who Has Access to an Object](docs/knowledge/infrastructure/object_access.md),
[Code Repositories](docs/knowledge/infrastructure/code_repositories.md),
[Constants and Secrets](docs/knowledge/infrastructure/constants_and_secrets.md),
[Artifacts](docs/knowledge/infrastructure/artifacts.md) and the access-control skill say so.
No SDK code changes.

**Docs: a custom model provider's `user` policy also receives its authentication
(#233).** The pages and skills that describe the model-provider policies said that a
custom model provider's `user` policy sends requests through it, and warned about
copies only for a model-provider credential. The platform also delivers a custom
provider's stored authentication to the runtimes of everyone who may use the provider,
including local Tau, where it can be copied, and detaching the policy does not take
back a copy.
[Recorded model conversations](docs/knowledge/infrastructure/inference.md),
[Who Has Access to an Object](docs/knowledge/infrastructure/object_access.md), the
inference skill and the access-control skill now say so.

**Code repositories, their branches and Projects are decided by policies:
`CodeRepository` and `CodeRepositoryBranch` gain the access methods, a minimal
`OrganizationProject` model serves them for Projects, and the repository sharing calls
are removed.** The platform no longer serves view and edit sharing on these three types.
Each has `reader`, `editor` and `owner` policies. On a repository, `reader` sees it, its
GitHub link and issues, and every branch in it; `editor` also renames or archives it,
adds deploy keys, creates branches, edits every branch and sees who has access; `owner`
also decides who has access. Deleting a repository is in no policy: only Organization
admins delete one. On a branch, `reader` sees its files, issues, Jobs, runs, logs and
releases, and calls its releases; `editor` also changes and deletes it, creates issues
and static sites, edits its Jobs and releases and manages what its workloads can reach.
On a Project, `reader` sees it and its branches; `editor` also renames it, adds and
removes branches and deletes it. The creator of a repository or a Project holds `owner`;
a branch's creator holds nothing for being its creator. A repository's policies pass
down to every branch of it and a Project's to its branches: `reader` gives branch
`reader`, and `editor` and `owner` give branch `editor`. Existing view grants became
`reader` and edit grants `editor`. Using a repository or a branch needs the platform's
`user` product role. Artifacts, agents and releases keep view and edit sharing.

- Removed from `CodeRepository`: `can_view()`, `can_edit()`, `users_can_view()`,
  `users_can_edit()`, `list_users_can_view()`, `list_users_can_edit()`,
  `add_to_view()`, `add_to_edit()`, `remove_from_view()`, `remove_from_edit()`,
  `add_team_to_view()`, `add_team_to_edit()`, `remove_team_from_view()` and
  `remove_team_from_edit()`.
- What replaces them: `CodeRepository` uses `AccessManagedObjectMixin`, like `Constant`:
  `get_access()`, `get_my_access()`, `list_access_candidates()`, `attach_policy()`,
  `detach_policy()`, `apply_access_changes()` and `explain_access()`, on
  `/api/v1/code-repositories/{uid}/access/...`. `attach_policy("reader", ...)` gives what
  `add_to_view()` gave and `attach_policy("editor", ...)` what `add_to_edit()` gave, to a
  user or a team; `detach_policy()` replaces the `remove_*` methods, and `get_access()`
  replaces `can_view()` and `can_edit()`. Its labels, deploy keys, `create()`,
  `quick_search()`, `validate_name()` and `bulk_delete()` are unchanged.
- `CodeRepositoryBranch` gains the same methods, on
  `/api/v1/code-repository-branches/{uid}/access/...`. Its `get_access()` shows the
  policies a branch takes from its repository and its Projects as `inherited` rows.
- New: `OrganizationProject`, which carries only a Project's `uid` and serves the same
  methods on `/api/v1/organization-projects/{uid}/access/...`, for example
  `OrganizationProject(uid=project_uid).attach_policy("reader", ...)`.
- The access methods of the three address the object by its UID alone and send no
  Environment, and the platform refuses them to runtime credentials. A refusal raises
  `PermissionDeniedError`, whose `payload` names the `required_action` and the
  `granting_policies`. On a repository or a branch, a person without the `user` product
  role gets `code` `missing_product_role` from every route, the access routes included,
  and that refusal names no policy.
- CLI: `mainsequence code-repository access list|grant|revoke|explain` replace
  `code-repository can_view`, `can_edit`, `add_to_view`, `add_to_edit`,
  `remove_from_view`, `remove_from_edit`, `add_team_to_view`, `add_team_to_edit`,
  `remove_team_from_view` and `remove_team_from_edit`, which are removed. The new
  commands need no registered branch. A refused command prints the platform's message
  and the policies that would allow it; a missing product role prints the platform's
  message. The CLI has no command group for branches or Projects, so it has no access
  commands for them.
- Docs: a new page,
  [Code Repositories, Branches and Projects](docs/knowledge/infrastructure/code_repositories.md),
  says who can use each; [Who Has Access to an Object](docs/knowledge/infrastructure/object_access.md),
  [Users and Access](docs/knowledge/infrastructure/users_and_access.md), the Access
  Policy Catalog, Constants and Secrets, the CLI reference and the access-control skill
  say these types are decided by policies.

**Maintenance and bug-auditor skills work independently.** Both remain bundled
with the SDK, but no longer hand off to CodeRepository design or require a
platform catalog or routing skill. They focus on the requested work in the
current checkout, with optional domain-specific guidance. Local maintenance
does not require platform branch resolution; branch-owned operations still do.
The existing MCP login and credential-handoff instructions are unchanged.

**Docs: model-provider credentials and custom model providers are decided by
policies.** The platform decides both by policies now, as two types. A credential's
policies are `user` (select it and receive it in sessions and workloads, including
local Tau), `editor` (also refresh it, sign in again, revoke it and see who has access)
and `owner` (also decide who has access; the credential's person holds it). A custom
model provider's are `user` (send requests through it and its models), `editor` (also
change its endpoint, authentication and models, delete it and see who has access) and
`owner` (its creator). Existing view grants became `user` and edit grants `editor`; a
repository workflow file's `access.model_providers` entry gives `user` for
`level: view` and `editor` for `level: edit`. The SDK has no model or CLI command for
these records, so no code changes: `InferenceClient` and
`Agent.get_or_create_session()` select credentials as before.
[Who Has Access to an Object](docs/knowledge/infrastructure/object_access.md),
[Users and Access](docs/knowledge/infrastructure/users_and_access.md), the Access
Policy Catalog, Constants and Secrets, Recorded model conversations, and the
access-control and inference skills say so.

**Buckets are decided by policies: `Bucket` gains the access methods, and its
sharing calls are removed.** The platform no longer serves view and edit sharing on
buckets. A bucket's policies are `reader` (browse its folders and the Artifacts in it
shared with the person), `contributor` (also upload Artifacts and create folders),
`editor` (also rename the bucket, rename and delete folders, delete the bucket with
every Artifact in it and see who has access) and `owner` (also decide who has access);
the person or workload that creates a bucket holds `owner`, also when an Artifact upload
creates it by name. Existing view grants became `contributor`, which no longer renames
or deletes folders, and edit grants `editor`. Artifacts, CodeRepositories, agents and
releases keep view and edit sharing.

- Removed from `Bucket`: `can_view()`, `can_edit()`, `users_can_view()`,
  `users_can_edit()`, `list_users_can_view()`, `list_users_can_edit()`,
  `add_to_view()`, `add_to_edit()`, `remove_from_view()`, `remove_from_edit()`,
  `add_team_to_view()`, `add_team_to_edit()`, `remove_team_from_view()` and
  `remove_team_from_edit()`.
- What replaces them: `Bucket` uses `AccessManagedObjectMixin`, like `Constant` and
  `Secret`: `get_access()`, `get_my_access()`, `list_access_candidates()`,
  `attach_policy()`, `detach_policy()`, `apply_access_changes()` and
  `explain_access()`, on `/api/v1/buckets/{uid}/access/...`.
  `attach_policy("contributor", ...)` gives what `add_to_view()` gave and
  `attach_policy("editor", ...)` what `add_to_edit()` gave, to a user or a team;
  `detach_policy()` replaces the `remove_*` methods, and `get_access()` replaces
  `can_view()` and `can_edit()`. They address the bucket by its UID alone and need no
  Environment.
- Uploading: `Artifact.upload_file()` and `Artifact.get_or_create()` into an existing
  bucket need its `add_artifact` action, which `contributor`, `editor` and `owner`
  hold. A refused upload raises `PermissionDeniedError` with `required_action`
  `buckets.add_artifact`, also when the caller cannot see the bucket.
- The CLI has no bucket commands, so none change.
- Docs: [Artifacts](docs/knowledge/infrastructure/artifacts.md) describes bucket
  policies; [Who Has Access to an Object](docs/knowledge/infrastructure/object_access.md),
  [Users and Access](docs/knowledge/infrastructure/users_and_access.md), the
  access-control and orchestration skills say buckets are decided by policies.

**Artifact uploads raise the SDK's typed errors (#232).** `Artifact.upload_file()` and
`Artifact.get_or_create()` raised a bare `Exception("Failed to get artifact: <status> -
<response text>")` for every failed answer. They now raise what every other client call
raises: a refused upload raises `PermissionDeniedError`, whose `payload` names the
`required_action` and the `granting_policies`, and another failure the matching
`ApiError` subclass, such as `BadRequestError`, `NotFoundError` or `ServerError`, with
the platform's message. Each is still an `Exception`. A successful upload is unchanged.

**`AccessComputedRow` reads the `inherited` and `manager` rows (#231).** The
`computed` rows of `get_access()` declared only `role` and `membership`. The platform
also sends `inherited` rows, one per holder of a policy on a parent object that passes
down, and `manager` rows, the managers of the workload identity that created the
object. Both were kept with a warning that asked for an SDK upgrade, and an inherited
row lost its `principal`, `relation`, `parent` and `parent_policy`.

- `AccessComputedRow.source` declares `inherited` and `manager`, and the model gains
  `principal` (`AccessPrincipal`), `relation`, `parent` (`AccessObjectReference`) and
  `parent_policy`, set on `inherited` rows and `None` on the others.
- `policy` is `None` on a `role` row, because admins hold every action, and on a
  `manager` row, because the managers hold the creator's rights; the description no
  longer says that a missing policy means every action.
- CLI: `access list` names the holder of an inherited row in the Computed Access table,
  and `--json` prints the new fields.
- Docs: [Who Has Access to an Object](docs/knowledge/infrastructure/object_access.md)
  describes every computed row and its fields.

**Secrets are decided by policies: `Secret` gains the access methods, and its
sharing calls are removed.** The platform no longer serves view and edit sharing on
secrets. A secret's policies are `reader` (see it, its name and its versions' dates,
never its value), `value_reader` (also read its current value), `editor` (also read
earlier values, set a new value, delete it and see who has access) and `owner` (also
decide who has access); the person or workload that creates a secret holds `owner`.
Existing view grants became `value_reader`, which reads the current value but not
earlier ones, and edit grants `editor`. A secret the platform manages, such as a
hosted database password, cannot get a new value or be deleted. Artifacts,
CodeRepositories, agents and releases keep view and edit sharing; buckets moved to
policies as well, see their entry above.

- Removed from `Secret`: `can_view()`, `can_edit()`, `users_can_view()`,
  `users_can_edit()`, `list_users_can_view()`, `list_users_can_edit()`,
  `add_to_view()`, `add_to_edit()`, `remove_from_view()`, `remove_from_edit()`,
  `add_team_to_view()`, `add_team_to_edit()`, `remove_team_from_view()` and
  `remove_team_from_edit()`.
- What replaces them: `Secret` uses `AccessManagedObjectMixin`, like `Constant`:
  `get_access()`, `get_my_access()`, `list_access_candidates()`, `attach_policy()`,
  `detach_policy()`, `apply_access_changes()` and `explain_access()`, on
  `/api/v1/secrets/{uid}/access/...`. `attach_policy("value_reader", ...)` gives what
  `add_to_view()` gave and `attach_policy("editor", ...)` what `add_to_edit()` gave, to
  a user or a team; `detach_policy()` replaces the `remove_*` methods, and
  `get_access()` replaces `can_view()` and `can_edit()`. They address the secret by its
  UID alone and need no Environment.
- Reading a value: `Secret.get()` and `Secret.get_by_uid()` read the current value,
  which needs `value_reader` or more. Without it they raise `PermissionDeniedError`,
  whose `payload` names the `required_action` (`secrets.read_value`) and the
  `granting_policies`. `Secret.filter()` still lists secrets without their values.
- `apply_access_changes()` returns the bindings the platform lists: every binding on
  the object to a caller who holds its `read_access` action, and otherwise only the
  caller's own bindings and those of the workload identities they manage.
- CLI: `mainsequence secrets access list|grant|revoke|explain` replace
  `secrets can_view`, `can_edit`, `add_to_view`, `add_to_edit`, `remove_from_view`,
  `remove_from_edit`, `add_team_to_view`, `add_team_to_edit`, `remove_team_from_view`
  and `remove_team_from_edit`, which are removed. The new commands need no registered
  branch. A refused command prints the platform's message and the policies that would
  allow it, and so does `secrets delete` when reading or deleting the secret is
  refused, instead of reporting the refusal as a missing session.
- Docs: [Constants and Secrets](docs/knowledge/infrastructure/constants_and_secrets.md)
  describes secret policies and lists the fields the `Constant` and `Secret` models
  actually have (`uid` and the two Environment fields, not `id`);
  [Who Has Access to an Object](docs/knowledge/infrastructure/object_access.md),
  [Users and Access](docs/knowledge/infrastructure/users_and_access.md), the CLI
  reference and the access-control skill say secrets are decided by policies.

**Constants are decided by policies: `Constant` gains the access methods, and its
sharing calls are removed.** The platform no longer serves view and edit sharing on
constants. A constant's policies are `reader` (see it and its value), `editor` (also
change its name and value, delete it and see who has access) and `owner` (also decide
who has access); the person or workload that creates a constant holds `owner`.
Existing view grants became `reader` and edit grants `editor`. The other shareable
objects keep view and edit sharing, except secrets and buckets, whose entries are above.

- Removed from `Constant`: `can_view()`, `can_edit()`, `users_can_view()`,
  `users_can_edit()`, `list_users_can_view()`, `list_users_can_edit()`,
  `add_to_view()`, `add_to_edit()`, `remove_from_view()`, `remove_from_edit()`,
  `add_team_to_view()`, `add_team_to_edit()`, `remove_team_from_view()` and
  `remove_team_from_edit()`.
- What replaces them: `Constant` uses `AccessManagedObjectMixin`, like `Team`:
  `get_access()`, `get_my_access()`, `list_access_candidates()`, `attach_policy()`,
  `detach_policy()`, `apply_access_changes()` and `explain_access()`, on
  `/api/v1/constants/{uid}/access/...`. `attach_policy("reader", ...)` and
  `attach_policy("editor", ...)` give what the `add_*` methods gave, to a user or a
  team; `detach_policy()` replaces the `remove_*` methods, and `get_access()` replaces
  `can_view()` and `can_edit()`. A refusal raises `PermissionDeniedError`, whose
  `payload` names the `required_action` and the `granting_policies`.
- The access methods address an object by its UID alone. On a `Constant` they neither
  resolve nor send the current branch's Environment, so they work without one; reading,
  creating, changing and deleting constants still use it.
- CLI: `mainsequence constants access list|grant|revoke|explain` replace
  `constants can_view`, `can_edit`, `add_to_view`, `add_to_edit`, `remove_from_view`,
  `remove_from_edit`, `add_team_to_view`, `add_team_to_edit`, `remove_team_from_view`
  and `remove_team_from_edit`, which are removed. The new commands need no registered
  branch. A refused command prints the platform's message and the policies that would
  allow it.
- Docs: [Constants and Secrets](docs/knowledge/infrastructure/constants_and_secrets.md)
  describes constant policies;
  [Who Has Access to an Object](docs/knowledge/infrastructure/object_access.md),
  [Users and Access](docs/knowledge/infrastructure/users_and_access.md), the CLI
  reference and the access-control skill say constants are decided by policies.

**Organization Environments are decided by policies: `OrganizationEnvironment`
gains the access methods.** Working in an Environment is the `member` policy
(work in it and create Projects, Buckets, Constants, Secrets, model providers and
repositories there) or the `observer` policy (work in it without creating
anything), given to people and Teams by Organization admins. `get_access()`,
`get_my_access()`, `list_access_candidates()`, `attach_policy()`,
`detach_policy()`, `apply_access_changes()` and `explain_access()` address
`/api/v1/organization-environments/{uid}/access/...`. Creating inside an
Environment without its create action raises `PermissionDeniedError` with
`required_action`, for example `organization-environments.create_constant`. The
SDK never called the Environment sharing routes the platform removed.

**CLI commands describe a failed request once (#230).** When an SDK client call
failed, many commands printed their failure prefix twice, for example
`Organization teams fetch failed: Organization teams fetch failed: 500 GET ...`, or
two descriptions of the same failure, such as
`Constant view fetch failed: Constant share access fetch failed: ...`. The CLI's
helpers now keep the SDK error's message, and the command alone names the
operation: `Organization teams fetch failed: 500 GET ...`.

**Teams are controlled by policies: `Team` gains membership and access methods, and
the Team sharing calls are removed.** The platform no longer serves view and edit
sharing, `candidate-members` or `manage-members` on teams. A team's membership is who
is in it; who controls it is the policies on it: `viewer`, `membership_manager`,
`editor`, `owner`, and `member`, which every member holds. Any person can create a
team and becomes its owner and first member. Other shareable objects keep view and
edit sharing.

- Removed from `Team`: `can_view()`, `can_edit()`, `users_can_view()`,
  `users_can_edit()`, `list_users_can_view()`, `list_users_can_edit()`,
  `add_to_view()`, `add_to_edit()`, `remove_from_view()`, `remove_from_edit()`,
  `add_team_to_view()`, `add_team_to_edit()`, `remove_team_from_view()`,
  `remove_team_from_edit()`, `list_candidate_members()`, `manage_members()`,
  `add_members()` and `remove_members()`, and the `TeamMembershipUpdateResult` model.
- What replaces them: `add_member(user_uid)` and `remove_member(user_uid)`, one User
  per call, replace `add_members()`, `remove_members()` and `manage_members()`;
  adding a member again changes nothing. `list_member_candidates(identity_type=None,
  search=None)` replaces `list_candidate_members()`. `leave()` ends your own
  membership, and `list_held_access()` returns the policies the team holds on other
  objects as `TeamHeldAccess` rows. A team's detail carries `allowed_actions`, your
  actions on it. `Team.create()` is unchanged and returns the detail.
- Who controls a team, which view and edit sharing used to decide, is read and changed
  with `AccessManagedObjectMixin`, which `Team` now uses: `get_access()`,
  `get_my_access()`, `list_access_candidates()`, `attach_policy()`, `detach_policy()`,
  `apply_access_changes()` and `explain_access()`, on the team's `access/` routes. The
  models are `AccessListing`, `AccessObjectReference`, `AccessBinding`,
  `AccessPolicyReference`, `AccessGrantor`, `AccessWorkflowDeclaration`,
  `AccessPrincipal`, `AccessComputedRow`, `CallerAccess`, `AccessExplanation` and
  `AccessExplanationPath`. A refusal raises `PermissionDeniedError`, whose `payload`
  names the `required_action` and the `granting_policies`.
- CLI: `mainsequence organization teams members list|add|remove`,
  `mainsequence organization teams leave` and
  `mainsequence organization teams access list|grant|revoke|explain` replace
  `organization teams can_view`, `can_edit`, `add_to_view`, `add_to_edit`,
  `remove_from_view` and `remove_from_edit`, which are removed. A refused command
  prints the platform's message and the policies that would allow it.
  `organization teams create` says the creator owns the team.
- Docs: a new page, [Who Has Access to an Object](docs/knowledge/infrastructure/object_access.md);
  [Users and Access](docs/knowledge/infrastructure/users_and_access.md) describes team
  membership and control; the CLI reference has a Teams section; the access-control
  skill explains team policies.

**`AccessCatalog` reads the platform's access catalog, and `mainsequence access policies`
lists its policies.** The catalog, which every signed-in user can read, lists each
resource type's actions, the policies that bundle them, the inheritance rules and
the guards. It says what each policy allows; it does not say who holds one, and
reading it changes nothing.

- `AccessCatalog().list_resource_types()` returns an `AccessResourceTypeListing`:
  `catalog_hash` and every `AccessResourceType`. `get_resource_type(key)`,
  `list_policies(resource_type=None)`, `get_policy(uid)` and
  `list_actions(resource_type=None)` return `AccessResourceType`, `AccessPolicy`
  and `AccessAction`. A resource type carries its `AccessInheritanceRule` and
  `AccessGuard` rows.
- `mainsequence access policies [--type KEY]` lists policies, and
  `mainsequence access policies show <id or UID>` prints one policy's summary,
  impact, what it does not include and its actions. Both accept `--json`.
- The [Access Policy Catalog](docs/knowledge/infrastructure/access_catalog.md) page
  describes the client, its models and the command.

**`team_uids` is removed; the verifier refuses assertions that list teams (#225).**
The platform no longer signs a team list in the caller assertion. Checking membership
with `in_teams()` is unchanged.

- `RequestUserIdentity` has no `team_uids` and no `signed_team_uids`. Constructing
  it with either raises a validation error.
- The verifier refuses an assertion that carries `team_uids`, and a `requester` that
  carries it, empty lists included. Hosted on a platform that still signs team lists,
  this release would reject every caller.

Team membership is checked on demand (#225). The caller assertion's team list
grows with an Organization and passes the verifier's 16,384-byte limit at about
300 teams; the platform is replacing it with a membership check.

- `RequestUserIdentity.in_teams(team_uids, *, max_age_seconds=None)` returns the
  given teams the request's caller or requester belongs to. It asks the platform
  in calls of at most 100 teams.
- `install_request_identity(app, team_membership_cache_seconds=0)` sets how long
  an answer is reused across requests. Within a request each question is asked
  once, and `max_age_seconds=0` is a fresh check that skips both kinds of reuse.
- Answers are keyed by the verified release and Environment, at most 10,000 per
  process.
- The verifier accepts the caller's facts and a `requester` with or without
  `team_uids`.
- `RequestUserIdentity.team_uids` is deprecated and warns when read. It raises
  `RequestIdentityError` when the assertion carried no list. The field is now
  `signed_team_uids`: `model_dump()` names it so, and `model_dump(by_alias=True)`
  keeps `team_uids`.
- The API-surfaces skill has a Team membership section: how to check, the
  cache and fresh checks, failures, and calling `in_teams()` from an `async def`
  handler through `asyncio.to_thread`. The access-control skill reviews team
  checks.

Removed SDK `AGENTS.md` scaffolding: the packaged template, managed-block writer,
and `code-repository update` command are gone. SDK execution, contract authority,
and maintenance instructions are distributed with the existing skills and their
version sentinel. Skill updates leave repository-owned `AGENTS.md` byte-for-byte
unchanged, including older managed blocks, and do not create a missing file.
The SDK execution skill follows the consuming repository's layout and other
instructions when present.

Applications can publish Agent Skills from their MCP server (#221, ADR 0039).
`mainsequence.server.mcp_skills.skills_extension(directory)` reads the folder
the application chooses, any folder of the repository such as
`.agents/skills/mcp_only`, once and returns the official MCP Skills extension,
`io.modelcontextprotocol/skills`, for `MCPServer(extensions=[...])`. The
folder is required: a server without it exposes no skills, and only that
folder is published. A relative path is repository-relative, looked up from
the calling module upwards, so it does not depend on the working directory.
In the folder, a folder with a `SKILL.md` is a skill and a folder without one
groups skills, its path prefixing their URIs, as in
`skill://billing/refund-review/SKILL.md`. `skills/list` and `skills/get` return each
skill's frontmatter and a manifest of its files' SHA-256 digests and sizes,
and every file is served through `resources/read` with exactly those bytes,
behind the same request identity as tools. A skill that breaks the Agent
Skills format or the extension's limits fails startup with the file and the
rule, as does frontmatter that YAML 1.1 and YAML 1.2 parsers read
differently. No `mcp` release contains the extension yet, so the SDK ships a
verbatim copy of the official implementation from commit `9a754b0` and uses
`mcp.server.skills` as soon as an installed `mcp` has it.

Breaking for applications that serve MCP: the `mcp` extra installs the
official MCP Python SDK 2.x, `mcp>=2.3,<3`, instead of 1.x (#221).
`install_mcp` is unchanged. Construct `MCPServer` instead of `FastMCP` and
pass `stateless_http=True`, `json_response=True` and the transport security
settings to `streamable_http_app()`; the server then serves protocol
`2026-07-28` as well as the earlier revisions. An application that must stay
on 1.x installs `mainsequence` without the extra and pins `mcp<2` itself.

`mainsequence code-repository update-sdk` now refreshes SDK-owned repository
skills and their version sentinel after installation, using the newly installed
CLI in a fresh process. Retired SDK skills are removed. A refresh failure exits
with an error instead of reporting overall success; the SDK remains upgraded
and the error provides a retry command. Platform skills and `AGENTS.md` are
unchanged, and `--dry-run` previews the refresh without executing it.

Breaking, with no deprecation period: a requester-bound call carries the
person's ordinary permissions, including administrative ones (#208). The
verifier accepts a `requester` claim only with exactly `sub`, `team_uids` and a
boolean `is_organization_admin`, the person's own facts, and requires the
caller's `team_uids` and `is_organization_admin` in every assertion. The
two-field requester (`sub` and `team_uids`) and assertions without the caller's
facts are rejected with 401 before any handler or tool runs, with no fallback.
`User.get_requester()` returns the person's own `is_organization_admin`, and
`AuthenticatedCaller` requires `team_uids` and `is_organization_admin`.
Releases up to `9.0.17` reject the platform's new requester claim, and this
release works only with the updated platform, so hosted FastAPI applications
must be rebuilt on it in the same cutover. The FastAPI guide, ADR-0036,
ADR 0038 and the packaged skills describe how each handler or tool decides
whether it needs a person, and quote the platform's statement for Agents that
act for their requester exactly.

The FastAPI caller identity carries the caller's active team UIDs and
Organization-admin flag signed by the platform: `User.get_logged_user()` now has
`team_uids` and `is_organization_admin` for signed HTTP requests, and
`AuthenticatedCaller` exposes the same fields. Local and WebSocket requests
carry no such facts, so there they are empty and false. Earlier SDK releases
reject the platform's assertions once it sends them, so hosted FastAPI
applications must be rebuilt on this release.

The next final release is `9.0.6`. PyJWT and cryptography are included in a
plain `mainsequence` installation; caller verification no longer requires a
separate server extra.

The FastAPI caller-assertion verifier now accepts EdDSA assertions and the
platform's Ed25519 public key (`kty` `OKP`, `crv` `Ed25519`) instead of RS256
RSA keys, matching how the platform now signs caller assertions. RS256
assertions and RSA keys are rejected.

Release `9.0.3` made CLI JSON output convert UUID identity
values to strings, including nested fields, and the authenticated-user helper
returns a JSON-compatible model dump. This fixes issue #182 without changing
authentication or error handling.

Release `9.0.2` made SDK skill copying mirror only the installed
SDK bundle without sign-in, deleting obsolete entries from its owned namespace.
Authenticated platform skills use a separate command and namespace. SDK
upgrades report missing or stale skill pins. This fixes issue #181.

Release `9.0.1` classified removal of the MetaTables public API and CLI
surface as a breaking change requiring a major version, not an `8.1.x`
patch. The removal already shipped in `8.1.26` and `8.1.27`; the major version
declaration introduced no further functionality removal. `9.0.0` was previously
published and yanked, so its distribution filenames cannot be reused.

ADR 0034 removes the SDK-owned MetaTables implementation and domain workflow
surface described in earlier entries below. See the
[migration guide](docs/migrations/metatables-sdk-removal.md) for the final package
boundary and breaking changes.

### Added

- `A2AMessageLimitExceededError`, raised for the platform's Message limit. The
  platform answers a direct A2A Message (`response_kind="message"`) within its
  Message limit, 90 seconds; when the target Agent does not answer in time it
  stops the turn and answers `504` with the A2A `google.rpc` error whose
  `ErrorInfo` has reason `MESSAGE_RESPONSE_LIMIT_EXCEEDED` and domain
  `mainsequence.ai`. `AgentSession.send_a2a_message` and
  `mainsequence agent session a2a send` now raise this error, a `ServerError`
  whose `limit_seconds` is the limit the Agent reported, saying the Agent did
  not answer within the platform's limit and that longer work uses Task mode
  (`response_kind="task"`, CLI `--response-kind task`). The SDK never retries
  it and never turns it into a Task; work the turn already did is not undone.
  Any other `502` or `504`, for example from a gateway, raises `ServerError` as
  before. No client setting extends the limit: a `timeout` can only shorten the
  SDK's wait. ADR 0029, the CLI reference and the A2A scaffold skill describe
  the limit; the skill also states the `wait_for_a2a_task` defaults.

- `mainsequence.server.fastapi.install_mcp(app, mcp_app, *, lifespan)` serves
  an application-owned MCP server at `/mcp` inside the request identity
  (ADR 0038). Only authenticated POSTs reach it; other methods answer 405, an
  `Origin` other than the release's own or its CORS origins answers 403, an
  `Mcp-Session-Id` header is removed, and the MCP lifespan runs once inside
  the application's. Tools read the caller with `User.get_logged_user()`. The
  launcher-facing declaration is `app.state.mainsequence_mcp`. The new `mcp`
  extra adds the official MCP Python SDK (`mcp>=1.28,<2`); ordinary
  installations do not import it.
- `ResourceRelease` reads `mcp_enabled` and `mcp_connection` and filters on
  `mcp_available`.
- A FastAPI application receives requester-bound calls: calls another
  application, for example an Agent, makes while it works for a person, the
  requester. The platform signs the requester into the caller assertion as the
  claim `requester`, an object with exactly `sub`, `team_uids` and
  `is_organization_admin`. The verifier accepts that claim in this exact shape
  and rejects any other shape. `User.get_requester()` returns the requester as
  a `RequestUserIdentity` with the signed `team_uids` and
  `is_organization_admin`, or `None` when the
  request is not requester-bound; outside an authenticated request it raises
  `RequestIdentityError`. `User.get_logged_user()` still returns the caller, the
  acting application. Inside a requester-bound request `reads_as_caller()`
  raises `RequestIdentityError`: it cannot forward a requester-bearing
  assertion to the directory endpoints. Earlier SDK releases reject
  assertions that carry `requester`, so
  requester-bound calls to an application on an older release fail closed while
  its other calls are unchanged. ADR-0036 is amended accordingly.
- `User` reads `workload_name` on listed workload identities: the name of the
  Job, release or Agent, for workloads the caller can view, so search results
  can be labelled without UUIDs (#200). It is `None` on a person, on a lookup
  by UID and on any response that does not carry it.
- A FastAPI application reads the directory as its caller (#198). Inside
  `mainsequence.server.fastapi.reads_as_caller()`, `User.filter`,
  `User.get_by_uid`, `Team.filter` and `Team.get_by_uid` present the caller
  assertion the request arrived with, and the platform answers with what the
  caller may see. No other call presents it. Outside a signed HTTP request,
  including local mode and WebSockets, the helper raises
  `RequestIdentityError` instead of reading as the application. ADR-0036 is
  amended accordingly.
- `User.filter(search=...)` sends the `search` query parameter, which matches a
  person's email or name or a workload's Job, release or Agent name, and
  `User` reads `managed_by_caller` on workload rows.
- `Job`, `ResourceRelease` and `Agent` read `workload_user_uid`, the UID of the
  workload identity the object runs as, to pass to `User.get_by_uid` and to
  sharing calls (#196). It is `None` when the object has no workload identity;
  responses without the field parse as before.
- `User` reads workload identities, the Users a deployed Job, FastAPI release or
  Agent runs as. `User.get_by_uid(uid)` accepts the platform's workload form,
  `uid`, `identity_type` (`"workload"`), `is_active`, `job_uid`,
  `resource_release_uid` and `agent_uid` without a username, email or join
  date, and `User` gains `identity_type`, `job_uid`, `resource_release_uid` and
  `agent_uid`. `User.filter(identity_type="workload")` sends the
  `identity_type` query parameter and lists the workload identities the caller
  can view; without it the listing is people only, as before. People read
  exactly as before.
- Runtime credential auth accepts the platform's projected workload identity
  token (#190). With `MAINSEQUENCE_RUNTIME_IDENTITY_TOKEN_FILE` set, every
  exchange reads that file and sends `credential_id` with
  `workload_identity_token`; `MAINSEQUENCE_RUNTIME_CREDENTIAL_SECRET` is then
  never read or sent, and a missing, unreadable or empty file is an error, never
  a fallback to the secret. Without the variable the bootstrap-secret exchange is
  unchanged. The token is not copied into the environment, persisted, logged or
  put in an error message. `mainsequence auth status` and the deployed
  CodeRepository context accept the token file as a configured runtime credential.
- `mainsequence auth token` hands a short-lived access token to a local tool
  that does not read the credential store. It renews the token when it is about
  to expire, never prints the refresh token, and with `--json` prints
  `endpoint`, `access_token`, `token_type` and `expires_at`. Exit code `1` means
  no usable session and `3` means no credential store.
- `mainsequence auth status` reports the session without any token value: the
  backend, the user, where the session is stored, whether its credentials came
  from the environment or from the saved session, when it expires, and why the
  credential store could not be read when it could not. `--check` also asks the
  backend.
- `mainsequence refresh-token` renews the saved session and says whether it
  works. It is a top-level command without a path, because the session belongs
  to the machine and not to a checkout. Run in a directory whose `.env` still
  holds an access token, a refresh token or a runtime credential from an
  earlier version, it removes those entries and names them.
- ADR 0037: the session is one record per backend in the operating system
  credential store, and a CodeRepository `.env` holds no credential.

- The scaffold's one MetaTables skill is now `maintenance/metatables_transition`.
  It covers only moving a repository off the SDK-owned MetaTables code: install
  `mainsequence-metatable`, copy its skills, rewrite imports and replace the
  retired commands. The Alembic migration workflow it used to describe belongs
  to the `metatables` package's own skills, and `data_publishing/` is gone.
- ADR 0035: network-free `get_git_source_context()` and optional platform metadata.
  Missing Environment errors occur only in operations requiring the current
  branch's Environment. Existing context caching and authentication are preserved;
  there is no Environment override, account binding, or identity preflight.

- Moved application DataSource adapters to MetaTables; database registration
  belongs to that package and credentials use platform Secrets.

- Added framework-independent caller assertion verification, with
  release/Environment checks and bounded public-key discovery.
- Declared `site_url` so the documentation site has a canonical root. The sitemap
  was previously empty and no page carried a canonical link; it now lists all 108
  pages as absolute URLs.
- Adopted a branch and release standard, documented under `docs/release_process.md`.
  Work lands on `development`, which publishes a `X.Y.Z.devN` development release on
  every push. `pip install mainsequence` never resolves to a development release.
- A merge to `main` is the release. The release workflow runs on the merge, publishes
  the version `pyproject.toml` declares, creates the tag `vX.Y.Z` and the GitHub
  release, deploys the documentation, and raises the patch number on `development`, so
  no `X.Y.Z.devN` can follow the final `X.Y.Z`. Nobody pushes a tag by hand any more.
- Added a `Tests` workflow that runs the suite on pull requests and pushes. The
  development publish job calls the same workflow, so a development release cannot be
  published while the suite is failing.

### Changed

- Document requester-bound reads and platform-supported writes with the
  person's own permissions (#206), including the original request's 24-hour
  maximum across platform-authorized Agent delegation and prompt-injection
  risk. FastAPI/MCP guidance and packaged skills require operation-specific
  authorization with `User.get_requester()` and no fallback to the acting
  Agent's grants. The retired read-only disclosure is removed; clients use the
  platform's exact statement. The request lifetime and `reads_as_caller()`
  restrictions are unchanged; this SDK update does not enable platform write
  endpoints.

- `User.username`, `User.email`, `User.date_joined`, `User.api_request_limit`
  and `User.mfa_enabled` are optional and `None` when a response does not carry
  them, as for a workload identity. Their static types are now `X | None`; a
  value the platform sends parses exactly as before.
- The runtime credential exchange retries a `429` (throttled) or `503`
  (verification temporarily unavailable) answer up to three times, waiting the
  longer of an exponential backoff and the answer's `Retry-After`, within the
  request's timeout budget (#190). A `401` fails at once, without a retry and
  without another proof. This applies to both proofs. The exchange made at
  start-up for a job run's start-up state follows the same rules and no longer
  follows redirects.

- Fixed retry amplification (#188): the shared SDK transport never automatically
  replays POST, PUT, PATCH, or DELETE. Read-only retries use bounded exponential
  backoff within one monotonic timeout budget, including authentication renewal;
  the separate 60-attempt request loop is removed.

- PyJWT and cryptography are required SDK dependencies. A plain `mainsequence`
  installation includes caller verification; the separate server extra is removed.

- `mainsequence code-repository sync` only refreshes dependency files. In the
  project root (`--path`, default the current directory) it runs `uv lock`,
  `uv sync`, and `uv export --locked --no-dev --no-hashes` into
  `requirements.txt`. It sends no request to the platform, creates no SSH or
  deploy key, changes no version, and runs no `git add`, `commit`, `tag` or
  `push`; it ends by telling you to commit and push the changed files yourself.
  `--path` is its only option: the positional or `--message` commit message,
  the positional CodeRepository UID and `--dry-run` are removed. The Main
  Sequence platform no longer provides tag names. Versions and release tags
  are repository code, for example a CI workflow that tags the version
  `pyproject.toml` declares, and `tag_regex` in the repository's
  `.mainsequence/workflows/*.yaml` decides which pushes deploy: omitted, every
  push; a regular expression, the commit a matching tag points at, whether it
  is the branch's latest commit or an older commit on the branch. The CLI reference, the scheduling guide and the scaffold
  skills say to commit and push with Git and show an example release workflow.
- `automatic_deployment` and `automatic_redeployment_policy` on `Job` and
  `ResourceRelease` are documented as read-only. They are set in the
  repository's workflow file only, and a Job or release update does not accept
  them. No SDK method sent them.
- Removed the remote `CodeRepositoryBranch.update_sdk()` action and retired
  SDK observation response fields. The local
  `mainsequence code-repository update-sdk --path .` command remains supported
  and updates only the checkout's lockfile and environment.
- Amended ADR 0034 and restored the CodeRepository local-development CLI that
  the MetaTables extraction removed by mistake: `set-up-locally`,
  `refresh-token`, `sync`, `update-sdk`, `update AGENTS.md`,
  `update-agent-skills`, `freeze-env`, `build-local-venv`, and
  `open-signed-terminal`. These commands retain Git-native branch authority and
  remain independent of the removed MetaTables implementation.
- Restored the reusable scaffold-skill copier and packaged `agent_scaffold` after
  the MetaTables extraction incorrectly removed the entire scaffold. The retained
  bundle documents the SDK's full retained capabilities and routes MetaTables
  work to its owning package.
- CLI login credentials now persist through the operating system credential store
  on Windows, Linux, and macOS. Legacy `auth.json` credentials are migrated only
  when a recommended secure backend is available; plaintext file persistence is
  no longer used as a fallback.
- The CLI no longer writes credentials into a CodeRepository `.env`.
  `mainsequence code-repository set-up-locally` writes the backend endpoint
  only. The SDK already read the saved session on import, so a login made from
  one CodeRepository serves every other one on the machine. A tool that read
  the token pair from `.env` takes it from its environment or asks
  `mainsequence auth token`. See ADR 0037.
- The saved session is reached the same way from every interpreter on the
  machine. On macOS the CLI uses Apple's `security` program under the entry
  name released versions used. It marks the entries it writes and asks for the
  secret of a marked entry only, so no consent dialog appears for an entry
  another program wrote; a session saved by another version needs one login.
  The record now travels on standard input instead of a command line, without
  a login shell, and a call that waits for the user is cut off after 10
  seconds.
  On Linux the Secret Service backend is named explicitly and items that other
  programs stored for the same entry are removed on a write. Windows is
  unchanged. The record gains a version and the backend it belongs to, a record
  for another backend is refused, and a record with a refresh token alone is a
  session.
- A JWT pair rejected by the backend is reported with its source. When the pair
  was set in the process environment, the error says so and says whether a
  saved session exists, instead of advising a logout and login that would not
  change that pair.
- `mainsequence doctor` shows whether the session is valid, whether the
  credentials came from the environment or from the saved session, why the
  credential store could not be read, and the credential entries found in the
  current checkout's `.env`.
- Runtime credential exchange no longer follows redirects.
- `CodeRepositoryBranch.list_github_issues()` now treats its receiving branch
  as the target resource, matching issue creation. It no longer requires that
  target to equal the process-frozen branch; the backend enforces the runtime
  Environment and responsible-user branch permissions.
- `CodeRepositoryBranch.create_github_issue()` now treats its receiving branch
  as the target resource instead of requiring it to match the process-frozen
  branch. The backend remains responsible for authorizing the target's
  Organization Environment; the SDK exposes no Environment, repository, or
  provider-binding selector.
- Backend responses are now read tolerantly: `BasePydanticModel` ignores undeclared
  fields instead of rejecting them, and a PATCH response applies only the keys the
  model declares. A backend release that adds a response field no longer breaks
  installed SDKs, and one such row no longer fails a whole listing. The decision is
  recorded in `docs/adr/0032-tolerant-response-reading.md`. Because the same base
  class backs the models users fill in to send data, a misspelled keyword on those
  models is now dropped instead of raising; a model whose input must stay closed
  declares `extra="forbid"` itself.
- Closed value sets are now read tolerantly too, completing the rule above: a response
  enum or literal value this release does not declare is kept as the backend sent it
  and reported once, instead of failing the row that carries it and the listing that
  row is in. `ResourceReleaseKind` declares `harness_agent`, and
  `ResourceReleaseRuntimeAccess.release_kind` reads that same enum, so a release and
  its runtime access name a kind the same way. What the SDK sends stays closed: a
  request parameter still rejects an undeclared value, and `ResourceRelease.create`
  still refuses a release kind this release does not declare. The decision is recorded
  in `docs/adr/0033-tolerant-value-set-reading.md`. Because an opened field now reads
  as `str`, editors no longer complete its declared values at the field;
  `mainsequence.client.value_sets.declared_values()` reads them back.
- The final-release publish job now refuses a `v*` tag whose commit is not contained in
  `main`.
- Tests that need a live backend and credentials remain marked `live` and are
  deselected by default. The normal test run remains offline.

### Removed

- Runtime credential auth no longer exchanges a bootstrap secret, and requires
  the projected identity token file. Every exchange sends exactly
  `credential_id` and `workload_identity_token`, the token read from the file in
  `MAINSEQUENCE_RUNTIME_IDENTITY_TOKEN_FILE` for that exchange. When the
  variable is unset, or the file is missing, unreadable or empty, the SDK raises
  an error that names the variable or the file instead of sending the exchange;
  there is no fallback. `MAINSEQUENCE_RUNTIME_CREDENTIAL_SECRET` is no longer read,
  `RuntimeCredentialAuthProvider` no longer takes `credential_secret`, and
  `mainsequence auth status` and the deployed CodeRepository context count a
  runtime credential as configured only with the token file. Retries on `429`
  and `503`, the immediate failure on `401` and the token's handling are
  unchanged. `mainsequence refresh-token` still removes a secret entry that an
  earlier version left in a checkout's `.env`.
- Removed `mainsequence code-repository freeze-env`.
  `mainsequence code-repository sync` runs the same locked `requirements.txt`
  export after `uv lock` and `uv sync`.
- Removed the CLI helpers that only the previous `sync` workflow used:
  `mainsequence.cli.api.render_code_repository_branch_default_redeployment_tag()`,
  `mainsequence.cli.ssh_utils.verify_git_push_access()`,
  `verify_git_tag_absent()` and `verify_git_remote_tag_absent()`, and
  `mainsequence.cli.local_ops.uv_project_version()` and
  `uv_preview_patch_version()`. The SSH-key and deploy-key helpers that
  `set-up-locally` and `open-signed-terminal` use are unchanged.

- Removed `mainsequence code-repository refresh-token`. It rewrote tokens in the
  `.env` of one checkout, and no checkout holds a credential any more. Use
  `mainsequence refresh-token`, which renews the machine's session.

- Removed SDK-owned MetaTables, updater and migration modules, local database and
  DataFrame helpers, their CLI commands, implementation docs, packaged table and
  updater skills, and domain-only dependencies. Agent A2A orchestration,
  CodeRepository development, Docker/deployment commands, observability,
  instrumentation, and dynamic SDK/platform skill assembly remain supported.
  The independent `metatables` package port is separate from this SDK change;
  confirm its compatible version before release.

- Removed `docs/CNAME`, which declared a `docs.main-sequence-sdk.main-sequence.io`
  custom domain that was never set up: the domain does not resolve and GitHub Pages
  has no custom domain configured. MkDocs was copying the file into every deployed
  site. The documentation is served from GitHub Pages at
  <https://mainsequence-sdk.github.io/mainsequence-sdk/>, which is the root the
  historical guides cited.
- Removed `TimeIndexTableUpdate.verify_if_direct_dependencies_are_updated()`. The route
  was dropped with the time-index table updater hard cut; `set_start_of_execution()`
  already returns `direct_dependency_uids` in its response.
- Removed `GitHubRepositoryBinding.import_branch()` and `GitHubRepositoryBranchImportResult`.
  The backend no longer serves `import-branch/`.

### Fixed

- A Job's startup-state read no longer aborts importing the SDK (#215). In a
  Job, building the logger reads the Job run's startup state with a raw
  10-second GET outside the SDK's request handling, and a `ReadTimeout` or
  connection error escaped the import before any application code ran. The
  read, with its token renewal and resend after `401` or `403`, now ends within
  the SDK's default request budget, 5 seconds to connect, 120 seconds to read,
  125 seconds in total, and the GET is retried like any other SDK read. The
  startup state only enriches the logger: when it still cannot be read, the SDK
  writes `mainsequence: the Job startup state could not be read
  (<error type>); continuing without it.` to stderr and starts without it. The
  exception text is not echoed. A denied read is not treated as granted and no
  Job context is bound. `refresh_application_logger_bindings(timeout_s=...)`
  now takes `timeout_s` as the read's total budget, and its default is the
  SDK's default budget instead of 10 seconds.

- Every CLI request ends within the SDK's default request budget (#219). Apart
  from its MCP requests, the CLI sent its requests with no timeout: the login
  code exchange, the MCP CLI login handoff start and poll, logout, revoke,
  session renewal and every authenticated request, including the session check
  each command runs first. A backend or network that stopped answering left the
  command waiting forever. A request without its own timeout now has the
  default budget, 5 seconds to connect, 120 seconds to read, 125 seconds in
  total, inside any budget already running, and it is still sent once. A
  command whose backend does not answer ends with an error such as
  `The backend at <url> could not be reached (ReadTimeout).`; `mainsequence
  login` now reports a backend it cannot reach that way too, instead of a
  traceback.

- The CLI's MCP requests end within the SDK's default request budget (#217).
  `mainsequence code-repository update-platform-skills` fetches the platform
  skill catalog with MCP `initialize`, `resources/list` and `resources/read`
  requests, which were sent with no timeout, so a platform or network that
  stopped answering blocked the command forever. Each request, with a token
  renewal and resend after `401`, now has the default budget: 5 seconds to
  connect, 120 seconds to read, 125 seconds in total. A request that does not
  finish in time ends the command with an error, and nothing is installed.

- Waiting for an Agent runtime before an A2A call ends within the call's budget
  (#216). While the platform reported the runtime as `checking`, `starting`,
  `waking` or `updating`, `AgentSession.send_a2a_message`, `get_a2a_task` and
  `cancel_a2a_task`, and `mainsequence agent session a2a send`, re-resolved
  runtime access with no deadline, so a runtime that never became ready held
  the call indefinitely. The wait now spends the call's total budget: the
  `timeout` you pass, or 905 seconds by default. When the platform's next retry
  no longer fits, the call raises `AgentRuntimeNotReadyError`, an `ApiError`
  whose `state` is the last state reported, and nothing is sent to the runtime.

- A2A calls end within their `timeout` (#214). On
  `AgentSession.send_a2a_message`, `get_a2a_task` and `cancel_a2a_task`, and on
  `mainsequence agent session a2a send --timeout`, a numeric `timeout` limited
  only the silence between two socket reads, so a runtime that kept sending its
  answer slowly held the call open with no overall limit. It is now one total
  budget for the whole call, response body included, as for other SDK calls. A
  `(connect, read)` tuple keeps its phase limits with a total equal to their
  sum, and the default stays `(5, 900)`, 905 seconds in total. When the budget
  runs out the call raises `requests.Timeout`, and the message may already have
  reached the runtime. A budget can only shorten a wait; it cannot extend a
  platform limit.

- Release `9.0.14` made `Team` read a member or creator that is a workload
  identity (#202).
  `Team.members` and `Team.created_by` are `UserSummary` rows, which required
  `username`, `email`, `first_name` and `last_name`. A team row that omitted
  them for a workload member or creator failed to validate, so `Team.filter`
  and `Team.get_by_uid` raised for that team, including inside
  `reads_as_caller()`. The four fields are now `None` when a row omits them or
  sends `null`, and `UserSummary` reads `member_kind`, `"person"` or
  `"workload"`, so code can tell workload members apart without parsing names;
  a kind the SDK does not declare is kept as sent. The same applies to
  `Team.list_members()`, `Team.list_candidate_members()` and
  `ShareableAccessState.users`. People read as before.

- Printing, formatting or logging an SDK object that holds a credential no
  longer shows the credential (#192). `RuntimeCredentialAuthProvider` leaves the
  bootstrap secret (`credential_secret`) out of `repr()` and `str()`,
  `JWTAuthProvider` and `SessionJWTAuthProvider` leave out `access_token` and
  `refresh_token`, `AgentSessionRuntimeAccess` leaves out `token`,
  `ResourceReleaseRuntimeAccess` leaves out `access`, which holds the runtime
  token, and the CLI's `BrowserAuthCallback` leaves out the authorization
  `code`. A validation error raised while reading `AgentSessionRuntimeAccess`,
  `ResourceReleaseRuntimeAccess` or `Secret` no longer echoes its input, which
  showed the token or the secret value. The values are read, stored, sent and
  returned by `model_dump()` as before.

- When the backend refuses to renew credentials that were in the process
  environment, the error now says what happened and what to do instead of
  "JWT refresh failed with status 401": when the refresh token expired, or that
  it was refused before its expiry; whether the pair comes from the working
  directory's `.env` (named) or from the program that started the process; the
  saved session of that backend with its user and validity; and the repair,
  `mainsequence refresh-token` in that directory or starting the process without
  `MAINSEQUENCE_ACCESS_TOKEN` and `MAINSEQUENCE_REFRESH_TOKEN`, with a sign-in
  first when no saved session is usable. A request that receives `401` and then
  a refused renewal raises that error instead of logging a traceback and
  returning the backend's bare answer. A renewal that fails with another
  status is reported as a backend failure, not as a credential problem.

- A CLI command that checks the session before it runs no longer ends in a
  Python traceback when the backend cannot be reached. A connection error or a
  timeout during that check prints one line that names the backend URL and the
  kind of failure, and the command exits with code `1`. The line does not say
  "Not logged in", because the backend never judged the session, and it does
  not echo the transport error.

- A saved session keeps its user name. A new process took the session's tokens
  from the credential store without the name, so `mainsequence auth status`
  showed no user, and the first renewal saved the session again without it.

- AgentSession runtime-access parsing no longer requires the retired
  `runtime_interaction.action` key. The backend omits it, but the SDK previously
  raised a validation error. Removed the obsolete response field and action model.

- `set_start_of_execution()` read `direct_dependency_uids` from the
  `set-start-of-execution/` response, a key the backend does not send: the time-index
  table updater hard cut renamed that relation from `downstream_direct_dependencies` to
  `upstream_update_dependencies`, and the response carries its uids as
  `upstream_update_uids`. `TableUpdateRun` was therefore reporting `None` for every
  update while the uids the backend sent were dropped. The field is renamed to
  `TableUpdateRun.upstream_update_uids`, matching the vocabulary the rest of the SDK
  already uses, and reads the key the backend sends.

- Fixed four response fields the backend documents as nullable but the SDK typed as
  plain `str`, so a row carrying `null` raised `ValidationError` and failed the whole
  listing page: `Job.related_image_uid`, `JobRun.runtime_image_uid`,
  `JobRun.runtime_image_digest` and `Organization.organization_domain` (also reached
  through `User.organization`). Each now accepts `None` while staying required in the
  payload, matching the neighbouring nullable fields on the same models.
- Fixed the generated API reference, which was absent from the published site:
  `/reference/` returned 404. The generator passed `mkdocs_gen_files.open()` an
  absolute path, so each page was written into the source tree mid-build, too late
  for MkDocs to serve, and registered under a URL built from the checkout's
  filesystem path. All 59 reference pages now build under `/reference/`, and the
  build no longer writes into `docs/`.
- `MetaTable.run_query()` sent the SQL as a `text/plain` body on the
  `time-index-meta-tables` endpoint, which DRF rejects with HTTP 415, so every
  `mainsequence time-index-table run_query` call failed. The endpoint-specific
  Content-Type mutation is gone; every MetaTable endpoint now posts the SQL as a JSON
  string, which is what the backend action parses.
- The `run_query` CLI commands printed their failure prefix twice
  (`Time-index table query failed: Time-index table query failed: ...`), because both
  the api wrapper and the CLI wrapper added it. The CLI now prints the api layer's
  message as-is.
- Fixed test isolation so the suite runs offline and in any order: restored the
  `mainsequence` modules that the batch-jobs tests replace with stubs, and locked a Git
  CodeRepository context in the MetaTable client and time-index update tests, which
  otherwise reached the production backend.
- Fixed the shipped skills' mandatory reading lists, which named documentation the
  agent reading them cannot open. They required the removed SDK-local
  `docs/tutorial/` pages, and the surviving `docs/...` paths were no better: the
  wheel ships no `docs/`, and in the CodeRepository a skill is copied into, `docs/`
  is that repository's own directory. The six affected skills now cite the published
  documentation site, so a reference resolves wherever the skill runs, and they no
  longer depend on the separate tutorial CodeRepository. The two mandatory ADR reads
  in the migration skill are gone, with the retired migration APIs they were there to
  rule out now stated in the skill itself.

## [8.1.19] - 2026-09-19

### Fixed

- Added exact Agent `name` filtering and resolved Agent discovery Environment scope
  from the process-frozen Git branch for local credentials. Deployed runtimes
  continue to use their authenticated backend Environment.
- Removed caller-selected Environment inputs from Agent list and semantic search
  SDK and CLI paths. Agent UID detail reads remain backend-authorized without
  requiring Git context.

## [8.1.18] - 2026-09-19

### Removed

- Removed Agent-scoped one-shot `respond()`, `stream_response()`, and Agent-level runtime-access
  helpers. Agent work uses an `AgentSession` and its chat or A2A methods; direct model inference is
  not a TAU Agent client operation.

## [8.1.17] - 2026-09-19

### Added

- Added `ResourceRelease` support for waiting until a deployed runtime becomes
  accessible.

### Changed

- Routed TAU Agent implementation guidance to the installed runtime SDK's skills
  and distinguished local from deployed API readiness checks.

### Fixed

- Aligned the SDK Agent, semantic search, and session projections with Django's
  canonical response contract. Agent Cards must supply the Agent's name and
  description; retired `agent_type` and coding-agent service fields are no
  longer advertised.
- Removed the retired `CodingAgentService` client and unsupported direct Agent
  creation CLI command.

## [8.1.16] - 2026-09-16

### Fixed

- Accepted the canonical nullable `runtime_release_uid` projection returned for
  Agents while retaining strict rejection of unknown response fields.

## [8.1.15] - 2026-09-14

### Added

- Added typed backend-mediated GitHub issue, comment, pagination, and operation
  clients with explicit idempotency and asynchronous reconciliation results.
- Added `CodeRepositoryBranch.list_github_issues()` and
  `CodeRepositoryBranch.create_github_issue()` as current-branch operations.

### Changed

- Enforced the process-frozen Git context as the only authority for GitHub
  issue collection and creation. Branch instances are checked against that
  context, and callers cannot select a branch or Organization Environment.
- Documented GitHub issue ownership, opaque cursors, untrusted Markdown, and
  the single branch-and-Environment resolution path.
- Reduced the managed `AGENTS.md` scaffold to routing and authority rules,
  made SDK and skill updates explicitly user-requested operations, and removed
  the mandatory design-first sequence for already-scoped work.

## [8.1.14] - 2026-09-14

### Added

- Added typed Environment-scoped `search_logs()` clients for DeploymentRun,
  JobRun, ResourceRelease, Agent, and AgentSession collections, including the
  canonical ADR-060 filters and bounded-page response model.

### Fixed

- Updated owner-detail log clients for canonical `start_time`, `end_time`, and
  `level` queries and additive response fields while preserving the deprecated
  `start`, `end`, and `severity` aliases.
- Made DeploymentRun detail log reads independent of local repository context
  and added canonical time-window and event filtering.

## [8.1.13] - 2026-09-13

### Added

- Added typed `Job.scheduled_command_args` support for Job reads, direct
  creation, updates, and the CodeRepository Jobs CLI.

### Fixed

- Enforced the exact `list[str]` contract for manual Job `command_args` and
  documented the boundary between per-run arguments and persisted scheduler
  defaults.

## [8.1.12] - 2026-09-12

### Changed

- Removed obsolete application-surface terminology from SDK-owned scaffold
  guidance and historical release notes.

## [8.1.11] - 2026-09-12

### Changed

- Updated the backend catalog compatibility fixture to match current platform
  skill membership.

## [8.1.10] - 2026-09-10

### Fixed

- Replaced the source-only `psycopg2` runtime dependency with the
  wheel-distributed `psycopg2-binary` package so the SDK installs in the lean
  Python CodeRepository image without a compiler, PostgreSQL headers, or
  `pg_config` while preserving the `psycopg2` import contract.

## [8.1.9] - 2026-09-10

### Fixed

- Added the backend-owned CodeRepositoryBranch provisioning lifecycle
  projections to strict Git-context, list, and detail responses.

## [8.1.8] - 2026-09-08

### Fixed

- Added the backend-owned `runtime_billing` and `cost_summary` projections to
  strict DeploymentRun list, detail, and deployment-action responses.

## [8.1.7] - 2026-09-08

### Fixed

- Added canonical, JSON-compatible serialization for `datetime.timedelta`
  values in TimeIndexTableUpdater configuration hashing and reconstruction.

## [8.1.6] - 2026-09-08

### Fixed

- Updated direct A2A request and response direction handling to the canonical
  `ROLE_REQUESTER` and `ROLE_RESPONDER` wire contract, including AgentSession
  response-context validation.

## [8.1.5] - 2026-09-07

### Fixed

- Added the backend-owned `requires_user_action` runtime image-drift signal so
  AgentSession runtime access can proceed to direct A2A submission.

## [8.1.4] - 2026-09-07

### Fixed

- Added the canonical read-only Organization Environment and model-provider
  catalog digest projections to strict AgentSession responses.

## [8.1.3] - 2026-09-07

### Fixed

- Made name-based Secret reads preserve metadata-only list responses while
  hydrating the unique match through the value-bearing UID detail endpoint.

## [8.1.2] - 2026-09-07

### Fixed

- Added the backend-owned `billing` projection to strict `DeploymentRun` list,
  detail, and deployment-action responses, including all canonical pricing
  states, nullable decimal costs, and non-negative usage counters.

## [8.1.1] - 2026-09-07

### Fixed

- Added the backend-owned `runtime_update` projection to strict Agent and Agent
  semantic-search response models, including all six canonical states,
  tri-state redeployment status, and typed remediation.

## [8.1.0] - 2026-09-04

### Changed

- Agent and AgentSession A2A sends now honor the backend-authoritative
  `runtime_interaction` admission decision and use server-directed retries while
  a runtime is checking, starting, waking, or updating.
- `TimeIndexTableUpdater` runs now execute immediately in the current process
  with a shared execution trace ID across dependency updates.

### Removed

- Removed the legacy `Scheduler` client wrapper and cadence-driven updater
  execution controls, including scheduler heartbeat and force-update behavior.

## [8.0.7] - 2026-09-01

### Removed

- Removed Main Sequence-managed Streamlit dashboard support as a hard cut:
  `ResourceReleaseKind.STREAMLIT_DASHBOARD`, the `dashboard` repository-resource
  discriminator, `CodeRepositoryResource.create_dashboard()`, the
  `create_dashboard` and `delete_dashboard` CLI commands, implicit Streamlit
  request identity, bundled deployment guidance, and the development dependency.
- Existing Streamlit applications are not converted automatically. See the
  [removal guide](docs/migrations/streamlit-dashboard-removal.md).

## [8.0.6] - 2026-08-30

### Changed

- Aligned `Job` with the canonical backend execution contract: jobs now use a
  required `.py` or `.yaml` `execution_path`, accept the read/write
  `description` field, and no longer expose `app_name` or notebook execution.

### Fixed

- Allowed `JobRun.get_logs()` to follow a backend capability link without an
  `organization_environment_uid` query parameter because the JobRun UID
  already fixes that scope. Other owner-log links and JobRun resource-usage
  links remain explicitly environment-scoped.

## [8.0.5] - 2026-08-30

### Changed

- Aligned CodeRepository creation with ADR-049 by replacing branch-wide
  `env_vars` with `bootstrap_organization_environment_uid`.
- Removed the obsolete provider-repository deletion option from logical
  CodeRepository bulk deletion; provider repositories and Git branches are
  preserved.

## [8.0.4] - 2026-08-29

### Fixed

- Aligned current ADR guidance with the v8 CodeRepository ontology, including
  the canonical `code_repository_context` wire field,
  `get_code_repository_context()` entry point, and
  `CodeRepositoryAlembicVersion` scaffold default ([#104](https://github.com/mainsequence-sdk/mainsequence-sdk/issues/104)).
- Added a published-documentation contract check that rejects retired Project
  identifiers while explicitly preserving historical changelog entries.

## [8.0.3] - 2026-08-29

### Fixed

- Accepted the backend-owned, read-only `code_repository_type` projection on
  `CodeRepositoryBranch` detail and Git-context responses ([#103](https://github.com/mainsequence-sdk/mainsequence-sdk/issues/103)).

## [8.0.2] - 2026-08-29

### Fixed

- Made `code-repository freeze-env` export the locked runtime dependency
  closure while excluding development dependency groups ([#102](https://github.com/mainsequence-sdk/mainsequence-sdk/issues/102)).

## [8.0.1] - 2026-08-29

### Fixed

- Aligned SDK guidance and platform-skill examples with the canonical
  `code_repository_design` and `code_repository_to_agent` contracts, removing
  the superseded repository-design vocabulary.

## [8.0.0] - 2026-08-29

### Changed

- Replaced the superseded Pod Manager repository SDK ontology with `CodeRepository`,
  `CodeRepositoryBranch`, and `GitHubRepositoryBinding` across models,
  fields, routes, filters, runtime context, CLI output, and scaffold guidance.
- Renamed the local CLI base option to `--code-repositories-base`, changed new
  managed checkout paths to `<base>/<organization>/code-repositories/`, and
  removed stale repository-era CLI examples and schema descriptions.
- Renamed the generated Alembic registry default to
  `CodeRepositoryAlembicVersion` and aligned the installed
  `code_repository_to_agent` skill path with the backend catalog.

### Migration

- Follow the [7.x to 8.0 CodeRepository ontology hard-cut guide](docs/migrations/v8-code-repository-ontology.md).
  Version 8 requires the coordinated canonical backend and does not provide
  aliases for the removed repository-domain contract.

## [7.0.2] - 2026-08-28

### Fixed

- Restored the ADR-0037 Git-native source resolver for authenticated project
  runtimes. Runtime credentials now verify the Git-resolved CodeRepositoryBranch
  instead of replacing repository, branch, and commit context with a no-Git
  projection; deployed source drift and missing Git fail closed
  ([#100](https://github.com/mainsequence-sdk/mainsequence-sdk/issues/100)).

## [7.0.1] - 2026-08-28

### Fixed

- Added an explicit strict `ScheduledUpdateNode` response model so non-empty
  Scheduler `pre_loads_in_tree`, `in_active_tree`, and `schedules_to`
  projections accept the backend's canonical node discriminator and
  output-table identity fields ([#99](https://github.com/mainsequence-sdk/mainsequence-sdk/issues/99)).

## [7.0.0] - 2026-08-27

### Changed

- Replaced the former DataNode SDK surface with the hard-cut time-index-table
  vocabulary: `TimeIndexTableUpdater`, `TimeIndexTableUpdateConfig`,
  `TimeIndexTableUpdate`, `TimeIndexTableUpdateDetails`, and `TableUpdateRun`.
  The old package, imports, endpoint registry entries, routes, fields, and CLI
  commands are not retained as aliases.
- Split read-only upstream access into `TimeIndexTableRef` and
  `TimeIndexTableReader`. References identify one canonical
  `TimeIndexMetaTable`, create table-lineage edges, and have no updater,
  scheduler, or execution behavior.
- Versioned updater build configuration at schema version 2, introduced the
  canonical updater/reference dependency discriminators, and intentionally
  rotated updater hashes. Legacy configuration shapes fail validation.

### Migration

- Follow the [6.x to 7.0 hard-cut migration guide](docs/migrations/v7-time-index-table-updater-hard-cut.md).
  Version `6.0.53` is the final pre-cutover SDK release; SDK and backend
  generations cannot be mixed during this flag-day migration.

## [6.0.53] - 2026-08-27

### Fixed

- Aligned strict `AgentSession` parsing with the backend-owned, read-only
  `runtime_capabilities` version map across list, detail, and handle-based
  get-or-create responses.

## [6.0.52] - 2026-08-27

### Added

- Added typed, explicitly confirmed cascade deletion for MetaTables, including
  reference-cascade controls, Alembic schema-protection override, SDK-owned
  Organization Environment context, and typed backend error propagation.

## [6.0.51] - 2026-08-27

### Fixed

- Installed backend-authenticated `runtime_project_context` during Knative
  runtime-credential exchange before resolving project state. Branch-owned
  deployed workloads now resolve their exact CodeRepositoryBranch and MetaTables Data
  Source without inspecting container Git, and SDK-owned runtime requests omit
  caller-selectable CodeRepositoryBranch and Organization Environment selectors.

## [6.0.50] - 2026-08-27

### Fixed

- Made every CLI login mode use the backend resolved by the active CLI
  configuration when `--backend` is omitted. MCP handoff creation and polling
  can no longer silently target the standard backend while `mainsequence
  doctor` reports a different configured backend; explicit backend precedence
  and different-backend projects-base validation remain unchanged.

## [6.0.49] - 2026-08-27

### Fixed

- Aligned strict `ResourceRelease` list, detail, and create parsing with the
  canonical revision lifecycle fields: positive `revision_retention_count` and
  nullable public `active_revision` / `desired_revision` UIDs. Release create
  and patch operations now validate and send positive retention settings.

## [6.0.48] - 2026-08-27

### Changed

- Replaced the retired project-qualified Organization Environment field names
  throughout SDK models, project-context resolution, MetaTables, CLI operations,
  tests, and documentation with canonical `organization_environment_uid` and
  `organization_environment_name` fields. No legacy aliases remain.
- Added owner-scoped logs and aggregate resource usage for JobRun,
  ResourceRelease, and Agent, plus fixed-owner AgentSession logs. The SDK follows
  authenticated same-backend capability links and does not expose Environment
  selection through owner method arguments.
- Kept DeploymentRun build and orchestration logs on their separate response
  contract while adding the SDK-resolved canonical Environment authorization
  query.

### Added

- Added sessionless `Agent.respond()` and `Agent.stream_response()` helpers that
  resolve Agent runtime access and use the canonical A2A response endpoints with
  optional inference and strict dictionary metadata.

## [6.0.40] - 2026-08-23

### Fixed

- Aligned MetaTable and TimeIndexMetaTable collection filtering with the backend's
  canonical `organization_environment_uid` query parameter. CLI table listings now
  derive the exact environment scope from the active Git-resolved CodeRepositoryBranch or accept an
  explicit administrative scope outside a registered CodeRepository checkout.

## [6.0.39] - 2026-08-23

### Changed

- Adopted the Git-native CodeRepository source-context contract for local and deployed CodeRepository code.
  The SDK freezes the containing repository identity, attached branch, and exact HEAD commit once
  per process, then resolves the authoritative CodeRepositoryBranch through the backend's canonical
  Git-context action.
- Scoped branch-owned Jobs, images, resources, releases, deployment runs, migrations, MetaTables,
  DataNodes, and code-repository-executor operations to the resolved CodeRepositoryBranch. Unregistered local
  branches remain usable for ordinary development and fail only when a branch-owned operation is
  requested.

### Removed

- Removed the SDK runtime repository-context environment projection and the local `.env` CodeRepository UID
  association. CodeRepository, CodeRepositoryBranch, repository branch, commit, and Organization Environment are
  no longer selected from process environment.
- Removed the retired CodeRepository-level default MetaTables DataSource fallback. CodeRepository-derived data
  access now requires the DataSource configured on the exact resolved CodeRepositoryBranch.

## [6.0.38] - 2026-08-22

### Fixed

- Preflight the exact backend-owned project-sync tag before mutation: preview the `uv` patch
  version, reject local and remote tag collisions, verify the applied bump matches the preview, and
  atomically push the explicit branch and tag refs.
- Made repository SSH key filenames collision-resistant across projects by deriving them from the
  canonical Git origin identity instead of the repository basename. Local setup, signed terminals,
  and project sync now register keys when needed and verify the forced identity before mutation;
  legacy basename-only key files remain untouched and are not reused as a fallback.
- Made `mainsequence project sync --dry-run` non-mutating after its read-only
  project and Git preflight. It now returns before SSH key generation,
  dependency operations, backend tag requests, and Git changes.

## [6.0.37] - 2026-08-22

### Fixed

- Moved deploy-key registration from the CodeRepositoryBranch SDK surface to the
  owning CodeRepository. Local project setup now calls the repository-scoped endpoint
  with the CodeRepository UID while retaining CodeRepositoryBranch selection only
  for clone readiness and branch choice.

## [6.0.36] - 2026-08-21

### Changed

- Documented backend-owned AgentSession user inheritance for direct and A2A
  execution. SDK callers provide parent-session provenance but never select a
  model-provider credential owner or forward provider credentials.

## [6.0.35] - 2026-08-20

### Removed

- Removed deprecated generic global-visibility fields from DataNodeUpdate and
  TimeIndexMetaTable client contracts and removed the corresponding persist-manager
  mutator. Access remains governed by organization ownership and explicit grants.

## [6.0.34] - 2026-08-20

### Fixed

- Aligned strict JobRun list and detail parsing with the backend's canonical
  read-only CodeRepository and CodeRepositoryBranch projections so CLI log retrieval accepts
  current project-scoped responses.

## [6.0.33] - 2026-08-20

### Fixed

- Aligned Agent list and detail parsing with the backend's canonical read-only
  CodeRepositoryBranch and Organization Environment projections, preserving required
  response keys whose values may be null for unscoped Agents.
- Added the required Organization Environment discovery scope to Agent listing
  and semantic search, including canonical semantic-search result projections
  and corresponding CLI and skill guidance.

## [6.0.32] - 2026-08-19

### Changed

- Jobs now use the platform's exact-image contract. Manually managed Jobs
  require an explicit ready image, while automatically deployed Jobs omit
  image selection so the backend derives and binds the exact image from the
  CodeRepositoryBranch's synchronized commit.
- Job and JobRun models and CLI output now expose exact image, commit,
  readiness, automatic-deployment policy, and immutable runtime image state.

### Removed

- Removed SDK and CLI support for dynamic, nullable, or `latest` Job image
  selection.

## [6.0.31] - 2026-08-18

### Fixed

- Compiled SQL operations no longer perform a logical CodeRepository lookup when
  `scope.data_source_uid` is omitted. The SDK now preserves the backend's
  optional field contract so branch-owned runtimes can derive execution from
  their declared MetaTable scope without using a runtime credential on a
  removed repository endpoint.

## [6.0.30] - 2026-08-18

### Changed

- FastAPI handlers now consume the authenticated human injected by the Main
  Sequence platform through `request.state.user` and
  `request.state.user_uid`, without SDK authentication setup.

### Removed

- Removed `mainsequence.client.fastapi.LoggedUserContextMiddleware` and the
  middleware-only FastAPI extra and Starlette dependency. project applications
  must not install request identity middleware themselves.

## [6.0.29] - 2026-08-17

### Changed

- Documented the one-time FastAPI request-user middleware setup and clarified
  that the SDK automatically resolves the requesting human from local bearer
  authentication or the deployed gateway's trusted UID header.
- Updated the Command Center FastAPI skill to keep local/deployed identity
  handling out of route code and separate request identity from deployment and
  workload identities.

## [6.0.28] - 2026-08-17

### Changed

- Made runtime request identity UID-only. `User.get_logged_user()` now returns
  `RequestUserIdentity`; FastAPI middleware exposes `request.state.user` and
  `request.state.user_uid`, rejects removed numeric identity headers, and
  isolates identity context for every request.
- Changed permission-sharing and notification recipient APIs to public user and
  team UIDs, including CLI arguments, payload keys, response relationships, and
  rendered access state.

### Fixed

- Limited direct-development bearer validation to forwarding only the request
  Authorization header to `/api/v1/users/me/`, and reject bearer/header UID
  mismatches before application route execution.

## [6.0.27] - 2026-08-12

### Fixed

- Allowed server-owned MCP platform skills to use canonical hierarchical paths
  below `skills/` while preserving path traversal, naming, identity, ownership,
  collision, and content-integrity validation.
- Aligned coding-agent runtime access with the canonical
  `coding_agent_service_uid` response and report unavailable runtime state
  before attempting an A2A request.

### Added

- Added `AlembicVersionMetaTable` as an external catalog binding for Alembic's
  version table.
- Added typed SDK request and response models for Alembic SQL migration apply
  and status endpoints.

### Changed

- Made A2A calls treat the server-issued UID-based `rpc_url` as opaque; the
  standard message path, body, and authentication headers remain unchanged.
- Made `DataSource` the sole canonical database identity across CodeRepositoryBranch,
  MetaTable, DataNode persistence, SQLAlchemy registration, compiled SQL, and
  CLI discovery. Migration credentials are now requested through the owning
  Alembic registry MetaTable.
- Replaced the former branch-shaped repository SDK contract with the logical
  CodeRepository aggregate and added explicit `CodeRepositoryBranch` and `GitHubRepositoryBinding`
  models. Branch-owned jobs, images, resources, releases, deployment runs,
  DataNodes, and coding-agent services now use CodeRepositoryBranch UIDs.
- Kept the canonical CodeRepository UID as the only persisted local repository identity
  identity. The SDK resolves the active CodeRepositoryBranch from that logical
  CodeRepository and the checked-out Git branch; it does not introduce or read a
  superseded branch-identity environment variable.
- Updated CodeRepository creation and bulk deletion to the canonical backend request
  contracts and moved branch actions, including summaries and repository
  browsing, onto `CodeRepositoryBranch`.
- Made SQLAlchemy a core SDK dependency for MetaTable declaration and compiled
  SQL support.
- Reworked MetaTable schema migration docs around Alembic-rendered SQL artifacts
  instead of SDK-managed artifact tables or custom operation plans.

### Removed

- Removed the redundant `ResourceRelease.subdomain` SDK field and CLI preview
  row in favor of UID-only public runtime routing.
- Removed `DynamicTableDataSource`, its deleted TS Manager endpoint, wrapper
  traversal, migration-connection models, and compatibility exports.

## [6.0.26] - 2026-08-11

### Changed

- Made the separate `mainsequence-sdk-tutorial` repository the sole source of
  beginner tutorial documentation and kept one repository link for discovery.
- Clarified that runnable applications own their code, migrations, fixtures,
  tests, and documentation in self-contained repositories.

### Removed

- Removed the SDK-hosted tutorial, example source tree, generated examples page,
  navigation entries, and examples-index generator.

## [6.0.25] - 2026-08-11

### Fixed

- Added the canonical detail-only `builder_image` and `builder_runtime` fields
  to `DeploymentRun` while preserving compatibility with collection responses
  that omit them.

## [6.0.24] - 2026-08-11

### Changed

- Removed the obsolete `ResourceReleaseAutomaticDeploymentRun` model and made
  resource-release deployment actions and queries use the unified
  `DeploymentRun` response and filter contract.

## [6.0.23] - 2026-08-11

### Fixed

- Accepted the documented `automatic_redeployment_policy` object returned for
  resource releases, preventing successful CLI release creation from being
  reported as a Pydantic `extra_forbidden` failure.

## [4.0.2] - 2026-05-25

### Changed

- Updated code-repository CLI arguments, local env write paths, and checkout detection to use `code_repository_uid`.
- Updated local code repository setup, token refresh, sync, and project resolution helpers to operate on public project references while keeping internal numeric adapters only where backend filters still require row ids.
- Aligned `CodeRepository` client helpers and quick-search models with the public UID contract.

## [4.0.1] - 2026-05-25

### Fixed

- Fixed CLI login persistence on macOS by verifying secure-store readback after login and falling back to backend-scoped local CLI auth storage when keychain readback is not usable in later CLI processes.
- Fixed cross-backend CLI auth collisions by scoping persisted auth entries to the active backend instead of one global shared token slot.

### Changed

- Updated CLI current-user profile enrichment to use `GET /user/api/user/get_user_details/` instead of deriving a backend user id from `/auth/rest-auth/user/`.

## [4.0.0] - 2026-05-25

### Added

- Added MetaTable client contracts for row-oriented relational application data, including registration, contract validation, introspection, governed compiled SQL operations, labels, and sharing.
- Added MetaTable tutorial and ADR guidance for backend-managed tables, governed SQL payloads, and future CLI parity.
- Added `DataNodeStorage.delete_after_date(...)` to call the dynamic-table tail-delete endpoint using POST and return authoritative post-delete table stats.

### Changed

- Released the SDK as version 4.0.0 to mark the shift to a general-purpose MainSequence platform SDK for several application domains instead of a domain-specific client package.
- Standardized row-oriented application data around MetaTables and DataNodes, with stable UID-based public resource identity.
- Removed unsupported `MAINSEQUENCE_TOKEN` authentication from the SDK runtime and auth loader paths. JWT access/refresh tokens are now the only supported authentication mechanism.
- Added `MAINSEQUENCE_AUTH_MODE=runtime_credential` for runtime credential authentication. This mode behaves like JWT access-only request auth, but refreshes by exchanging `MAINSEQUENCE_RUNTIME_CREDENTIAL_ID` and `MAINSEQUENCE_RUNTIME_CREDENTIAL_SECRET` for a new access token.
- Runtime credential auth writes exchanged access tokens to `MAINSEQUENCE_ACCESS_TOKEN` for the current process environment and does not use `MAINSEQUENCE_REFRESH_TOKEN`.
- Made `mainsequence login` runtime-credential-aware: when `MAINSEQUENCE_AUTH_MODE=runtime_credential`, it exchanges the configured runtime credential instead of opening browser login or persisting CLI JWT refresh tokens.
- Made `mainsequence project set-up-locally` and `mainsequence project refresh_token` runtime-credential-aware so local project `.env` files no longer require JWT refresh tokens in runtime credential mode.
- Updated pod/runtime detection and startup-state bootstrap to use execution markers plus JWT auth.
- Stopped treating `MAINSEQUENCE_TOKEN=` as a managed project `.env` key during CLI auth refresh and project setup flows.
- Added label fields to update metadata models so backend responses containing `labels` deserialize correctly for local time-series update payloads.
- Bound the installed SDK version into structured logs as `sdk_version` to make deployed-image/version drift easier to diagnose.
- Preserved registry detail-only fields on `RegisteredWidgetType` responses and surfaced schema, IO, default presentation, and extra fields in the CLI detail view.
- Updated DataNode source-configuration docs and CLI detail output to the multidimensional layout contract using backend-derived `storage_layout` and `physical_index_plan`.

### Removed

- Removed domain application packages from the core SDK tree so this repository stays focused on platform client primitives.
- Removed row-oriented table APIs, examples, tutorials, and scaffold guidance in favor of MetaTables.

## [3.19.17] - 2026-05-17

### Added

- Added `mainsequence data-node run_query` so the CLI can execute raw read-only SQL against published dynamic tables by storage UID through the SDK-backed `run_query(...)` method.

### Changed

- Documented the new raw query CLI commands in the CLI reference plus the data-node knowledge docs.

## [3.19.16] - 2026-05-17

### Added

- Added `DataNodeStorage.run_query(...)` so the client can execute read-only SQL against dynamic tables using the backend `run_query/` endpoint with plain-text SQL request bodies.

### Changed

- Documented the raw SQL query flow for dynamic tables, including the plain-text request contract and structured backend response envelope.

## [3.19.14] - 2026-05-16

### Fixed

- Made `mainsequence logout` perform a hard CLI logout for browser-login JWT sessions by calling `/auth/cli/revoke/`, with fallback local-only clearing for runtime credential mode or other no-refresh-token sessions.

## [3.17.47] - 2026-04-14

### Added

- Added focused tests for local pod-project resolution, including invalid environment handling, warning behavior, caching, and `DataNodeUpdate.get_or_create(...)` failure when no local pod project is available.

### Fixed

- Cleaned up Ruff `F821` undefined-name issues across the SDK, TDAG, virtual fund builder, and CLI modules.
- Cleaned up Ruff `B904` exception chaining in CLI and utility code so wrapped exceptions now preserve their original cause.
- Fixed the real Ruff `B008` default-evaluation issue in the bond pricer and configured Ruff to ignore the standard Typer default-signature pattern in `mainsequence/cli/cli.py`.
- Reworked local pod execution-context resolution to validate the then-current numeric runtime identity, resolves projects lazily, caches successful lookups, and surfaces clearer errors when a local pod project is required but unavailable.
- Updated job, DataNode update, and TDAG build-signature paths to use the new local pod-project resolution helpers instead of relying on a fragile global `POD_PROJECT` snapshot.

### Changed

- Documented the user-resolution boundary for agents and scripts: `User.get_logged_user()` is for request-bound identity contexts, while standalone authenticated CLI or script code should prefer `User.get_authenticated_user_details()`.

## [3.17.41] - 2026-04-13

### Added

- Added first-class label mutation support for labelable SDK objects through `LabelableObjectMixin.add_label()` and `remove_label()` documentation, plus shared CLI commands on the supported labelable resources at that release.
- Added label documentation clarifying that object labels are organizational metadata only and do not affect runtime behavior or functionality.

### Fixed

- Fixed CodeRepository batch submission so the SDK sends the canonical CodeRepositoryBranch selector expected by the backend job synchronization contract.
- Fixed `mainsequence code-repository jobs list` so the CLI always scopes job listing through the canonical CodeRepository relation filter and cannot return unscoped results.

### Changed

- Added first-class storage `namespace` support for DataNode storage models while keeping `hash_namespace` inside build configuration for identity construction.
- Added storage registration support to send top-level `namespace` metadata to the backend.
- Added storage and updater namespace filter support in the SDK:
  `namespace`, `namespace__contains`, `namespace__in`, `namespace__isnull`,
  `related_table__namespace__contains`, `related_table__namespace__in`, and
  `related_table__namespace__isnull`.
- Added CLI support for `namespace=...` on `mainsequence data-node list`.
- Updated CLI output and documentation to surface storage namespace information and examples.
- Documented `mainsequence project schedule_batch_jobs` in the CLI reference.
- Clarified that `scheduled_jobs.yaml` is the repository-managed input file for the bulk job sync/create flow.
- Documented explicit `spot` usage for reviewed batch job files, including the meaning of `spot: true` versus `spot: false`.

## [3.17.6] - 2026-03-27

### Changed

- Documentation and repository maintenance updates for the `3.17.6` release line.
