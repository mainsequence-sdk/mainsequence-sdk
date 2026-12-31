---
name: mainsequence-command-center-fastapi
description: Build, contract-test, release, and verify a FastAPI code repository resource serving the Command Center frontend, including applications with public OAuth callback or webhook routes. Use when implementing a Command Center wire contract, declaring exact public ingress, serving MCP tools or publishing MCP skills from the app (including setting the folder of skills it publishes), or verifying deployed API behavior and request trace propagation.
---

# Command Center FastAPI Release Lifecycle

## Goal

Build a FastAPI provider that the Command Center frontend can use, prove that
its Command Center contract-bearing payloads conform to the selected Command
Center SDK repository revision, and release the exact tested commit through the
Main Sequence platform.

This skill coordinates the provider lifecycle. The canonical
[`mainsequence-sdk/command-center-sdk`](https://github.com/mainsequence-sdk/command-center-sdk)
GitHub repository is authoritative for every endpoint that adopts a Command
Center wire contract.

## Contract Authority

Apply the Command Center SDK default per endpoint, not to the whole API.

- When an endpoint is being created to serve a frontend, first treat the pinned
  Command Center SDK repository contracts as the default unless the user
  explicitly names another frontend or contract authority.
- Classify every endpoint independently. A single FastAPI application can mix
  Command Center-facing routes with health, internal, administrative, webhook,
  external-integration, and backend-to-backend routes.
- Do not force non-frontend endpoints into Command Center contracts merely
  because they share an application with frontend-serving routes.
- Do not force every frontend operation into one generic envelope. Select the
  exact manifest contract whose role and semantics match that endpoint.

For each endpoint classified as Command Center contract-bearing, before
designing Pydantic models or route serialization:

1. Select a branch, tag, or commit from
   `https://github.com/mainsequence-sdk/command-center-sdk`. Use `main` unless
   the user or consuming frontend requires a specific compatible revision, and
   record the resolved commit SHA.
2. Open `command-center-sdk/contracts/manifest.json` at that exact revision:
   `https://github.com/mainsequence-sdk/command-center-sdk/blob/<revision>/command-center-sdk/contracts/manifest.json`.
3. Select the exact contract by contract ID and role.
4. Load the manifest-referenced draft-2020-12 JSON Schema and every indexed
   valid and invalid fixture.
5. Load the corresponding contract skill from
   `command-center-sdk/agent_scaffold/skills/contracts/` at the same revision
   when one exists. Otherwise use `implement-command-center-contract` there.

The manifest, referenced schema, and indexed fixtures define the wire format.
TypeScript declarations and human documentation explain the contract but do not
replace that language-neutral definition.

Do not install the Node package in the Python API environment to discover or
validate these contracts. Read them from a checkout or GitHub URLs pinned to the
resolved repository commit.

Do not copy schemas, fixture payloads, contract IDs, or field inventories into
this skill or into Main Sequence SDK client models. Generate or maintain
provider-side Python models against the selected repository schema and validate
serialized responses at the HTTP boundary.

If no published contract applies to an application-specific frontend endpoint,
record that decision and define an explicit application-owned route contract.
Do not mislabel it as a Command Center SDK contract or distort a nearby schema
to make it fit.

If the endpoint claims an existing Command Center contract but that contract
cannot express the required behavior, stop that endpoint implementation and
produce a Command Center SDK handoff containing:

- Command Center SDK repository commit SHA
- contract ID and schema `$id`
- rejected payload or failing fixture
- exact missing capability or compatibility requirement

Do not invent a local wire extension while waiting for a contract change.

## Lifecycle

### 1. Establish the API boundary

Record:

- the Command Center frontend flow consuming the API
- the per-endpoint classification: frontend-facing, health, internal,
  administrative, webhook, external integration, or backend-to-backend
- the exact contract ID and role for each request or response body
- route paths, HTTP methods, authentication expectations, and error semantics
- upstream domain-package, service, or external data dependencies
- whether the API uses backend transport or a contract-defined direct
  development transport

Install the SDK's request-identity integration once when creating the FastAPI
application. Inspect the existing application factory first: the generated
platform template already calls `install_request_identity(app)`, and a second
installation raises an error. For an application without that setup:

```python
from fastapi import FastAPI
from mainsequence.client import User
from mainsequence.server.fastapi import install_request_identity


app = FastAPI()
install_request_identity(app)


@app.get("/me")
def get_me() -> dict[str, str | None]:
    user = User.get_logged_user()
    return {"uid": user.uid, "username": user.username}
```

Use `User.get_logged_user()` in authenticated synchronous or asynchronous
handlers and their shared services. The middleware verifies the caller before
the handler, binds one isolated request context, and invalidates it on
completion, errors, or cancellation. Repeated getter calls do not perform
additional authentication requests.

The same installation handles both HTTP execution modes:

- Local execution without hosted deployment markers validates the incoming
  Bearer token against `MAINSEQUENCE_ENDPOINT/api/v1/users/me/`.
- Platform-hosted execution verifies the gateway's signed caller assertion
  using deployment-owned issuer, public-key, release, and Environment settings.
  Hosted configuration cannot select local mode, and failed proof never falls
  back to UID headers or the process's credentials.

Route code must not select the mode, parse authentication headers, or implement
another caller resolver. The application must make this call itself: do not
rely on the platform to add it. Without it, an application has no caller
verification, deployment health answer, platform CORS headers, WebSocket
origin check, or request log.

The identity contains canonical `uid` and optional `username`; signed HTTP
proofs contain no username. `request.state.user` and `request.state.user_uid`
remain projections of the same identity, not a separate resolver. Outside an
authenticated request, including public routes, `User.get_logged_user()` raises
`RequestIdentityError`.

On a protected route, this identity is the caller of the current HTTP request:
a person, or the workload identity a deployed Job, FastAPI release or Agent runs
as. It is not the release creator, deployment owner, the application's own
runtime workload principal, or the process account returned by
`User.get_authenticated_user_details()`. To tell a workload caller from a
person, read `User.get_by_uid(uid)`: a workload identity has `identity_type`
`"workload"`. Caller authentication is not resource authorization; apply the
endpoint's application policy using the verified user UID.

To list the people, Teams and workloads the caller can see, for example to
offer access candidates, pass `as_caller=True` to `User.filter`,
`User.get_by_uid`, `Team.filter` or `Team.get_by_uid`: that one read answers
with the caller's visibility, and workload rows carry `managed_by_caller`.
Other reads, including a library's, still read as the application. Outside a
signed HTTP request the read raises `RequestIdentityError`; it never reads as
the application instead.

WebSockets retain the platform's gateway ticket/header contract rather than
the HTTP Bearer/assertion flow; the getter is available while the authenticated
connection is active. See the version-matched
[FastAPI identity documentation](https://mainsequence-sdk.github.io/mainsequence-sdk/knowledge/fastapi/)
for the lifecycle and trust contract.

### Trace FastAPI requests

Main Sequence SDK 9.0.54 and later needs only the existing
`install_request_identity(app)` to correlate platform traces through
structured runtime logs. The runtime layers it installs give each HTTP request
its own span, a child of the incoming `traceparent` or the start of a new trace
without one, and write the terminal request event, `http.request.completed`
for a request that completes. The SDK makes that span current for the handler
and attaches W3C baggage after verifying the caller. This works the same in
local development and in a deployment. An active recording span from app-owned
instrumentation takes precedence.

Use the SDK's JSON logger when an application event needs correlation. Read
`trace_id`, `span_id`, and `parent_span_id` from the top level. A log line
written while handling a request carries the request's own ids, or, inside a
span the application's instrumentation records, that span's. The request's
`parent_span_id` is null when the request arrived without a valid
`traceparent`, and the terminal request event then has no `parent_span_id`.
The SDK leaves OpenTelemetry provider and OTLP exporter setup to applications
that need their own export.

For a read-only smoke check, call an existing route that makes an SDK
platform request. Start the local process with
`LOGGER_FILE_PATH=/dev/stdout` to collect SDK JSON logs next to the request
event, which always goes to standard output. Send a valid W3C `traceparent`
and capture the outbound header and JSON dependency event. Check that the
trace id matches end to end, the outbound span id matches the dependency
event, that event's parent matches the request event's `span_id`, and the
request event's parent matches the `traceparent` you sent.

After the tested revision is deployed, check its owner-scoped runtime logs
for the same trace id and confirm the gateway, request, and dependency
ancestry across the available owners. A deployment that the platform launcher
still wraps logs each request twice; the dependency events are children of the
span on the runtime layers' line. Report local propagation and hosted log
ingestion separately. See the
[runtime layers guide](https://mainsequence-sdk.github.io/mainsequence-sdk/knowledge/fastapi/#runtime-layers),
the
[caller context guide](https://mainsequence-sdk.github.io/mainsequence-sdk/knowledge/server/caller_context/#traces)
and the [client-library calls guide](https://mainsequence-sdk.github.io/mainsequence-sdk/knowledge/server/caller_context/#calls-a-library-sends-itself)
for HTTP clients that send their own calls to trusted platform targets.

### Team membership

The application owns its team policies. Check whether the caller belongs to
the teams a policy names with `in_teams()`. Never take team facts from the
request body, a header, a query parameter or the assertion:

```python
from fastapi import HTTPException
from mainsequence.client import User


@app.post("/teams/{team_uid}/reports")
def publish_report(team_uid: str) -> dict[str, str]:
    caller = User.get_logged_user()
    # A write: ask the platform now instead of reusing an older answer.
    if team_uid not in caller.in_teams([team_uid], max_age_seconds=0):
        raise HTTPException(status_code=403, detail="Only the team's members can publish.")
    return {"team_uid": team_uid, "published_by": caller.uid}
```

- `in_teams(team_uids, *, max_age_seconds=None)` returns the subset of
  `team_uids` the person is an active member of, as a `frozenset` of canonical
  UIDs; an empty set means none. Unknown and inactive teams are left out. It
  works on `User.get_logged_user()` and `User.get_requester()`, asks only about
  that request's caller or requester, and sends longer lists in calls of at
  most 100 teams.
- How long an answer may be reused is the application's choice.
  `install_request_identity(app, team_membership_cache_seconds=60)` reuses an
  answer across requests while it is younger than 60 seconds; the default, `0`,
  reuses it only within its request. `max_age_seconds` sets the lifetime for
  one call, and `max_age_seconds=0` always asks the platform: use it before a
  write or anything that must see a removal at once.
- It raises `RequestIdentityError` outside a signed HTTP request, in local mode
  and on WebSockets, and the SDK's API error when the platform cannot answer.
  Let the request fail: never read an exception as "member" or "not a member".
- It calls the platform when it has no answer to reuse, and that call blocks.
  Call it from a `def` handler, or from an `async def` handler with
  `await asyncio.to_thread(caller.in_teams, team_uids)`, which keeps the
  request's identity.
- The identity has no `team_uids`; the platform signs no team list. Code
  written for releases that had it reads `in_teams()` instead.
- Membership is not team administration and not a grant on an object: check
  the exact object and action as well.

### Requester-bound calls

Another application, for example an Agent, can call the API while it works for
a person: the requester. The platform signs the requester into the caller
assertion it sends to the API, and the SDK verifies it before the handler runs.
`User.get_logged_user()` still returns the caller, the acting application.
`User.get_requester()` returns the requester, the checked delegation, with the
person's own `uid` and `is_organization_admin`, or `None` when the call carries
no delegation. `in_teams()` on the requester answers for the person's teams
([Team membership](#team-membership)). A requester-bound call carries the
person's ordinary permissions, including administrative ones.

Each handler decides whether it needs a person. One that needs a person fails
with its own error when there is none; one where the person is optional
authorizes against the person when present, and against the caller otherwise:

```python
from fastapi import HTTPException
from mainsequence.client import RequestUserIdentity, User


def require_requester() -> RequestUserIdentity:
    """The person this call works for; refuse the call when there is none."""
    requester = User.get_requester()
    if requester is None:
        raise HTTPException(status_code=403, detail="This operation needs a requester.")
    return requester


@app.get("/team-reports/{team_uid}")
def team_report(team_uid: str) -> dict[str, str]:
    requester = require_requester()
    if not (requester.is_organization_admin or requester.in_teams([team_uid])):
        raise HTTPException(status_code=403, detail="The requester cannot read this report.")
    return {"team_uid": team_uid, "requested_by": requester.uid}


def acting_identity() -> RequestUserIdentity:
    """The person on a requester-bound call, the caller on any other; never both."""
    return User.get_requester() or User.get_logged_user()
```

- The caller of a requester-bound call is an Agent, or another FastAPI
  application that called with `act_for_requester=True` while serving the
  person's own request. Authorize the same way for both; directory reads still
  answer as this application unless they pass `as_caller=True`, which a
  requester-bound call refuses.
- Authorize against one identity: the person on a requester-bound call, the
  caller on any other. Never combine the caller's grants with the person's,
  and never fall back to the caller's rights when the person may not.
- Before a write, check the exact object and action; the example's
  team-membership check is not a general grant to edit, run, delete or give
  access. The getter verifies identity, not operation permission.
- Never parse the assertion, headers or MCP `_meta`, never read a person's UID
  from the request body, a header or a query parameter, and never let a caller
  name whom it acts for. Anyone can write a UID there. Only the signed
  assertion names the requester, and the SDK has verified that it is addressed
  to this release; an invalid one is rejected with 401 before any handler runs.
- Inside a requester-bound call, a read with `as_caller=True` raises
  `RequestIdentityError`: a receiving application cannot forward its inbound
  requester-bearing assertion to the directory endpoints. Platform-authorized
  Agent delegation is separate and keeps the original person and request time.
- The platform bounds work to at most 24 hours after the original request and
  checks access on every call; delegation does not restart that limit. This
  SDK does not enable platform endpoints or extend the inbound request scope.
- A model-driven Agent can be steered by prompt injection. Its writes can
  cause damage within the person's permissions; keep object/action checks and
  any mutation approval required by the application's policy outside model
  claims or tool arguments.
- Test requester-authorized reads and writes, writes refused for a requester
  without the necessary grant, requester-required operations refused without
  a requester, and writes the calling Agent may make but the person may not
  refused on a requester-bound call.

Which applications may act for their requester, what that access covers, and
what people are told:
`.agents/skills/mainsequence/platform_operations/access_control_and_sharing/SKILL.md`.
See also
[Requester-bound calls](https://mainsequence-sdk.github.io/mainsequence-sdk/knowledge/fastapi/#requester-bound-calls).

### MCP tools

To serve MCP tools from the same application, add the `mcp` extra (the
official MCP Python SDK 2.x) and call
`install_mcp(app, mcp.streamable_http_app(stateless_http=True, json_response=True, transport_security=...), lifespan=mcp.session_manager.run)`
after `install_request_identity(app)`, with an `MCPServer`; 1.x's `FastMCP`
is not supported by the extra. Tools authorize with `User.get_logged_user()` and
`User.get_requester()` exactly like REST handlers; admission to the release
does not authorize every tool. Each tool decides whether it needs a person: a
tool that needs one fails with its own error when the getter returns `None`,
and a tool where the person is optional authorizes against the person when
present and the caller otherwise, never both. Verify object- and
action-specific permission before mutation; read access and MCP annotations
are not write authority. The identity reaches tasks a tool starts and worker
threads it uses through `asyncio.to_thread` or anyio's `to_thread.run_sync`,
and ends with the call. See
[Serving MCP](https://mainsequence-sdk.github.io/mainsequence-sdk/knowledge/fastapi/#serving-mcp).

### MCP skills

The MCP server publishes skills to its clients only from the folder set with
`skills_extension`. Setting it is required: without it, the server exposes no
skills and declares no Skills extension, whatever the repository holds.

1. Ask the user which folder holds the skills to publish. Its name and place
   are the user's choice; the SDK neither requires nor suggests one. The
   examples below use `.agents/skills/mcp_only`. Only that folder is published;
   the coding agents' other skill folders are not.
2. In that folder, a folder with a `SKILL.md` is a skill, and a folder without
   one groups skills; the group's path prefixes the URIs of the skills in it.
   Each `SKILL.md` has frontmatter with `name`, equal to its folder's name, and
   `description`. Supporting files sit beside it, in any subfolders:

   ```text
   .agents/skills/mcp_only/      # the folder set below (an example)
     billing/                    # a group: no SKILL.md
       refund-review/
         SKILL.md                # skill://billing/refund-review/SKILL.md
         references/policy.md
       chargebacks/
         SKILL.md                # skill://billing/chargebacks/SKILL.md
     daily-close/
       SKILL.md                  # skill://daily-close/SKILL.md
   ```

   Skill and group folder names are 1 to 64 characters of `a-z`, `0-9` and
   single hyphens. A skill inside another skill is refused.
3. Set the folder when constructing the server. A relative path is
   repository-relative: it is looked up from the module that calls
   `skills_extension` upwards, so it works from any module of the repository
   and any working directory. Point at the folder that holds the skills, never
   at `.agents/skills` itself:

   ```python
   from mcp.server.mcpserver import MCPServer

   from mainsequence.server.mcp_skills import skills_extension

   mcp = MCPServer("refunds", extensions=[skills_extension(".agents/skills/mcp_only")])
   ```

4. Commit the folder and start the app. Every skill in it is published; add or
   remove a skill folder and redeploy to change the list. An invalid skill
   fails startup with the file and the rule; quote frontmatter values such as
   `yes`, dates and `0755`.

Clients list the skills with `skills/list` and read them with `skills/get`
and `resources/read` on the release's `/mcp`, behind the same authentication
as tools. Do not register your own `skill://` resources. See
[Skills](https://mainsequence-sdk.github.io/mainsequence-sdk/knowledge/fastapi/#skills).

### Call another release from a handler

Use the [release calls skill](../release_calls/SKILL.md) when a handler calls
another Main Sequence service. Call an installed client such as MetaTables
directly. For a service without a client, use `release.request()` or
`await release.arequest()`. Use `stream=True` for large responses.
The SDK handles cold starts and verified caller deadlines automatically.
Skip health probes, wake loops, startup pings and per-call deadline wrappers.
Run synchronous client calls in a sync route or with `asyncio.to_thread`.

### Bound a handler's work by its caller's time

`install_request_identity(app)` turns a verified caller's
`Mainsequence-Request-Timeout-Ms` into the request's deadline. Release and
Agent calls the SDK makes inside the handler already respect it. Work the
handler does itself, such as a database query or a long computation, does not
unless the handler bounds it with the public functions from
`mainsequence.client`:

```python
from mainsequence.client import remaining_request_seconds, request_deadline


@app.post("/v1/report")
def report(body: ReportRequest):
    with request_deadline(60):  # this API's own limit, cut by the caller's
        remaining = remaining_request_seconds()  # never None inside the block
        if remaining <= 0:
            raise HTTPException(status_code=504, detail="The caller stopped waiting.")
        rows = database.execute(body.sql, timeout=min(15, remaining))
    return rows
```

- Without `request_deadline`, `remaining_request_seconds()` is `None` when the
  caller set no limit; keep your own limit then.
- `request_deadline` only shortens, and SDK calls inside it see the shorter
  limit.
- Do not import `mainsequence._request_deadline`; it is private.
- Work started in a plain `threading.Thread` or a `concurrent.futures`
  executor reads `None`; run it with `contextvars.copy_context().run(...)`.

See [Bounding your own work](https://mainsequence-sdk.github.io/mainsequence-sdk/knowledge/fastapi/#bounding-your-own-work).

### Public provider callbacks and webhooks

An external OAuth redirect or webhook cannot supply a Main Sequence Bearer token.
For a FastAPI release that needs one, use the platform's exact `public_ingress`
policy. CORS configuration and an app-declared route alone do not make a path
public. Ordinary routes still require an authenticated caller through the
request-identity integration.

1. Implement the provider handler in the FastAPI app loaded by the workflow's
   `source_path`. Declare only its exact `GET` or `POST` method and literal
   root-relative path under the `kind: fastapi` resource's
   `spec.public_ingress`. The policy is not inferred from decorators or OpenAPI.
   Do not include query strings, route parameters, wildcards, or a hostname.
   The default empty list exposes no public paths. In a validated workflow
   resource, the declaration has this shape:

   ```yaml
   kind: fastapi
   spec:
     source_path: api/provider/main.py
     public_ingress:
       - method: GET
         path: /integrations/provider/oauth/callback/
       - method: POST
         path: /integrations/provider/webhook/
   ```

2. Fetch the exact CodeRepositoryBranch's current workflow template; use its
   advertised version and fields. Validate the proposed workflow file through
   the branch's `validate-workflow` action, then commit the handler and workflow
   file and push the intended branch. Do not set the reserved
   `FASTAPI_PUBLIC_INGRESS` environment value yourself.
3. Follow the repository event and DeploymentRun to a ready active revision.
   A validated file or successful push is not proof of public admission. Read
   `resource_release.get` and confirm the pair appears in both desired
   `public_ingress` and active `effective_public_ingress`. Only then append the
   declared path to the backend-returned `public_url` and register that full
   callback or webhook URI with the provider. Do not construct a hostname.
4. Send a provider-style request without a Main Sequence Bearer token to the
   exact public pair. Check that an unlisted path or wrong method is denied.
   An admitted request has `request.state.user` and `user_uid` set to `None`
   and `request.state.auth_outcome == "public_ingress"`;
   `User.get_logged_user()` raises `RequestIdentityError` in that anonymous
   scope. The handler must verify
   OAuth state and exchange codes, or verify the webhook signature against the
   original body and reject replays. Public admission supplies no User or
   provider identity. Keep provider secrets and live codes out of workflow YAML,
   logs, and test evidence.

An existing release can change its desired policy through the canonical
`resource_release.update` operation. Adding a pair still requires a later ready
revision containing the route before it becomes public. Removing a desired pair
denies it immediately. The platform skill
`mainsequence://platform/skills/code-repository-workflows` owns the detailed
automatic deployment procedure and current workflow shape.

### 2. Implement the provider

Keep Command Center contract-bearing route code focused on transport and
application behavior:

1. validate request bodies and parameters
2. invoke repository-owned services and Main Sequence data access
3. serialize the declared Command Center contract
4. validate the serialized body against the schema from the selected repository
   commit before it crosses the HTTP boundary

Python and Pydantic models are implementation tools, not contract authority.
Preserve schema requirements, nullability, enums, numeric constraints,
additional-property policy, contract IDs, and semantic rules from the selected
Command Center SDK repository revision.

### 3. Prove contract conformance

Tests for each selected Command Center contract must:

- compile the selected schema using draft 2020-12
- accept every manifest-indexed valid fixture
- reject every manifest-indexed invalid fixture
- validate representative route responses after JSON serialization
- test request validation, authentication context, authorization decisions, and
  declared errors
- assert that secrets and runtime-only objects never enter response payloads
- record the Command Center SDK repository commit SHA, contract ID, and schema
  `$id` in test evidence

An OpenAPI document and passing Pydantic validation are useful but do not replace
validation against the authoritative Command Center SDK schema and fixtures.

### 4. Test with the frontend before release

Run the FastAPI application locally and exercise it through the actual Command
Center frontend flow, not only with isolated HTTP calls.

Start the ASGI application with the local development runner, wait for its
lifespan startup to complete, and run the repository-pinned contract tests
against its local URL. This local process is the readiness source for local and
debug execution.

For Adapter From API development, use the direct transport mode defined by the
selected Command Center SDK repository contract and expose the local API through
a temporary authenticated Cloudflare tunnel. Exercise the actual frontend flow
against that local API before creating repeated API deployments. Validate
discovery, queries, health behavior, exact response contracts, and secret
redaction through that path.

Do not guess transport field names or values from this skill. Read them from the
Adapter From API schema and fixtures at the selected repository commit.

### 5. Release the tested commit

Before release, verify local CodeRepository resolution:

```bash
mainsequence code-repository current --debug --json
```

Declare the FastAPI resource in `.mainsequence/workflows/`, validate the
workflow against the backend template, then commit and push the tested commit
with Git and inspect the result:

```bash
git commit -m "Release Command Center API"
git push
mainsequence code-repository resources list --filter resource_type=fastapi
```

When the dependencies changed, run `mainsequence code-repository sync --path .`
before the commit and include the refreshed `uv.lock` and `requirements.txt`.
The command runs no Git command and makes no platform request. The deployed API
gets only the dependencies that `requirements.txt` lists and runs from the
repository's files, not from an installed copy of the project, so do not read
the project's own version or entry points through `importlib.metadata`.

Verify that:

- the push went to the intended Git branch
- when the workflow sets a `tag_regex`, the repository's CI tagged the pushed
  commit with a matching tag; without a `tag_regex` every push deploys
- the workflow declaration identifies the tested FastAPI source path
- resource discovery found that path at the exact deployed commit
- Django resolved and built the exact image for the workflow event
- the resulting release kind is `fastapi`
- any declared `public_ingress` pair matches a mounted FastAPI handler
- compute settings are intentional

Enable automatic deployment in the repository workflow when the route paths,
resource path, and frontend contracts are stable enough for future repository
events to promote exact images. Automatic deployment and its `tag_regex` are
set in the workflow file only; a release update does not accept them.

### 6. Verify the deployed API

Request runtime access for protected routes on the deployed FastAPI
`ResourceRelease` through Django and wait for Django's ready result. Use the
returned access bundle for authenticated checks. For declared public routes,
use the provider URI without a Main Sequence Bearer token:

1. verify protected-route authentication and, when configured, exact
   unauthenticated public-ingress method/path behavior
2. execute representative contract-bearing requests
3. validate returned JSON against the same repository-pinned schemas
4. exercise the consuming Command Center frontend flow
5. inspect platform logs for serialization, authorization, and runtime failures
6. when verifying telemetry, confirm trace correlation on the serving revision

When automatic deployment is enabled, also inspect the deployment run and prove
that it selected the expected repository revision, resource path, and image.

## Completion Evidence

Report:

- Command Center SDK repository URL and resolved commit SHA
- implemented contract IDs and schema `$id` values
- conformance and route-test results
- local frontend integration path used
- Git commit, code repository image UID, code repository resource UID, and release identity
- deployed contract validation and Command Center frontend result
- whether automatic deployment is enabled and why
- for public provider routes, the declared method/path pairs, observed
  `effective_public_ingress`, backend-returned provider URI, and unauthenticated
  positive and negative request results

The Command Center-facing release is complete only when the frontend consumes
the deployed contract-bearing responses and they pass the contracts from the
recorded Command Center SDK repository revision.
