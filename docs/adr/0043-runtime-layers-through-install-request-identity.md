# ADR 0043: The SDK's line takes over the platform launcher's runtime layers


Date: 2026-12-27

Status: Accepted 2026-12-27, by the owner's decision that the client's
`main.py` does not change, and implemented in the SDK for 9.0.54; see
[What was built](#what-was-built).

Owners: Main Sequence SDK maintainers.

Related: [ADR-0036](0036-request-scoped-logged-user.md) (the request-scoped
caller), [ADR 0038](0038-project-mcp-on-fastapi-releases.md) (MCP on FastAPI
releases), [ADR 0042](0042-the-sdks-hops-in-a-platform-trace.md) (the SDK's
hops in a platform trace), the [FastAPI](../knowledge/fastapi/index.md#runtime-layers)
page, the [`mainsequence-runtime`](https://github.com/mainsequence-sdk/mainsequence-runtime)
library and its decision record
[0001](https://github.com/mainsequence-sdk/mainsequence-runtime/blob/development/docs/adr/0001-one-runtime-library-under-both-sdks.md).

## Context

Until now the platform launcher, a private program, wrapped every FastAPI
application from the outside before serving it. It added four layers that no
line in the application's code asked for:

- the deployment health answer on `GET /ms-health-deployment`;
- the browser CORS headers, from the allowed origins the platform passes in
  `FASTAPI_CORS_ALLOW_ORIGINS`;
- a check of every WebSocket handshake's `Origin` and subprotocols;
- one request-log line per request, which also named the request's span in
  `scope["state"]` (ADR 0042).

The SDK relied on that wrapping. `install_request_identity` answered every
request it saw with the caller check, and left the health path, CORS and the
request log to the launcher; the [FastAPI](../knowledge/fastapi/index.md)
page said so.

The launcher is being removed. The platform will start an application with an
ordinary server command, so nothing outside the application adds these layers
any more.

The four layers now live in the public library `mainsequence-runtime`, which
both SDKs depend on. Its one installer, `install_runtime_layers(app)`, places
them outside every middleware of the application when it is called while the
application is being built.

## Decision

### 1. The line clients already write installs the layers

`install_request_identity(app)` calls
`mainsequence_runtime.install_runtime_layers(app)` with its defaults, in hosted
and in local mode alike. Everything else the function does is unchanged: the
identity middleware, the `app.state.mainsequence_request_identity` declaration,
its arguments and its errors.

`mainsequence-runtime` is a run-time dependency of the SDK. The specifier names
a development release, `>=0.1.0.dev3`, so installers accept it; a final release
follows. `0.1.0.dev3` is the first release in which a process that is not
hosted needs none of the runtime settings.

### 2. The order inside the function

The runtime layers are installed after every check the function made before,
and before the identity middleware is added and the declaration is set:

- A misconfigured application gets the same error as before: an invalid mode,
  invalid public ingress or a missing caller-assertion configuration still
  raises first.
- When the runtime settings are missing or invalid, the installer raises
  before anything is added, so the application is left as it was, with no
  middleware and no declaration.
- Where the layers sit does not depend on this order. The installer does not
  add a middleware; it wraps the application's stack when Starlette builds it,
  on the first request or at startup, outside everything the application
  declared, the identity middleware included.

### 3. What changes for an application

Nothing in its code. The same `main.py` gets:

- `GET /ms-health-deployment`, answered before the caller check and before any
  middleware of the application;
- the CORS headers for an allowed origin, and none for another one;
- the WebSocket check;
- the request log on standard output, with the caller the SDK verified, and
  the request's span named in `scope["state"]`, which the SDK adopts as the
  current span (ADR 0042).

In a deployment the platform sets the six runtime settings
(`FASTAPI_CORS_ALLOW_ORIGINS` and the five `FASTAPI_WEBSOCKET_*` variables). A
hosted application without them, or with an invalid one, now fails when
`install_request_identity` runs, as it failed when the launcher started.

On a developer's computer the behaviour is the same, except that none of the
six is required there:

- With none set, the CORS layer and the WebSocket check are left out, and the
  health answer and the request log stay.
- With only `FASTAPI_CORS_ALLOW_ORIGINS` set, for example to try a browser
  client, the CORS layer and the WebSocket check are installed for those
  origins, with the platform's reserved subprotocol prefix.
- The four WebSocket server limits are optional as a group: setting some of
  them and not the others makes the call raise.

### 4. What the SDK no longer relies on being added from outside

- the health answer;
- the CORS headers and the answer to a CORS preflight;
- the WebSocket origin and subprotocol check;
- the request log, and the request's span in `scope["state"]`.

The SDK still relies on the platform gateway for the caller assertion and the
WebSocket ticket headers, as before.

### 5. An application the launcher still wraps

Until every application runs on a release with this change, the launcher may
still wrap one. It reads `app.state.mainsequence_request_identity`, adds its
own middlewares with `app.add_middleware` after importing the application, and
answers the health path from outside. All of that keeps working: the
installer builds nothing at install time, so `add_middleware` is still allowed,
and the declaration is set as before.

In that case the launcher's own layers run outside the application, and the
runtime layers run inside them, around the application's stack:

- The launcher answers the health path; the runtime layers never see it.
- The runtime layers also write a request-log line, so a request is logged
  twice, once by each.
- Both name a span in `scope["state"]`. The runtime layers name theirs later,
  so the SDK's calls are children of the runtime layers' span, which their
  own log line carries, and not of the launcher's.

## Consequences

- An application that the platform starts with an ordinary server command
  keeps its health answer, its CORS headers, its WebSocket check and its
  request log, with no change to its code.
- An application that does not call `install_request_identity` gets none of
  the layers. Calling the line was already required on the platform.
- A developer who sets only the allowed origins locally gets CORS and the
  WebSocket check for them, as in a deployment.
- The SDK's `install_mcp` still reads `FASTAPI_PUBLIC_BASE_URL` and
  `FASTAPI_CORS_ALLOW_ORIGINS` for its own `Origin` check; that is unchanged.

## What was built

- `pyproject.toml` declares `mainsequence-runtime>=0.1.0.dev3`; `uv.lock` and
  `requirements.txt` carry `mainsequence-runtime 0.1.0.dev3` and `starlette`,
  `anyio` with it.
- `mainsequence/server/fastapi.py`: `install_request_identity` calls
  `install_runtime_layers(app)` as in section 2, and its docstring says what
  the line does.
- `tests/test_fastapi_runtime_layers.py`, through `install_request_identity`:
  the health path answers `503` before startup and `200` ready after it; with
  the platform's settings an allowed origin gets the CORS header, another one
  does not, and a preflight is answered; a WebSocket handshake from another
  origin is refused with `403`; a request writes one `http.request.completed`
  line with the verified caller and without the assertion; a middleware added
  after the call does not hide the health answer; local mode with none of the
  settings installs and serves; locally, `FASTAPI_CORS_ALLOW_ORIGINS` alone
  gives the CORS header to that origin and not to another one; a hosted
  application without the settings fails at install and is left untouched; an
  application wrapped as the launcher wraps it keeps working, with one CORS
  header.
- `tests/test_platform_trace.py`: the request's span is the one on its
  request-log line, with and without a wrapping launcher.
- `tests/test_fastapi_mcp.py`: the hosted test sets all six settings, as the
  platform does.

Not verified: no application was deployed with this change, and the launcher
itself was not run; its behaviour in [section 5](#5-an-application-the-launcher-still-wraps)
is a stand-in in a test and a reading of what it does.
