---
name: mainsequence-release-calls
description: Use ResourceRelease.request or arequest when an app, FastAPI handler, Job, Agent tool or client library calls another Main Sequence release. Covers scale to zero, cold starts, inherited deadlines, credentials, streaming, safe retries and diagnosing release timeouts.
---

# Calls Between Main Sequence Releases

## Choose the client

- If a package already makes the call, use its public method. For hosted
  MetaTables, call `prices.read_rows(columns=["symbol", "price"], limit=100)`
  directly. Follow the installed `metatables-hosted-requests` skill for its
  errors. Do not wrap a package call in another release request.
- When implementing HTTP calls, including a library's shared send method,
  use `ResourceRelease.request()` or `arequest()`. Use `stream=True` for
  bounded downloads. Only use `release.call()` if a separate HTTP transport
  is essential, for example to retain an existing connection pool.
- Send the operation once. Do not add a health check, a readiness loop,
  `resolve_runtime_access()`, a keep-alive or a per-call `request_deadline`
  wrapper. The first call can wake a release scaled to zero.

Check the installed SDK for the capabilities you need. If one is absent,
report it instead of implementing a private transport. See the SDK's
[release guide](https://mainsequence-sdk.github.io/mainsequence-sdk/knowledge/infrastructure/resource_releases/#call-a-release)
and ADRs 0041, 0042 and 0044.

## Send a request

```python
from mainsequence.client import ResourceRelease

release = ResourceRelease.by_uid("<RESOURCE_RELEASE_UID>")
response = release.request("POST", "/v1/prices", timeout=60, json={"symbol": "ABC"})
response.raise_for_status()
```

`by_uid` creates a handle locally. Use `get(pk=...)` only to fetch release
metadata. An asynchronous handler can await the same request.

```python
response = await release.arequest("POST", "/v1/prices", timeout=60, json={"symbol": "ABC"})
response.raise_for_status()
```

## How the SDK decides whether to wait

1. A valid warm grant lets the SDK go straight to the application. On first
   use, after idle time or when credentials expire, the SDK asks the platform
   for access. This can start a replica.
2. Before dispatch, the SDK follows `retry_after_ms` while time remains.
   `waking` confirms startup. `unavailable` with a hint means the platform
   is still checking. A refusal without a hint ends the wait.
3. When ready, the SDK sends the request with its token, the remaining
   deadline and trace context. `timeout` starts here. A verified incoming
   deadline bounds both waiting and sending. A shorter caller budget can
   stop the request before dispatch.
4. The SDK refreshes rejected cached credentials once on HTTP 401. A bare
   503 or slow HTTP response alone does not establish a cold start.
   The trace records each HTTP attempt as a release dependency.

## Rules

- **`timeout` is the target's work time.** Pass how long the target's own
  work may take when it is already running. Never add the start time to it.
- **Leave readiness to the routine.** Pass `ready_timeout` only when the
  product has a real limit on how long a start may take. The default follows
  the start time the platform measures, or 300 seconds
  (`MAINSEQUENCE_RELEASE_READY_TIMEOUT_SECONDS`).
- **No private clocks or caches.** Do not record "last used" times, ping
  endpoints to keep a release awake, or cache readiness. The SDK keeps one
  cache per process. To decide something from it, read
  `release.runtime_status()`.
- **Use the SDK's transport.** The SDK chooses the URL and manages tokens.
  A library with a previously selected target can supply `expected_rpc_url`
  to reject a changed address before sending.
- **`idempotent=True` only when a repeat is safe.** This allows one replay
  after a timeout attributed to startup, before a response is returned.
  Leave it off for writes unless the target deduplicates them. Treat a
  timeout after dispatch as an uncertain outcome and check the receipt.
- **Do not catch and retry timeouts yourself.** The errors below say what
  happened; a blind retry can run the target's work twice.
- **Let `ReleaseCallError` through.** Code that calls a release, with
  `request` or `release.call`, lets the errors below reach its caller
  unchanged. Never catch one to raise an error of your own, and never fold
  them into a library's error class: the error says whether anything was
  sent, carries the release's UID and phase, and the timeout ones are
  `TimeoutError`, and a replacement loses all of that. Your own errors are
  for your own failures and for the target's answers, such as mapping its
  `404` or `409`. Broader clauses catch them too: `except Exception` and
  `except ApiError` catch these errors (a `ReleaseCallError` is an `ApiError`),
  `except TimeoutError` and `except OSError` the timeout ones, and
  `except RuntimeError` `ReleaseUnavailableError`, so put
  `except ReleaseCallError: raise` before such a clause. To say what the call
  was for, add a note and re-raise the same exception:

  ```python
  from mainsequence.client import ReleaseCallError

  try:
      response = release.request("GET", "/v1/prices", timeout=30)
  except ReleaseCallError as error:
      error.add_note("reading prices for the risk report")
      raise
  ```

## Errors

All are `ReleaseCallError`, importable from `mainsequence.client`. The timeout
ones are also `TimeoutError`.

| Error | Meaning | What to do |
| --- | --- | --- |
| `ReleaseReadinessTimeoutError` | The platform still asked the SDK to wait when the readiness limit ended. Nothing was sent. | Inspect the runtime state and retry hint. |
| `ReleaseUnavailableError` | The platform says the release cannot take requests and gave no retry hint. Nothing was sent. | Report it. Do not retry in a loop. |
| `ReleaseNotDeployedError` | A `ReleaseUnavailableError`: the release has no active revision yet. Nothing was sent. | Report "not deployed yet". It needs a deployment, not a retry. |
| `ReleaseRequesterError` | A call with `act_for_requester=True` was refused for the person (`expired` is `False`), or the person's assertion ran out first (`True`). Nothing was sent. | Never retry as the application. Refused: the caller is not a person, or may not use the target. Expired: the work outlived the person's request. |
| `ReleaseDeadlineTooShortError` | Your own caller will not wait long enough for the target to start. Nothing was sent. | The outermost caller's limit is too short for this chain, or the work should be submit-and-poll. |
| `ReleaseColdStartTimeoutError` | The request was sent and timed out while the target was starting. | Safe to repeat only for an idempotent call. |
| `ReleaseRequestTimeoutError` | The request was sent and timed out on a running target. | The target is slow or hung. Read its logs. |

Each carries `resource_release_uid`, `phase` (`readiness` or `request`),
`timeout_seconds` and, when known, `runtime_phase`.

At the service boundary, only report a confirmed wake when
`error.runtime_state == "waking"`. If presenting a temporary
failure to a caller, forward `retry_after_ms` when available, rounded up to
seconds for `Retry-After`. Do not resubmit the operation in a loop.
An HTTP error status is returned as a response. Inspect it or call
`raise_for_status()`.

## Calling for the person a request serves

On a route people call, pass `act_for_requester=True` to `request`,
`arequest` or `call` when the target must act for that person, for example
to apply the person's own access:

```python
response = release.request("GET", "/v1/invoices", timeout=30, act_for_requester=True)
```

- The target sees the person in `User.get_requester()` and your application in
  `User.get_logged_user()`.
- Only inside a person's direct request: it raises `RequestIdentityError`
  outside an authenticated request, in local mode, on a WebSocket and in a
  requester-bound request, and the platform refuses a workload caller with
  `ReleaseRequesterError`. Do not use it on routes workloads call, or for
  background work: the person's assertion lasts at most 300 seconds.
- Per call, never a block: the option goes on each call that should act for the
  person, so no other call, and no library's call, does so by accident.
- The person's token is kept only for the rest of the request, never for the
  process.

## Stream a response

```python
with release.request("GET", "/v1/export", timeout=60, stream=True) as response:
    response.raise_for_status()
    for chunk in response.iter_content(chunk_size=65536):
        consume(chunk)
```

Keep body reads in the block. The same deadline covers headers and body.
Enforce the consumer's byte limit while reading. Close early on overflow.
A slow body raises `ReleaseRequestTimeoutError` during iteration. The SDK
never replays an exposed stream. With `arequest`, move synchronous body
consumption off the event loop.

## A client library with its own HTTP client

Only for a required custom transport, put this block in the library's
shared send method. Streaming alone is handled by `request(stream=True)`.

```python
with release.call("GET", "/v1/prices", timeout=30) as call:
    response = client.get(call.url, headers=call.headers, timeout=call.timeout)
    call.record(response)
```

One send per block. Use the supplied URL, headers and timeout. Record every
status and finish reading inside the block. Keep credentials inside it.
Use `async with` for an async client. The SDK handles readiness, the caller's
deadline and tracing. The custom client owns transport exceptions, timeouts
during reads and any safe resend after rejected cached credentials. See
[Calls a library sends itself](https://mainsequence-sdk.github.io/mainsequence-sdk/knowledge/server/caller_context/#calls-a-library-sends-itself).

For a platform call that is not to a release, such as one to an Agent runtime,
`mainsequence.instrumentation.dependency_call` makes the span alone; see the
Caller context guide.

## Show state without calling

```python
status = release.runtime_status()
status.state                    # "warm", "cold" or "unknown"
status.last_cold_start_at       # when the last observed start began
status.last_cold_start_seconds  # how long it took
status.expected_cold_start_seconds  # from the platform, or None
```

`runtime_status()` never contacts the platform and never starts the release.
`unknown` is a normal answer for a release this process has not called
recently.

`prewarm_releases` is optional. Only consider it when real work will need
several independent cold releases and parallel startup matters. Skip it at
application startup and before ordinary calls. Never schedule it to keep a
service warm.

## Deadlines across a chain

An application with `install_request_identity(app)` reads how long its own
caller will still wait. Calls made with `request` or `release.call` inside that
handler are bounded by it, and what remains is sent on to the next release.
Nothing is needed in application code for those calls.

Use `remaining_request_seconds()` to bound the handler's own work, such as a
database query. It returns `None` without a caller limit. Stop if the remaining
time is zero or negative. Only set `request_deadline(seconds)` once around
an operation with an additional end-to-end limit. An earlier deadline wins.

`asyncio.to_thread` carries context into synchronous code. A plain thread or
executor needs `contextvars.copy_context().run(...)` to preserve it.

## When to stop holding a request

For long-running business work that cannot fit a request, consider an
asynchronous task. Track the submitted work only. Never poll for readiness.

- For an Agent, use the A2A skill
  (`.agents/skills/mainsequence/a2a_sdk_execution/SKILL.md`) with a Task
  response.
- For an API, expose one endpoint that accepts the work and returns an id,
  and one that reports its state. Call both through `request`.

## Verify

- A test calls the code with the target answering `waking` and then `ready`,
  and asserts the request is sent once, after readiness.
- A test with the target answering `waking` past `ready_timeout` asserts
  that the code's caller receives `ReleaseReadinessTimeoutError` itself, not
  an error of the library's, and that nothing was sent.
- No module imports `requests` or `httpx` to reach a release, except a client
  library's single send method, and that method sends inside
  `release.call(...)`.
- No module stores a release's `rpc_url` or token.
- No module catches a `ReleaseCallError` to raise a different exception, and
  every broad `except` around a release call (`Exception`, `ApiError`,
  `TimeoutError`, `OSError`, `RuntimeError`) is preceded by
  `except ReleaseCallError: raise`.
- For a client library, verify trace and deadline propagation, reuse of
  warm access and early stream closure. Test a stalled body and a write
  timeout without replay. Check connection reuse only for a custom pool.
- Logs show `release.call.cold_start` with the target's UID when a start was
  waited for.
