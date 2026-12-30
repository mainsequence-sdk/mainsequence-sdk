# ADR 0044 — Streaming release requests

Date: 2026-12-30

Status: Accepted for SDK 9.0.58

## Context

[ADR 0041](0041-cold-start-aware-release-calls.md) introduced one readiness
policy for release calls. A library using `ResourceRelease.request()` currently
receives the entire body in memory. MetaTables must stop reading as soon as a
decoded response exceeds its transfer limit. It therefore uses a separate
HTTP session and has had to coordinate token refresh, readiness and timeouts
around that session.

## Decision

Support `stream=True` on `ResourceRelease.request()` and `arequest()`.
Keep buffered responses as the default. Use the existing release access and
HTTP transport for both. The SDK waits for readiness, observes the caller's
deadline, authenticates the request and owns the trace and token refresh.
A library with a previously selected endpoint may supply `expected_rpc_url`.
The SDK checks it against the platform grant before every send, including a
credential refresh. Only the URL in the grant can receive the request.

For a stream, return a `requests.Response` as soon as the headers arrive.
The caller reads the body inside a `with` block. Even with `arequest()`, body
reads are synchronous. Move blocking consumption off the event loop.

The request budget starts after readiness and covers headers and body. An
earlier caller deadline still wins. The transport interrupts a slow read at
the original deadline, even when bytes keep arriving. End the dependency
span on completion, early close, failure or expiry. Close an unread 401 before
refreshing a cached token. Once a response is handed to the caller the SDK
never resends it, even for an idempotent request. A timeout during body
consumption is a request timeout. A write may already have committed.

## Consequences

Applications can keep making their ordinary calls. A consuming library owns
resource selection, response size limits, the safety of any subsequent
attempt and reconciliation of uncertain writes. It can use the SDK's runtime
state and retry hint on a readiness failure without a second platform query.
No application wake probe is needed.

Each active stream keeps a deadline watchdog until the response is consumed,
closed or expired. Use bounded chunks and close promptly. Calling `.content`
or `.json()` still collects the body. A client requiring its own HTTP pool
can continue using `release.call()`.

The release call tests exercise a delayed body, a trickling response, early
close, a shorter inherited deadline, credential refresh and a changed target.
