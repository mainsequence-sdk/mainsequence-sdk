"""One bounded retry policy for SDK HTTP sessions."""

import contextvars
import math
import threading
import time
from contextlib import ExitStack, contextmanager, suppress
from contextvars import ContextVar

import requests
from requests.adapters import HTTPAdapter
from urllib3.exceptions import InvalidHeader, ReadTimeoutError
from urllib3.util import Retry, Timeout

DEFAULT_ALLOWED_METHODS = frozenset({"HEAD", "GET", "OPTIONS"})
DEFAULT_STATUS_FORCELIST = (429, 500, 502, 503, 504)
DEFAULT_TIMEOUT = (5.0, 120.0)


class RequestBudget:
    def __init__(self, timeout):
        if timeout is None:
            timeout = DEFAULT_TIMEOUT
        if isinstance(timeout, Timeout):
            connect, read = timeout.connect_timeout, timeout.read_timeout
            total = timeout.total
        elif isinstance(timeout, tuple):
            connect, read = timeout
            total = None
        else:
            connect = read = total = timeout
        self.connect = self._seconds(connect)
        self.read = self._seconds(read)
        self.deadline = time.monotonic() + self._seconds(
            self.connect + self.read if total is None else total
        )

    @staticmethod
    def _seconds(value):
        seconds = float(value)
        if not math.isfinite(seconds) or seconds <= 0:
            raise ValueError("Request timeouts must be positive, finite seconds.")
        return seconds

    @property
    def remaining(self):
        return self.deadline - time.monotonic()

    def timeout(self):
        remaining = self.remaining
        if remaining <= 0:
            raise requests.Timeout("The SDK request's total timeout budget is exhausted.")
        return Timeout(
            total=remaining,
            connect=min(self.connect, remaining),
            read=min(self.read, remaining),
        )


_ACTIVE_BUDGET: ContextVar[RequestBudget | None] = ContextVar("sdk_request_budget", default=None)


@contextmanager
def request_budget(timeout):
    budget = RequestBudget(timeout)
    parent = _ACTIVE_BUDGET.get()
    if parent is not None:
        budget.deadline = min(budget.deadline, parent.deadline)
    token = _ACTIVE_BUDGET.set(budget)
    try:
        yield budget
    finally:
        _ACTIVE_BUDGET.reset(token)


def remaining_timeout(timeout):
    budget = _ACTIVE_BUDGET.get()
    if budget is None:
        return timeout
    connect, read = timeout
    remaining = budget.timeout().total
    return Timeout(total=remaining, connect=min(connect, remaining), read=min(read, remaining))


def budget_remaining_seconds():
    """Seconds left of the enclosing :func:`request_budget`; ``None`` outside one."""
    budget = _ACTIVE_BUDGET.get()
    return None if budget is None else budget.remaining


class _BudgetedStream:
    """Keep the original deadline and dependency event alive after headers."""

    def __init__(self, raw, budget, events, timeout_error):
        self._raw = raw
        self._budget = budget
        self._events = events
        self._timeout_error = timeout_error
        self._lock = threading.Lock()
        self._expired = False
        self._timer = threading.Timer(max(0, budget.remaining), self._expire)
        self._timer.daemon = True
        self._timer.start()

    def __getattr__(self, name):
        return getattr(self._raw, name)

    def _finish(self, error=None, *, expired=False):
        with self._lock:
            if self._events is None:
                return
            events, self._events = self._events, None
            self._expired = expired
            self._timer.cancel()
            if expired:
                # Interrupt a blocked read, including one that receives a trickle.
                with suppress(OSError, RuntimeError, ValueError, AttributeError):
                    self._raw.shutdown()
            events.__exit__(type(error) if error is not None else None, error, None)
        if error is not None:
            self._raw.close()

    def _expire(self):
        self._finish(self._timeout_error(), expired=True)

    def _check(self):
        if self._budget.remaining <= 0:
            self._expire()
        if self._expired:
            raise self._timeout_error()

    @contextmanager
    def _reading(self):
        self._check()
        try:
            yield
        except Exception as exc:
            if isinstance(exc, ReadTimeoutError):
                self._expire()
            self._check()
            self._finish(exc)
            raise
        self._check()

    def read(self, *args, **kwargs):
        with self._reading():
            data = self._raw.read(*args, **kwargs)
        if self._raw.closed:
            self._finish()
        return data

    def readinto(self, buffer):
        data = self.read(len(buffer))
        buffer[: len(data)] = data
        return len(data)

    def _iterate(self, chunks):
        with self._reading():
            for chunk in chunks:
                self._check()
                yield chunk
                self._check()
        self._finish()

    def stream(self, *args, **kwargs):
        return self._iterate(self._raw.stream(*args, **kwargs))

    def read_chunked(self, *args, **kwargs):
        return self._iterate(self._raw.read_chunked(*args, **kwargs))

    def close(self):
        self._finish()
        self._raw.close()


def request_within_budget(
    method,
    url,
    *,
    timeout,
    dependency=None,
    stream=False,
    stream_timeout=requests.Timeout,
    **kwargs,
):
    """Send one request, never retried, whose whole exchange ends by one deadline.

    ``timeout`` has the shared transport's meaning: a number is one total budget
    in seconds, and a ``(connect, read)`` tuple keeps those phase limits with a
    total equal to their sum. An enclosing :func:`request_budget` can only
    shorten it. The deadline covers connecting, sending, the response headers
    and the whole body, so a server that keeps sending bytes slowly cannot
    extend it.

    A socket read that keeps receiving bytes never times out on its own, so the
    exchange runs on a helper thread and the caller stops waiting at the
    deadline. Then the response, when it has started, is shut down and
    ``requests.Timeout`` is raised. The request may already have reached the
    server.

    ``dependency`` is the platform call this request is, an
    ``instrumentation.utils.DependencyCall``. Only then does the request carry
    ``traceparent``, naming the call's own span, and the current ``baggage``,
    and the call's event is written; a header the caller sets wins (ADR 0040,
    ADR 0042). Without it the address is not the platform's and the request
    carries neither.
    """
    with request_budget(timeout) as budget, ExitStack() as events:
        if dependency is not None:
            kwargs["headers"] = {**dependency.headers(), **(kwargs.get("headers") or {})}
            events.enter_context(dependency)
        response = _send_within_budget(method, url, budget=budget, stream=stream, **kwargs)
        if dependency is not None:
            dependency.status_code = response.status_code
        if stream and response.raw is not None:
            response.raw = _BudgetedStream(response.raw, budget, events.pop_all(), stream_timeout)
        return response


def _send_within_budget(method, url, *, budget, stream, **kwargs):
    attempt_timeout = budget.timeout()
    lock = threading.Lock()
    finished = threading.Event()
    state = {"abandoned": False, "response": None, "outcome": None}

    def exchange():
        response = None
        try:
            with requests.Session() as session:
                response = session.request(
                    method, url, timeout=attempt_timeout, stream=True, **kwargs
                )
                with lock:
                    state["response"] = response
                    abandoned = state["abandoned"]
                if not abandoned and not stream:
                    # Read the body here, so the caller's deadline bounds it too.
                    _ = response.content
            outcome = response
        except BaseException as exc:  # handed to the waiting caller
            outcome = exc
        with lock:
            state["outcome"] = outcome
            abandoned = state["abandoned"]
        if abandoned and response is not None:
            response.close()
        finished.set()

    threading.Thread(
        target=contextvars.copy_context().run,
        args=(exchange,),
        name="mainsequence-request-within-budget",
        daemon=True,
    ).start()
    try:
        finished.wait(budget.remaining)
    finally:
        with lock:
            outcome = state["outcome"]
            if outcome is None:
                state["abandoned"] = True
            started = state["response"]
        if outcome is None and started is not None:
            # Wakes a read that is still waiting for bytes.
            with suppress(OSError, RuntimeError, ValueError):
                started.raw.shutdown()
    if outcome is None:
        raise requests.Timeout("The SDK request did not finish within its total timeout budget.")
    if isinstance(outcome, BaseException):
        raise outcome
    return outcome


class DeadlineHTTPAdapter(HTTPAdapter):
    def __init__(self, *, retries, backoff_factor):
        if not isinstance(retries, int) or retries < 0:
            raise ValueError("retries must be a non-negative integer.")
        if not math.isfinite(backoff_factor) or backoff_factor < 0:
            raise ValueError("backoff_factor must be non-negative and finite.")
        # urllib3 must never add a second retry loop or resend a write on connect failure.
        super().__init__(
            max_retries=Retry(
                total=0,
                connect=0,
                read=False,
                status=0,
                other=0,
                allowed_methods=DEFAULT_ALLOWED_METHODS,
            )
        )
        self.retries = retries
        self.backoff_factor = backoff_factor

    def send(self, request, stream=False, timeout=None, verify=True, cert=None, proxies=None):
        budget = RequestBudget(timeout)
        parent = _ACTIVE_BUDGET.get()
        if parent is not None:
            budget.deadline = min(budget.deadline, parent.deadline)
        retryable = request.method in DEFAULT_ALLOWED_METHODS
        for attempt in range(self.retries + 1):
            response = None
            error = None
            try:
                response = super().send(
                    request,
                    stream=stream,
                    timeout=budget.timeout(),
                    verify=verify,
                    cert=cert,
                    proxies=proxies,
                )
                if not stream:
                    # Read before deciding to retry, so body failures share the same budget.
                    _ = response.content
                if not retryable or response.status_code not in DEFAULT_STATUS_FORCELIST:
                    return response
            except requests.exceptions.SSLError:
                raise
            except (
                requests.ConnectionError,
                requests.Timeout,
                requests.exceptions.ChunkedEncodingError,
            ) as exc:
                error = exc

            delay = min(self.backoff_factor * 2**attempt, Retry.DEFAULT_BACKOFF_MAX)
            if error is None:
                try:
                    retry_after = self.max_retries.get_retry_after(response)
                except InvalidHeader:
                    retry_after = None
                if retry_after is not None:
                    delay = max(delay, retry_after)

            if not retryable or attempt == self.retries or delay >= budget.remaining:
                if error is not None:
                    if response is not None:
                        response.close()
                    raise error
                return response
            if response is not None:
                response.close()
            time.sleep(delay)

        raise AssertionError("Unreachable retry state")
