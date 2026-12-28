"""install_request_identity also puts the platform's runtime layers around the application (ADR 0043).

The health answer, the CORS headers, the WebSocket check and the request log
come from the same line clients already write, in hosted and in local mode.
"""

import pytest
from fastapi import FastAPI, WebSocket
from fastapi.testclient import TestClient
from starlette.middleware.cors import CORSMiddleware
from starlette.responses import JSONResponse, PlainTextResponse
from starlette.testclient import WebSocketDenialResponse

import tests.test_fastapi_request_identity as identity_tests
from mainsequence.client import User
from mainsequence.client.models_user import RequestUserIdentity
from mainsequence.server.caller_assertions import ASSERTION_HEADER
from mainsequence.server.fastapi import install_request_identity
from tests._support import platform_runtime_settings

USER, RELEASE = identity_tests.USER, identity_tests.RELEASE
clean_environment = identity_tests.clean_environment
signed = identity_tests.signed

ALLOWED = "https://app.example.test"
OTHER_ORIGIN = "https://elsewhere.example.test"
HEALTH = "/ms-health-deployment"


@pytest.fixture(autouse=True)
def no_platform_settings(monkeypatch):
    for name in platform_runtime_settings():
        monkeypatch.delenv(name, raising=False)


@pytest.fixture
def hosted(signed, monkeypatch):
    """A hosted application's environment, as the platform sets it."""
    monkeypatch.setenv("APP_NAME", RELEASE)
    for name, value in platform_runtime_settings(ALLOWED).items():
        monkeypatch.setenv(name, value)
    token, _, _ = signed
    return {ASSERTION_HEADER: token()}


def _application():
    app = FastAPI()

    @app.get("/me")
    def me():
        return {"uid": User.get_logged_user().uid}

    @app.websocket("/ws")
    async def ws(websocket: WebSocket):
        await websocket.accept()
        await websocket.send_json({"uid": User.get_logged_user().uid})
        await websocket.close()

    install_request_identity(app)
    return app


class _Blocking:
    """A client middleware that refuses every HTTP request it sees."""

    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] == "http":
            await PlainTextResponse("blocked", status_code=403)(scope, receive, send)
            return
        await self.app(scope, receive, send)


def test_the_health_path_answers_ready_after_startup(hosted):
    app = _application()

    # Before the lifespan has started, the deployment is not ready.
    before = TestClient(app).get(HEALTH)
    with TestClient(app) as client:
        ready = client.get(HEALTH)

    assert (before.status_code, before.json()) == (503, {"status": "not_ready"})
    assert (ready.status_code, ready.json()) == (200, {"status": "ready"})
    assert ready.headers["cache-control"] == "no-store"


def test_cors_header_only_for_an_allowed_origin(hosted):
    with TestClient(_application()) as client:
        allowed = client.get("/me", headers={**hosted, "Origin": ALLOWED})
        other = client.get("/me", headers={**hosted, "Origin": OTHER_ORIGIN})
        preflight = client.options(
            "/me", headers={"Origin": ALLOWED, "Access-Control-Request-Method": "GET"}
        )

    assert allowed.json() == {"uid": USER}
    assert allowed.headers["access-control-allow-origin"] == ALLOWED
    assert other.json() == {"uid": USER}
    assert "access-control-allow-origin" not in other.headers
    assert preflight.status_code == 200
    assert preflight.headers["access-control-allow-origin"] == ALLOWED


def test_a_websocket_handshake_from_another_origin_is_refused(hosted):
    with TestClient(_application()) as client:
        with client.websocket_connect(
            "/ws", headers={"Origin": ALLOWED, "X-User-UID": USER}
        ) as connection:
            assert connection.receive_json() == {"uid": USER}
        with pytest.raises(WebSocketDenialResponse) as refused:
            with client.websocket_connect(
                "/ws", headers={"Origin": OTHER_ORIGIN, "X-User-UID": USER}
            ):
                pass

    # Refused at the handshake with an HTTP answer, before the application.
    assert refused.value.status_code == 403


def test_a_request_writes_one_request_log_line(hosted, runtime_log):
    with TestClient(_application()) as client:
        client.get("/me", headers={**hosted, "X-Request-ID": "request-1"})

    [line] = [line for line in runtime_log if line["event"].startswith("http.request.")]
    assert line["event"] == "http.request.completed"
    assert (line["request_id"], line["route"], line["status_code"]) == ("request-1", "/me", 200)
    # The caller the SDK verified is on the line; its assertion is not.
    assert (line["auth_outcome"], line["user_uid"]) == ("authenticated", USER)
    assert hosted[ASSERTION_HEADER] not in str(runtime_log)


def test_a_middleware_added_after_the_call_does_not_hide_the_health_answer(hosted, runtime_log):
    app = _application()
    app.add_middleware(_Blocking)

    with TestClient(app) as client:
        health = client.get(HEALTH)
        blocked = client.get("/me", headers={**hosted, "Origin": ALLOWED})

    assert (health.status_code, health.json()) == (200, {"status": "ready"})
    assert blocked.status_code == 403
    # The application's own refusal still carries CORS and is logged.
    assert blocked.headers["access-control-allow-origin"] == ALLOWED
    assert [line["status_code"] for line in runtime_log if line["event"].startswith("http.")] == [
        403
    ]


def test_local_mode_without_platform_settings_installs_and_serves(monkeypatch, runtime_log):
    monkeypatch.setattr(
        "mainsequence.server.fastapi._local_user", lambda *args: RequestUserIdentity(uid=USER)
    )
    app = _application()

    with TestClient(app) as client:
        health = client.get(HEALTH)
        me = client.get("/me", headers={"Authorization": "Bearer t", "Origin": OTHER_ORIGIN})
        with client.websocket_connect(
            "/ws", headers={"Origin": OTHER_ORIGIN, "X-User-UID": USER}
        ) as connection:
            socket = connection.receive_json()

    assert app.state.mainsequence_request_identity["mode"] == "local"
    assert (health.status_code, health.json()) == (200, {"status": "ready"})
    assert me.json() == {"uid": USER}
    # No allowed origins are set here: no CORS header, no WebSocket origin check.
    assert "access-control-allow-origin" not in me.headers
    assert socket == {"uid": USER}
    assert [line["route"] for line in runtime_log if line["event"] == "http.request.completed"] == [
        "/me"
    ]


def test_a_local_browser_origin_alone_gets_cors(monkeypatch):
    monkeypatch.setattr(
        "mainsequence.server.fastapi._local_user", lambda *args: RequestUserIdentity(uid=USER)
    )
    local_origin = "http://localhost:3000"
    # Only the allowed origins, none of the five WebSocket settings.
    monkeypatch.setenv("FASTAPI_CORS_ALLOW_ORIGINS", local_origin)

    with TestClient(_application()) as client:
        allowed = client.get("/me", headers={"Authorization": "Bearer t", "Origin": local_origin})
        other = client.get("/me", headers={"Authorization": "Bearer t", "Origin": OTHER_ORIGIN})

    assert allowed.json() == other.json() == {"uid": USER}
    assert allowed.headers["access-control-allow-origin"] == local_origin
    assert "access-control-allow-origin" not in other.headers


def test_a_hosted_application_without_the_platform_settings_installs(signed, monkeypatch):
    """Only the hosted markers, as an application's own tests set them."""
    monkeypatch.setenv("APP_NAME", RELEASE)
    token, _, _ = signed
    proof = {ASSERTION_HEADER: token()}

    with TestClient(_application()) as client:
        health = client.get(HEALTH)
        answer = client.get("/me", headers={**proof, "Origin": ALLOWED})
        # No origin is allowed, so every browser WebSocket is refused.
        with pytest.raises(WebSocketDenialResponse) as refused:
            with client.websocket_connect("/ws", headers={**proof, "Origin": ALLOWED}):
                pass

    assert health.status_code == 200
    assert answer.json() == {"uid": USER}
    assert "access-control-allow-origin" not in answer.headers
    assert refused.value.status_code == 403


def test_an_invalid_platform_setting_fails_at_install(signed, monkeypatch):
    monkeypatch.setenv("APP_NAME", RELEASE)
    monkeypatch.setenv("FASTAPI_CORS_ALLOW_ORIGINS", "*")
    app = FastAPI()

    with pytest.raises(RuntimeError, match="FASTAPI_CORS_ALLOW_ORIGINS"):
        install_request_identity(app)
    # Nothing was installed: the call can be repeated once the settings are there.
    assert getattr(app.state, "mainsequence_request_identity", None) is None
    assert app.user_middleware == []


def test_an_application_the_old_launcher_still_wraps_keeps_working(hosted):
    """The launcher reads the declaration, adds middlewares, and answers health outside."""
    app = _application()

    # What the launcher does after importing the application.
    assert app.state.mainsequence_request_identity["installed"] is True
    assert app.middleware_stack is None
    app.add_middleware(
        CORSMiddleware, allow_origins=[ALLOWED], allow_methods=["*"], allow_headers=["*"]
    )

    async def launcher(scope, receive, send):
        if scope["type"] == "http" and scope["path"] == HEALTH:
            await JSONResponse({"status": "ready", "by": "launcher"})(scope, receive, send)
            return
        await app(scope, receive, send)

    with TestClient(launcher) as client:
        health = client.get(HEALTH)
        me = client.get("/me", headers={**hosted, "Origin": ALLOWED})

    assert health.json() == {"status": "ready", "by": "launcher"}
    assert me.json() == {"uid": USER}
    assert me.headers.get_list("access-control-allow-origin") == [ALLOWED]
