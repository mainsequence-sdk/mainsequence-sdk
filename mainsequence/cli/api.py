"""
mainsequence.cli.api
====================

HTTP API wrapper for MainSequence CLI.

This module is intentionally aligned with the VS Code extension implementation:
- Browser-based code exchange + refresh
- authed() retries after refresh on 401
- CodeRepository helpers: list repositories, get env text, deploy key

Any behavioral differences vs the VS Code extension should be considered bugs.
"""

from __future__ import annotations

import hashlib
import importlib
import importlib.metadata
import json
import os
import re
import shlex
import time
import uuid
from typing import Any
from urllib.parse import urlencode

import requests

from ..code_repository_skills import (
    PLATFORM_ONTOLOGY_URI,
    PLATFORM_SKILL_URI_PREFIX,
    CodeRepositorySkillAssemblyError,
    PlatformCodeRepositorySkillCatalog,
    parse_platform_code_repository_skill_catalog,
    parse_platform_code_repository_skill_declarations,
    validate_platform_code_repository_skill_membership,
)
from .config import (
    backend_url,
    clear_runtime_access_cache,
    get_runtime_access_cache,
    get_tokens,
    save_runtime_access_cache,
    save_tokens,
    saved_username_for,
    token_expiry,
)

# An access token handed to another program must outlive the request it is for.
ACCESS_TOKEN_MIN_VALIDITY_SECONDS = 60

AUTH_PATHS = {
    "authorize": "/auth/cli/authorize/",
    "cli_token": "/auth/cli/token/",
    "cli_revoke": "/auth/cli/revoke/",
    "refresh": "/auth/jwt-token/token/refresh/",
    "logout": "/auth/jwt-token/logout/",
    "mcp_cli_handoff_start": "/auth/mcp/cli-handoff/start/",
}
CLI_BROWSER_CLIENT_ID = "mainsequence-cli"
MCP_RESOURCE_PATH = "/mcp"
MCP_PROTOCOL_VERSION = "2025-11-25"
MCP_CLIENT_NAME = "mainsequence-cli"
MCP_MAX_RESOURCE_PAGES = 100


class _CliSession(requests.Session):
    """The CLI's HTTP session.

    A request sent without its own timeout gets the SDK's default request
    budget: 5 s to connect, 120 s to read and 125 s in total, inside any budget
    that is already running.
    """

    def request(self, method, url, **kwargs):
        if kwargs.get("timeout") is not None:
            return super().request(method, url, **kwargs)
        # The CLI imports the SDK client on its first request, not when it starts.
        from mainsequence._transport import DEFAULT_TIMEOUT, request_budget

        with request_budget(DEFAULT_TIMEOUT) as budget:
            kwargs["timeout"] = budget.timeout()
            return super().request(method, url, **kwargs)


S = _CliSession()
S.headers.update({"Content-Type": "application/json"})


class ApiError(RuntimeError):
    """Base error for API failures."""


class NotLoggedIn(ApiError):
    """Raised when auth is missing/expired and refresh fails."""


def _full(path: str) -> str:
    """Return fully-qualified URL for a backend-relative path."""
    p = "/" + path.lstrip("/")
    return backend_url() + p


def _normalize_api_path(p: str) -> str:
    """
    Only allow calls to known API namespaces to avoid accidental SSRF/path misuse.

    Allowed prefixes:
        /api/v1, /auth
    """
    p = "/" + (p or "").lstrip("/")
    if not re.match(r"^/(?:api/v1|auth)(?:/|\Z)", p):
        raise ApiError("Only /api/v1/* and /auth/* are allowed")
    return p


def _access_token() -> str | None:
    """Return access token from session environment."""
    tok = get_tokens()
    return tok.get("access")


def _refresh_token() -> str | None:
    """Return refresh token from session environment."""
    tok = get_tokens()
    return tok.get("refresh")


def _set_client_utils_endpoint(client_utils, endpoint: str) -> None:
    """
    Update client utils endpoint globals for in-process SDK operations.

    Keep a defensive fallback for lightweight test doubles that do not implement
    the full helper surface.
    """
    if hasattr(client_utils, "set_mainsequence_endpoint"):
        client_utils.set_mainsequence_endpoint(endpoint)
        return

    normalized = endpoint.rstrip("/")
    client_utils.MAINSEQUENCE_ENDPOINT = normalized
    client_utils.API_ENDPOINT = f"{normalized}/api/v1"
    client_utils.AUTH_ENDPOINT = normalized


def build_cli_authorize_url(
    *,
    redirect_uri: str,
    state: str,
    code_challenge: str,
    client_id: str = CLI_BROWSER_CLIENT_ID,
) -> str:
    """
    Build the browser authorization URL for CLI OAuth-style login.
    """
    params = {
        "client_id": client_id,
        "response_type": "code",
        "state": state,
        "redirect_uri": redirect_uri,
        "code_challenge": code_challenge,
        "code_challenge_method": "S256",
    }
    return f"{_full(AUTH_PATHS['authorize'])}?{urlencode(params)}"


def exchange_cli_authorization_code(
    *,
    code: str,
    code_verifier: str,
    redirect_uri: str,
    client_id: str = CLI_BROWSER_CLIENT_ID,
) -> dict:
    """
    Exchange a browser login authorization code for access/refresh JWT tokens.
    """
    payload = {
        "client_id": client_id,
        "code": code,
        "code_verifier": code_verifier,
        "redirect_uri": redirect_uri,
    }
    r = S.post(_full(AUTH_PATHS["cli_token"]), data=json.dumps(payload))
    try:
        data = r.json()
    except Exception:
        data = {}

    if not r.ok:
        msg = data.get("detail") or data.get("message") or r.text
        raise ApiError(f"{msg}")

    access = data.get("access") or data.get("token") or data.get("jwt") or data.get("access_token")
    refresh = data.get("refresh") or data.get("refresh_token")
    if not access or not refresh:
        raise ApiError("Server did not return expected tokens.")

    return {
        "backend": backend_url(),
        "access": str(access),
        "refresh": str(refresh),
    }


def start_mcp_cli_handoff(
    *,
    state: str,
    code_challenge: str,
) -> dict:
    """Create a backend-owned CLI login handoff for an MCP agent."""
    payload = {
        "state": state,
        "code_challenge": code_challenge,
        "code_challenge_method": "S256",
    }
    response = S.post(
        _full(AUTH_PATHS["mcp_cli_handoff_start"]),
        data=json.dumps(payload),
    )
    try:
        data = response.json()
    except Exception:
        data = {}
    if not response.ok:
        message = data.get("detail") or data.get("message") or response.text
        raise ApiError(str(message or "Could not create MCP CLI login handoff."))

    required = ("handoff_uid", "redirect_uri", "expires_at", "mcp_tool", "mcp_arguments")
    if not all(data.get(field_name) for field_name in required):
        raise ApiError("Server returned an incomplete MCP CLI login handoff.")
    return data


def poll_mcp_cli_handoff(
    *,
    redirect_uri: str,
    handoff_uid: str,
    state: str,
    code_verifier: str,
) -> dict | None:
    """Poll the exact backend-issued callback and exchange an approved grant."""
    response = S.post(
        redirect_uri,
        data=json.dumps(
            {
                "handoff_uid": handoff_uid,
                "state": state,
                "code_verifier": code_verifier,
            }
        ),
    )
    try:
        data = response.json()
    except Exception:
        data = {}
    if response.status_code == 202:
        return None
    if not response.ok:
        message = data.get("detail") or data.get("message") or response.text
        raise ApiError(str(message or "MCP CLI login handoff failed."))

    access = data.get("access") or data.get("access_token")
    refresh = data.get("refresh") or data.get("refresh_token")
    if not access or not refresh:
        raise ApiError("Server did not return expected CLI login tokens.")
    return {
        "backend": backend_url(),
        "access": str(access),
        "refresh": str(refresh),
        "user": data.get("user"),
    }


def logout_jwt_session() -> bool:
    """
    Attempt backend-side JWT logout for the current authenticated CLI session.

    Returns:
        bool: True when backend logout returns success, False otherwise.
    """
    access = _access_token()
    refresh = _refresh_token()
    if not access:
        return False

    payload = {"refresh": refresh} if refresh else {}
    headers = {"Authorization": f"Bearer {access}"}

    for _ in range(2):
        try:
            r = S.post(_full(AUTH_PATHS["logout"]), headers=headers, data=json.dumps(payload))
        except Exception:
            return False

        if r.status_code != 401:
            return bool(r.ok)

        try:
            access = refresh_access()
        except NotLoggedIn:
            return False
        headers = {"Authorization": f"Bearer {access}"}

    return False


def logout_cli_session() -> dict[str, Any]:
    """
    Revoke the current tracked CLI login session when possible.

    Behavior:
    - If a CLI browser-login refresh token exists, call `/auth/cli/revoke/`.
    - If the backend does not support that endpoint (`404`), fall back to
      `/auth/jwt-token/logout/` when an access token is still available.
    - If no refresh token exists, do not attempt backend revoke. This covers
      runtime credential mode and any local-only access-token state.

    Returns a status dict with:
    - `attempted`: whether backend revoke/logout was attempted
    - `revoked`: whether backend-side logout completed
    - `method`: `cli_revoke`, `jwt_logout_fallback`, `local_only`, or `error`
    - `detail`: best-effort human-readable detail
    """
    access = (_access_token() or "").strip()
    refresh = (_refresh_token() or "").strip()

    if not refresh:
        return {
            "attempted": False,
            "revoked": False,
            "method": "local_only",
            "detail": "No CLI browser-login refresh token available.",
        }

    payload = {"refresh": refresh}
    try:
        response = S.post(_full(AUTH_PATHS["cli_revoke"]), data=json.dumps(payload))
    except Exception as exc:
        return {
            "attempted": True,
            "revoked": False,
            "method": "error",
            "detail": str(exc),
        }

    try:
        data = response.json()
    except Exception:
        data = {}

    detail = ""
    if isinstance(data, dict):
        detail = str(data.get("detail") or data.get("message") or "").strip()
    if not detail:
        detail = response.text.strip()

    if response.status_code == 200:
        return {
            "attempted": True,
            "revoked": True,
            "method": "cli_revoke",
            "detail": detail or "CLI refresh token revoked.",
        }

    if response.status_code == 404:
        if access and logout_jwt_session():
            return {
                "attempted": True,
                "revoked": True,
                "method": "jwt_logout_fallback",
                "detail": "CLI revoke endpoint unavailable; used JWT logout fallback.",
            }
        return {
            "attempted": True,
            "revoked": False,
            "method": "error",
            "detail": detail or "CLI revoke endpoint unavailable.",
        }

    return {
        "attempted": True,
        "revoked": False,
        "method": "error",
        "detail": detail or f"CLI revoke failed with status {response.status_code}.",
    }


def refresh_access() -> str:
    """
    Use refresh token to obtain a new access token and update session env.

    Raises:
        NotLoggedIn: if refresh is missing or refresh fails
    """
    refresh = _refresh_token()
    runtime_mode = (
        os.environ.get("MAINSEQUENCE_AUTH_MODE") or ""
    ).strip().lower() == "runtime_credential"

    if not refresh and runtime_mode:
        try:
            from mainsequence.client.utils import RuntimeCredentialAuthProvider
        except Exception as exc:
            raise NotLoggedIn(f"Runtime credential auth is unavailable: {exc}") from exc

        token_url = f"{backend_url().rstrip('/')}/api/v1/runtime-credentials/token/"
        try:
            RuntimeCredentialAuthProvider(token_url=token_url).refresh(force=True)
        except Exception as exc:
            raise NotLoggedIn(f"Runtime credential exchange failed: {exc}") from exc

        access = (os.environ.get("MAINSEQUENCE_ACCESS_TOKEN") or "").strip()
        if not access:
            raise NotLoggedIn(
                "Runtime credential exchange did not produce MAINSEQUENCE_ACCESS_TOKEN."
            )

        tokens = get_tokens()
        save_tokens(tokens.get("username") or "", access, "")
        return access

    if not refresh:
        raise NotLoggedIn("Not logged in. Run `mainsequence login`.")

    r = S.post(_full(AUTH_PATHS["refresh"]), data=json.dumps({"refresh": refresh}))
    data = r.json() if r.headers.get("content-type", "").startswith("application/json") else {}
    if not r.ok:
        raise NotLoggedIn(data.get("detail") or "Token refresh failed.")

    access = data.get("access")
    if not access:
        raise NotLoggedIn("Refresh succeeded but no access token returned.")

    new_refresh = data.get("refresh") or refresh
    tokens = get_tokens()
    # The renewed session is the one `refresh` belongs to, so it keeps its user name.
    save_tokens(tokens.get("username") or saved_username_for(refresh), access, new_refresh)
    return access


def current_access_token(
    *, min_validity_seconds: int = ACCESS_TOKEN_MIN_VALIDITY_SECONDS
) -> tuple[str, int | None]:
    """
    Return an access token for the current session, and its expiry in epoch seconds.

    The session's token is returned while it stays valid for `min_validity_seconds`;
    otherwise it is renewed first, through the refresh token or, in runtime
    credential mode, through a new exchange. The expiry is None when the token
    carries none.

    Raises:
        NotLoggedIn: when there is no session or it cannot be renewed.
    """
    access = (_access_token() or "").strip()
    expiry = token_expiry(access)
    if not access or (expiry is not None and expiry <= time.time() + min_validity_seconds):
        access = refresh_access()
        expiry = token_expiry(access)
    return access, expiry


def authed(method: str, api_path: str, body: dict | None = None) -> requests.Response:
    """
    Perform an authenticated request with automatic refresh on 401.

    Args:
        method: HTTP method string
        api_path: backend path (must be in allowed namespaces)
        body: JSON body (for non-GET/HEAD)

    Returns:
        requests.Response

    Raises:
        NotLoggedIn: if auth fails even after refresh
    """
    api_path = _normalize_api_path(api_path)
    access = _access_token()
    if not access:
        access = refresh_access()

    headers = {"Authorization": f"Bearer {access}"}
    r = S.request(
        method.upper(),
        _full(api_path),
        headers=headers,
        data=None if method.upper() in {"GET", "HEAD"} else json.dumps(body or {}),
    )
    if r.status_code == 401:
        access = refresh_access()
        headers = {"Authorization": f"Bearer {access}"}
        r = S.request(
            method.upper(),
            _full(api_path),
            headers=headers,
            data=None if method.upper() in {"GET", "HEAD"} else json.dumps(body or {}),
        )
    if r.status_code == 401:
        raise NotLoggedIn("Not logged in.")
    return r


def _mcp_json_rpc(
    method: str,
    params: dict[str, Any],
    *,
    request_id: int,
    protocol_version: str | None = None,
) -> dict[str, Any]:
    """Send one authenticated stateless MCP JSON-RPC request.

    The request, a token renewal after ``401`` and the resend share the SDK's
    default request budget: 5 s to connect, 120 s to read, 125 s in total.
    """
    # The CLI imports the SDK client only where it needs it.
    from mainsequence._transport import DEFAULT_TIMEOUT, request_budget

    payload = {
        "jsonrpc": "2.0",
        "id": request_id,
        "method": method,
        "params": params,
    }

    with request_budget(DEFAULT_TIMEOUT) as budget:

        def _send(token: str) -> requests.Response:
            headers = {
                "Authorization": f"Bearer {token}",
                "Content-Type": "application/json",
                "Accept": "application/json",
            }
            if protocol_version is not None:
                headers["MCP-Protocol-Version"] = protocol_version
            return S.request(
                "POST",
                _full(MCP_RESOURCE_PATH),
                headers=headers,
                data=json.dumps(payload),
                timeout=budget.timeout(),
            )

        try:
            access = _access_token()
            if not access:
                access = refresh_access()
            response = _send(access)
            if response.status_code == 401:
                response = _send(refresh_access())
        except requests.Timeout as exc:
            raise ApiError(
                f"MCP {method} request timed out: the platform did not answer within "
                "the request's timeout budget."
            ) from exc
    if response.status_code == 401:
        raise NotLoggedIn("Not logged in.")
    if not response.ok:
        raise ApiError(f"MCP {method} request failed ({response.status_code}).")
    if not response.headers.get("content-type", "").startswith("application/json"):
        raise ApiError(f"MCP {method} response was not JSON.")
    try:
        response_payload = response.json()
    except Exception as exc:
        raise ApiError(f"MCP {method} response was not valid JSON.") from exc
    if not isinstance(response_payload, dict):
        raise ApiError(f"MCP {method} response must be an object.")
    if response_payload.get("jsonrpc") != "2.0":
        raise ApiError(f"MCP {method} response has an invalid JSON-RPC version.")
    if response_payload.get("id") != request_id:
        raise ApiError(f"MCP {method} response id does not match the request.")

    error_payload = response_payload.get("error")
    if error_payload is not None:
        if isinstance(error_payload, dict):
            code = error_payload.get("code")
            message = error_payload.get("message") or "Unknown MCP error."
            raise ApiError(f"MCP {method} failed with error {code}: {message}")
        raise ApiError(f"MCP {method} returned an invalid error object.")

    result = response_payload.get("result")
    if not isinstance(result, dict):
        raise ApiError(f"MCP {method} response result must be an object.")
    return result


# ---------- Helper APIs (parity with VS Code extension) ----------


def safe_slug(s: str) -> str:
    """Return a filesystem-safe slug (max 64 chars)."""
    x = re.sub(r"[^a-z0-9-_]+", "-", (s or "code-repository").lower()).strip("-")
    return x[:64] or "code-repository"


def repo_name_from_git_url(url: str | None) -> str | None:
    """Extract a repo name from a git URL and normalize it for filesystem use."""
    if not url:
        return None
    s = re.sub(r"[?#].*$", "", url.strip())
    last = s.split("/")[-1] if "/" in s else s
    if last.lower().endswith(".git"):
        last = last[:-4]
    return re.sub(r"[^A-Za-z0-9._-]+", "-", last)


def deep_find_repo_url(extra) -> str | None:
    """Recursively scan a dict for plausible git SSH URLs."""
    if not isinstance(extra, dict):
        return None
    cand = ["ssh_url", "git_ssh_url", "repo_ssh_url", "git_url", "repo_url", "repository", "url"]
    for k in cand:
        v = extra.get(k)
        if isinstance(v, str) and (v.startswith("git@") or re.search(r"\.git($|\?)", v)):
            return v
        if isinstance(v, dict):
            for vv in v.values():
                if isinstance(vv, str) and (vv.startswith("git@") or re.search(r"\.git($|\?)", vv)):
                    return vv
    for v in extra.values():
        if isinstance(v, dict):
            found = deep_find_repo_url(v)
            if found:
                return found
    return None


def _format_env_value(value: Any) -> str:
    """
    Format arbitrary env values into strings, matching the VS Code extension behavior.
    """
    if value is None:
        return ""
    if isinstance(value, str):
        return value
    if isinstance(value, (int, float, bool)):
        return str(value)
    try:
        return json.dumps(value)
    except Exception:
        return str(value)


def _sdk_object_to_dict(obj: Any) -> dict[str, Any]:
    def _strip_client_metadata(value: Any) -> Any:
        if isinstance(value, dict):
            return {
                key: _strip_client_metadata(item)
                for key, item in value.items()
                if key != "orm_class"
            }
        if isinstance(value, list):
            return [_strip_client_metadata(item) for item in value]
        if isinstance(value, tuple):
            return [_strip_client_metadata(item) for item in value]
        return value

    if isinstance(obj, dict):
        return _strip_client_metadata(dict(obj))
    if hasattr(obj, "model_dump"):
        return _strip_client_metadata(obj.model_dump(mode="json"))
    if hasattr(obj, "uid"):
        return {"uid": getattr(obj, "uid", None)}
    return {"id": getattr(obj, "id", None)}


def _run_sdk_model_operation(
    *,
    module_name: str,
    class_name: str,
    operation,
):
    tokens = get_tokens()
    access = (tokens.get("access") or "").strip()
    refresh = (tokens.get("refresh") or "").strip()
    if not access:
        raise NotLoggedIn("Not logged in.")

    endpoint = backend_url().rstrip("/")
    root_url = f"{endpoint}/api/v1"

    old_env = {
        "MAINSEQUENCE_AUTH_MODE": os.environ.get("MAINSEQUENCE_AUTH_MODE"),
        "MAINSEQUENCE_ACCESS_TOKEN": os.environ.get("MAINSEQUENCE_ACCESS_TOKEN"),
        "MAINSEQUENCE_REFRESH_TOKEN": os.environ.get("MAINSEQUENCE_REFRESH_TOKEN"),
        "MAINSEQUENCE_ENDPOINT": os.environ.get("MAINSEQUENCE_ENDPOINT"),
    }

    client_utils = None
    old_provider = None
    old_base_root_url = None
    client_model = None
    old_model_root_url = None

    try:
        os.environ["MAINSEQUENCE_AUTH_MODE"] = "jwt"
        os.environ["MAINSEQUENCE_ACCESS_TOKEN"] = access
        if refresh:
            os.environ["MAINSEQUENCE_REFRESH_TOKEN"] = refresh
        else:
            os.environ.pop("MAINSEQUENCE_REFRESH_TOKEN", None)
        os.environ["MAINSEQUENCE_ENDPOINT"] = endpoint
        from mainsequence.client import utils as _client_utils
        from mainsequence.client.base import BaseObjectOrm

        module = importlib.import_module(module_name)
        client_model = getattr(module, class_name)

        client_utils = _client_utils
        old_provider = getattr(client_utils.loaders, "provider", None)
        old_base_root_url = BaseObjectOrm.ROOT_URL
        old_model_root_url = getattr(client_model, "ROOT_URL", None)

        _set_client_utils_endpoint(client_utils, endpoint)
        client_utils.loaders.use_jwt(access=access, refresh=refresh or None)

        BaseObjectOrm.ROOT_URL = root_url
        client_model.ROOT_URL = root_url

        return operation(client_model)

    except Exception as e:
        err_name = type(e).__name__
        if err_name in {"AuthenticationError", "PermissionDeniedError"}:
            raise NotLoggedIn(str(e) or "Not logged in.") from e
        raise
    finally:
        if client_utils is not None:
            try:
                client_utils.loaders.provider = old_provider
            except Exception:
                pass
        if old_base_root_url is not None:
            try:
                from mainsequence.client.base import BaseObjectOrm

                BaseObjectOrm.ROOT_URL = old_base_root_url
            except Exception:
                pass
        if client_model is not None and old_model_root_url is not None:
            try:
                client_model.ROOT_URL = old_model_root_url
            except Exception:
                pass

        for k, v in old_env.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v


def _as_cli_error(exc: Exception) -> ApiError:
    """
    Turn an exception from the SDK client into the CLI's `ApiError`, keeping its message.

    The command that called the helper names the operation that failed, so the
    message gets no prefix here: a prefix in both places printed it twice.
    """
    return ApiError(str(exc) or type(exc).__name__)


def get_current_user_profile() -> dict:
    """
    Return current user profile (username + organization name) via the canonical user-details endpoint.

    Returns:
        dict: {"username": "...", "organization": "..."} or {}
    """
    details = authed("GET", "/api/v1/users/me/")
    payload = details.json() if details.ok else {}
    user = payload.get("user") if isinstance(payload, dict) else {}
    if not isinstance(user, dict):
        user = {}
    organization = user.get("organization") if isinstance(user, dict) else {}
    if not isinstance(organization, dict):
        organization = {}
    payload_organization = payload.get("organization") if isinstance(payload, dict) else {}
    if not isinstance(payload_organization, dict):
        payload_organization = {}
    org_name = (
        organization.get("name")
        or payload_organization.get("name")
        or payload.get("organization_name")
        or payload.get("organization")
        or ""
    )
    return {
        "username": user.get("username") or payload.get("username") or "",
        "organization": org_name,
    }


def get_logged_user_details() -> dict[str, Any]:
    """
    Return the authenticated user through the canonical standalone SDK method.

    CLI sessions are not request-bound application contexts. Configure the SDK's
    JWT provider and let `User.get_authenticated_user_details()` resolve identity
    directly from `/api/v1/users/me/`.
    """
    tokens = get_tokens()
    access = (tokens.get("access") or "").strip()
    refresh = (tokens.get("refresh") or "").strip()
    if not access:
        raise NotLoggedIn("Not logged in.")

    endpoint = backend_url().rstrip("/")
    root_url = f"{endpoint}/api/v1"

    old_env = {
        "MAINSEQUENCE_AUTH_MODE": os.environ.get("MAINSEQUENCE_AUTH_MODE"),
        "MAINSEQUENCE_ACCESS_TOKEN": os.environ.get("MAINSEQUENCE_ACCESS_TOKEN"),
        "MAINSEQUENCE_REFRESH_TOKEN": os.environ.get("MAINSEQUENCE_REFRESH_TOKEN"),
        "MAINSEQUENCE_ENDPOINT": os.environ.get("MAINSEQUENCE_ENDPOINT"),
    }

    client_utils = None
    old_provider = None
    old_base_root_url = None
    old_user_root_url = None

    try:
        os.environ["MAINSEQUENCE_AUTH_MODE"] = "jwt"
        os.environ["MAINSEQUENCE_ACCESS_TOKEN"] = access
        if refresh:
            os.environ["MAINSEQUENCE_REFRESH_TOKEN"] = refresh
        else:
            os.environ.pop("MAINSEQUENCE_REFRESH_TOKEN", None)
        os.environ["MAINSEQUENCE_ENDPOINT"] = endpoint

        from mainsequence.client import utils as _client_utils
        from mainsequence.client.base import BaseObjectOrm
        from mainsequence.client.models_user import (
            User as ClientUser,
        )

        client_utils = _client_utils
        old_provider = getattr(client_utils.loaders, "provider", None)
        old_base_root_url = BaseObjectOrm.ROOT_URL
        old_user_root_url = getattr(ClientUser, "ROOT_URL", None)

        _set_client_utils_endpoint(client_utils, endpoint)
        client_utils.loaders.use_jwt(access=access, refresh=refresh or None)

        BaseObjectOrm.ROOT_URL = root_url
        ClientUser.ROOT_URL = root_url

        user = ClientUser.get_authenticated_user_details()
        if isinstance(user, dict):
            user.pop("id", None)
            organization = user.get("organization")
            if isinstance(organization, dict):
                organization.pop("id", None)
            return user
        if hasattr(user, "model_dump"):
            payload = user.model_dump(mode="json")
            payload.pop("id", None)
            organization = payload.get("organization")
            if isinstance(organization, dict):
                organization.pop("id", None)
            return payload
        return {"uid": getattr(user, "uid", None)}

    except Exception as e:
        err_name = type(e).__name__
        if err_name in {"AuthenticationError", "PermissionDeniedError"}:
            raise NotLoggedIn(str(e) or "Not logged in.") from e
        raise ApiError(f"Current user fetch failed: {e}") from e
    finally:
        if client_utils is not None:
            try:
                client_utils.loaders.provider = old_provider
            except Exception:
                pass
        if old_base_root_url is not None:
            try:
                from mainsequence.client.base import BaseObjectOrm

                BaseObjectOrm.ROOT_URL = old_base_root_url
            except Exception:
                pass
        if old_user_root_url is not None:
            try:
                from mainsequence.client.models_user import User as ClientUser

                ClientUser.ROOT_URL = old_user_root_url
            except Exception:
                pass

        for k, v in old_env.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v


def get_code_repositories() -> list[dict]:
    """
    List CodeRepositories visible to the current user.

    Returns:
        list[dict]: CodeRepository objects (API-dependent shape)

    Raises:
        ApiError: on non-200 response
    """
    r = authed("GET", "/api/v1/code-repositories/")
    if not r.ok:
        raise ApiError(f"CodeRepositories fetch failed ({r.status_code}).")
    data = r.json() if r.headers.get("content-type", "").startswith("application/json") else {}
    if isinstance(data, list):
        return data
    return data.get("results") or []


def _normalize_code_repository_reference(code_repository_ref: int | str) -> str:
    normalized = str(code_repository_ref).strip()
    if not normalized:
        raise ApiError("CodeRepository UID is required.")
    return normalized


def _code_repository_matches_reference(
    code_repository_payload: dict[str, Any], code_repository_ref: str
) -> bool:
    return str(code_repository_payload.get("uid") or "").strip() == code_repository_ref


def resolve_code_repository(code_repository_ref: int | str) -> dict[str, Any]:
    normalized_ref = _normalize_code_repository_reference(code_repository_ref)

    try:
        payload = get_code_repository(normalized_ref)
        if isinstance(payload, dict) and payload:
            return payload
    except ApiError:
        pass

    for code_repository_payload in get_code_repositories():
        if isinstance(code_repository_payload, dict) and _code_repository_matches_reference(
            code_repository_payload, normalized_ref
        ):
            return code_repository_payload

    raise ApiError(f"CodeRepository not found: {normalized_ref}")


def resolve_code_repository_uid(code_repository_ref: int | str) -> str:
    payload = resolve_code_repository(code_repository_ref)
    normalized_uid = str(payload.get("uid") or "").strip()
    if normalized_uid:
        return normalized_uid
    raise ApiError(f"CodeRepository UID is not available for reference: {code_repository_ref}")


def get_code_repository_branch(code_repository_branch_uid: str) -> dict[str, Any]:
    normalized_uid = str(code_repository_branch_uid).strip()
    if not normalized_uid:
        raise ApiError("CodeRepositoryBranch UID is required.")
    r = authed("GET", f"/api/v1/code-repository-branches/{normalized_uid}/")
    if not r.ok:
        raise ApiError(f"CodeRepositoryBranch fetch failed ({r.status_code}).")
    payload = r.json()
    if not isinstance(payload, dict):
        raise ApiError("CodeRepositoryBranch fetch returned an unexpected payload.")
    return payload


def get_code_repository_dependency_recipe() -> str:
    """
    The recipe the platform builds every dependency image with, as text.

    The platform keeps the recipe; it is asked for each time an image is built
    locally and no copy is kept here. The text is checked against the SHA-256
    the platform sends with it.
    """
    r = authed("GET", "/api/v1/code-repository-dependency-recipe/")
    if not r.ok:
        raise ApiError(f"Dependency recipe fetch failed ({r.status_code}).")
    payload = r.json()
    recipe = payload.get("dockerfile") if isinstance(payload, dict) else None
    if not isinstance(recipe, str) or not recipe.strip():
        raise ApiError("Dependency recipe fetch returned an unexpected payload.")
    checksum = str(payload.get("checksum") or "").strip()
    if checksum and hashlib.sha256(recipe.encode("utf-8")).hexdigest() != checksum:
        raise ApiError("The dependency recipe does not match its checksum.")
    return recipe


def get_image_pull_credential() -> dict[str, Any]:
    """
    A short-lived sign-in for the registry of the Organization's cloud account,
    as the signed-in person: what `docker login` takes.

    The platform answers `registry` (the registry's host), `username`,
    `password` and `expires_at`. The password is a secret: it is handed to
    Docker and is never printed, logged or written to a file here.

    Raises:
        ApiError: when the platform gives no sign-in. The message is the
            platform's own text when it sent one. The platform's answer stays
            the error's cause, with its `status_code` and `payload`: `403` when
            image pulls are blocked for the person, `409` with the code
            `image_pull_not_set_up` when the Organization's cloud does not have
            this yet.
    """
    r = authed("POST", "/api/v1/image-pull-credentials/")
    if not r.ok:
        # The CLI imports the SDK client only where it needs it.
        from mainsequence.client.exceptions import raise_for_response

        try:
            raise_for_response(r)
        except Exception as e:
            payload = getattr(e, "payload", None)
            detail = payload.get("detail") if isinstance(payload, dict) else None
            if r.status_code == 404:
                # A platform that does not have the route yet.
                raise ApiError("This platform gives no sign-in for image pulls yet.") from e
            if isinstance(detail, str) and detail.strip():
                raise ApiError(detail.strip()) from e
            raise ApiError(
                f"The platform gave no sign-in for image pulls ({r.status_code})."
            ) from e
    try:
        payload = r.json()
    except ValueError:
        payload = None
    if not isinstance(payload, dict) or not all(
        isinstance(payload.get(name), str) and payload[name].strip()
        for name in ("registry", "username", "password")
    ):
        raise ApiError("The platform's sign-in for image pulls came in an unexpected form.")
    return payload


def session_environment() -> dict[str, str]:
    """
    The variables that sign a program in to the platform as the current session.

    They are the ones the SDK's client reads: the platform's address, the access
    token, renewed first when it is about to expire, and the refresh token, with
    which the program renews the access token itself. Renewing does not replace
    the refresh token, so the command line stays signed in.

    Raises:
        NotLoggedIn: when there is no session or it cannot be renewed.
    """
    access, _expiry = current_access_token()
    environment = {
        "MAINSEQUENCE_ENDPOINT": backend_url().rstrip("/"),
        "MAINSEQUENCE_AUTH_MODE": "jwt",
        "MAINSEQUENCE_ACCESS_TOKEN": access,
    }
    refresh = (_refresh_token() or "").strip()
    if refresh:
        environment["MAINSEQUENCE_REFRESH_TOKEN"] = refresh
    return environment


def validate_code_repository_workflow(
    code_repository_branch_uid: str,
    *,
    path: str,
    content: str,
) -> dict[str, Any]:
    """
    Ask the platform to validate one workflow file of a branch, as it is on this computer.

    Nothing is created or deployed. The answer's `starts` says how the platform
    would start each Job, API and Agent of a valid file.
    """
    normalized_uid = str(code_repository_branch_uid).strip()
    if not normalized_uid:
        raise ApiError("CodeRepositoryBranch UID is required.")
    r = authed(
        "POST",
        f"/api/v1/code-repository-branches/{normalized_uid}/validate-workflow/",
        {"path": path, "content": content},
    )
    if not r.ok:
        detail = ""
        try:
            body = r.json()
            detail = str(body.get("detail") or "") if isinstance(body, dict) else ""
        except ValueError:
            pass
        raise ApiError(
            f"Workflow validation failed ({r.status_code})" + (f": {detail}" if detail else ".")
        )
    payload = r.json()
    if not isinstance(payload, dict):
        raise ApiError("Workflow validation returned an unexpected payload.")
    return payload


def get_code_repository_repository(
    repository_uid: str,
    *,
    timeout: int | None = None,
) -> dict[str, Any]:
    """Fetch a Git repository aggregate through the public SDK model."""
    normalized_uid = str(repository_uid).strip()
    if not normalized_uid:
        raise ApiError("GitHubRepositoryBinding UID is required.")

    try:
        repository = _run_sdk_model_operation(
            module_name="mainsequence.client.models_foundry",
            class_name="GitHubRepositoryBinding",
            operation=lambda ClientGitHubRepositoryBinding: ClientGitHubRepositoryBinding.get_by_uid(
                normalized_uid,
                timeout=timeout,
            ),
        )
        return _sdk_object_to_dict(repository)
    except Exception as e:
        if isinstance(e, (ApiError, NotLoggedIn)):
            raise
        raise ApiError(f"GitHubRepositoryBinding fetch failed: {e}") from e


def resolve_code_repository_branch_uid(code_repository_branch_ref: str) -> str:
    payload = get_code_repository_branch(code_repository_branch_ref)
    normalized_uid = str(payload.get("uid") or "").strip()
    if not normalized_uid:
        raise ApiError(f"CodeRepositoryBranch UID is not available: {code_repository_branch_ref}")
    return normalized_uid


def search_code_repositories(
    q: str,
    *,
    limit: int = 20,
    timeout: int | None = None,
) -> list[dict[str, Any]]:
    """
    Search CodeRepositories visible to the authenticated user via the SDK client model.

    Single source of truth:
      - delegates payload parsing to `CodeRepository.quick_search()`
    """
    try:
        payload = _run_sdk_model_operation(
            module_name="mainsequence.client.models_foundry",
            class_name="CodeRepository",
            operation=lambda ClientCodeRepository: ClientCodeRepository.quick_search(
                q=q,
                limit=limit,
                timeout=timeout,
            ),
        )
        return [_sdk_object_to_dict(item) for item in list(payload or [])]
    except Exception as e:
        if isinstance(e, (ApiError, NotLoggedIn)):
            raise
        raise _as_cli_error(e) from e


def validate_code_repository_name(
    *,
    code_repository_name: str,
    timeout: int | None = None,
) -> dict[str, Any]:
    """
    Validate whether a code repository name is available for creation.

    Single source of truth:
      - delegates payload parsing to `CodeRepository.validate_name()`
    """
    try:
        payload = _run_sdk_model_operation(
            module_name="mainsequence.client.models_foundry",
            class_name="CodeRepository",
            operation=lambda ClientCodeRepository: ClientCodeRepository.validate_name(
                code_repository_name=code_repository_name,
                timeout=timeout,
            ),
        )
        return _sdk_object_to_dict(payload)
    except Exception as e:
        if isinstance(e, (ApiError, NotLoggedIn)):
            raise
        raise _as_cli_error(e) from e


def list_organization_teams(
    *,
    timeout: int | None = None,
    filters: dict[str, Any] | None = None,
) -> list[dict[str, Any]]:
    """
    List organization teams via SDK client model.

    Single source of truth:
      - delegates filtering and payload parsing to `Team.filter()`
    """
    try:
        payload = _run_sdk_model_operation(
            module_name="mainsequence.client.models_user",
            class_name="Team",
            operation=lambda ClientTeam: ClientTeam.filter(timeout=timeout, **(filters or {})),
        )
        return [_sdk_object_to_dict(item) for item in list(payload or [])]
    except Exception as e:
        if isinstance(e, (ApiError, NotLoggedIn)):
            raise
        raise _as_cli_error(e) from e


def get_organization_team(
    team_uid: str,
    *,
    timeout: int | None = None,
) -> dict[str, Any]:
    """
    Retrieve one organization team via SDK client model.
    """
    try:
        team = _run_sdk_model_operation(
            module_name="mainsequence.client.models_user",
            class_name="Team",
            operation=lambda ClientTeam: ClientTeam.get_by_uid(str(team_uid), timeout=timeout),
        )
        return _sdk_object_to_dict(team)
    except Exception as e:
        err_name = type(e).__name__
        if err_name == "NotFoundError":
            raise ApiError(f"Team not found: {team_uid}") from e
        if isinstance(e, (ApiError, NotLoggedIn)):
            raise
        raise _as_cli_error(e) from e


def create_organization_team(
    *,
    name: str,
    description: str = "",
    timeout: int | None = None,
) -> dict[str, Any]:
    """
    Create one organization team via SDK client model.
    """
    try:
        team = _run_sdk_model_operation(
            module_name="mainsequence.client.models_user",
            class_name="Team",
            operation=lambda ClientTeam: ClientTeam.create(
                name=name,
                description=description,
                timeout=timeout,
            ),
        )
        return _sdk_object_to_dict(team)
    except Exception as e:
        if isinstance(e, (ApiError, NotLoggedIn)):
            raise
        raise _as_cli_error(e) from e


def update_organization_team(
    team_uid: str,
    *,
    name: str | None = None,
    description: str | None = None,
    is_active: bool | None = None,
    timeout: int | None = None,
) -> dict[str, Any]:
    """
    Update one organization team via SDK client model.
    """
    updates = {
        key: value
        for key, value in {
            "name": name,
            "description": description,
            "is_active": is_active,
        }.items()
        if value is not None
    }
    if not updates:
        raise ApiError("No team fields were provided to update.")

    try:
        team = _run_sdk_model_operation(
            module_name="mainsequence.client.models_user",
            class_name="Team",
            operation=lambda ClientTeam: ClientTeam.get_by_uid(
                str(team_uid), timeout=timeout
            ).patch(**updates),
        )
        return _sdk_object_to_dict(team)
    except Exception as e:
        err_name = type(e).__name__
        if err_name == "NotFoundError":
            raise ApiError(f"Team not found: {team_uid}") from e
        if isinstance(e, (ApiError, NotLoggedIn)):
            raise
        raise _as_cli_error(e) from e


def delete_organization_team(
    team_uid: str,
    *,
    timeout: int | None = None,
) -> dict[str, Any]:
    """
    Delete one organization team via SDK client model.
    """
    try:

        def _delete(ClientTeam):
            team = ClientTeam.get_by_uid(str(team_uid), timeout=timeout)
            payload = _sdk_object_to_dict(team)
            team.delete(timeout=timeout)
            return payload

        return _run_sdk_model_operation(
            module_name="mainsequence.client.models_user",
            class_name="Team",
            operation=_delete,
        )
    except Exception as e:
        err_name = type(e).__name__
        if err_name == "NotFoundError":
            raise ApiError(f"Team not found: {team_uid}") from e
        if isinstance(e, (ApiError, NotLoggedIn)):
            raise
        raise _as_cli_error(e) from e


def _permission_refusal(exc: BaseException) -> tuple[BaseException, str] | None:
    """
    Find the platform's 403 behind `exc`, and name the policies that would allow the action.

    `_run_sdk_model_operation` reports a 403 as `NotLoggedIn`; the SDK's
    `PermissionDeniedError` stays its cause. A refused action has `code`
    `missing_action` and lists `granting_policies` in the body the SDK keeps as
    the error's `payload`.
    """
    seen: BaseException | None = exc
    while seen is not None:
        if type(seen).__name__ == "PermissionDeniedError":
            payload = getattr(seen, "payload", None)
            policies = payload.get("granting_policies") if isinstance(payload, dict) else None
            if isinstance(policies, list) and policies:
                return seen, f" Policies that give it: {', '.join(str(item) for item in policies)}."
            return seen, ""
        seen = seen.__cause__
    return None


def _run_organization_team_operation(
    team_uid: str,
    operation,
    *,
    timeout: int | None,
):
    """
    Read one Team through the SDK client model and run `operation(team)` on it.

    A Team that cannot be read is reported as not found. A refused action is
    not a missing session: it keeps the platform's message and names the
    policies that would allow it. Every other failure keeps its message; the
    command that called says what failed.
    """

    def _run(ClientTeam):
        try:
            team = ClientTeam.get_by_uid(str(team_uid), timeout=timeout)
        except Exception as e:
            if type(e).__name__ == "NotFoundError":
                raise ApiError(f"Team not found: {team_uid}") from e
            raise
        return operation(team)

    try:
        return _run_sdk_model_operation(
            module_name="mainsequence.client.models_user",
            class_name="Team",
            operation=_run,
        )
    except Exception as e:
        refusal = _permission_refusal(e)
        if refusal is not None:
            denied, policies = refusal
            raise ApiError(f"{denied}{policies}") from e
        if isinstance(e, (ApiError, NotLoggedIn)):
            raise
        raise _as_cli_error(e) from e


def list_organization_team_members(
    team_uid: str,
    *,
    timeout: int | None = None,
) -> list[dict[str, Any]]:
    """
    List one team's members via `Team.list_members()`.
    """
    members = _run_organization_team_operation(
        team_uid,
        lambda team: team.list_members(timeout=timeout),
        timeout=timeout,
    )
    return [_sdk_object_to_dict(member) for member in list(members or [])]


def add_organization_team_member(
    team_uid: str,
    user_uid: str,
    *,
    timeout: int | None = None,
) -> dict[str, Any]:
    """
    Add a person or a workload identity to a team via `Team.add_member()`.
    """
    member = _run_organization_team_operation(
        team_uid,
        lambda team: team.add_member(str(user_uid), timeout=timeout),
        timeout=timeout,
    )
    return _sdk_object_to_dict(member)


def remove_organization_team_member(
    team_uid: str,
    user_uid: str,
    *,
    timeout: int | None = None,
) -> None:
    """
    Remove a member from a team via `Team.remove_member()`.
    """
    _run_organization_team_operation(
        team_uid,
        lambda team: team.remove_member(str(user_uid), timeout=timeout),
        timeout=timeout,
    )


def leave_organization_team(
    team_uid: str,
    *,
    timeout: int | None = None,
) -> None:
    """
    Leave a team via `Team.leave()`.
    """
    _run_organization_team_operation(
        team_uid,
        lambda team: team.leave(timeout=timeout),
        timeout=timeout,
    )


def get_organization_team_access(
    team_uid: str,
    *,
    timeout: int | None = None,
) -> dict[str, Any]:
    """
    Read the policies attached to a team via `Team.get_access()`.
    """
    listing = _run_organization_team_operation(
        team_uid,
        lambda team: team.get_access(timeout=timeout),
        timeout=timeout,
    )
    return _sdk_object_to_dict(listing)


def attach_organization_team_policy(
    team_uid: str,
    *,
    policy: str,
    principal_type: str,
    principal_uid: str,
    timeout: int | None = None,
) -> dict[str, Any]:
    """
    Attach a policy on a team to a user or a team via `Team.attach_policy()`.
    """
    binding = _run_organization_team_operation(
        team_uid,
        lambda team: team.attach_policy(
            policy,
            principal_type=principal_type,
            principal_uid=str(principal_uid),
            timeout=timeout,
        ),
        timeout=timeout,
    )
    return _sdk_object_to_dict(binding)


def detach_organization_team_policy(
    team_uid: str,
    binding_uid: str,
    *,
    timeout: int | None = None,
) -> None:
    """
    Detach one policy binding from a team via `Team.detach_policy()`.
    """
    _run_organization_team_operation(
        team_uid,
        lambda team: team.detach_policy(str(binding_uid), timeout=timeout),
        timeout=timeout,
    )


def explain_organization_team_access(
    team_uid: str,
    *,
    action: str,
    principal_uid: str | None = None,
    timeout: int | None = None,
) -> dict[str, Any]:
    """
    Explain why a user may or may not perform an action on a team via `Team.explain_access()`.
    """
    explanation = _run_organization_team_operation(
        team_uid,
        lambda team: team.explain_access(
            action,
            principal_uid=str(principal_uid) if principal_uid is not None else None,
            timeout=timeout,
        ),
        timeout=timeout,
    )
    return _sdk_object_to_dict(explanation)


def list_access_policies(
    *,
    resource_type: str | None = None,
    timeout: int | None = None,
) -> list[dict[str, Any]]:
    """
    List the platform's access policies via the SDK access catalog client.

    Single source of truth:
      - delegates the request and payload parsing to `AccessCatalog.list_policies()`
    """
    try:
        policies = _run_sdk_model_operation(
            module_name="mainsequence.client.access_catalog",
            class_name="AccessCatalog",
            operation=lambda ClientAccessCatalog: ClientAccessCatalog().list_policies(
                resource_type=resource_type,
                timeout=timeout,
            ),
        )
        return [_sdk_object_to_dict(policy) for policy in list(policies or [])]
    except Exception as e:
        if isinstance(e, (ApiError, NotLoggedIn)):
            raise
        raise _as_cli_error(e) from e


def get_access_policy(
    policy_ref: str,
    *,
    timeout: int | None = None,
) -> dict[str, Any]:
    """
    Retrieve one access policy by its UID or by its id, such as `secrets.reader`.

    A UID is read with `AccessCatalog.get_policy()`. An id is looked up among the
    policies of the resource type it starts with, from `AccessCatalog.list_policies()`.
    """
    reference = str(policy_ref or "").strip()
    try:
        policy_uid: str | None = str(uuid.UUID(reference))
    except ValueError:
        policy_uid = None
    resource_type, _, policy_name = reference.partition(".")
    if policy_uid is None and not (resource_type and policy_name):
        raise ApiError(f"Not a policy id such as secrets.reader, nor a policy UID: {policy_ref!r}")

    def _get(ClientAccessCatalog):
        catalog = ClientAccessCatalog()
        if policy_uid is not None:
            return catalog.get_policy(policy_uid, timeout=timeout)
        for policy in catalog.list_policies(resource_type=resource_type, timeout=timeout):
            if policy.id == reference:
                return policy
        return None

    try:
        policy = _run_sdk_model_operation(
            module_name="mainsequence.client.access_catalog",
            class_name="AccessCatalog",
            operation=_get,
        )
    except Exception as e:
        err_name = type(e).__name__
        if err_name == "NotFoundError":
            raise ApiError(f"Access policy not found: {reference}") from e
        if isinstance(e, (ApiError, NotLoggedIn)):
            raise
        raise _as_cli_error(e) from e
    if policy is None:
        raise ApiError(f"Access policy not found: {reference}")
    return _sdk_object_to_dict(policy)


def list_agents(
    *,
    timeout: int | None = None,
    filters: dict[str, Any] | None = None,
) -> list[dict[str, Any]]:
    """
    List agents in the Git-resolved Organization Environment via the SDK client model.
    """
    try:
        read_params = dict(filters or {})
        payload = _run_sdk_model_operation(
            module_name="mainsequence.client.agent_runtime_models",
            class_name="Agent",
            operation=lambda ClientAgent: ClientAgent.filter(timeout=timeout, **read_params),
        )
        return [_sdk_object_to_dict(item) for item in list(payload or [])]
    except Exception as e:
        if isinstance(e, (ApiError, NotLoggedIn)):
            raise
        raise _as_cli_error(e) from e


def get_agent(
    agent_uid: str,
    *,
    timeout: int | None = None,
) -> dict[str, Any]:
    """
    Retrieve one agent via SDK client model using its public UID.
    """
    try:
        agent = _run_sdk_model_operation(
            module_name="mainsequence.client.agent_runtime_models",
            class_name="Agent",
            operation=lambda ClientAgent: ClientAgent.get_by_uid(str(agent_uid), timeout=timeout),
        )
        return _sdk_object_to_dict(agent)
    except Exception as e:
        err_name = type(e).__name__
        if err_name == "NotFoundError":
            raise ApiError(f"Agent not found: {agent_uid}") from e
        if isinstance(e, (ApiError, NotLoggedIn)):
            raise
        raise _as_cli_error(e) from e


def _get_owner_observability(
    *,
    module_name: str,
    class_name: str,
    owner_uid: str,
    action_name: str,
    action_kwargs: dict[str, Any],
    timeout: int | None,
) -> dict[str, Any]:
    """Run one SDK owner-observability action through the authenticated CLI client."""

    try:

        def _run(ClientModel):
            owner = ClientModel.get(pk=str(owner_uid), timeout=timeout)
            result = getattr(owner, action_name)(timeout=timeout, **action_kwargs)
            return _sdk_object_to_dict(result)

        return _run_sdk_model_operation(
            module_name=module_name,
            class_name=class_name,
            operation=_run,
        )
    except Exception as e:
        err_name = type(e).__name__
        if err_name == "NotFoundError":
            raise ApiError(f"{class_name} not found: {owner_uid}") from e
        if isinstance(e, (ApiError, NotLoggedIn)):
            raise
        raise _as_cli_error(e) from e


def get_agent_logs(
    agent_uid: str,
    *,
    start: int | float | None = None,
    end: int | float | None = None,
    cursor: str | None = None,
    limit: int | None = None,
    severity: str | None = None,
    request_id: str | None = None,
    event: str | None = None,
    outcome: str | None = None,
    agent_session_uid: str | None = None,
    timeout: int | None = None,
) -> dict[str, Any]:
    return _get_owner_observability(
        module_name="mainsequence.client.agent_runtime_models",
        class_name="Agent",
        owner_uid=agent_uid,
        action_name="get_logs",
        action_kwargs={
            "start": start,
            "end": end,
            "cursor": cursor,
            "limit": limit,
            "severity": severity,
            "request_id": request_id,
            "event": event,
            "outcome": outcome,
            "agent_session_uid": agent_session_uid,
        },
        timeout=timeout,
    )


def get_agent_resource_usage(
    agent_uid: str,
    *,
    start: int | float | None = None,
    end: int | float | None = None,
    timeout: int | None = None,
) -> dict[str, Any]:
    return _get_owner_observability(
        module_name="mainsequence.client.agent_runtime_models",
        class_name="Agent",
        owner_uid=agent_uid,
        action_name="get_resource_usage",
        action_kwargs={"start": start, "end": end},
        timeout=timeout,
    )


def semantic_search_agents(
    q: str,
    *,
    limit: int = 20,
    timeout: int | None = None,
) -> list[dict[str, Any]]:
    """
    Search agents in the Git-resolved Organization Environment.
    """
    try:
        payload = _run_sdk_model_operation(
            module_name="mainsequence.client.agent_runtime_models",
            class_name="Agent",
            operation=lambda ClientAgent: ClientAgent.semantic_search(
                q,
                limit=limit,
                timeout=timeout,
            ),
        )
        return [_sdk_object_to_dict(item) for item in list(payload or [])]
    except Exception as e:
        if isinstance(e, (ApiError, NotLoggedIn)):
            raise
        raise _as_cli_error(e) from e


def delete_agent(
    agent_uid: str,
    *,
    timeout: int | None = None,
) -> dict[str, Any]:
    """
    Delete one agent via SDK client model using its public UID.
    """
    try:

        def _delete(ClientAgent):
            agent = ClientAgent.get_by_uid(str(agent_uid), timeout=timeout)
            payload = _sdk_object_to_dict(agent)
            agent.delete(timeout=timeout)
            return payload

        return _run_sdk_model_operation(
            module_name="mainsequence.client.agent_runtime_models",
            class_name="Agent",
            operation=_delete,
        )
    except Exception as e:
        err_name = type(e).__name__
        if err_name == "NotFoundError":
            raise ApiError(f"Agent not found: {agent_uid}") from e
        if isinstance(e, (ApiError, NotLoggedIn)):
            raise
        raise _as_cli_error(e) from e


def get_or_create_agent_session(
    agent_uid: str,
    *,
    session_uid: str | None = None,
    handle_unique_id: str | None = None,
    name: str | None = None,
    parent_session_uid: str | None = None,
    llm_provider: str | None = None,
    llm_model: str | None = None,
    llm_thinking: str | None = None,
    timeout: int | None = None,
) -> dict[str, Any]:
    """
    Get an existing session by UID, or get/create one by handle via SDK client model.
    """
    try:

        def _get_or_create(ClientAgent):
            agent = ClientAgent.get_by_uid(str(agent_uid), timeout=timeout)
            return agent.get_or_create_session(
                session_uid=session_uid,
                handle_unique_id=handle_unique_id,
                name=name,
                parent_session_uid=parent_session_uid,
                llm_provider=llm_provider,
                llm_model=llm_model,
                llm_thinking=llm_thinking,
                timeout=timeout,
            )

        session = _run_sdk_model_operation(
            module_name="mainsequence.client.agent_runtime_models",
            class_name="Agent",
            operation=_get_or_create,
        )
        return _sdk_object_to_dict(session)
    except Exception as e:
        err_name = type(e).__name__
        if err_name == "NotFoundError":
            raise ApiError(f"Agent not found: {agent_uid}") from e
        if isinstance(e, (ApiError, NotLoggedIn)):
            raise
        raise _as_cli_error(e) from e


def list_agent_sessions(
    *,
    timeout: int | None = None,
    filters: dict[str, Any] | None = None,
    agent_uid: str | None = None,
) -> list[dict[str, Any]]:
    """
    List agent sessions via SDK client model, optionally scoped to one agent.
    """
    session_filters = dict(filters or {})
    if agent_uid:
        session_filters["agent_uid"] = str(agent_uid)

    try:
        payload = _run_sdk_model_operation(
            module_name="mainsequence.client.agent_runtime_models",
            class_name="AgentSession",
            operation=lambda ClientAgentSession: ClientAgentSession.filter(
                timeout=timeout, **session_filters
            ),
        )
        return [_sdk_object_to_dict(item) for item in list(payload or [])]
    except Exception as e:
        if isinstance(e, (ApiError, NotLoggedIn)):
            raise
        raise _as_cli_error(e) from e


def get_agent_session(
    agent_session_uid: str,
    *,
    timeout: int | None = None,
) -> dict[str, Any]:
    """
    Retrieve one agent session via SDK client model.
    """
    try:
        agent_session = _run_sdk_model_operation(
            module_name="mainsequence.client.agent_runtime_models",
            class_name="AgentSession",
            operation=lambda ClientAgentSession: ClientAgentSession.get(
                pk=str(agent_session_uid), timeout=timeout
            ),
        )
        return _sdk_object_to_dict(agent_session)
    except Exception as e:
        err_name = type(e).__name__
        if err_name == "NotFoundError":
            raise ApiError(f"Agent session not found: {agent_session_uid}") from e
        if isinstance(e, (ApiError, NotLoggedIn)):
            raise
        raise _as_cli_error(e) from e


def get_agent_session_logs(
    agent_session_uid: str,
    *,
    start: int | float | None = None,
    end: int | float | None = None,
    cursor: str | None = None,
    limit: int | None = None,
    severity: str | None = None,
    request_id: str | None = None,
    event: str | None = None,
    outcome: str | None = None,
    timeout: int | None = None,
) -> dict[str, Any]:
    return _get_owner_observability(
        module_name="mainsequence.client.agent_runtime_models",
        class_name="AgentSession",
        owner_uid=agent_session_uid,
        action_name="get_logs",
        action_kwargs={
            "start": start,
            "end": end,
            "cursor": cursor,
            "limit": limit,
            "severity": severity,
            "request_id": request_id,
            "event": event,
            "outcome": outcome,
        },
        timeout=timeout,
    )


def send_agent_session_a2a_message(
    agent_session_uid: str,
    *,
    message: str,
    files: list[dict[str, Any]] | None = None,
    message_id: str | None = None,
    strict_dictionary: bool = False,
    json_repair_attempts: int = 3,
    response_kind: str = "message",
    timeout: int | None = None,
) -> dict[str, Any]:
    """
    Send one standard A2A message through the target session runtime.
    """
    try:
        cached_runtime_access = get_runtime_access_cache(str(agent_session_uid))
        payload = _run_sdk_model_operation(
            module_name="mainsequence.client.agent_runtime_models",
            class_name="AgentSession",
            operation=lambda ClientAgentSession: _send_agent_session_a2a_message_with_cache(
                ClientAgentSession,
                agent_session_uid=str(agent_session_uid),
                message=message,
                files=files,
                message_id=message_id,
                cached_runtime_access=cached_runtime_access,
                strict_dictionary=strict_dictionary,
                json_repair_attempts=json_repair_attempts,
                response_kind=response_kind,
                timeout=timeout,
            ),
        )
        return _sdk_object_to_dict(payload)
    except Exception as e:
        err_name = type(e).__name__
        if err_name == "NotFoundError":
            raise ApiError(f"Agent session not found: {agent_session_uid}") from e
        if isinstance(e, (ApiError, NotLoggedIn)):
            raise
        if "401" in str(e) or "403" in str(e) or "unauthorized" in str(e).lower():
            clear_runtime_access_cache(str(agent_session_uid))
        raise ApiError(f"Agent session A2A message send failed: {e}") from e


def _send_agent_session_a2a_message_with_cache(
    ClientAgentSession,
    *,
    agent_session_uid: str,
    message: str,
    files: list[dict[str, Any]] | None,
    message_id: str | None,
    cached_runtime_access: dict[str, Any] | None,
    strict_dictionary: bool,
    json_repair_attempts: int,
    response_kind: str,
    timeout: int | None,
):
    if cached_runtime_access is not None:
        ClientAgentSession.cache_runtime_access(agent_session_uid, cached_runtime_access)

    payload = ClientAgentSession.send_a2a_message(
        agent_session_uid,
        message=message,
        files=files,
        message_id=message_id,
        strict_dictionary=strict_dictionary,
        json_repair_attempts=json_repair_attempts,
        response_kind=response_kind,
        timeout=timeout,
    )

    resolved_access = ClientAgentSession.get_cached_runtime_access(agent_session_uid)
    if resolved_access is not None:
        save_runtime_access_cache(
            agent_session_uid,
            _sdk_object_to_dict(resolved_access),
        )
    return payload


def get_code_repository(code_repository_uid: str) -> dict:
    """
    Fetch a single CodeRepository by public UID.
    """
    normalized_uid = str(code_repository_uid).strip()
    if not normalized_uid:
        raise ApiError("CodeRepository UID is required.")
    r = authed("GET", f"/api/v1/code-repositories/{normalized_uid}/")
    if not r.ok:
        msg = r.text or ""
        try:
            if "application/json" in (r.headers.get("content-type") or "").lower():
                data = r.json()
                msg = data.get("detail") or data.get("message") or msg
        except Exception:
            pass
        raise ApiError(f"CodeRepository fetch failed ({r.status_code}). {msg}".strip())

    if not r.headers.get("content-type", "").startswith("application/json"):
        raise ApiError(
            f"CodeRepository fetch response was not JSON (content-type: {r.headers.get('content-type')})."
        )
    data = r.json()
    if not isinstance(data, dict):
        raise ApiError("CodeRepository fetch response had unexpected payload shape.")
    return data


def add_code_repository_labels(
    code_repository_id: int | str,
    labels: list[str],
    *,
    timeout: int | None = None,
) -> dict[str, Any]:
    """Attach one or more organizational labels to a CodeRepository."""

    return _mutate_labelable_object_labels(
        module_name="mainsequence.client.models_foundry",
        class_name="CodeRepository",
        object_uid=code_repository_id,
        action_name="add_label",
        labels=labels,
        timeout=timeout,
    )


def remove_code_repository_labels(
    code_repository_id: int | str,
    labels: list[str],
    *,
    timeout: int | None = None,
) -> dict[str, Any]:
    """Remove one or more organizational labels from a code repository."""

    return _mutate_labelable_object_labels(
        module_name="mainsequence.client.models_foundry",
        class_name="CodeRepository",
        object_uid=code_repository_id,
        action_name="remove_label",
        labels=labels,
        timeout=timeout,
    )


def list_code_repository_images(
    *,
    related_code_repository_branch_uid: str,
    filters: dict[str, Any] | None = None,
    timeout: int | None = None,
) -> list[dict[str, Any]]:
    """
    List images for a CodeRepository via the SDK client model.

    Single source of truth:
      - delegates filtering and payload parsing to `CodeRepositoryImage.filter()`
      - avoids duplicating filter endpoint behavior in the CLI API wrapper
    """
    tokens = get_tokens()
    access = (tokens.get("access") or "").strip()
    refresh = (tokens.get("refresh") or "").strip()
    if not access:
        raise NotLoggedIn("Not logged in.")

    endpoint = backend_url().rstrip("/")
    root_url = f"{endpoint}/api/v1"

    old_env = {
        "MAINSEQUENCE_AUTH_MODE": os.environ.get("MAINSEQUENCE_AUTH_MODE"),
        "MAINSEQUENCE_ACCESS_TOKEN": os.environ.get("MAINSEQUENCE_ACCESS_TOKEN"),
        "MAINSEQUENCE_REFRESH_TOKEN": os.environ.get("MAINSEQUENCE_REFRESH_TOKEN"),
        "MAINSEQUENCE_ENDPOINT": os.environ.get("MAINSEQUENCE_ENDPOINT"),
    }

    client_utils = None
    old_provider = None
    old_base_root_url = None
    old_image_root_url = None

    try:
        os.environ["MAINSEQUENCE_AUTH_MODE"] = "jwt"
        os.environ["MAINSEQUENCE_ACCESS_TOKEN"] = access
        if refresh:
            os.environ["MAINSEQUENCE_REFRESH_TOKEN"] = refresh
        else:
            os.environ.pop("MAINSEQUENCE_REFRESH_TOKEN", None)
        os.environ["MAINSEQUENCE_ENDPOINT"] = endpoint
        resolved_branch_uid = resolve_code_repository_branch_uid(related_code_repository_branch_uid)

        from mainsequence.client import utils as _client_utils
        from mainsequence.client.base import BaseObjectOrm
        from mainsequence.client.models_foundry import (
            CodeRepositoryImage as ClientCodeRepositoryImage,
        )

        client_utils = _client_utils
        old_provider = getattr(client_utils.loaders, "provider", None)
        old_base_root_url = BaseObjectOrm.ROOT_URL
        old_image_root_url = getattr(ClientCodeRepositoryImage, "ROOT_URL", None)

        _set_client_utils_endpoint(client_utils, endpoint)
        client_utils.loaders.use_jwt(access=access, refresh=refresh or None)

        BaseObjectOrm.ROOT_URL = root_url
        ClientCodeRepositoryImage.ROOT_URL = root_url

        merged_filters = dict(filters or {})
        merged_filters["related_code_repository_branch_uid"] = resolved_branch_uid
        images = ClientCodeRepositoryImage.filter(timeout=timeout, **merged_filters)

        out: list[dict[str, Any]] = []
        for image in images:
            if isinstance(image, dict):
                out.append(image)
            elif hasattr(image, "model_dump"):
                out.append(image.model_dump())
            else:
                out.append({"uid": getattr(image, "uid", None)})
        return out

    except Exception as e:
        err_name = type(e).__name__
        if err_name in {"AuthenticationError", "PermissionDeniedError"}:
            raise NotLoggedIn(str(e) or "Not logged in.") from e
        if err_name == "NotFoundError":
            raise ApiError(
                f"CodeRepositoryBranch not found: {related_code_repository_branch_uid}"
            ) from e
        raise _as_cli_error(e) from e
    finally:
        if client_utils is not None:
            try:
                client_utils.loaders.provider = old_provider
            except Exception:
                pass
        if old_base_root_url is not None:
            try:
                from mainsequence.client.base import BaseObjectOrm

                BaseObjectOrm.ROOT_URL = old_base_root_url
            except Exception:
                pass
        if old_image_root_url is not None:
            try:
                from mainsequence.client.models_foundry import (
                    CodeRepositoryImage as ClientCodeRepositoryImage,
                )

                ClientCodeRepositoryImage.ROOT_URL = old_image_root_url
            except Exception:
                pass

        for k, v in old_env.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v


def get_code_repository_image(
    *,
    image_uid: str,
    timeout: int | None = None,
) -> dict[str, Any]:
    try:
        image = _run_sdk_model_operation(
            module_name="mainsequence.client.models_foundry",
            class_name="CodeRepositoryImage",
            operation=lambda ClientCodeRepositoryImage: ClientCodeRepositoryImage.get(
                pk=image_uid,
                timeout=timeout,
            ),
        )
        return _sdk_object_to_dict(image)
    except Exception as e:
        err_name = type(e).__name__
        if err_name == "NotFoundError":
            raise ApiError(f"CodeRepository image not found: {image_uid}") from e
        if isinstance(e, (ApiError, NotLoggedIn)):
            raise
        raise _as_cli_error(e) from e


def delete_code_repository_image(
    *,
    image_uid: str,
    timeout: int | None = None,
) -> dict[str, Any]:
    try:

        def _delete(ClientCodeRepositoryImage):
            image = ClientCodeRepositoryImage.get(pk=image_uid, timeout=timeout)
            payload = _sdk_object_to_dict(image)
            image.delete()
            return payload

        return _run_sdk_model_operation(
            module_name="mainsequence.client.models_foundry",
            class_name="CodeRepositoryImage",
            operation=_delete,
        )
    except Exception as e:
        err_name = type(e).__name__
        if err_name == "NotFoundError":
            raise ApiError(f"CodeRepository image not found: {image_uid}") from e
        if isinstance(e, (ApiError, NotLoggedIn)):
            raise
        raise _as_cli_error(e) from e


def _refusal_reason(exc: BaseException) -> str | None:
    """
    Find the reason the platform gave, in plain words, for a request it refused.

    A refused request answers `400` or `409` with `detail`, one sentence or a
    list of sentences. The SDK keeps the body as the error's `payload` and
    renders a list as JSON in the error's message; the reason is returned here
    as the platform wrote it.
    """
    seen: BaseException | None = exc
    while seen is not None:
        if type(seen).__name__ in {"BadRequestError", "ConflictError"}:
            payload = getattr(seen, "payload", None)
            detail = payload.get("detail") if isinstance(payload, dict) else None
            if isinstance(detail, str) and detail.strip():
                return detail
            if isinstance(detail, list) and detail and all(isinstance(i, str) for i in detail):
                return " ".join(detail)
            return None
        seen = seen.__cause__
    return None


def _run_base_image_operation(
    class_name: str,
    operation,
    *,
    not_found: str | None = None,
):
    """
    Run `operation(ClientModel)` on a base image or cloud account model of the SDK client.

    A refused action is not a missing session: it keeps the platform's message
    and names the policies that would allow it. A request the platform refuses
    with a reason keeps that reason alone, as written. An object that cannot be
    reached is reported with `not_found`. Every other failure keeps its message;
    the command that called says what failed.
    """
    try:
        return _run_sdk_model_operation(
            module_name="mainsequence.client.models_foundry",
            class_name=class_name,
            operation=operation,
        )
    except Exception as e:
        refusal = _permission_refusal(e)
        if refusal is not None:
            denied, policies = refusal
            raise ApiError(f"{denied}{policies}") from e
        reason = _refusal_reason(e)
        if reason is not None:
            raise ApiError(reason) from e
        if not_found is not None and type(e).__name__ == "NotFoundError":
            raise ApiError(not_found) from e
        if isinstance(e, (ApiError, NotLoggedIn)):
            raise
        raise _as_cli_error(e) from e


def list_platform_base_images(
    *,
    timeout: int | None = None,
) -> list[dict[str, Any]]:
    """
    List the base images Main Sequence publishes, of every repository type, via SDK client model.

    The platform lists the images of one repository type per request, and of
    Python repositories when none is named. `code_repository_type="all"` asks
    for every type in one list, so no list of types is kept here.

    Single source of truth:
      - delegates the request and payload parsing to `CodeRepositoryBaseImage.filter()`
    """
    images = _run_base_image_operation(
        "CodeRepositoryBaseImage",
        lambda ClientBaseImage: ClientBaseImage.filter(
            timeout=timeout,
            code_repository_type="all",
        ),
    )
    return [_sdk_object_to_dict(image) for image in list(images or [])]


def list_organization_base_images(
    *,
    search: str | None = None,
    timeout: int | None = None,
) -> list[dict[str, Any]]:
    """
    List the Organization's own registered base images via SDK client model.

    Single source of truth:
      - delegates the request, paging and payload parsing to `OrganizationBaseImage.filter()`
    """
    images = _run_base_image_operation(
        "OrganizationBaseImage",
        lambda ClientBaseImage: ClientBaseImage.filter(timeout=timeout, search=search),
    )
    return [_sdk_object_to_dict(image) for image in list(images or [])]


def get_organization_base_image(
    image_uid: str,
    *,
    timeout: int | None = None,
) -> dict[str, Any]:
    """
    Retrieve one of the Organization's own base images via SDK client model.
    """
    image = _run_base_image_operation(
        "OrganizationBaseImage",
        lambda ClientBaseImage: ClientBaseImage.get_by_uid(str(image_uid), timeout=timeout),
        not_found=f"Base image not found: {image_uid}",
    )
    return _sdk_object_to_dict(image)


def register_organization_base_image(
    *,
    image: str,
    title: str,
    description: str = "",
    code_repository_type: str = "python",
    timeout: int | None = None,
) -> dict[str, Any]:
    """
    Register one image of the Organization's own as a base image via SDK client model.

    Single source of truth:
      - delegates the request and payload parsing to `OrganizationBaseImage.create()`

    `code_repository_type` is the type of repositories the image is for. It is
    sent as given: only `python` can be registered, and the platform's reason
    for refusing another type is kept as written.

    The platform reads the registry before it answers, which can take several
    seconds. A `503` means it could not do so now, and the request can be sent
    again.
    """
    try:
        registered = _run_base_image_operation(
            "OrganizationBaseImage",
            lambda ClientBaseImage: ClientBaseImage.create(
                image=image,
                title=title,
                description=description,
                code_repository_type=code_repository_type,
                timeout=timeout,
            ),
        )
    except ApiError as e:
        if getattr(e.__cause__, "status_code", None) == 503:
            raise ApiError(
                "The platform could not check the image right now (503). Run the command again."
            ) from e
        raise
    return _sdk_object_to_dict(registered)


def remove_organization_base_image(
    image_uid: str,
    *,
    timeout: int | None = None,
) -> None:
    """
    Remove one of the Organization's own base images from the platform via SDK client model.

    Single source of truth:
      - delegates deletion to `OrganizationBaseImage.destroy_by_uid()`

    The image is addressed by its UID alone and is not read first. It stays in
    the registry. The platform refuses while branches build on the image, and
    its reason is kept as written.
    """
    _run_base_image_operation(
        "OrganizationBaseImage",
        lambda ClientBaseImage: ClientBaseImage.destroy_by_uid(str(image_uid), timeout=timeout),
        not_found=f"Base image not found: {image_uid}",
    )


def list_cloud_tenancies(
    *,
    timeout: int | None = None,
) -> list[dict[str, Any]]:
    """
    List the cloud accounts connected to the Organization via SDK client model.

    Single source of truth:
      - delegates the request, paging and payload parsing to `CloudTenancy.filter()`
    """
    tenancies = _run_base_image_operation(
        "CloudTenancy",
        lambda ClientCloudTenancy: ClientCloudTenancy.filter(timeout=timeout),
    )
    return [_sdk_object_to_dict(tenancy) for tenancy in list(tenancies or [])]


def update_cloud_tenancy_images(
    cloud_tenancy_uid: str,
    *,
    branch_uids: list[str] | None = None,
    timeout: int | None = None,
) -> dict[str, Any]:
    """
    Copy the newest published base images into one cloud account via SDK client model.

    Single source of truth:
      - delegates the request and payload parsing to `CloudTenancy.update_images()`

    The account is addressed by its UID alone and is not read first. Returns
    `started`, whether a copy started, and `cloud_tenancy`, the account as the
    platform answered it.
    """
    update = _run_base_image_operation(
        "CloudTenancy",
        lambda ClientCloudTenancy: ClientCloudTenancy.model_construct(
            uid=str(cloud_tenancy_uid)
        ).update_images(branch_uids=list(branch_uids or []), timeout=timeout),
        not_found=f"Cloud account not found: {cloud_tenancy_uid}",
    )
    return {
        "started": bool(update.started),
        "cloud_tenancy": _sdk_object_to_dict(update.cloud_tenancy),
    }


def _normalize_release_kind_value(value: Any) -> str | None:
    if value is None:
        return None
    if hasattr(value, "value"):
        return str(value.value)
    return str(value).strip() or None


def get_resource_release(
    *,
    release_uid: str,
    expected_release_kind: str | None = None,
    timeout: int | None = None,
) -> dict[str, Any]:
    try:
        release = _run_sdk_model_operation(
            module_name="mainsequence.client.models_helpers",
            class_name="ResourceRelease",
            operation=lambda ClientResourceRelease: ClientResourceRelease.get(
                pk=str(release_uid),
                timeout=timeout,
            ),
        )
        payload = _sdk_object_to_dict(release)
        actual_kind = _normalize_release_kind_value(payload.get("release_kind"))
        if expected_release_kind and actual_kind != expected_release_kind:
            raise ApiError(f"Resource release {release_uid} is not {expected_release_kind}.")
        return payload
    except Exception as e:
        err_name = type(e).__name__
        if err_name == "NotFoundError":
            raise ApiError(f"Resource release not found: {release_uid}") from e
        if isinstance(e, (ApiError, NotLoggedIn)):
            raise
        raise _as_cli_error(e) from e


def get_resource_release_logs(
    release_uid: str,
    *,
    start: int | float | None = None,
    end: int | float | None = None,
    cursor: str | None = None,
    limit: int | None = None,
    severity: str | None = None,
    request_id: str | None = None,
    event: str | None = None,
    outcome: str | None = None,
    timeout: int | None = None,
) -> dict[str, Any]:
    return _get_owner_observability(
        module_name="mainsequence.client.models_helpers",
        class_name="ResourceRelease",
        owner_uid=release_uid,
        action_name="get_logs",
        action_kwargs={
            "start": start,
            "end": end,
            "cursor": cursor,
            "limit": limit,
            "severity": severity,
            "request_id": request_id,
            "event": event,
            "outcome": outcome,
        },
        timeout=timeout,
    )


def get_resource_release_resource_usage(
    release_uid: str,
    *,
    start: int | float | None = None,
    end: int | float | None = None,
    timeout: int | None = None,
) -> dict[str, Any]:
    return _get_owner_observability(
        module_name="mainsequence.client.models_helpers",
        class_name="ResourceRelease",
        owner_uid=release_uid,
        action_name="get_resource_usage",
        action_kwargs={"start": start, "end": end},
        timeout=timeout,
    )


def delete_resource_release(
    *,
    release_uid: str,
    expected_release_kind: str | None = None,
    timeout: int | None = None,
) -> dict[str, Any]:
    try:

        def _delete(ClientResourceRelease):
            release = ClientResourceRelease.get(pk=str(release_uid), timeout=timeout)
            payload = _sdk_object_to_dict(release)
            actual_kind = _normalize_release_kind_value(payload.get("release_kind"))
            if expected_release_kind and actual_kind != expected_release_kind:
                raise ApiError(f"Resource release {release_uid} is not {expected_release_kind}.")
            release.delete()
            return payload

        return _run_sdk_model_operation(
            module_name="mainsequence.client.models_helpers",
            class_name="ResourceRelease",
            operation=_delete,
        )
    except Exception as e:
        err_name = type(e).__name__
        if err_name == "NotFoundError":
            raise ApiError(f"Resource release not found: {release_uid}") from e
        if isinstance(e, (ApiError, NotLoggedIn)):
            raise
        raise _as_cli_error(e) from e


def list_code_repository_jobs(
    *,
    code_repository_branch_uid: str,
    filters: dict[str, Any] | None = None,
    timeout: int | None = None,
) -> list[dict[str, Any]]:
    """
    List jobs for a CodeRepository via the SDK client model.

    Single source of truth:
      - delegates filtering and payload parsing to `Job.filter()`
    """
    tokens = get_tokens()
    access = (tokens.get("access") or "").strip()
    refresh = (tokens.get("refresh") or "").strip()
    if not access:
        raise NotLoggedIn("Not logged in.")

    endpoint = backend_url().rstrip("/")
    root_url = f"{endpoint}/api/v1"

    old_env = {
        "MAINSEQUENCE_AUTH_MODE": os.environ.get("MAINSEQUENCE_AUTH_MODE"),
        "MAINSEQUENCE_ACCESS_TOKEN": os.environ.get("MAINSEQUENCE_ACCESS_TOKEN"),
        "MAINSEQUENCE_REFRESH_TOKEN": os.environ.get("MAINSEQUENCE_REFRESH_TOKEN"),
        "MAINSEQUENCE_ENDPOINT": os.environ.get("MAINSEQUENCE_ENDPOINT"),
    }

    client_utils = None
    old_provider = None
    old_base_root_url = None
    old_job_root_url = None

    try:
        os.environ["MAINSEQUENCE_AUTH_MODE"] = "jwt"
        os.environ["MAINSEQUENCE_ACCESS_TOKEN"] = access
        if refresh:
            os.environ["MAINSEQUENCE_REFRESH_TOKEN"] = refresh
        else:
            os.environ.pop("MAINSEQUENCE_REFRESH_TOKEN", None)
        os.environ["MAINSEQUENCE_ENDPOINT"] = endpoint
        resolved_branch_uid = resolve_code_repository_branch_uid(code_repository_branch_uid)

        from mainsequence.client import utils as _client_utils
        from mainsequence.client.base import BaseObjectOrm
        from mainsequence.client.models_helpers import Job as ClientJob

        client_utils = _client_utils
        old_provider = getattr(client_utils.loaders, "provider", None)
        old_base_root_url = BaseObjectOrm.ROOT_URL
        old_job_root_url = getattr(ClientJob, "ROOT_URL", None)

        _set_client_utils_endpoint(client_utils, endpoint)
        client_utils.loaders.use_jwt(access=access, refresh=refresh or None)

        BaseObjectOrm.ROOT_URL = root_url
        ClientJob.ROOT_URL = root_url

        extra_filters = dict(filters or {})
        jobs = ClientJob.filter(
            timeout=timeout,
            **{**extra_filters, "code_repository_branch_uid": resolved_branch_uid},
        )

        out: list[dict[str, Any]] = []
        for job in jobs:
            if isinstance(job, dict):
                out.append(job)
            elif hasattr(job, "model_dump"):
                out.append(job.model_dump())
            else:
                out.append({"uid": getattr(job, "uid", None)})
        return out

    except Exception as e:
        err_name = type(e).__name__
        if err_name in {"AuthenticationError", "PermissionDeniedError"}:
            raise NotLoggedIn(str(e) or "Not logged in.") from e
        if err_name == "NotFoundError":
            raise ApiError(f"CodeRepositoryBranch not found: {code_repository_branch_uid}") from e
        raise _as_cli_error(e) from e
    finally:
        if client_utils is not None:
            try:
                client_utils.loaders.provider = old_provider
            except Exception:
                pass
        if old_base_root_url is not None:
            try:
                from mainsequence.client.base import BaseObjectOrm

                BaseObjectOrm.ROOT_URL = old_base_root_url
            except Exception:
                pass
        if old_job_root_url is not None:
            try:
                from mainsequence.client.models_helpers import Job as ClientJob

                ClientJob.ROOT_URL = old_job_root_url
            except Exception:
                pass

        for k, v in old_env.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v


def list_code_repository_resources(
    *,
    code_repository_branch_uid: str,
    repo_commit_sha: str,
    resource_type: str | None = None,
    filters: dict[str, Any] | None = None,
    timeout: int | None = None,
) -> list[dict[str, Any]]:
    """
    List resources for a CodeRepository and repository commit via the SDK client model.

    Single source of truth:
      - delegates filtering and payload parsing to `CodeRepositoryResource.filter()`
    """
    tokens = get_tokens()
    access = (tokens.get("access") or "").strip()
    refresh = (tokens.get("refresh") or "").strip()
    if not access:
        raise NotLoggedIn("Not logged in.")

    endpoint = backend_url().rstrip("/")
    root_url = f"{endpoint}/api/v1"

    old_env = {
        "MAINSEQUENCE_AUTH_MODE": os.environ.get("MAINSEQUENCE_AUTH_MODE"),
        "MAINSEQUENCE_ACCESS_TOKEN": os.environ.get("MAINSEQUENCE_ACCESS_TOKEN"),
        "MAINSEQUENCE_REFRESH_TOKEN": os.environ.get("MAINSEQUENCE_REFRESH_TOKEN"),
        "MAINSEQUENCE_ENDPOINT": os.environ.get("MAINSEQUENCE_ENDPOINT"),
    }

    client_utils = None
    old_provider = None
    old_base_root_url = None
    old_resource_root_url = None

    try:
        os.environ["MAINSEQUENCE_AUTH_MODE"] = "jwt"
        os.environ["MAINSEQUENCE_ACCESS_TOKEN"] = access
        if refresh:
            os.environ["MAINSEQUENCE_REFRESH_TOKEN"] = refresh
        else:
            os.environ.pop("MAINSEQUENCE_REFRESH_TOKEN", None)
        os.environ["MAINSEQUENCE_ENDPOINT"] = endpoint
        resolved_branch_uid = resolve_code_repository_branch_uid(code_repository_branch_uid)

        from mainsequence.client import utils as _client_utils
        from mainsequence.client.base import BaseObjectOrm
        from mainsequence.client.models_helpers import (
            CodeRepositoryResource as ClientCodeRepositoryResource,
        )

        client_utils = _client_utils
        old_provider = getattr(client_utils.loaders, "provider", None)
        old_base_root_url = BaseObjectOrm.ROOT_URL
        old_resource_root_url = getattr(ClientCodeRepositoryResource, "ROOT_URL", None)

        _set_client_utils_endpoint(client_utils, endpoint)
        client_utils.loaders.use_jwt(access=access, refresh=refresh or None)

        BaseObjectOrm.ROOT_URL = root_url
        ClientCodeRepositoryResource.ROOT_URL = root_url

        merged_filters: dict[str, Any] = dict(filters or {})
        merged_filters.update(
            {
                "code_repository_branch_uid": resolved_branch_uid,
                "repo_commit_sha": str(repo_commit_sha).strip(),
            }
        )
        normalized_resource_type = str(resource_type).strip() if resource_type is not None else ""
        if normalized_resource_type:
            merged_filters["resource_type"] = normalized_resource_type

        resources = ClientCodeRepositoryResource.filter(timeout=timeout, **merged_filters)

        out: list[dict[str, Any]] = []
        for resource in resources:
            if isinstance(resource, dict):
                out.append(resource)
            elif hasattr(resource, "model_dump"):
                out.append(resource.model_dump())
            else:
                out.append({"uid": getattr(resource, "uid", None)})
        return out

    except Exception as e:
        err_name = type(e).__name__
        if err_name in {"AuthenticationError", "PermissionDeniedError"}:
            raise NotLoggedIn(str(e) or "Not logged in.") from e
        if err_name == "NotFoundError":
            raise ApiError(f"CodeRepositoryBranch not found: {code_repository_branch_uid}") from e
        raise _as_cli_error(e) from e
    finally:
        if client_utils is not None:
            try:
                client_utils.loaders.provider = old_provider
            except Exception:
                pass
        if old_base_root_url is not None:
            try:
                from mainsequence.client.base import BaseObjectOrm

                BaseObjectOrm.ROOT_URL = old_base_root_url
            except Exception:
                pass
        if old_resource_root_url is not None:
            try:
                from mainsequence.client.models_helpers import (
                    CodeRepositoryResource as ClientCodeRepositoryResource,
                )

                ClientCodeRepositoryResource.ROOT_URL = old_resource_root_url
            except Exception:
                pass

        for k, v in old_env.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v




def list_constants(
    *,
    filters: dict[str, Any] | None = None,
    timeout: int | None = None,
) -> list[dict[str, Any]]:
    """
    List constants via SDK client model.

    Single source of truth:
      - delegates filtering and payload parsing to `Constant.filter()`
    """
    try:
        constants = _run_sdk_model_operation(
            module_name="mainsequence.client.models_foundry",
            class_name="Constant",
            operation=lambda ClientConstant: ClientConstant.filter(
                timeout=timeout,
                **dict(filters or {}),
            ),
        )
        return [_sdk_object_to_dict(constant) for constant in constants]
    except Exception as e:
        if isinstance(e, (ApiError, NotLoggedIn)):
            raise
        raise _as_cli_error(e) from e


def list_secrets(
    *,
    filters: dict[str, Any] | None = None,
    timeout: int | None = None,
) -> list[dict[str, Any]]:
    """
    List secrets via SDK client model.

    Single source of truth:
      - delegates filtering and payload parsing to `Secret.filter()`
    """
    try:
        secrets = _run_sdk_model_operation(
            module_name="mainsequence.client.models_foundry",
            class_name="Secret",
            operation=lambda ClientSecret: ClientSecret.filter(
                timeout=timeout,
                **dict(filters or {}),
            ),
        )
        return [_sdk_object_to_dict(secret) for secret in secrets]
    except Exception as e:
        if isinstance(e, (ApiError, NotLoggedIn)):
            raise
        raise _as_cli_error(e) from e


def get_secret(
    secret_uid: str,
    *,
    timeout: int | None = None,
) -> dict[str, Any]:
    """
    Retrieve one secret via SDK client model.

    Single source of truth:
      - delegates detail fetching and payload parsing to `Secret.get()`

    Reading a secret reads its current value, which needs the secret's
    `read_value` action. A refusal is not a missing session: it keeps the
    platform's message and names the policies that would allow it.
    """
    try:
        secret = _run_sdk_model_operation(
            module_name="mainsequence.client.models_foundry",
            class_name="Secret",
            operation=lambda ClientSecret: ClientSecret.get(
                pk=secret_uid,
                timeout=timeout,
            ),
        )
        return _sdk_object_to_dict(secret)
    except Exception as e:
        refusal = _permission_refusal(e)
        if refusal is not None:
            denied, policies = refusal
            raise ApiError(f"{denied}{policies}") from e
        err_name = type(e).__name__
        if err_name == "NotFoundError":
            raise ApiError(f"Secret not found: {secret_uid}") from e
        if isinstance(e, (ApiError, NotLoggedIn)):
            raise
        raise _as_cli_error(e) from e


def create_secret(
    *,
    name: str,
    value: str,
    timeout: int | None = None,
) -> dict[str, Any]:
    """
    Create one secret via SDK client model.

    Single source of truth:
      - delegates create payload and parsing to `Secret.create()`
    """
    try:
        secret = _run_sdk_model_operation(
            module_name="mainsequence.client.models_foundry",
            class_name="Secret",
            operation=lambda ClientSecret: ClientSecret.create(
                name=name,
                value=value,
                timeout=timeout,
            ),
        )
        return _sdk_object_to_dict(secret)
    except Exception as e:
        if isinstance(e, (ApiError, NotLoggedIn)):
            raise
        raise _as_cli_error(e) from e


def delete_secret(
    secret_uid: str,
    *,
    timeout: int | None = None,
) -> dict[str, Any]:
    """
    Delete one secret via SDK client model.

    Single source of truth:
      - delegates deletion to `Secret.delete()`

    The secret is read first, which needs its `read_value` action; deleting it
    needs its `delete` action. A refusal keeps the platform's message and names
    the policies that would allow it. A secret the platform manages answers 409.
    """
    try:

        def _delete(ClientSecret):
            secret = ClientSecret.get(pk=secret_uid, timeout=timeout)
            payload = _sdk_object_to_dict(secret)
            secret.delete(timeout=timeout)
            return payload

        return _run_sdk_model_operation(
            module_name="mainsequence.client.models_foundry",
            class_name="Secret",
            operation=_delete,
        )
    except Exception as e:
        refusal = _permission_refusal(e)
        if refusal is not None:
            denied, policies = refusal
            raise ApiError(f"{denied}{policies}") from e
        err_name = type(e).__name__
        if err_name == "NotFoundError":
            raise ApiError(f"Secret not found: {secret_uid}") from e
        if isinstance(e, (ApiError, NotLoggedIn)):
            raise
        raise _as_cli_error(e) from e


def get_constant(
    constant_uid: str,
    *,
    timeout: int | None = None,
) -> dict[str, Any]:
    """
    Retrieve one constant via SDK client model.

    Single source of truth:
      - delegates detail fetching and payload parsing to `Constant.get()`
    """
    try:
        constant = _run_sdk_model_operation(
            module_name="mainsequence.client.models_foundry",
            class_name="Constant",
            operation=lambda ClientConstant: ClientConstant.get_by_uid(
                str(constant_uid),
                timeout=timeout,
            ),
        )
        return _sdk_object_to_dict(constant)
    except Exception as e:
        err_name = type(e).__name__
        if err_name == "NotFoundError":
            raise ApiError(f"Constant not found: {constant_uid}") from e
        if isinstance(e, (ApiError, NotLoggedIn)):
            raise
        raise _as_cli_error(e) from e


def create_constant(
    *,
    name: str,
    value: Any,
    timeout: int | None = None,
) -> dict[str, Any]:
    """
    Create one constant via SDK client model.

    Single source of truth:
      - delegates create payload and parsing to `Constant.create()`
    """
    try:
        constant = _run_sdk_model_operation(
            module_name="mainsequence.client.models_foundry",
            class_name="Constant",
            operation=lambda ClientConstant: ClientConstant.create(
                name=name,
                value=value,
                timeout=timeout,
            ),
        )
        return _sdk_object_to_dict(constant)
    except Exception as e:
        if isinstance(e, (ApiError, NotLoggedIn)):
            raise
        raise _as_cli_error(e) from e


def delete_constant(
    constant_uid: str,
    *,
    timeout: int | None = None,
) -> dict[str, Any]:
    """
    Delete one constant via SDK client model.

    Single source of truth:
      - delegates deletion to `Constant.delete()`
    """
    try:

        def _delete(ClientConstant):
            constant = ClientConstant.get_by_uid(str(constant_uid), timeout=timeout)
            payload = _sdk_object_to_dict(constant)
            constant.delete(timeout=timeout)
            return payload

        return _run_sdk_model_operation(
            module_name="mainsequence.client.models_foundry",
            class_name="Constant",
            operation=_delete,
        )
    except Exception as e:
        err_name = type(e).__name__
        if err_name == "NotFoundError":
            raise ApiError(f"Constant not found: {constant_uid}") from e
        if isinstance(e, (ApiError, NotLoggedIn)):
            raise
        raise _as_cli_error(e) from e


def _get_client_object_by_lookup(
    ClientObject,
    *,
    object_uid: int | str,
    lookup_field: str,
    timeout: int | None = None,
):
    if lookup_field != "uid":
        raise ApiError(f"Unsupported public lookup field: {lookup_field}")
    return ClientObject.get_by_uid(str(object_uid), timeout=timeout)


def _mutate_labelable_object_labels(
    *,
    module_name: str,
    class_name: str,
    object_uid: int | str,
    action_name: str,
    labels: list[str],
    object_lookup_field: str = "uid",
    timeout: int | None = None,
) -> dict[str, Any]:
    try:
        payload = _run_sdk_model_operation(
            module_name=module_name,
            class_name=class_name,
            operation=lambda ClientObject: getattr(
                _get_client_object_by_lookup(
                    ClientObject,
                    object_uid=object_uid,
                    lookup_field=object_lookup_field,
                    timeout=timeout,
                ),
                action_name,
            )(labels, timeout=timeout),
        )
        return _sdk_object_to_dict(payload)
    except Exception as e:
        err_name = type(e).__name__
        if err_name == "NotFoundError":
            raise ApiError(f"{class_name} not found: {object_uid}") from e
        if isinstance(e, (ApiError, NotLoggedIn)):
            raise
        raise _as_cli_error(e) from e


def _run_object_access_operation(
    class_name: str,
    object_uid: str,
    operation,
    *,
    module_name: str = "mainsequence.client.models_foundry",
):
    """
    Run `operation(obj)` on one object whose access is decided by policies, by its UID alone.

    `class_name` is `Constant`, `Secret` or `CodeRepository`, from `module_name`'s
    default, `Agent` from `mainsequence.client.agent_runtime_models`, or
    `ResourceRelease` or `Job` from `mainsequence.client.models_helpers`. Their
    access routes need no Organization Environment, while reading a Constant or
    a Secret needs the current branch's. The object is therefore not read first:
    the instance `operation` receives carries only its UID, which is all the
    access methods use. An object that cannot be reached is reported as not
    found. A refused action is not a missing session: it keeps the platform's
    message and names the policies that would allow it, as for teams; a refusal
    that names no policy, such as a missing product role, keeps the platform's
    message alone. Every other failure keeps its message; the command that
    called says what failed.
    """

    def _run(ClientModel):
        return operation(ClientModel.model_construct(uid=str(object_uid)))

    try:
        return _run_sdk_model_operation(
            module_name=module_name,
            class_name=class_name,
            operation=_run,
        )
    except Exception as e:
        refusal = _permission_refusal(e)
        if refusal is not None:
            denied, policies = refusal
            raise ApiError(f"{denied}{policies}") from e
        if type(e).__name__ == "NotFoundError":
            raise ApiError(f"{class_name} not found: {object_uid}") from e
        if isinstance(e, (ApiError, NotLoggedIn)):
            raise
        raise ApiError(str(e)) from e


def get_constant_access(
    constant_uid: str,
    *,
    timeout: int | None = None,
) -> dict[str, Any]:
    """
    Read the policies attached to a constant via `Constant.get_access()`.
    """
    listing = _run_object_access_operation(
        "Constant",
        constant_uid,
        lambda constant: constant.get_access(timeout=timeout),
    )
    return _sdk_object_to_dict(listing)


def attach_constant_policy(
    constant_uid: str,
    *,
    policy: str,
    principal_type: str,
    principal_uid: str,
    timeout: int | None = None,
) -> dict[str, Any]:
    """
    Attach a policy on a constant to a user or a team via `Constant.attach_policy()`.
    """
    binding = _run_object_access_operation(
        "Constant",
        constant_uid,
        lambda constant: constant.attach_policy(
            policy,
            principal_type=principal_type,
            principal_uid=str(principal_uid),
            timeout=timeout,
        ),
    )
    return _sdk_object_to_dict(binding)


def detach_constant_policy(
    constant_uid: str,
    binding_uid: str,
    *,
    timeout: int | None = None,
) -> None:
    """
    Detach one policy binding from a constant via `Constant.detach_policy()`.
    """
    _run_object_access_operation(
        "Constant",
        constant_uid,
        lambda constant: constant.detach_policy(str(binding_uid), timeout=timeout),
    )


def explain_constant_access(
    constant_uid: str,
    *,
    action: str,
    principal_uid: str | None = None,
    timeout: int | None = None,
) -> dict[str, Any]:
    """
    Explain why a user may or may not perform an action on a constant.

    Uses `Constant.explain_access()`.
    """
    explanation = _run_object_access_operation(
        "Constant",
        constant_uid,
        lambda constant: constant.explain_access(
            action,
            principal_uid=str(principal_uid) if principal_uid is not None else None,
            timeout=timeout,
        ),
    )
    return _sdk_object_to_dict(explanation)


def get_secret_access(
    secret_uid: str,
    *,
    timeout: int | None = None,
) -> dict[str, Any]:
    """
    Read the policies attached to a secret via `Secret.get_access()`.
    """
    listing = _run_object_access_operation(
        "Secret",
        secret_uid,
        lambda secret: secret.get_access(timeout=timeout),
    )
    return _sdk_object_to_dict(listing)


def attach_secret_policy(
    secret_uid: str,
    *,
    policy: str,
    principal_type: str,
    principal_uid: str,
    timeout: int | None = None,
) -> dict[str, Any]:
    """
    Attach a policy on a secret to a user or a team via `Secret.attach_policy()`.
    """
    binding = _run_object_access_operation(
        "Secret",
        secret_uid,
        lambda secret: secret.attach_policy(
            policy,
            principal_type=principal_type,
            principal_uid=str(principal_uid),
            timeout=timeout,
        ),
    )
    return _sdk_object_to_dict(binding)


def detach_secret_policy(
    secret_uid: str,
    binding_uid: str,
    *,
    timeout: int | None = None,
) -> None:
    """
    Detach one policy binding from a secret via `Secret.detach_policy()`.
    """
    _run_object_access_operation(
        "Secret",
        secret_uid,
        lambda secret: secret.detach_policy(str(binding_uid), timeout=timeout),
    )


def explain_secret_access(
    secret_uid: str,
    *,
    action: str,
    principal_uid: str | None = None,
    timeout: int | None = None,
) -> dict[str, Any]:
    """
    Explain why a user may or may not perform an action on a secret.

    Uses `Secret.explain_access()`.
    """
    explanation = _run_object_access_operation(
        "Secret",
        secret_uid,
        lambda secret: secret.explain_access(
            action,
            principal_uid=str(principal_uid) if principal_uid is not None else None,
            timeout=timeout,
        ),
    )
    return _sdk_object_to_dict(explanation)


def get_code_repository_access(
    code_repository_uid: str,
    *,
    timeout: int | None = None,
) -> dict[str, Any]:
    """
    Read the policies attached to a code repository via `CodeRepository.get_access()`.
    """
    listing = _run_object_access_operation(
        "CodeRepository",
        code_repository_uid,
        lambda code_repository: code_repository.get_access(timeout=timeout),
    )
    return _sdk_object_to_dict(listing)


def attach_code_repository_policy(
    code_repository_uid: str,
    *,
    policy: str,
    principal_type: str,
    principal_uid: str,
    timeout: int | None = None,
) -> dict[str, Any]:
    """
    Attach a policy on a code repository to a user or a team via `CodeRepository.attach_policy()`.
    """
    binding = _run_object_access_operation(
        "CodeRepository",
        code_repository_uid,
        lambda code_repository: code_repository.attach_policy(
            policy,
            principal_type=principal_type,
            principal_uid=str(principal_uid),
            timeout=timeout,
        ),
    )
    return _sdk_object_to_dict(binding)


def detach_code_repository_policy(
    code_repository_uid: str,
    binding_uid: str,
    *,
    timeout: int | None = None,
) -> None:
    """
    Detach one policy binding from a code repository via `CodeRepository.detach_policy()`.
    """
    _run_object_access_operation(
        "CodeRepository",
        code_repository_uid,
        lambda code_repository: code_repository.detach_policy(str(binding_uid), timeout=timeout),
    )


def explain_code_repository_access(
    code_repository_uid: str,
    *,
    action: str,
    principal_uid: str | None = None,
    timeout: int | None = None,
) -> dict[str, Any]:
    """
    Explain why a user may or may not perform an action on a code repository.

    Uses `CodeRepository.explain_access()`.
    """
    explanation = _run_object_access_operation(
        "CodeRepository",
        code_repository_uid,
        lambda code_repository: code_repository.explain_access(
            action,
            principal_uid=str(principal_uid) if principal_uid is not None else None,
            timeout=timeout,
        ),
    )
    return _sdk_object_to_dict(explanation)


def get_agent_access(
    agent_uid: str,
    *,
    timeout: int | None = None,
) -> dict[str, Any]:
    """
    Read the policies attached to an Agent via `Agent.get_access()`.
    """
    listing = _run_object_access_operation(
        "Agent",
        agent_uid,
        lambda agent: agent.get_access(timeout=timeout),
        module_name="mainsequence.client.agent_runtime_models",
    )
    return _sdk_object_to_dict(listing)


def attach_agent_policy(
    agent_uid: str,
    *,
    policy: str,
    principal_type: str,
    principal_uid: str,
    timeout: int | None = None,
) -> dict[str, Any]:
    """
    Attach a policy on an Agent to a user or a team via `Agent.attach_policy()`.
    """
    binding = _run_object_access_operation(
        "Agent",
        agent_uid,
        lambda agent: agent.attach_policy(
            policy,
            principal_type=principal_type,
            principal_uid=str(principal_uid),
            timeout=timeout,
        ),
        module_name="mainsequence.client.agent_runtime_models",
    )
    return _sdk_object_to_dict(binding)


def detach_agent_policy(
    agent_uid: str,
    binding_uid: str,
    *,
    timeout: int | None = None,
) -> None:
    """
    Detach one policy binding from an Agent via `Agent.detach_policy()`.
    """
    _run_object_access_operation(
        "Agent",
        agent_uid,
        lambda agent: agent.detach_policy(str(binding_uid), timeout=timeout),
        module_name="mainsequence.client.agent_runtime_models",
    )


def explain_agent_access(
    agent_uid: str,
    *,
    action: str,
    principal_uid: str | None = None,
    timeout: int | None = None,
) -> dict[str, Any]:
    """
    Explain why a user may or may not perform an action on an Agent.

    Uses `Agent.explain_access()`.
    """
    explanation = _run_object_access_operation(
        "Agent",
        agent_uid,
        lambda agent: agent.explain_access(
            action,
            principal_uid=str(principal_uid) if principal_uid is not None else None,
            timeout=timeout,
        ),
        module_name="mainsequence.client.agent_runtime_models",
    )
    return _sdk_object_to_dict(explanation)


def get_resource_release_access(
    release_uid: str,
    *,
    timeout: int | None = None,
) -> dict[str, Any]:
    """
    Read the policies attached to a resource release via `ResourceRelease.get_access()`.
    """
    listing = _run_object_access_operation(
        "ResourceRelease",
        release_uid,
        lambda release: release.get_access(timeout=timeout),
        module_name="mainsequence.client.models_helpers",
    )
    return _sdk_object_to_dict(listing)


def attach_resource_release_policy(
    release_uid: str,
    *,
    policy: str,
    principal_type: str,
    principal_uid: str,
    timeout: int | None = None,
) -> dict[str, Any]:
    """
    Attach a policy on a resource release to a user or a team via `ResourceRelease.attach_policy()`.
    """
    binding = _run_object_access_operation(
        "ResourceRelease",
        release_uid,
        lambda release: release.attach_policy(
            policy,
            principal_type=principal_type,
            principal_uid=str(principal_uid),
            timeout=timeout,
        ),
        module_name="mainsequence.client.models_helpers",
    )
    return _sdk_object_to_dict(binding)


def detach_resource_release_policy(
    release_uid: str,
    binding_uid: str,
    *,
    timeout: int | None = None,
) -> None:
    """
    Detach one policy binding from a resource release via `ResourceRelease.detach_policy()`.
    """
    _run_object_access_operation(
        "ResourceRelease",
        release_uid,
        lambda release: release.detach_policy(str(binding_uid), timeout=timeout),
        module_name="mainsequence.client.models_helpers",
    )


def explain_resource_release_access(
    release_uid: str,
    *,
    action: str,
    principal_uid: str | None = None,
    timeout: int | None = None,
) -> dict[str, Any]:
    """
    Explain why a user may or may not perform an action on a resource release.

    Uses `ResourceRelease.explain_access()`.
    """
    explanation = _run_object_access_operation(
        "ResourceRelease",
        release_uid,
        lambda release: release.explain_access(
            action,
            principal_uid=str(principal_uid) if principal_uid is not None else None,
            timeout=timeout,
        ),
        module_name="mainsequence.client.models_helpers",
    )
    return _sdk_object_to_dict(explanation)


def get_code_repository_job_access(
    job_uid: str,
    *,
    timeout: int | None = None,
) -> dict[str, Any]:
    """
    Read the policies attached to a Job via `Job.get_access()`.
    """
    listing = _run_object_access_operation(
        "Job",
        job_uid,
        lambda job: job.get_access(timeout=timeout),
        module_name="mainsequence.client.models_helpers",
    )
    return _sdk_object_to_dict(listing)


def attach_code_repository_job_policy(
    job_uid: str,
    *,
    policy: str,
    principal_type: str,
    principal_uid: str,
    timeout: int | None = None,
) -> dict[str, Any]:
    """
    Attach a policy on a Job to a user or a team via `Job.attach_policy()`.
    """
    binding = _run_object_access_operation(
        "Job",
        job_uid,
        lambda job: job.attach_policy(
            policy,
            principal_type=principal_type,
            principal_uid=str(principal_uid),
            timeout=timeout,
        ),
        module_name="mainsequence.client.models_helpers",
    )
    return _sdk_object_to_dict(binding)


def detach_code_repository_job_policy(
    job_uid: str,
    binding_uid: str,
    *,
    timeout: int | None = None,
) -> None:
    """
    Detach one policy binding from a Job via `Job.detach_policy()`.
    """
    _run_object_access_operation(
        "Job",
        job_uid,
        lambda job: job.detach_policy(str(binding_uid), timeout=timeout),
        module_name="mainsequence.client.models_helpers",
    )


def explain_code_repository_job_access(
    job_uid: str,
    *,
    action: str,
    principal_uid: str | None = None,
    timeout: int | None = None,
) -> dict[str, Any]:
    """
    Explain why a user may or may not perform an action on a Job.

    Uses `Job.explain_access()`.
    """
    explanation = _run_object_access_operation(
        "Job",
        job_uid,
        lambda job: job.explain_access(
            action,
            principal_uid=str(principal_uid) if principal_uid is not None else None,
            timeout=timeout,
        ),
        module_name="mainsequence.client.models_helpers",
    )
    return _sdk_object_to_dict(explanation)


def update_code_repository_job_scheduled_command_args(
    job_uid: str,
    *,
    scheduled_command_args: list[str],
) -> dict[str, Any]:
    """Replace the persisted argv used by future scheduler-created JobRuns."""
    try:
        job = _run_sdk_model_operation(
            module_name="mainsequence.client.models_helpers",
            class_name="Job",
            operation=lambda ClientJob: ClientJob.patch_by_uid(
                str(job_uid),
                scheduled_command_args=scheduled_command_args,
            ),
        )
        return _sdk_object_to_dict(job)
    except Exception as e:
        err_name = type(e).__name__
        if err_name == "NotFoundError":
            raise ApiError(f"Job not found: {job_uid}") from e
        if isinstance(e, (ApiError, NotLoggedIn)):
            raise
        raise _as_cli_error(e) from e


def get_code_repository_job(
    job_uid: str,
    *,
    timeout: int | None = None,
) -> dict[str, Any]:
    """
    Retrieve one CodeRepository job via the SDK client model.
    """
    try:
        job = _run_sdk_model_operation(
            module_name="mainsequence.client.models_helpers",
            class_name="Job",
            operation=lambda ClientJob: ClientJob.get_by_uid(str(job_uid), timeout=timeout),
        )
        return _sdk_object_to_dict(job)
    except Exception as e:
        err_name = type(e).__name__
        if err_name == "NotFoundError":
            raise ApiError(f"Job not found: {job_uid}") from e
        if isinstance(e, (ApiError, NotLoggedIn)):
            raise
        raise _as_cli_error(e) from e


def run_code_repository_job(
    job_uid: str,
    *,
    command_args: list[str] | None = None,
    cpu_request: str | None = None,
    memory_request: str | None = None,
    gpu_request: str | None = None,
    gpu_type: str | None = None,
    timeout: int | None = None,
) -> dict[str, Any]:
    """
    Run a CodeRepository job via the SDK client model.

    Single source of truth:
      - delegates request behavior to `Job.run_job()`, which sends the per-run
        compute fields only when they are given
    """
    tokens = get_tokens()
    access = (tokens.get("access") or "").strip()
    refresh = (tokens.get("refresh") or "").strip()
    if not access:
        raise NotLoggedIn("Not logged in.")

    endpoint = backend_url().rstrip("/")
    root_url = f"{endpoint}/api/v1"

    old_env = {
        "MAINSEQUENCE_AUTH_MODE": os.environ.get("MAINSEQUENCE_AUTH_MODE"),
        "MAINSEQUENCE_ACCESS_TOKEN": os.environ.get("MAINSEQUENCE_ACCESS_TOKEN"),
        "MAINSEQUENCE_REFRESH_TOKEN": os.environ.get("MAINSEQUENCE_REFRESH_TOKEN"),
        "MAINSEQUENCE_ENDPOINT": os.environ.get("MAINSEQUENCE_ENDPOINT"),
    }

    client_utils = None
    old_provider = None
    old_base_root_url = None
    old_job_root_url = None

    try:
        os.environ["MAINSEQUENCE_AUTH_MODE"] = "jwt"
        os.environ["MAINSEQUENCE_ACCESS_TOKEN"] = access
        if refresh:
            os.environ["MAINSEQUENCE_REFRESH_TOKEN"] = refresh
        else:
            os.environ.pop("MAINSEQUENCE_REFRESH_TOKEN", None)
        os.environ["MAINSEQUENCE_ENDPOINT"] = endpoint

        from mainsequence.client import utils as _client_utils
        from mainsequence.client.base import BaseObjectOrm
        from mainsequence.client.models_helpers import Job as ClientJob

        client_utils = _client_utils
        old_provider = getattr(client_utils.loaders, "provider", None)
        old_base_root_url = BaseObjectOrm.ROOT_URL
        old_job_root_url = getattr(ClientJob, "ROOT_URL", None)

        _set_client_utils_endpoint(client_utils, endpoint)
        client_utils.loaders.use_jwt(access=access, refresh=refresh or None)

        BaseObjectOrm.ROOT_URL = root_url
        ClientJob.ROOT_URL = root_url

        job = ClientJob.get_by_uid(str(job_uid), timeout=timeout)
        payload = job.run_job(
            timeout=timeout,
            command_args=command_args,
            cpu_request=cpu_request,
            memory_request=memory_request,
            gpu_request=gpu_request,
            gpu_type=gpu_type,
        )
        effective_tokens: list[str] = []
        execution_path = str(getattr(job, "execution_path", "") or "").strip()
        if execution_path:
            effective_tokens.append(execution_path)
        if command_args:
            effective_tokens.extend(str(arg) for arg in command_args)
        effective_run = shlex.join(effective_tokens) if effective_tokens else None
        if isinstance(payload, dict):
            if effective_run:
                payload.setdefault("effective_run", effective_run)
            if command_args is not None:
                payload.setdefault("command_args", list(command_args))
            return payload
        if hasattr(payload, "model_dump"):
            payload = payload.model_dump()
            if effective_run:
                payload.setdefault("effective_run", effective_run)
            if command_args is not None:
                payload.setdefault("command_args", list(command_args))
            return payload
        out = {"job_uid": str(job_uid)}
        if effective_run:
            out["effective_run"] = effective_run
        if command_args is not None:
            out["command_args"] = list(command_args)
        return out

    except Exception as e:
        err_name = type(e).__name__
        if err_name in {"AuthenticationError", "PermissionDeniedError"}:
            raise NotLoggedIn(str(e) or "Not logged in.") from e
        if err_name == "NotFoundError":
            raise ApiError(f"Job not found: {job_uid}") from e
        raise _as_cli_error(e) from e
    finally:
        if client_utils is not None:
            try:
                client_utils.loaders.provider = old_provider
            except Exception:
                pass
        if old_base_root_url is not None:
            try:
                from mainsequence.client.base import BaseObjectOrm

                BaseObjectOrm.ROOT_URL = old_base_root_url
            except Exception:
                pass
        if old_job_root_url is not None:
            try:
                from mainsequence.client.models_helpers import Job as ClientJob

                ClientJob.ROOT_URL = old_job_root_url
            except Exception:
                pass

        for k, v in old_env.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v


def list_code_repository_job_runs(
    *,
    job_uid: str,
    filters: dict[str, Any] | None = None,
    timeout: int | None = None,
) -> list[dict[str, Any]]:
    """
    List job runs via SDK client model.

    Single source of truth:
      - delegates response parsing to `JobRun.filter()`
    """
    tokens = get_tokens()
    access = (tokens.get("access") or "").strip()
    refresh = (tokens.get("refresh") or "").strip()
    if not access:
        raise NotLoggedIn("Not logged in.")

    endpoint = backend_url().rstrip("/")
    root_url = f"{endpoint}/api/v1"

    old_env = {
        "MAINSEQUENCE_AUTH_MODE": os.environ.get("MAINSEQUENCE_AUTH_MODE"),
        "MAINSEQUENCE_ACCESS_TOKEN": os.environ.get("MAINSEQUENCE_ACCESS_TOKEN"),
        "MAINSEQUENCE_REFRESH_TOKEN": os.environ.get("MAINSEQUENCE_REFRESH_TOKEN"),
        "MAINSEQUENCE_ENDPOINT": os.environ.get("MAINSEQUENCE_ENDPOINT"),
    }

    client_utils = None
    old_provider = None
    old_base_root_url = None
    old_job_run_root_url = None

    try:
        os.environ["MAINSEQUENCE_AUTH_MODE"] = "jwt"
        os.environ["MAINSEQUENCE_ACCESS_TOKEN"] = access
        if refresh:
            os.environ["MAINSEQUENCE_REFRESH_TOKEN"] = refresh
        else:
            os.environ.pop("MAINSEQUENCE_REFRESH_TOKEN", None)
        os.environ["MAINSEQUENCE_ENDPOINT"] = endpoint

        from mainsequence.client import utils as _client_utils
        from mainsequence.client.base import BaseObjectOrm
        from mainsequence.client.models_helpers import JobRun as ClientJobRun

        client_utils = _client_utils
        old_provider = getattr(client_utils.loaders, "provider", None)
        old_base_root_url = BaseObjectOrm.ROOT_URL
        old_job_run_root_url = getattr(ClientJobRun, "ROOT_URL", None)

        _set_client_utils_endpoint(client_utils, endpoint)
        client_utils.loaders.use_jwt(access=access, refresh=refresh or None)

        BaseObjectOrm.ROOT_URL = root_url
        ClientJobRun.ROOT_URL = root_url

        merged_filters = dict(filters or {})
        merged_filters["job__uid"] = str(job_uid)
        runs = ClientJobRun.filter(timeout=timeout, **merged_filters)
        out: list[dict[str, Any]] = []
        for run in runs:
            if isinstance(run, dict):
                out.append(run)
            elif hasattr(run, "model_dump"):
                out.append(run.model_dump())
            else:
                out.append({"uid": getattr(run, "uid", None)})
        return out

    except Exception as e:
        err_name = type(e).__name__
        if err_name in {"AuthenticationError", "PermissionDeniedError"}:
            raise NotLoggedIn(str(e) or "Not logged in.") from e
        if err_name == "NotFoundError":
            raise ApiError(f"Job not found: {job_uid}") from e
        raise _as_cli_error(e) from e
    finally:
        if client_utils is not None:
            try:
                client_utils.loaders.provider = old_provider
            except Exception:
                pass
        if old_base_root_url is not None:
            try:
                from mainsequence.client.base import BaseObjectOrm

                BaseObjectOrm.ROOT_URL = old_base_root_url
            except Exception:
                pass
        if old_job_run_root_url is not None:
            try:
                from mainsequence.client.models_helpers import JobRun as ClientJobRun

                ClientJobRun.ROOT_URL = old_job_run_root_url
            except Exception:
                pass

        for k, v in old_env.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v


def get_code_repository_job_run_logs(
    job_run_uid: str,
    *,
    start: int | float | None = None,
    end: int | float | None = None,
    cursor: str | None = None,
    limit: int | None = None,
    severity: str | None = None,
    request_id: str | None = None,
    event: str | None = None,
    outcome: str | None = None,
    timeout: int | None = None,
) -> dict[str, Any]:
    """
    Fetch job run logs via SDK client model.

    Single source of truth:
      - delegates request behavior to `JobRun.get_logs()`
    """
    tokens = get_tokens()
    access = (tokens.get("access") or "").strip()
    refresh = (tokens.get("refresh") or "").strip()
    if not access:
        raise NotLoggedIn("Not logged in.")

    endpoint = backend_url().rstrip("/")
    root_url = f"{endpoint}/api/v1"

    old_env = {
        "MAINSEQUENCE_AUTH_MODE": os.environ.get("MAINSEQUENCE_AUTH_MODE"),
        "MAINSEQUENCE_ACCESS_TOKEN": os.environ.get("MAINSEQUENCE_ACCESS_TOKEN"),
        "MAINSEQUENCE_REFRESH_TOKEN": os.environ.get("MAINSEQUENCE_REFRESH_TOKEN"),
        "MAINSEQUENCE_ENDPOINT": os.environ.get("MAINSEQUENCE_ENDPOINT"),
    }

    client_utils = None
    old_provider = None
    old_base_root_url = None
    old_job_run_root_url = None

    try:
        os.environ["MAINSEQUENCE_AUTH_MODE"] = "jwt"
        os.environ["MAINSEQUENCE_ACCESS_TOKEN"] = access
        if refresh:
            os.environ["MAINSEQUENCE_REFRESH_TOKEN"] = refresh
        else:
            os.environ.pop("MAINSEQUENCE_REFRESH_TOKEN", None)
        os.environ["MAINSEQUENCE_ENDPOINT"] = endpoint

        from mainsequence.client import utils as _client_utils
        from mainsequence.client.base import BaseObjectOrm
        from mainsequence.client.models_helpers import JobRun as ClientJobRun

        client_utils = _client_utils
        old_provider = getattr(client_utils.loaders, "provider", None)
        old_base_root_url = BaseObjectOrm.ROOT_URL
        old_job_run_root_url = getattr(ClientJobRun, "ROOT_URL", None)

        _set_client_utils_endpoint(client_utils, endpoint)
        client_utils.loaders.use_jwt(access=access, refresh=refresh or None)

        BaseObjectOrm.ROOT_URL = root_url
        ClientJobRun.ROOT_URL = root_url

        job_run = ClientJobRun.get(pk=job_run_uid, timeout=timeout)
        result = job_run.get_logs(
            start=start,
            end=end,
            cursor=cursor,
            limit=limit,
            severity=severity,
            request_id=request_id,
            event=event,
            outcome=outcome,
            timeout=timeout,
        )
        payload = _sdk_object_to_dict(result)
        payload["job_run_uid"] = str(job_run.uid or job_run_uid)
        payload["status"] = job_run.status
        return payload

    except Exception as e:
        err_name = type(e).__name__
        if err_name in {"AuthenticationError", "PermissionDeniedError"}:
            raise NotLoggedIn(str(e) or "Not logged in.") from e
        if err_name == "NotFoundError":
            raise ApiError(f"Job run not found: {job_run_uid}") from e
        raise _as_cli_error(e) from e
    finally:
        if client_utils is not None:
            try:
                client_utils.loaders.provider = old_provider
            except Exception:
                pass
        if old_base_root_url is not None:
            try:
                from mainsequence.client.base import BaseObjectOrm

                BaseObjectOrm.ROOT_URL = old_base_root_url
            except Exception:
                pass
        if old_job_run_root_url is not None:
            try:
                from mainsequence.client.models_helpers import JobRun as ClientJobRun

                ClientJobRun.ROOT_URL = old_job_run_root_url
            except Exception:
                pass

        for k, v in old_env.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v


def get_code_repository_job_run_resource_usage(
    job_run_uid: str,
    *,
    start: int | float | None = None,
    end: int | float | None = None,
    timeout: int | None = None,
) -> dict[str, Any]:
    return _get_owner_observability(
        module_name="mainsequence.client.models_helpers",
        class_name="JobRun",
        owner_uid=job_run_uid,
        action_name="get_resource_usage",
        action_kwargs={"start": start, "end": end},
        timeout=timeout,
    )


def _json_results(r: requests.Response) -> list[dict]:
    """
    Return list-like API payloads for DRF list endpoints.
    """
    data = r.json() if r.headers.get("content-type", "").startswith("application/json") else {}
    if isinstance(data, list):
        return data
    if isinstance(data, dict):
        results = data.get("results")
        if isinstance(results, list):
            return results
    return []


def _mcp_client_version() -> str:
    try:
        return importlib.metadata.version("mainsequence")
    except importlib.metadata.PackageNotFoundError:
        return "unknown"


def fetch_platform_code_repository_skill_catalog() -> PlatformCodeRepositorySkillCatalog:
    """Fetch and validate the server-owned platform skills through authenticated MCP."""

    initialize_result = _mcp_json_rpc(
        "initialize",
        {
            "protocolVersion": MCP_PROTOCOL_VERSION,
            "capabilities": {},
            "clientInfo": {
                "name": MCP_CLIENT_NAME,
                "version": _mcp_client_version(),
            },
        },
        request_id=1,
    )
    negotiated_protocol_version = initialize_result.get("protocolVersion")
    if negotiated_protocol_version != MCP_PROTOCOL_VERSION:
        raise ApiError(
            "MCP initialize negotiated an unsupported protocol version: "
            f"{negotiated_protocol_version!r}."
        )
    server_capabilities = initialize_result.get("capabilities")
    if not isinstance(server_capabilities, dict) or not isinstance(
        server_capabilities.get("resources"), dict
    ):
        raise ApiError("MCP server did not advertise resource support.")

    resources: list[Any] = []
    request_id = 2
    cursor: str | None = None
    seen_cursors: set[str] = set()
    for _page_number in range(MCP_MAX_RESOURCE_PAGES):
        params = {} if cursor is None else {"cursor": cursor}
        list_result = _mcp_json_rpc(
            "resources/list",
            params,
            request_id=request_id,
            protocol_version=MCP_PROTOCOL_VERSION,
        )
        request_id += 1
        page_resources = list_result.get("resources")
        if not isinstance(page_resources, list):
            raise ApiError("MCP resources/list did not return a resource array.")
        resources.extend(page_resources)

        next_cursor = list_result.get("nextCursor")
        if next_cursor is None:
            break
        if (
            not isinstance(next_cursor, str)
            or not next_cursor.strip()
            or next_cursor != next_cursor.strip()
        ):
            raise ApiError("MCP resources/list returned an invalid nextCursor.")
        if next_cursor in seen_cursors:
            raise ApiError("MCP resources/list repeated a pagination cursor.")
        seen_cursors.add(next_cursor)
        cursor = next_cursor
    else:
        raise ApiError(
            f"MCP resources/list exceeded the {MCP_MAX_RESOURCE_PAGES}-page safety limit."
        )

    resources_by_uri: dict[str, dict[str, Any]] = {}
    for raw_resource in resources:
        if not isinstance(raw_resource, dict):
            raise ApiError("MCP resources/list returned a non-object resource.")
        uri = raw_resource.get("uri")
        if not isinstance(uri, str) or not uri.strip() or uri != uri.strip():
            raise ApiError("MCP resources/list returned a resource without a URI.")
        if uri in resources_by_uri:
            raise ApiError(f"MCP resources/list returned duplicate URI {uri!r}.")
        resources_by_uri[uri] = raw_resource

    ontology_list_row = resources_by_uri.get(PLATFORM_ONTOLOGY_URI)
    if ontology_list_row is None:
        raise ApiError(f"MCP resources/list did not return {PLATFORM_ONTOLOGY_URI!r}.")

    def _read_resource(uri: str, raw_resource: dict[str, Any]) -> dict[str, Any]:
        nonlocal request_id

        read_result = _mcp_json_rpc(
            "resources/read",
            {"uri": uri},
            request_id=request_id,
            protocol_version=MCP_PROTOCOL_VERSION,
        )
        request_id += 1
        contents = read_result.get("contents")
        if not isinstance(contents, list) or len(contents) != 1:
            raise ApiError(f"MCP resources/read for {uri!r} must return exactly one content item.")
        content = contents[0]
        if not isinstance(content, dict):
            raise ApiError(f"MCP resources/read for {uri!r} returned a non-object content item.")
        return {**raw_resource, "_content": content}

    ontology_row = _read_resource(PLATFORM_ONTOLOGY_URI, ontology_list_row)
    try:
        declarations = parse_platform_code_repository_skill_declarations(
            ontology_row["_content"].get("text")
        )
        listed_skill_uris = {
            uri for uri in resources_by_uri if uri.startswith(PLATFORM_SKILL_URI_PREFIX)
        }
        validate_platform_code_repository_skill_membership(
            declarations,
            listed_skill_uris=listed_skill_uris,
        )

        platform_rows = [ontology_row]
        platform_rows.extend(
            _read_resource(declaration.uri, resources_by_uri[declaration.uri])
            for declaration in declarations
        )
        return parse_platform_code_repository_skill_catalog(
            platform_rows,
            source_url=_full(MCP_RESOURCE_PATH),
        )
    except CodeRepositorySkillAssemblyError as exc:
        raise ApiError(f"Platform MCP resource catalog is invalid: {exc}") from exc


def list_code_repository_base_images() -> list[dict]:
    """
    List available CodeRepositoryBaseImage rows.
    """
    r = authed("GET", "/api/v1/code-repository-base-images/")
    if not r.ok:
        raise ApiError(f"CodeRepository base images fetch failed ({r.status_code}).")
    return _json_results(r)


def list_github_organizations() -> list[dict]:
    """
    List available GitHub organizations for the current user.
    """
    r = authed("GET", "/api/v1/github-organizations/")
    if not r.ok:
        raise ApiError(f"GitHub organizations fetch failed ({r.status_code}).")
    return _json_results(r)


def create_code_repository(
    *,
    code_repository_name: str,
    code_repository_type: str = "python",
    default_base_image_uid: str | None = None,
    github_org_uid: str | None = None,
    bootstrap_organization_environment_uid: str | None = None,
    labels: list[str] | None = None,
) -> dict:
    """
    Create a new CodeRepository.
    """
    payload: dict[str, Any] = {
        "code_repository_name": code_repository_name,
        "code_repository_type": code_repository_type,
    }

    if default_base_image_uid not in (None, ""):
        payload["default_base_image_uid"] = str(default_base_image_uid)
    if github_org_uid not in (None, ""):
        payload["github_org_uid"] = str(github_org_uid)
    if bootstrap_organization_environment_uid not in (None, ""):
        payload["bootstrap_organization_environment_uid"] = str(
            bootstrap_organization_environment_uid
        )
    if labels is not None:
        payload["labels"] = list(labels)

    r = authed("POST", "/api/v1/code-repositories/", payload)
    if not r.ok:
        msg = r.text or ""
        try:
            if "application/json" in (r.headers.get("content-type") or "").lower():
                data = r.json()
                msg = data.get("detail") or data.get("message") or msg
        except Exception:
            pass
        raise ApiError(f"CodeRepository create failed ({r.status_code}). {msg}".strip())

    if not r.headers.get("content-type", "").startswith("application/json"):
        raise ApiError(
            f"CodeRepository create response was not JSON (content-type: {r.headers.get('content-type')})."
        )
    data = r.json()
    if not isinstance(data, dict):
        raise ApiError("CodeRepository create response had unexpected payload shape.")
    return data


def delete_code_repository(code_repository_uid: str) -> dict[str, Any] | None:
    """
    Delete a CodeRepository by public UID.

    Mirrors backend behavior:
      - DELETE /api/v1/code-repositories/{uid}/
    """
    normalized_uid = resolve_code_repository_uid(code_repository_uid)
    path = f"/api/v1/code-repositories/{normalized_uid}/"

    r = authed("DELETE", path)
    if not r.ok:
        msg = r.text or ""
        try:
            if "application/json" in (r.headers.get("content-type") or "").lower():
                data = r.json()
                msg = data.get("detail") or data.get("message") or msg
        except Exception:
            pass
        raise ApiError(f"CodeRepository delete failed ({r.status_code}). {msg}".strip())

    if r.content:
        try:
            return r.json()
        except Exception:
            return {"detail": (r.text or "").strip()} if (r.text or "").strip() else None
    return None


def bulk_delete_code_repositories(
    *,
    uids: list[str],
) -> dict[str, Any]:
    payload = {
        "selection": {"mode": "explicit", "uids": list(uids)},
        "options": {},
    }
    r = authed("POST", "/api/v1/code-repositories/bulk-delete/", payload)
    if not r.ok:
        raise ApiError(
            f"CodeRepository bulk delete failed ({r.status_code}). {(r.text or '').strip()}"
        )
    data = r.json()
    if not isinstance(data, dict):
        raise ApiError("CodeRepository bulk delete returned an unexpected payload.")
    return data


def add_deploy_key(code_repository_uid: str, key_title: str, public_key: str) -> None:
    """
    Add a deploy key for the CodeRepository.

    Note: The CLI command should treat this as best-effort (like the VS Code extension),
    because failures can happen if the key already exists or permissions differ.
    """
    r = authed(
        "POST",
        f"/api/v1/code-repositories/{resolve_code_repository_uid(code_repository_uid)}/add-deploy-key/",
        {"key_title": key_title, "public_key": public_key},
    )
    r.raise_for_status()
