"""Recorded model calls through Main Sequence's authenticated API."""

from __future__ import annotations

import base64
import mimetypes
import os
from copy import deepcopy
from pathlib import Path
from typing import Any
from uuid import UUID

import requests
from pydantic import BaseModel, ConfigDict, Field, ValidationError

from ..instrumentation.utils import DependencyCall
from . import utils
from .exceptions import raise_for_response


def _file_part(
    part_type: str,
    what: str,
    data: bytes | bytearray | memoryview | None,
    path: str | os.PathLike[str] | None,
    media_type: str | None,
) -> dict[str, str]:
    """A part that holds a file, given as bytes or as a path; ``what`` names it in errors."""
    if (data is None) == (path is None):
        raise ValueError(
            f"Give the {what} as data (its bytes) or as path (a file): one of the two."
        )
    if path is not None:
        if media_type is None:
            media_type, encoding = mimetypes.guess_file_type(path)
            if media_type is None or encoding is not None:
                raise ValueError(
                    f"The media type of {os.fspath(path)!r} cannot be told from its name; "
                    "pass media_type."
                )
        data = Path(path).read_bytes()
    elif not isinstance(data, (bytes, bytearray, memoryview)):
        raise TypeError(
            f"data must be the {what}'s bytes, not {type(data).__name__}; pass a file as path=."
        )
    elif media_type is None:
        raise ValueError(f"media_type is required when the {what} is given as bytes.")
    return {
        "type": part_type,
        "media_type": media_type,
        "data": base64.b64encode(data).decode("ascii"),
    }


def inference_image_part(
    data: bytes | bytearray | memoryview | None = None,
    *,
    path: str | os.PathLike[str] | None = None,
    media_type: str | None = None,
) -> dict[str, str]:
    """One image part for a ``user`` message of :meth:`InferenceClient.complete`.

    Give the image as ``data``, its bytes, with its ``media_type``, or as
    ``path``, a file to read. For a file, ``media_type`` may be left out: it is
    then told from the file name with :mod:`mimetypes`, and ``ValueError`` is
    raised when the name does not tell it. The bytes are sent as they are, in
    standard base64. Which media types and sizes are accepted is decided by the
    platform, not here. No error raised here holds the image's bytes.
    """
    return _file_part("image", "image", data, path, media_type)


def inference_pdf_part(
    data: bytes | bytearray | memoryview | None = None,
    *,
    path: str | os.PathLike[str] | None = None,
) -> dict[str, str]:
    """One PDF part for a ``user`` message of :meth:`InferenceClient.complete`.

    Give the PDF as ``data``, its bytes, or as ``path``, a file to read. The
    bytes are sent as they are, in standard base64, with the media type
    ``application/pdf``, whatever the file is named. The file is not opened as
    a PDF: its pages, its size and whether it is a PDF at all are decided by
    the platform, not here. Choosing a model that reads PDFs is the caller's:
    nothing here checks it. No error raised here holds the PDF's bytes.
    """
    return _file_part("document", "PDF", data, path, "application/pdf")


class InferenceResult(BaseModel):
    model_config = ConfigDict(extra="allow")
    conversation_uid: str
    request_uid: str
    sequence: int
    provider: str
    model: str
    custom_id: str | None = None
    model_provider_credential_uid: str | None = None
    status: str
    error_code: str
    content_available: bool
    usage: dict[str, Any] = Field(default_factory=dict)
    input: dict[str, Any] | None = None
    output: dict[str, Any] | None = None
    effective_controls: dict[str, Any] = Field(default_factory=dict)
    provider_error: dict[str, Any] | None = None


class InferenceExecutionError(RuntimeError):
    """A recorded failure; inspect ``result.request_uid`` without re-executing."""

    def __init__(self, result: InferenceResult, status_code: int):
        self.result = result
        self.status_code = status_code
        super().__init__(result.error_code or result.status)


class InferenceTransportError(RuntimeError):
    """Outcome is uncertain. Replay the same body and idempotency key only."""

    def __init__(self, idempotency_key: str | None):
        self.idempotency_key = idempotency_key
        super().__init__(
            "The request outcome is unknown. Inspect history or replay the identical request with the same idempotency key."
        )


class InferenceClient:
    """Full caller-supplied context, with durable history and no Agent dependency.

    Runtime credentials derive their Environment on the server. Human callers
    provide ``organization_environment_uid`` explicitly. Provider secrets never
    pass through this client. Optional provider options retain native JSON values.

    A message's ``content`` is a string, or on a ``user`` message an ordered list
    of parts: ``{"type": "text", "text": ...}``, the image parts that
    :func:`inference_image_part` builds and the PDF part that
    :func:`inference_pdf_part` builds. The parts are sent in the order given.
    The platform decides which media types it accepts, how many images and
    PDFs, how large and how long; this client checks none of that, and does
    not check that the selected model reads them.
    """

    def __init__(self, *, organization_environment_uid: str | UUID | None = None):
        self.organization_environment_uid = (
            str(UUID(str(organization_environment_uid)))
            if organization_environment_uid is not None
            else None
        )

    def _request(self, method, path, *, body=None, key=None, params=None, timeout=100):
        query = dict(params or {})
        if self.organization_environment_uid is not None:
            query["organization_environment_uid"] = self.organization_environment_uid
        url = f"{utils.API_ENDPOINT.rstrip('/')}/{path}"
        # The call is a span: it carries the caller context with its own span id
        # and is written as one event (ADR 0040, ADR 0042).
        call = DependencyCall("inference", method, url)
        # Inference opts out of safe-read retries as well: an uncertain outcome
        # must preserve the caller's explicit idempotency key.
        with utils.build_session(loaders=utils.loaders, retries=0) as session, call:
            headers = call.headers()
            headers.update(utils.loaders.refresh_headers(force=False, session=session))
            if key is not None:
                headers["Idempotency-Key"] = key
            try:
                response = session.request(
                    method,
                    url,
                    headers=headers,
                    params=query,
                    json=body,
                    timeout=timeout,
                    allow_redirects=False,
                )
                if response.status_code == 401:
                    headers.update(utils.loaders.refresh_headers(force=True, session=session))
                    response = session.request(
                        method,
                        url,
                        headers=headers,
                        params=query,
                        json=body,
                        timeout=timeout,
                        allow_redirects=False,
                    )
                call.status_code = response.status_code
            except requests.RequestException as exc:
                raise InferenceTransportError(key) from exc
        if method == "POST":
            try:
                payload = response.json()
            except ValueError as exc:
                raise_for_response(response)
                raise InferenceTransportError(key) from exc
            if isinstance(payload, dict) and "request_uid" in payload:
                try:
                    result = InferenceResult.model_validate(payload)
                except ValidationError as exc:
                    raise InferenceTransportError(key) from exc
                if response.status_code >= 400:
                    raise InferenceExecutionError(result, response.status_code)
                return result
            raise_for_response(response)
            raise InferenceTransportError(key)
        raise_for_response(response)
        return response.json()

    def complete(
        self,
        *,
        provider: str,
        model: str,
        messages: list[dict[str, Any]],
        idempotency_key: str,
        conversation_uid: str | UUID | None = None,
        custom_id: str | None = None,
        model_provider_credential_uid: str | UUID | None = None,
        thinking_level: str | None = None,
        provider_options: dict[str, Any] | None = None,
        provider_storage: dict[str, Any] | None = None,
        response_schema: dict[str, Any] | None = None,
        metadata: dict[str, Any] | None = None,
        timeout: float = 100,
    ) -> InferenceResult:
        """Execute once or replay an existing identity; never generate a retry key."""
        import re

        if not isinstance(idempotency_key, str) or not re.fullmatch(
            r"[A-Za-z0-9._:-]{1,128}", idempotency_key
        ):
            raise ValueError(
                "idempotency_key must contain 1–128 letters, digits, dots, underscores, colons or hyphens."
            )
        body = {"provider": provider, "model": model, "messages": deepcopy(messages)}
        if custom_id is not None:
            body["custom_id"] = custom_id
        if model_provider_credential_uid is not None:
            body["model_provider_credential_uid"] = str(UUID(str(model_provider_credential_uid)))
        if conversation_uid is not None:
            body["conversation_uid"] = str(UUID(str(conversation_uid)))
        for name, value in (
            ("thinking_level", thinking_level),
            ("provider_options", provider_options),
            ("provider_storage", provider_storage),
            ("response_schema", response_schema),
            ("metadata", metadata),
        ):
            if value is not None:
                body[name] = deepcopy(value)
        result = self._request(
            "POST", "inference/completions/", body=body, key=idempotency_key, timeout=timeout
        )
        if (
            custom_id is not None
            and result.custom_id != body["custom_id"]
        ) or (
            model_provider_credential_uid is not None
            and result.status == "completed"
            and result.model_provider_credential_uid != body["model_provider_credential_uid"]
        ):
            raise InferenceTransportError(idempotency_key)
        return result

    def conversations(self, *, limit: int = 25, offset: int = 0) -> dict[str, Any]:
        return self._request(
            "GET", "inference/conversations/", params={"limit": limit, "offset": offset}
        )

    def conversation(self, uid: str | UUID) -> dict[str, Any]:
        return self._request("GET", f"inference/conversations/{UUID(str(uid))}/")

    def history(self, uid: str | UUID, *, limit: int = 25, offset: int = 0) -> dict[str, Any]:
        return self._request(
            "GET",
            f"inference/conversations/{UUID(str(uid))}/history/",
            params={"limit": limit, "offset": offset},
        )

    def request(self, uid: str | UUID) -> InferenceResult:
        return InferenceResult.model_validate(
            self._request("GET", f"inference/requests/{UUID(str(uid))}/")
        )

    def insights(self, uid: str | UUID) -> dict[str, Any]:
        return self._request("GET", f"inference/conversations/{UUID(str(uid))}/insights/")

    def delete_content(self, uid: str | UUID) -> dict[str, Any]:
        return self._request("DELETE", f"inference/conversations/{UUID(str(uid))}/content/")
