"""`Artifact.upload_file()` and `get_or_create()` upload in three steps (#288).

The platform gives a signed address in the Organization's storage, the file is
sent there, and the platform records the Artifact with the upload's id. A
failed platform answer raises the SDK's typed errors (#232).

The platform is mocked at the `make_request` the Artifact model calls, the
storage at `requests.request`; the current branch's Environment comes from the
package's conftest.
"""

from __future__ import annotations

import json

import pytest
import requests

import mainsequence.client.models_foundry as models_foundry
from mainsequence.client.exceptions import (
    ArtifactStorageUploadError,
    BadRequestError,
    NotFoundError,
    PermissionDeniedError,
    ServerError,
)
from mainsequence.client.models_foundry import Artifact
from tests.client.support import ENVIRONMENT_UID

BUCKET_UID = "33333333-3333-4333-8333-333333333333"
ARTIFACT_UID = "44444444-4444-4444-8444-444444444444"
UPLOAD_UID = "55555555-5555-4555-8555-555555555555"
SIGNED_URL = "https://storage.example/org-bucket/report.pdf?X-Signature=secret"
REFUSAL = {
    "detail": "This needs the buckets.add_artifact action.",
    "code": "missing_action",
    "required_action": "buckets.add_artifact",
    "granting_policies": ["buckets.contributor", "buckets.editor", "buckets.owner"],
    "resource_type": "buckets",
    "resource_uid": BUCKET_UID,
}
ADDRESS = {
    "upload_uid": UPLOAD_UID,
    "url": SIGNED_URL,
    "method": "PUT",
    "headers": {"x-ms-blob-type": "BlockBlob"},
    "expires_at": "2026-12-15T10:15:00Z",
}
ARTIFACT = {
    "uid": ARTIFACT_UID,
    "name": "report.pdf",
    "bucket_name": "vendor_prices",
    "bucket_uid": BUCKET_UID,
    "content": "https://signed.example/report.pdf",
    "creation_date": "2026-10-18T09:00:00Z",
    "organization_environment_uid": ENVIRONMENT_UID,
    "organization_environment_name": "Development",
}
REQUEST_CONTEXT = {
    "name": "report.pdf",
    "bucket_name": "vendor_prices",
    "organization_environment_uid": ENVIRONMENT_UID,
}


class _Response:
    def __init__(self, status_code, body=None, text=None):
        self.status_code = status_code
        self._body = body
        self.text = text if text is not None else ("" if body is None else json.dumps(body))
        self.content = self.text.encode()
        self.headers = {}

    def json(self):
        if self._body is None:
            raise ValueError("No JSON body")
        return self._body


@pytest.fixture()
def report(tmp_path):
    path = tmp_path / "report.pdf"
    path.write_bytes(b"report")
    return path


def _platform(monkeypatch, *responses):
    """The platform answers each `make_request` with the next of `responses`."""
    sent = []
    answers = iter(responses)

    def fake_make_request(**kwargs):
        sent.append(kwargs)
        return next(answers)

    monkeypatch.setattr(models_foundry, "make_request", fake_make_request)
    return sent


def _storage(monkeypatch, answer):
    """The storage answers the file's request with `answer`, or raises it."""
    sent = []

    def fake_request(method, url, **kwargs):
        body = kwargs["data"]
        sent.append(
            {
                "method": method,
                "url": url,
                "body_is_a_file": hasattr(body, "read"),
                "body": body.read(),
                **kwargs,
            }
        )
        if isinstance(answer, Exception):
            raise answer
        return answer

    monkeypatch.setattr(models_foundry.requests, "request", fake_request)
    return sent


UPLOADS = [
    lambda path: Artifact.upload_file(str(path), "report.pdf", bucket_name="vendor_prices"),
    lambda path: Artifact.get_or_create(str(path), "report.pdf", "vendor_prices"),
]


@pytest.mark.parametrize("upload", UPLOADS, ids=["upload_file", "get_or_create"])
def test_an_upload_asks_for_an_address_sends_the_file_there_and_records_it(
    monkeypatch, report, upload
):
    platform = _platform(monkeypatch, _Response(200, ADDRESS), _Response(201, ARTIFACT))
    storage = _storage(monkeypatch, _Response(201))

    artifact = upload(report)

    assert artifact.uid == ARTIFACT_UID
    assert artifact.bucket_uid == BUCKET_UID

    assert [call["url"].rsplit("/artifacts", 1)[1] for call in platform] == [
        "/upload-address/",
        "/get-or-create/",
    ]
    assert all(call["r_type"] == "POST" for call in platform)
    assert platform[0]["payload"] == {"json": REQUEST_CONTEXT}
    # The record carries the upload's id and no file.
    assert platform[1]["payload"] == {"json": {**REQUEST_CONTEXT, "upload_uid": UPLOAD_UID}}

    # The file goes to the signed address as a streamed body, with the given
    # method and exactly the given headers: no platform credential, no
    # Content-Type of the SDK's own.
    (sent,) = storage
    assert sent["method"] == "PUT"
    assert sent["url"] == SIGNED_URL
    assert sent["headers"] == {"x-ms-blob-type": "BlockBlob"}
    assert sent["body_is_a_file"]
    assert sent["body"] == b"report"


def test_an_address_without_headers_sends_none(monkeypatch, report):
    _platform(
        monkeypatch,
        _Response(200, {**ADDRESS, "method": "put", "headers": {}}),
        _Response(200, ARTIFACT),
    )
    storage = _storage(monkeypatch, _Response(200))

    Artifact.upload_file(str(report), "report.pdf", bucket_name="vendor_prices")

    assert storage[0]["method"] == "PUT"
    assert storage[0]["headers"] == {}


@pytest.mark.parametrize("upload", UPLOADS, ids=["upload_file", "get_or_create"])
def test_a_refused_address_raises_permission_denied_with_the_platforms_answer(
    monkeypatch, report, upload
):
    # The caller holds no contributor policy on the existing bucket it names.
    platform = _platform(monkeypatch, _Response(403, REFUSAL))
    storage = _storage(monkeypatch, _Response(200))

    with pytest.raises(PermissionDeniedError) as raised:
        upload(report)

    assert raised.value.status_code == 403
    assert raised.value.payload == REFUSAL
    assert "This needs the buckets.add_artifact action." in str(raised.value)
    assert len(platform) == 1
    assert platform[0]["url"].endswith("/artifacts/upload-address/")
    assert storage == []


@pytest.mark.parametrize(
    "answer",
    [_Response(403, text="<Error><Code>SignatureDoesNotMatch</Code></Error>"), _Response(500)],
    ids=["refused", "server-error"],
)
def test_a_failed_storage_request_raises_and_records_nothing(monkeypatch, report, answer):
    platform = _platform(monkeypatch, _Response(200, ADDRESS))
    _storage(monkeypatch, answer)

    with pytest.raises(ArtifactStorageUploadError) as raised:
        Artifact.upload_file(str(report), "report.pdf", bucket_name="vendor_prices")

    assert raised.value.status_code == answer.status_code
    assert raised.value.detail == answer.text
    assert "did not reach storage" in str(raised.value)
    # The signed address grants the upload, so it stays out of the message.
    assert "X-Signature" not in str(raised.value)
    assert len(platform) == 1


def test_an_unreachable_storage_raises_and_records_nothing(monkeypatch, report):
    platform = _platform(monkeypatch, _Response(200, ADDRESS))
    _storage(monkeypatch, requests.ConnectionError(f"cannot reach {SIGNED_URL}"))

    with pytest.raises(ArtifactStorageUploadError) as raised:
        Artifact.upload_file(str(report), "report.pdf", bucket_name="vendor_prices")

    assert raised.value.status_code is None
    assert "ConnectionError" in str(raised.value)
    assert "X-Signature" not in str(raised.value)
    assert len(platform) == 1


@pytest.mark.parametrize(
    ("response", "error"),
    [
        (_Response(400, {"upload_uid": ["This upload has expired."]}), BadRequestError),
        (_Response(404, {"detail": "Not found."}), NotFoundError),
        (_Response(503, {"detail": "The file could not be recorded in time."}), ServerError),
        (_Response(500), ServerError),
    ],
    ids=["bad-upload-uid", "not-found", "unavailable", "server-error"],
)
def test_a_failed_record_raises_the_matching_api_error(monkeypatch, report, response, error):
    _platform(monkeypatch, _Response(200, ADDRESS), response)
    _storage(monkeypatch, _Response(200))

    with pytest.raises(error) as raised:
        Artifact.upload_file(str(report), "report.pdf", bucket_name="vendor_prices")

    assert raised.value.status_code == response.status_code
    assert "Failed to get artifact" not in str(raised.value)


@pytest.mark.parametrize(
    ("response", "error"),
    [
        (_Response(400, {"bucket_name": ["This field may not be blank."]}), BadRequestError),
        (_Response(503, {"detail": "The address could not be signed."}), ServerError),
    ],
    ids=["bad-request", "unavailable"],
)
def test_a_failed_address_raises_the_matching_api_error(monkeypatch, report, response, error):
    _platform(monkeypatch, response)
    storage = _storage(monkeypatch, _Response(200))

    with pytest.raises(error):
        Artifact.upload_file(str(report), "report.pdf", bucket_name="vendor_prices")

    assert storage == []
