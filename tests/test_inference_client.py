import base64
import hashlib
import json
import logging
import traceback
from contextlib import contextmanager, nullcontext
from pathlib import Path
from unittest.mock import Mock
from uuid import UUID

import pytest
import requests

import mainsequence.client
from mainsequence import logconf
from mainsequence.client import inference
from mainsequence.client.exceptions import BadRequestError, ConflictError, ServerError
from tests._http_server import answer_json, never_answer, serve

ENVIRONMENT = "00000000-0000-4000-8000-000000000001"
CONVERSATION = "00000000-0000-4000-8000-000000000002"
REQUEST = "00000000-0000-4000-8000-000000000003"


def result(**extra):
    return {
        "conversation_uid": CONVERSATION,
        "request_uid": REQUEST,
        "sequence": 1,
        "provider": "openai",
        "model": "configured-model",
        "status": "completed",
        "error_code": "",
        "content_available": True,
        "usage": {"complete": False},
        **extra,
    }


@pytest.fixture
def transport(monkeypatch):
    session = Mock()
    response = Mock(status_code=200)
    response.json.return_value = result()
    session.request.return_value = response
    factory = Mock(return_value=nullcontext(session))
    monkeypatch.setattr(inference.utils, "build_session", factory)
    monkeypatch.setattr(
        inference.utils.loaders,
        "refresh_headers",
        Mock(return_value={"Authorization": "test-auth"}),
    )
    monkeypatch.setattr(inference.utils, "API_ENDPOINT", "https://mainsequence.test/api/v1")
    return session, response, factory


@pytest.mark.parametrize(
    "provider,options",
    [
        ("openai", {"store": False, "text": {"verbosity": "low"}}),
        ("anthropic", {"thinking": {"type": "adaptive"}, "output_config": {"effort": "high"}}),
        ("meta", {"reasoning_effort": "high"}),
        ("ollama-local", {"reasoning_effort": "high"}),
        ("openrouter", {"provider": {"zdr": True}, "reasoning": {"effort": "high"}}),
    ],
)
def test_native_options_survive_for_each_provider(transport, provider, options):
    options["future_field"] = [None, False, {"new": "value"}]
    session, response, factory = transport
    client = inference.InferenceClient(organization_environment_uid=ENVIRONMENT)
    answer = client.complete(
        provider=provider,
        model="configured-model",
        messages=[{"role": "user", "content": "test"}],
        idempotency_key="one",
        provider_options=options,
    )
    assert answer.request_uid == REQUEST
    kwargs = session.request.call_args.kwargs
    assert kwargs["json"]["provider_options"] == options
    assert "thinking_level" not in kwargs["json"]
    assert kwargs["headers"]["Idempotency-Key"] == "one"
    assert kwargs["params"]["organization_environment_uid"] == ENVIRONMENT
    assert factory.call_args.kwargs["retries"] == 0


def test_common_controls_and_retry_identity(transport):
    session, _, _ = transport
    client = inference.InferenceClient()
    kwargs = dict(
        provider="openai",
        model="configured-model",
        messages=[],
        idempotency_key="stable",
        thinking_level="high",
        provider_storage={"store_response": False},
        provider_options={"future": None},
    )
    client.complete(**kwargs)
    first = session.request.call_args
    client.complete(**kwargs)
    second = session.request.call_args
    # Each call is its own span (ADR 0042); everything else is the same request.
    assert first.kwargs["headers"].pop("traceparent") != second.kwargs["headers"].pop("traceparent")
    assert second == first
    assert first.kwargs["json"]["thinking_level"] == "high"
    assert first.kwargs["json"]["provider_storage"] == {"store_response": False}


def test_timeout_does_not_retry_or_create_a_new_key(transport):
    session, _, _ = transport
    session.request.side_effect = requests.Timeout()
    with pytest.raises(inference.InferenceTransportError) as exc:
        inference.InferenceClient().complete(
            provider="openai", model="configured-model", messages=[], idempotency_key="stable"
        )
    assert exc.value.idempotency_key == "stable"
    assert session.request.call_count == 1


def test_recorded_failure_preserves_identifiers(transport):
    session, response, _ = transport
    response.status_code = 504
    response.json.return_value = result(status="unknown", error_code="provider_outcome_unknown")
    with pytest.raises(inference.InferenceExecutionError) as exc:
        inference.InferenceClient().complete(
            provider="openai", model="configured-model", messages=[], idempotency_key="stable"
        )
    assert exc.value.result.request_uid == REQUEST
    assert session.request.call_count == 1


@pytest.mark.parametrize(
    "method,path",
    [
        ("conversation", ""),
        ("history", "history/"),
        ("insights", "insights/"),
        ("delete_content", "content/"),
    ],
)
def test_history_operations_use_mainsequence_and_exact_uid(transport, method, path):
    session, _, _ = transport
    getattr(inference.InferenceClient(organization_environment_uid=ENVIRONMENT), method)(
        CONVERSATION
    )
    assert (
        session.request.call_args.args[1]
        == f"https://mainsequence.test/api/v1/inference/conversations/{CONVERSATION}/{path}"
    )
    assert session.request.call_args.args[0] == ("DELETE" if method == "delete_content" else "GET")


def test_authentication_refresh_keeps_body_and_key(transport):
    session, response, _ = transport
    refused = Mock(status_code=401)
    session.request.side_effect = [refused, response]
    inference.InferenceClient().complete(
        provider="openai", model="configured-model", messages=[], idempotency_key="stable"
    )
    assert session.request.call_count == 2
    assert (
        session.request.call_args_list[0].kwargs["json"]
        == session.request.call_args_list[1].kwargs["json"]
    )
    assert session.request.call_args_list[1].kwargs["headers"]["Idempotency-Key"] == "stable"


@pytest.mark.parametrize("invalid", ["html", {}, {"request_uid": REQUEST}])
def test_invalid_success_is_uncertain_and_never_retried(transport, invalid):
    session, response, _ = transport
    if invalid == "html":
        response.json.side_effect = ValueError("Non-JSON reply")
    else:
        response.json.return_value = invalid
    with pytest.raises(inference.InferenceTransportError) as exc:
        inference.InferenceClient().complete(
            provider="openai", model="configured-model", messages=[], idempotency_key="stable"
        )
    assert exc.value.idempotency_key == "stable"
    assert session.request.call_count == 1
    assert session.request.call_args.kwargs["allow_redirects"] is False


@pytest.mark.parametrize("subscription_uid", [None, "11111111-1111-4111-8111-111111111111"])
def test_completion_subscription_is_optional_and_preserves_request_identity(transport, subscription_uid):
    session, response, _ = transport
    response.json.return_value = result(custom_id=subscription_uid)
    answer = inference.InferenceClient().complete(
        provider="openai", model="configured-model", messages=[], idempotency_key="stable",
        custom_id=subscription_uid,
    )
    body = session.request.call_args.kwargs["json"]
    assert answer.custom_id == subscription_uid
    assert "model_provider_credential_uid" not in body
    assert session.request.call_args.kwargs["headers"]["Idempotency-Key"] == "stable"
    if subscription_uid is None:
        assert "custom_id" not in body
    else:
        assert body["custom_id"] == subscription_uid


@pytest.mark.parametrize("resolved", [None, "22222222-2222-4222-8222-222222222222"])
def test_completion_does_not_accept_ignored_or_different_subscription(transport, resolved):
    session, response, _ = transport
    response.json.return_value = result(custom_id=resolved)
    with pytest.raises(inference.InferenceTransportError) as error:
        inference.InferenceClient().complete(
            provider="openai", model="configured-model", messages=[], idempotency_key="stable",
            custom_id="11111111-1111-4111-8111-111111111111",
        )
    assert error.value.idempotency_key == "stable"
    assert session.request.call_count == 1


@pytest.mark.parametrize("as_uuid", [False, True])
def test_completion_sends_the_exact_credential_uid(transport, as_uuid):
    session, response, _ = transport
    credential_uid = "11111111-1111-4111-8111-111111111111"
    response.json.return_value = result(model_provider_credential_uid=credential_uid)
    answer = inference.InferenceClient().complete(
        provider="openai", model="configured-model", messages=[], idempotency_key="stable",
        model_provider_credential_uid=UUID(credential_uid) if as_uuid else credential_uid,
    )
    assert session.request.call_args.kwargs["json"]["model_provider_credential_uid"] == credential_uid
    assert answer.model_provider_credential_uid == credential_uid


@pytest.mark.parametrize("resolved", [None, "22222222-2222-4222-8222-222222222222"])
def test_completion_rejects_success_for_an_unverified_credential(transport, resolved):
    session, response, _ = transport
    response.json.return_value = result(model_provider_credential_uid=resolved)
    with pytest.raises(inference.InferenceTransportError) as error:
        inference.InferenceClient().complete(
            provider="openai", model="configured-model", messages=[], idempotency_key="stable",
            model_provider_credential_uid="11111111-1111-4111-8111-111111111111",
        )
    assert error.value.idempotency_key == "stable"
    assert session.request.call_count == 1


def test_completion_preserves_pending_replay_before_credential_confirmation(transport):
    _, response, _ = transport
    response.status_code = 202
    response.json.return_value = result(status="admitted")
    answer = inference.InferenceClient().complete(
        provider="openai", model="configured-model", messages=[], idempotency_key="stable",
        model_provider_credential_uid="11111111-1111-4111-8111-111111111111",
    )
    assert answer.status == "admitted"


# Text and image parts

PAGE_1 = b"\x89PNG\r\n\x1a\n" + bytes(range(256))
PAGE_2 = b"\x89PNG\r\n\x1a\n" + bytes(reversed(range(256)))
SCHEMA = {
    "type": "object",
    "properties": {"reference": {"type": "string"}, "total": {"type": "number"}},
    "required": ["reference", "total"],
    "additionalProperties": False,
}


def two_pages():
    return [
        {"role": "system", "content": "Read the invoice."},
        {
            "role": "user",
            "content": [
                {"type": "text", "text": "Page 1:"},
                inference.inference_image_part(PAGE_1, media_type="image/png"),
                {"type": "text", "text": "Page 2:"},
                inference.inference_image_part(PAGE_2, media_type="image/png"),
            ],
        },
    ]


def holds_image_data(text):
    """Whether ``text`` holds a piece of an image of ``two_pages``, encoded or raw."""
    for page in (PAGE_1, PAGE_2):
        encoded = base64.b64encode(page).decode("ascii")
        pieces = (encoded[:32], encoded[100:132], encoded[-32:], repr(page)[2:34])
        if any(piece in text for piece in pieces):
            return True
    return False


class _Events:
    """Stands in for the SDK logger and keeps every line it is given."""

    def __init__(self):
        self.lines = []

    def __getattr__(self, level):
        return lambda *args, **fields: self.lines.append((level, args, fields))


@pytest.fixture
def events(monkeypatch):
    recorder = _Events()
    monkeypatch.setattr(logconf, "logger", recorder)
    return recorder


@pytest.fixture
def endpoint(monkeypatch):
    """Answer the completions route over real HTTP; yields the requests received."""
    monkeypatch.setattr(
        inference.utils.loaders,
        "refresh_headers",
        Mock(return_value={"Authorization": "test-auth"}),
    )

    @contextmanager
    def serving(route):
        with serve({("POST", "/api/v1/inference/completions/"): route}) as (base, calls):
            monkeypatch.setattr(inference.utils, "API_ENDPOINT", base + "api/v1")
            yield calls

    return serving


def test_a_text_only_call_sends_the_same_body_as_before(transport):
    session, response, _ = transport
    credential_uid = "11111111-1111-4111-8111-111111111111"
    response.json.return_value = result(
        custom_id="openai-work", model_provider_credential_uid=credential_uid
    )
    client = inference.InferenceClient()
    messages = [
        {"role": "system", "content": "Extract the fund weight as a fraction."},
        {"role": "user", "content": "Fund A 60%, Fund B 40%."},
        {"role": "assistant", "content": "Which fund?"},
        {"role": "user", "content": "Fund A."},
    ]
    client.complete(
        provider="openai", model="configured-model", messages=messages, idempotency_key="one"
    )
    # The serialized text holds the keys in the order they are sent.
    assert json.dumps(session.request.call_args.kwargs["json"]) == json.dumps(
        {"provider": "openai", "model": "configured-model", "messages": messages}
    )
    client.complete(
        provider="openai",
        model="configured-model",
        messages=messages,
        idempotency_key="two",
        conversation_uid=CONVERSATION,
        custom_id="openai-work",
        model_provider_credential_uid=credential_uid,
        thinking_level="high",
        provider_options={"text": {"verbosity": "low"}},
        provider_storage={"store_response": False},
        response_schema=SCHEMA,
        metadata={"operation": "fund-weight-extraction"},
    )
    assert json.dumps(session.request.call_args.kwargs["json"]) == json.dumps(
        {
            "provider": "openai",
            "model": "configured-model",
            "messages": messages,
            "custom_id": "openai-work",
            "model_provider_credential_uid": credential_uid,
            "conversation_uid": CONVERSATION,
            "thinking_level": "high",
            "provider_options": {"text": {"verbosity": "low"}},
            "provider_storage": {"store_response": False},
            "response_schema": SCHEMA,
            "metadata": {"operation": "fund-weight-extraction"},
        }
    )


def test_parts_reach_the_endpoint_in_the_order_given_with_a_schema(endpoint):
    messages = two_pages()
    recorded = result(output={"content": {"reference": "A-1", "total": 2}})
    with endpoint(answer_json(200, recorded)) as calls:
        answer = inference.InferenceClient().complete(
            provider="openai",
            model="configured-model",
            messages=messages,
            response_schema=SCHEMA,
            idempotency_key="invoice-1",
        )
    assert answer.output == {"content": {"reference": "A-1", "total": 2}}
    [(_, _, sent)] = calls
    # What crossed HTTP, key for key: no conversation, and nothing added to a part.
    assert json.loads(sent) == {
        "provider": "openai",
        "model": "configured-model",
        "messages": [
            {"role": "system", "content": "Read the invoice."},
            {
                "role": "user",
                "content": [
                    {"type": "text", "text": "Page 1:"},
                    {
                        "type": "image",
                        "media_type": "image/png",
                        "data": base64.b64encode(PAGE_1).decode("ascii"),
                    },
                    {"type": "text", "text": "Page 2:"},
                    {
                        "type": "image",
                        "media_type": "image/png",
                        "data": base64.b64encode(PAGE_2).decode("ascii"),
                    },
                ],
            },
        ],
        "response_schema": SCHEMA,
    }
    assert messages == two_pages()


def test_a_result_describes_each_image_in_place_of_its_data(transport):
    session, response, _ = transport
    # What is read back for the request of `two_pages`: text as sent, an image as its description.
    described = [
        {"role": "system", "content": "Read the invoice."},
        {
            "role": "user",
            "content": [
                {"type": "text", "text": "Page 1:"},
                {
                    "type": "image",
                    "media_type": "image/png",
                    "bytes": len(PAGE_1),
                    "sha256": hashlib.sha256(PAGE_1).hexdigest(),
                },
                {"type": "text", "text": "Page 2:"},
                {
                    "type": "image",
                    "media_type": "image/png",
                    "bytes": len(PAGE_2),
                    "sha256": hashlib.sha256(PAGE_2).hexdigest(),
                },
            ],
        },
    ]
    recorded = result(
        created_at="2026-12-29T10:46:18.410000Z",
        completed_at="2026-12-29T10:46:31.270000Z",
        input={
            "provider": "openai",
            "model": "configured-model",
            "messages": described,
            "response_schema": SCHEMA,
        },
        output={"role": "assistant", "content": {"reference": "A-1", "total": 2}},
    )
    response.json.return_value = recorded
    client = inference.InferenceClient()
    completed = client.complete(
        provider="openai",
        model="configured-model",
        messages=two_pages(),
        response_schema=SCHEMA,
        idempotency_key="invoice-1",
    )
    read = client.request(REQUEST)
    for answer in (completed, read):
        assert answer.input["messages"] == described
        assert answer.output["content"] == {"reference": "A-1", "total": 2}
        assert not holds_image_data(repr(answer))
        assert answer.model_dump() == {
            "custom_id": None,
            "model_provider_credential_uid": None,
            "effective_controls": {},
            "provider_error": None,
            **recorded,
        }
    # The description identifies the file that was sent.
    sent = session.request.call_args_list[0].kwargs["json"]["messages"][1]["content"]
    for part, description in zip(sent[1::2], described[1]["content"][1::2], strict=True):
        image = base64.b64decode(part["data"], validate=True)
        assert (len(image), hashlib.sha256(image).hexdigest()) == (
            description["bytes"],
            description["sha256"],
        )


def test_an_image_part_from_bytes():
    expected = {
        "type": "image",
        "media_type": "image/png",
        "data": base64.b64encode(PAGE_1).decode("ascii"),
    }
    for data in (PAGE_1, bytearray(PAGE_1), memoryview(PAGE_1)):
        assert inference.inference_image_part(data, media_type="image/png") == expected
    # Standard base64: "+" and "/", with padding.
    assert inference.inference_image_part(b"\xfb\xff\xfe", media_type="image/png")["data"] == "+//+"
    assert inference.inference_image_part(b"\xfb", media_type="image/png")["data"] == "+w=="
    assert mainsequence.client.inference_image_part is inference.inference_image_part


@pytest.mark.parametrize("size", [0, 1, 2, 3, 4, 5, 57, 58, 100_000])
def test_an_image_part_holds_canonical_base64(tmp_path, size):
    # Padded, on one line, with nothing in front: encoding it again gives the same text.
    image = bytes(range(256)) * (size // 256) + bytes(range(size % 256))
    path = tmp_path / "page.png"
    path.write_bytes(image)
    for part in (
        inference.inference_image_part(image, media_type="image/png"),
        inference.inference_image_part(path=path),
    ):
        data = part["data"]
        assert base64.b64decode(data, validate=True) == image
        assert base64.b64encode(base64.b64decode(data, validate=True)).decode("ascii") == data
        assert len(data) == 4 * ((size + 2) // 3)
        assert set(data) <= set("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/=")


@pytest.mark.parametrize("as_text", [False, True])
def test_an_image_part_from_a_path(tmp_path, as_text):
    path = tmp_path / "page-1.png"
    path.write_bytes(PAGE_1)
    part = inference.inference_image_part(path=str(path) if as_text else path)
    assert part == inference.inference_image_part(PAGE_1, media_type="image/png")
    assert base64.b64decode(part["data"], validate=True) == PAGE_1


def test_the_media_type_is_the_callers_whatever_it_is(tmp_path):
    # No list of formats here: the caller's media type is sent as given.
    path = tmp_path / "page-1.png"
    path.write_bytes(PAGE_1)
    for media_type in ("image/x-not-a-format", "application/octet-stream", ""):
        for source in ({"data": PAGE_1}, {"path": path}):
            part = inference.inference_image_part(**source, media_type=media_type)
            assert part["media_type"] == media_type


@pytest.mark.parametrize("name", ["scan", "scan.unknown-extension", "page-1.png.gz"])
def test_a_path_whose_media_type_cannot_be_told_needs_one(tmp_path, name):
    path = tmp_path / name
    path.write_bytes(PAGE_1)
    with pytest.raises(ValueError, match="media_type") as error:
        inference.inference_image_part(path=path)
    assert str(path) in str(error.value)
    part = inference.inference_image_part(path=path, media_type="image/png")
    assert part == inference.inference_image_part(PAGE_1, media_type="image/png")


@pytest.mark.parametrize(
    "arguments,error_type",
    [
        ({"data": PAGE_1}, ValueError),
        ({}, ValueError),
        ({"data": PAGE_1, "path": "page-1.png"}, ValueError),
        ({"data": PAGE_1, "path": "page-1.png", "media_type": "image/png"}, ValueError),
        # Text is never taken for a path or for encoded data.
        ({"data": base64.b64encode(PAGE_1).decode("ascii"), "media_type": "image/png"}, TypeError),
        ({"data": Path("page-1.png")}, TypeError),
    ],
)
def test_a_refused_image_part_does_not_show_the_image(arguments, error_type):
    with pytest.raises(error_type) as error:
        inference.inference_image_part(**arguments)
    assert not holds_image_data("".join(traceback.format_exception(error.value)))


REASON = "Refused for a reason only the endpoint knows."


@pytest.mark.parametrize(
    "refusal",
    [
        pytest.param({"detail": REASON}, id="detail"),
        pytest.param({"messages": [REASON]}, id="request"),
        pytest.param({"messages": [{"content": [{"media_type": [REASON]}]}]}, id="part"),
        pytest.param({"messages": [{"content": [REASON]}, {}]}, id="message"),
        pytest.param({"model": REASON}, id="model"),
    ],
)
def test_the_endpoint_decides_and_its_refusal_is_raised_with_its_reason(endpoint, refusal):
    reason = REASON
    # Nothing here is checked by the client: not the media types, the count or the sizes.
    content = [
        inference.inference_image_part(PAGE_1, media_type="application/x-not-an-image"),
        inference.inference_image_part(bytes(2 * 1024 * 1024), media_type="image/png"),
        *[inference.inference_image_part(PAGE_2, media_type="image/png") for _ in range(60)],
    ]
    with endpoint(answer_json(400, refusal)) as calls:
        with pytest.raises(BadRequestError) as error:
            inference.InferenceClient().complete(
                provider="openai",
                model="configured-model",
                messages=[{"role": "user", "content": content}],
                idempotency_key="stable",
            )
    assert error.value.status_code == 400
    assert reason in str(error.value)
    assert error.value.payload == refusal
    # Sent whole, once.
    [(_, _, sent)] = calls
    assert json.loads(sent)["messages"][0]["content"] == content


@pytest.mark.parametrize(
    "answer,error_type",
    [
        pytest.param(answer_json(200, result()), None, id="completed"),
        pytest.param(answer_json(202, result(status="admitted")), None, id="pending"),
        pytest.param(
            answer_json(400, {"detail": "Refused for a reason only the endpoint knows."}),
            BadRequestError,
            id="refused",
        ),
        # Whatever a recorded result holds, the error's message is its error code.
        pytest.param(
            answer_json(
                502,
                result(
                    status="failed", error_code="provider_error", input={"messages": two_pages()}
                ),
            ),
            inference.InferenceExecutionError,
            id="recorded-failure",
        ),
        pytest.param(
            answer_json(409, {"detail": "The key was used with another body."}),
            ConflictError,
            id="conflict",
        ),
        pytest.param(answer_json(200, {}), inference.InferenceTransportError, id="malformed"),
        pytest.param(
            answer_json(500, "<html>", content_type="text/html"), ServerError, id="server-error"
        ),
        pytest.param(never_answer(), inference.InferenceTransportError, id="no-answer"),
    ],
)
def test_image_data_is_in_no_log_line_and_no_error_message(
    endpoint, events, caplog, answer, error_type
):
    caplog.set_level(logging.DEBUG)
    shown = ""
    with endpoint(answer) as calls:
        try:
            inference.InferenceClient().complete(
                provider="openai",
                model="configured-model",
                messages=two_pages(),
                response_schema=SCHEMA,
                idempotency_key="stable",
                timeout=0.3,
            )
        except Exception as error:
            assert error_type is not None and type(error) is error_type
            # The message, the representation, and every error it was raised from.
            shown = "".join(traceback.format_exception(error)) + repr(error)
        else:
            assert error_type is None
    # The images did cross, once, so there was something to show.
    [(_, _, sent)] = calls
    assert holds_image_data(sent.decode("ascii"))
    [(_, (event,), fields)] = events.lines
    assert event.startswith("dependency.call.")
    assert fields["route"] == "/api/v1/inference/completions/"
    assert not holds_image_data(repr(events.lines))
    assert not holds_image_data(caplog.text + repr([record.__dict__ for record in caplog.records]))
    assert not holds_image_data(shown)


def test_a_body_that_cannot_be_sent_does_not_show_the_image(endpoint, events):
    # Raw bytes in place of the helper's base64 text: nothing is sent.
    messages = two_pages()
    messages[1]["content"].append({"type": "image", "media_type": "image/png", "data": PAGE_1})
    with endpoint(answer_json(200, result())) as calls:
        with pytest.raises(TypeError) as error:
            inference.InferenceClient().complete(
                provider="openai",
                model="configured-model",
                messages=messages,
                idempotency_key="one",
            )
    assert calls == []
    assert not holds_image_data("".join(traceback.format_exception(error.value)))
    assert not holds_image_data(repr(events.lines))


def test_the_same_parts_and_key_replay_the_same_request(transport):
    session, _, factory = transport
    client = inference.InferenceClient()
    for _ in range(2):
        # Built again from the same images: the helper adds nothing of its own.
        client.complete(
            provider="openai",
            model="configured-model",
            messages=two_pages(),
            response_schema=SCHEMA,
            idempotency_key="invoice-1",
        )
    first, second = session.request.call_args_list
    assert first.kwargs["headers"].pop("traceparent") != second.kwargs["headers"].pop("traceparent")
    assert second == first
    assert first.kwargs["headers"]["Idempotency-Key"] == "invoice-1"
    assert [call.kwargs["retries"] for call in factory.call_args_list] == [0, 0]


def test_an_unanswered_request_with_images_is_sent_once_and_keeps_its_key(endpoint):
    with endpoint(never_answer()) as calls:
        with pytest.raises(inference.InferenceTransportError) as error:
            inference.InferenceClient().complete(
                provider="openai",
                model="configured-model",
                messages=two_pages(),
                idempotency_key="invoice-1",
                timeout=0.3,
            )
        assert len(calls) == 1
    assert error.value.idempotency_key == "invoice-1"
