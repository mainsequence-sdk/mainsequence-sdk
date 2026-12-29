---
name: mainsequence-inference
description: Use the Main Sequence Python SDK for direct recorded model completions and structured extraction from text, images or PDFs, with thinking levels, provider-native options, conversation history and safe replay. Use for model calls that do not need an Agent or A2A session.
---

# Main Sequence Recorded Inference

Use `mainsequence.client.InferenceClient` to call the recorded inference endpoint.
Main Sequence authenticates the caller, uses existing stored provider credentials,
and records input/output. No Agent, AgentSession, Tau runtime or application-side
provider key is required. This skill teaches the SDK client; the platform owns
provider availability, permissions and execution behavior.

## Establish the client and model

Use the installed `mainsequence.client.inference` implementation and its matching
[inference documentation](https://mainsequence-sdk.github.io/mainsequence-sdk/knowledge/infrastructure/inference/).
If the installed SDK lacks `InferenceClient`, report the missing capability. Do
not silently upgrade the SDK, restore retired `Agent.respond` calls, or replace
recorded inference with direct provider HTTP calls.

Reuse existing Main Sequence authentication and the current provider catalog.
Select an exact available provider/model with configured credentials; examples
below illustrate request shapes, not a guarantee that an account can use a model.
Recorded inference runs the OpenAI, Anthropic, Meta and OpenRouter catalog
providers and Organization custom providers with an OpenAI-compatible API (such
as Ollama). A server supporting direct Codex inference also accepts the OpenAI
Codex OAuth provider with an exact approved credential UID. Unsupported providers
return HTTP 400 before the provider call.
There is no inference CLI command; use the Python client.

For local CodeRepository code using human credentials, resolve the Environment
from the current Git checkout through the existing SDK context:

```python
from mainsequence.client import InferenceClient
from mainsequence.code_repository_context import get_code_repository_context

context = get_code_repository_context()
if context.organization_environment_uid is None:
    raise RuntimeError("This checkout has no resolved Organization Environment")
client = InferenceClient(
    organization_environment_uid=context.organization_environment_uid,
)
```

For an authenticated deployed runtime, use `InferenceClient()`; the server derives
its exact Environment. A contradictory selector fails. Outside a CodeRepository,
human callers provide an authorized Environment UID from their application
context. Never invent an Environment, use another branch as a fallback, or add
inference environment variables. Provider secrets remain in existing server-side
credential storage and must not appear in messages or `provider_options`.

## Select a configured provider

Pass optional `custom_id="openai-work"` to `client.complete()` to select that named
credential within the caller's Environment. Omit it to retain the first available
owned credential, then the first credential of another person that the caller may
use through its policies. A missing or ambiguous explicit name fails; do not retry
using a different credential. Recorded requests retain the exact credential UID for
replay. Custom endpoints use their existing provider identifier and do not accept
`custom_id`.

When the caller has approved one specific stored credential, pass its
`model_provider_credential_uid` to `client.complete()` on a server that
supports the selector. Use the UID from the provider catalog for the current
Environment. A completed response must identify that exact credential. Keep
the UID and idempotency key together across retries.

A credential's `user` policy authorizes its holders, including workload users,
to use it and receive it in local Tau; a custom model provider's `user` policy lets
them send requests through it and receive its stored authentication in local Tau.
Holders may copy a delivered credential or authentication; detaching the policy
cannot remove copies already delivered. Explain this before guiding someone
through giving the `user` policy. This inference client executes on the server;
provider management remains with the existing provider clients.

## Construct a completion envelope

Every call supplies complete ordered messages: `system`, `user`, `assistant`.
A message's `content` is text; a `user` message may instead hold ordered text,
image and PDF parts (see "Send images with the question" and "Send a PDF with
the question").
Earlier requests are never automatically prepended. An omitted `conversation_uid`
creates a conversation; an existing UID groups another independent request with
its own full context. Each new logical call needs its own idempotency key.

```python
def extract_weight(client, document, *, idempotency_key, conversation_uid=None):
    return client.complete(
        provider="openai",
        model="gpt-5.4",  # Replace with the exact available catalog selection.
        messages=[
            {"role": "system", "content": "Extract the fund weight as a fraction."},
            {"role": "user", "content": document},
        ],
        thinking_level="high",
        provider_options={"store": False, "text": {"verbosity": "low"}},
        response_schema={
            "type": "object",
            "properties": {"weight": {"type": "number"}},
            "required": ["weight"],
            "additionalProperties": False,
        },
        metadata={"operation": "fund-weight-extraction"},
        conversation_uid=conversation_uid,
        idempotency_key=idempotency_key,
    )
```

`response_schema`, `thinking_level`, `provider_options`, `provider_storage`,
`metadata` and `conversation_uid` are optional. Metadata is recorded content,
not authorization or a credential selector. Keep sensitive payloads out of logs.
The current contract accepts bounded text/JSON and, on a platform that accepts
them, image and PDF parts on a `user` message. It does not execute tools, stream,
fetch document URLs or take other files: for another kind of document, extract
its text first, or send its pages as images when it has no text layer.

Only consume `result.output["content"]` when `result.status == "completed"`,
`result.content_available` is true, and `result.output` is present.
A validated common `response_schema` returns parsed JSON there; ordinary text
completions return a string. A replay can return a pending result without output.
Preserve `conversation_uid` and `request_uid` from `InferenceResult` for inspection.

## Send images with the question

On a `user` message, `content` may be an ordered list of parts in place of a
string: `{"type": "text", "text": "..."}` and
`{"type": "image", "media_type": "image/png", "data": "<base64>"}`. Build image
parts with `mainsequence.client.inference_image_part`; do not write the base64
yourself. Parts are sent in the order given, so put pages in reading order.

```python
from mainsequence.client import inference_image_part


def read_invoice(client, page_paths, *, idempotency_key):
    return client.complete(
        provider="openai",
        model="gpt-5.4",  # Replace with an available catalog model that reads images.
        messages=[
            {"role": "system", "content": "Read the scanned invoice. Answer only from its pages."},
            {
                "role": "user",
                "content": [
                    {"type": "text", "text": "The pages of one invoice, in order."},
                    *[inference_image_part(path=path) for path in page_paths],
                ],
            },
        ],
        response_schema={
            "type": "object",
            "properties": {"reference": {"type": "string"}, "total": {"type": "number"}},
            "required": ["reference", "total"],
            "additionalProperties": False,
        },
        idempotency_key=idempotency_key,
    )
```

- From bytes: `inference_image_part(data, media_type="image/png")`; the media
  type is required. From a file: `inference_image_part(path=...)`; the media type
  is told from the file name, and `ValueError` asks for `media_type` when the
  name does not tell it. The bytes are sent unchanged.
- The platform decides the accepted media types, the number of images and their
  sizes, and the selected model must accept image input. The platform's API
  description of the completions request states them; the client checks none of
  them, and application code should not hard-code a copy of those rules in front
  of the call. A request the platform refuses raises `BadRequestError` (HTTP 400)
  with the platform's reason; `error.payload` names the refused field. Report
  that reason and correct the request; do not send it again unchanged.
- Main Sequence does not keep image data. In `result.input`, and in every later
  read of the request or its history, an image part is
  `{"type": "image", "media_type": ..., "bytes": <size>, "sha256": <digest>}`:
  the size and SHA-256 of the bytes you sent. Compare the digest to tell which
  file a request held, and keep the files yourself.
- The images are part of the envelope. A replay needs the same image bytes in
  the same order and the same key, so keep the files you sent; an image rendered
  or compressed again, or a changed order, is a changed envelope (409).
- The client writes no image data to its logs or exception messages. Keep it out
  of your own logs as well: log the file name or a digest, not the part.
- If the installed SDK lacks `inference_image_part`, or the platform refuses
  image parts, report it. An earlier platform answers `400` with the reason
  "Not a valid string." on the message's `content`. Do not fall back to a
  direct provider call.

## Send a PDF with the question

For a model that reads PDFs, send the file as it is in place of its rendered
pages. On a `user` message, a part
`{"type": "document", "media_type": "application/pdf", "data": "<base64>"}`
takes its place in the ordered list, among text and image parts. Build it with
`mainsequence.client.inference_pdf_part`; do not write the base64 yourself.

```python
from mainsequence.client import inference_pdf_part


def with_page(value_type):
    return {
        "type": "object",
        "properties": {"value": {"type": value_type}, "page": {"type": "integer"}},
        "required": ["value", "page"],
        "additionalProperties": False,
    }


def read_report(client, pdf_path, *, provider, model, idempotency_key):
    # provider/model: an available selection. The caller chooses a model that reads PDFs.
    return client.complete(
        provider=provider,
        model=model,
        messages=[
            {
                "role": "system",
                "content": "Read the report. Answer only from its pages. "
                "Count pages from 1, in the order of the file.",
            },
            {
                "role": "user",
                "content": [
                    inference_pdf_part(path=pdf_path),
                    {"type": "text", "text": "Give the report's reference and its total."},
                ],
            },
        ],
        response_schema={
            "type": "object",
            "properties": {"reference": with_page("string"), "total": with_page("number")},
            "required": ["reference", "total"],
            "additionalProperties": False,
        },
        idempotency_key=idempotency_key,
    )
```

- From bytes: `inference_pdf_part(data)`. From a file:
  `inference_pdf_part(path=...)`. The media type is always `application/pdf`,
  whatever the file is named. The bytes are sent unchanged: the helper does not
  open the PDF, count its pages or measure it.
- Ask for the page of each value in `response_schema`, as above, when the
  answer must be checked against the file.
- The platform decides which PDFs it accepts. The limits on pages, on size and
  on the number of PDFs are in the platform's API description of the
  completions request. The client has no page, size or count limit, and
  application code should not hard-code a copy of those rules in front of the
  call. A request the platform refuses raises `BadRequestError` (HTTP 400) with
  the platform's reason; `error.payload` names the refused field. Report that
  reason and correct the request; do not send it again unchanged.
- The caller chooses a model that reads PDFs. Nothing checks that choice before
  the model is called: the client holds no list of models, and the platform
  does not check that the named model reads PDFs. When the model's provider
  refuses the document, `complete()` raises `InferenceExecutionError` with
  `status_code` 502: `error.result` is the recorded failure, with `status`
  `failed`, an `error_code` such as `provider_http_400` and a `provider_error`
  that holds the provider's HTTP status, code, type and parameter, not its
  message text. A replay with the same key returns that failure without
  another provider call. Report it as it is; do not pick another model on your
  own.
- A provider may accept the request and the model answer without having read
  the document, so `completed` does not show that the PDF was read. Check the
  returned pages against the file when the answer matters.
- OpenRouter accepts a PDF for any model and, for a model without file reading
  of its own, parses it by default with an OCR engine billed per page to the
  OpenRouter account. Choose the engine with
  `provider_options={"plugins": [{"id": "file-parser", "pdf": {"engine": "native"}}]}`
  and tell the caller about the cost before sending a PDF through OpenRouter
  without it.
- Main Sequence does not keep PDF data. In `result.input`, and in every later
  read of the request or its history, the PDF part is
  `{"type": "document", "media_type": "application/pdf", "bytes": <size>, "sha256": <digest>}`:
  the size and SHA-256 of the bytes you sent. Compare the digest to tell which
  file a request held, and keep the file yourself.
- For a model that does not read PDFs, rendered pages remain the way: render
  the pages yourself and send them as image parts (see "Send images with the
  question"). Decide this before sending, when the model is selected. The
  client never turns a PDF into images and never sends a refused PDF again in
  another form; do not write code that does so after a refusal without the
  caller asking for it. Pages sent after a failure are a new request with its
  own idempotency key.
- The PDF is part of the envelope. A replay needs the same bytes in the same
  place and the same key, so keep the file you sent; a PDF saved or exported
  again is a changed envelope (409).
- The client writes no PDF data to its logs or exception messages. Keep it out
  of your own logs as well: log the file name or a digest, not the part.
- If the installed SDK lacks `inference_pdf_part`, or the platform refuses PDF
  parts, report it. Do not fall back to a direct provider call.

## Thinking and native provider options

`thinking_level` accepts the catalog vocabulary `off`, `minimal`, `low`, `medium`,
`high`, `xhigh`, but the exact model and adapter must support the requested level.
Unsupported mappings fail; do not silently lower the level to make a call work.
Omitting the field preserves native thinking options, or the provider default
when none are supplied. `off` is an explicit selection, not omission.

Use `provider_options` for native JSON body fields the caller knows. Objects,
arrays, numbers, false and null are preserved. Disjoint nested fields merge;
colliding explicit common/native controls fail even when their values agree.
Do not combine `thinking_level` with native thinking selection or
`provider_storage.store_response` with native `store`. Omit the corresponding
common convenience when choosing native configuration.

| Family | Native `provider_options` example | Meaning |
| --- | --- | --- |
| OpenAI Responses | `{"reasoning": {"effort": "high"}, "store": false, "text": {"verbosity": "low"}}` | Native reasoning and storage; Chat Completions uses `reasoning_effort` instead. The catalog chooses the API. |
| Anthropic Messages | `{"thinking": {"type": "adaptive"}, "output_config": {"effort": "high"}, "max_tokens": 4096}` | For an adaptive model; older models can use their native thinking budget. Do not send an invented OpenAI `store` flag. |
| Meta Chat Completions | `{"reasoning_effort": "high"}` | Meta's Model API. The common thinking levels are `minimal` to `xhigh`; Meta has no `off`. A `response_schema` must fit Meta's strict structured-output subset. |
| Ollama compatible API | `{"reasoning_effort": "high"}` | Select the existing Organization custom-provider identifier and a compatible model/API. Native Ollama `/api/chat` fields are not automatically translated. |
| OpenRouter Chat | `{"reasoning": {"effort": "high"}, "provider": {"require_parameters": true, "zdr": true}}` | The nested `provider` object is upstream routing, distinct from the top-level catalog selector. ZDR routing is not proof of account-wide zero retention. |

These are independent native-only examples: omit `thinking_level` when using
them. Main Sequence forwards accepted native fields without inventing a normalized
thinking level or claiming a provider honored an unknown option. Native fields
cannot override the canonical model/input, credentials, endpoint, headers,
streaming/background lifecycle, provider continuation, tool execution or alternate
model selection. Common OpenRouter thinking/schema controls already add
`provider.require_parameters`; do not also set that path in native options.

## Provider storage versus Main Sequence history

**Main Sequence keeps every admitted conversation exchange until explicitly
deleted.** Provider storage controls never disable this history. Do not add an
expiry setting, capture opt-in, `record_history=False`, or a new policy registry.

- OpenAI: `provider_storage={"store_response": False}` compiles to `store: false`.
  Choose this convenience or native `provider_options={"store": False}`.
- Anthropic: `store_response=False` means the stateless Messages contract. It
  does not promise that operational logs or caches do not exist.
- Meta, Ollama and OpenRouter: the common storage convenience is not supported as a
  universal per-request guarantee. Use supported native/account controls; do not
  add or drop flags silently. Ollama is configured through existing custom
  providers; `keep_alive` governs model residency, not conversation retention.
- `provider_storage={"require_zero_data_retention": True}` currently rejects
  before dispatch because verified account eligibility is unavailable. Neither
  OpenAI `store: false` nor OpenRouter `provider.zdr` establishes that guarantee.

## Handle outcomes and replay

Create and persist the key with the application's logical request **before** its
first submission. Keys contain 1–128 letters, digits, `.`, `_`, `:` or `-`. Do not
put key generation inside a retry loop. Preserve the exact envelope for replay,
including conversation creation/attachment, model, thinking, native options,
metadata and schema. Reuse the same User, Environment and authenticated workload;
idempotency is scoped to that context, not global across unrelated JobRuns.

- `InferenceExecutionError` exposes `result` and `status_code`. Retain the
  returned IDs and inspect `client.request(error.result.request_uid)`. Invalid
  structured output, provider failure and unknown outcomes are not successes.
- `InferenceTransportError` retains `idempotency_key`; the outcome may already
  be recorded or executing. Inspect known request/history IDs, or explicitly
  replay the identical envelope and key. Never substitute a new key after an
  ambiguous result. Lower-level HTTP failures also do not justify a fresh key.
- `admitted`/`dispatching` means pending; `completed` means persisted success;
  `failed`/`unknown` requires inspection. Replaying unknown work does not execute
  again. A changed envelope with the same key conflicts (409); deleted content
  yields a recorded 410. Do not hide these cases behind an automatic retry loop.

The client does not automatically retry network failures. It permits one refresh
following an explicit authentication 401, preserving body and key. A longer
client `timeout` does not extend the server's execution deadline. Neither a
transport timeout nor `unknown` proves the provider stopped processing.
Missing usage remains unknown; inspect `usage["complete"]` where present instead
of treating absent token counts as a free call. Native-only structured output
is not automatically validated by the common `response_schema` validator.

## Read history and delete only when requested

```python
conversations = client.conversations(limit=25, offset=0)
conversation = client.conversation(result.conversation_uid)
request = client.request(result.request_uid)
history = client.history(result.conversation_uid, limit=25, offset=0)
insights = client.insights(result.conversation_uid)
```

Lists/history return `count`, `next`, `previous`, `results`; request retrieval
returns `InferenceResult`. History records each complete submitted context and its
output in admission order, not model-managed memory. Insights summarize outcomes,
submitted messages and known tokens with unknown-usage counts. Read methods never
invoke the model. The owner and authorized same-Organization administrators can
inspect content within the admitted Environment; only the owner can append.

For an explicit content-deletion request, use
`client.delete_content(conversation_uid)`. It removes protected inputs, outputs,
schemas and options, while keeping request identity and non-content outcome/usage
records. Replay never reconstructs deleted content or runs the provider again,
even if a response arrives after deletion. Do not schedule automatic deletion.

## Verify an integration

Mock the provider-facing boundary or SDK transport for local tests. Check the
chosen thinking/native envelope, the order of text, image and PDF parts, parsed
structured result, stable retry identity,
pending/error handling and history retrieval. Make a live provider call only
when the task authorizes it and the existing account is ready; a successful call
does not verify the provider's retention practices. Report mocked versus live
verification clearly.
