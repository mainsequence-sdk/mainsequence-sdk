# Recorded model conversations

`InferenceClient` calls Main Sequence's recorded inference API using the SDK's
existing authentication. Provider keys stay on the server. No Agent or
AgentSession is required. Configure a provider/model and its stored credentials
through the existing provider control plane first.

```python
from uuid import uuid4
from mainsequence.client import InferenceClient

client = InferenceClient(organization_environment_uid="<authorized-environment-uuid>")
key = str(uuid4())  # Persist this with the job/document before sending.
result = client.complete(
    provider="openai",
    model="gpt-5.4",  # Select a model available in your catalog.
    messages=[{"role": "user", "content": "Extract fund weights from: Fund A 60%, Fund B 40%."}],
    thinking_level="high",
    provider_options={"store": False, "text": {"verbosity": "low"}},
    response_schema={
        "type": "object",
        "properties": {
            "allocations": {
                "type": "array",
                "items": {
                    "type": "object",
                    "properties": {"fund": {"type": "string"}, "weight": {"type": "number"}},
                    "required": ["fund", "weight"],
                    "additionalProperties": False,
                },
            },
        },
        "required": ["allocations"],
        "additionalProperties": False,
    },
    idempotency_key=key,
)
print(result.output)
print(client.history(result.conversation_uid))
print(client.insights(result.conversation_uid))
```

Human credentials select an authorized Environment explicitly. Runtime credentials
can use `InferenceClient()` and derive their exact Environment on the server;
a contradictory selector is rejected. Provider access and configured provider access
are checked for that responsible User in the selected Environment.

`complete(..., custom_id="openai-work")` selects one named configuration
for the chosen provider in the client's Environment. Omit the argument or pass
`None` to retain the initial/default selection. The provider integration key is
unchanged. `result.custom_id` identifies the selected name; custom endpoints
continue to use their existing identifier without this argument.

For a specific approved credential, pass its UID as
`model_provider_credential_uid` to `complete()`. Use the UID from the provider
catalog in the selected Environment. On a server supporting this selector,
the request binds to that authorized credential, and a completed result must
return the same UID. Keep that UID in the request on every replay.

`Agent.get_or_create_session(..., custom_id="openai-work")` supports the same
optional choice when creating a handle. Reused sessions retain their bound
credential. The client rejects a response that ignores an explicit name.
Provider management remains with the existing provider clients; these methods
only select credentials for their existing session/inference operations.

Who may select a credential is decided by its policies: the `user` policy lets
its holders receive and copy the credential in their own runtime, including
local Tau, and a custom model provider's `user` policy lets them send requests
through it and receive and copy its stored authentication the same way. Give
these policies only to people and workload operators you trust. Usage counts
against the provider's quota or billing. Detaching the policy stops future
retrieval; already delivered credentials may remain usable until expiry or
revocation at the provider. Ordinary SDK results contain selection metadata,
not provider credentials. See
[Who Has Access to an Object](object_access.md) for every policy.

Keep the same selection, request body and idempotency key when retrying an
uncertain outcome. Replay returns the recorded result and never selects another
credential or calls the provider again.

## Text and image parts

A message's `content` is a string, or, on a `user` message, an ordered list of
parts. A part is one of:

```python
{"type": "text", "text": "..."}
{"type": "image", "media_type": "image/png", "data": "<base64>"}
```

The parts are sent in the order you give them, so a model reads page 1 before
page 2. `system` and `assistant` messages keep a string. A third part holds a
PDF as it is: see [PDF parts](#pdf-parts).

`inference_image_part()` builds an image part, with the image in standard
base64:

```python
from mainsequence.client import inference_image_part

inference_image_part(png_bytes, media_type="image/png")  # from bytes
inference_image_part(path="invoice-page-1.png")  # from a file
inference_image_part(path="scan-0001", media_type="image/png")  # a name that does not tell it
```

- From bytes, `media_type` is required.
- From a file, `media_type` may be left out. It is then told from the file name
  with Python's `mimetypes`, and `ValueError` is raised when the name does not
  tell it.
- The bytes are sent as they are. The helper does not open, convert or resize
  the image, and the first argument is never read as a path or as base64 text.

This example reads two values from a scanned invoice that has no text layer: the
reference is on page 1 and the total on page 2.

```python
from uuid import uuid4

from mainsequence.client import InferenceClient, inference_image_part

client = InferenceClient(organization_environment_uid="<authorized-environment-uuid>")
key = str(uuid4())  # Persist this with the document before sending.
result = client.complete(
    provider="openai",
    model="gpt-5.4",  # Select a model in your catalog that reads images.
    messages=[
        {"role": "system", "content": "Read the scanned invoice. Answer only from its pages."},
        {
            "role": "user",
            "content": [
                {"type": "text", "text": "Page 1 of 2:"},
                inference_image_part(path="invoice-page-1.png"),
                {"type": "text", "text": "Page 2 of 2:"},
                inference_image_part(path="invoice-page-2.png"),
            ],
        },
    ],
    response_schema={
        "type": "object",
        "properties": {"reference": {"type": "string"}, "total": {"type": "number"}},
        "required": ["reference", "total"],
        "additionalProperties": False,
    },
    idempotency_key=key,
)
invoice = result.output["content"]  # {"reference": "...", "total": ...}
```

The platform decides which media types it accepts, how many images a request may
hold and how large they may be, and the selected model must accept image input.
The accepted media types and the limits are in the platform's API description of
the completions request, on the `content` of a message. This guide does not
repeat them.

The client keeps no copy of these rules and checks none of them: it sends the
request as you built it, and a request the platform refuses raises
`BadRequestError` (HTTP 400). The error's message holds the platform's reason,
and `error.payload` holds the platform's answer, which names the field it
refuses. Correct the request before sending it again.

### What a result holds for an image

Main Sequence does not keep image data. Wherever a request is read back, in
`result.input`, in a replay, in `client.request()` and in `client.history()`,
each image part is its description in place of its data:

```python
{"type": "image", "media_type": "image/png", "bytes": 48213, "sha256": "<hex digest>"}
```

`bytes` is the size of the image as you gave it to `inference_image_part()`,
before base64, and `sha256` is the SHA-256 of those bytes, so
`hashlib.sha256(Path("invoice-page-1.png").read_bytes()).hexdigest()` tells
which file a recorded request held. Text parts are read back as sent. Keep the
files yourself when you need the images again.

### Replay and logs

The images are part of the request body. To replay a request, send the same
bytes in the same order with the same idempotency key. An image that was
rendered or compressed again, or two images in another order, is a different
body, and the same key with a different body raises `ConflictError` (HTTP 409).

The SDK writes no image data to its logs or to the messages of the exceptions it
raises.

Image parts need a platform that accepts them; an earlier platform answers `400`
with the reason "Not a valid string." on the message's `content`, raised as
`BadRequestError`.

## PDF parts

On a `user` message, the list of parts may also hold a PDF as it is, for a model
that reads PDFs:

```python
{"type": "document", "media_type": "application/pdf", "data": "<base64>"}
```

The PDF part takes its place in the order you give, among text and image parts.

`inference_pdf_part()` builds it, with the file in standard base64:

```python
from mainsequence.client import inference_pdf_part

inference_pdf_part(pdf_bytes)  # from bytes
inference_pdf_part(path="report.pdf")  # from a file
```

- The media type is always `application/pdf`, whatever the file is named.
- The bytes are sent as they are. The helper does not open the PDF: it counts
  no pages, measures nothing and does not check that the bytes are a PDF. The
  first argument is never read as a path or as base64 text.

This example reads two values from a nine-page report in which some pages are
scans with no text layer: the reference is on page 1 and the total on page 9.
The `response_schema` asks for each value together with the page it was read
from, so a reader can check the answer against the file.

```python
from uuid import uuid4

from mainsequence.client import InferenceClient, inference_pdf_part


def with_page(value_type):
    return {
        "type": "object",
        "properties": {"value": {"type": value_type}, "page": {"type": "integer"}},
        "required": ["value", "page"],
        "additionalProperties": False,
    }


client = InferenceClient(organization_environment_uid="<authorized-environment-uuid>")
key = str(uuid4())  # Persist this with the document before sending.
result = client.complete(
    provider="<provider>",
    model="<model>",  # An available model that reads PDFs: the choice is yours.
    messages=[
        {
            "role": "system",
            "content": "Read the report. Answer only from its pages. "
            "Count pages from 1, in the order of the file.",
        },
        {
            "role": "user",
            "content": [
                inference_pdf_part(path="report.pdf"),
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
    idempotency_key=key,
)
report = result.output["content"]
# {"reference": {"value": "...", "page": 1}, "total": {"value": ..., "page": 9}}
```

PDF parts need a platform that accepts them. A platform that does not refuses
the request, and the client raises `BadRequestError` (HTTP 400) with the
platform's reason.

### What the platform decides

The platform decides which PDFs it accepts. The client keeps no copy of these
rules and checks none of them: it has no limit on pages, size or the number of
PDFs. It sends the request as you built it, once, and a request the platform
refuses raises `BadRequestError` (HTTP 400). The error's message holds the
platform's reason, and `error.payload` holds the platform's answer, which names
the field it refuses. Correct the request before sending it again.

The limits on pages, on size and on the number of PDFs in a request are in the
platform's API description of the completions request, on the `content` of a
message. This guide does not repeat them.

### The model is your choice

You choose a model that reads PDFs. Nothing checks that choice before the model
is called: the client holds no list of models, and the platform does not check
that the model you name reads PDFs.

When the model's provider refuses the document, the request is recorded as
failed and `complete()` raises `InferenceExecutionError` with `status_code`
502, as for any other failure at the provider. `error.result` is the recorded
result: its `status` is `failed`, its `error_code` names the provider's answer,
for example `provider_http_400`, and its `provider_error` holds the provider's
HTTP status and the code, type and parameter the provider gave, not the text of
its message. Sending the same request with the same key returns that recorded
failure and does not call the provider again.

A provider may also accept the request, and the model then answers without
having read the document: a completed result does not show that the PDF was
read. Asking for the page of each value, as in the example above, gives you
something to check against the file.

For a model that does not read PDFs, rendered pages remain the way: render the
pages to images yourself and send them as image parts, as in
[Text and image parts](#text-and-image-parts). You make that choice before
sending, when you select the model, or after a failure, as a new request with
its own idempotency key. The client never turns a PDF into images, and it never
sends a refused PDF again in another form.

OpenRouter accepts a PDF for any model: for a model without file reading of its
own it parses the PDF itself, by default with an OCR engine that it bills per
page to the OpenRouter account. To choose the engine, pass for example
`provider_options={"plugins": [{"id": "file-parser", "pdf": {"engine": "native"}}]}`;
[OpenRouter's documentation](https://openrouter.ai/docs/features/multimodal/pdfs)
lists the engines and their prices.

### What a result holds for a PDF

Main Sequence does not keep the PDF's data. Wherever a request is read back, in
`result.input`, in a replay, in `client.request()` and in `client.history()`,
the PDF part is its description in place of its data:

```python
{"type": "document", "media_type": "application/pdf", "bytes": 482113, "sha256": "<hex digest>"}
```

`bytes` is the size of the file as you gave it to `inference_pdf_part()`,
before base64, and `sha256` is the SHA-256 of those bytes, so
`hashlib.sha256(Path("report.pdf").read_bytes()).hexdigest()` tells which file
a recorded request held. Keep the file yourself when you need it again.

### Replay and logs with a PDF

The PDF is part of the request body. To replay a request, send the same bytes
in the same place among the parts with the same idempotency key. A PDF that was
saved or exported again is a different body, even when its pages look the same,
and the same key with a different body raises `ConflictError` (HTTP 409). Keep
the file you sent.

The SDK writes no PDF data to its logs or to the messages of the exceptions it
raises.

## Provider controls

Recorded inference supports these provider families, all with the same envelope:

| Family | Execution and native options |
| --- | --- |
| OpenAI | Responses/Chat Completions as selected by the catalog; `reasoning.effort` or `reasoning_effort`, `store`, `text` and other native body options |
| OpenAI Codex | Codex Responses with the approved OAuth credential UID when the server supports direct Codex inference. The provider request uses `store: false`, and the common thinking level maps to `reasoning.effort`. |
| Anthropic | Messages; native `thinking`, `output_config`, `max_tokens`; common thinking levels require a supported model mapping |
| Meta | Chat Completions on Meta's Model API; common thinking levels `minimal` to `xhigh` compile to `reasoning_effort` (Meta has no `off`); native options are Chat Completions body fields |
| Ollama | An Organization custom provider using its OpenAI-compatible API and native fields supported by that API |
| OpenRouter | Chat Completions; nested `provider_options.provider` controls upstream routing and is distinct from the top-level catalog selection |

Any other provider in the catalog has no recorded-inference adapter: the call is
rejected with HTTP 400 before anything is recorded or sent to the provider.

For Meta, `response_schema` is sent as a strict JSON schema, so it must fit Meta's
[strict subset](https://dev.meta.ai/docs/structured-output): an object at the
root, `additionalProperties: false` on every object, and every property listed in
`required`. Without `thinking_level`, Meta chooses the model's effort.

`thinking_level` is optional. Omission preserves supplied native thinking fields
or the provider default. `provider_options` accepts arbitrary JSON body fields,
preserving objects, arrays, numbers, false and null. It cannot override model,
messages, credentials, endpoint, streaming, tool execution or provider continuation.
Explicit common/native collisions are rejected; disjoint nested fields merge.
Do not provide both common thinking selection and native thinking selection.

Provider storage controls never disable Main Sequence history. For OpenAI,
`provider_storage={"store_response": False}` compiles to `store: false`; use this
or native `provider_options.store`, not both. Anthropic uses its stateless
Messages contract without an invented `store` field. Meta, Ollama and OpenRouter do
not have a universally verifiable per-request storage switch; use documented
native/account controls. Strict `require_zero_data_retention=True` currently
rejects before transmission when account eligibility cannot be verified.

## Results, replay and inspection

`InferenceResult` includes conversation/request UIDs, sequence, selected model,
outcome, usage completeness, retained input/output and effective controls. A
validated `response_schema` produces parsed JSON in `output["content"]`.

The idempotency key is required (1–128 letters, digits, `.`, `_`, `:`, `-`). Reuse
exactly the same key and input after an uncertain outcome. Changing the input
with the same key is a conflict. Replaying a pending request returns its current
state; replaying a completed request returns its stored result. The SDK does
not automatically retry inference network failures or generate replacement keys.

- `InferenceExecutionError` contains the recorded `result` and `status_code`.
  Inspect `result.request_uid`; a timeout or invalid structured output is not success.
- `InferenceTransportError` retains `idempotency_key`: a transport error or
  malformed success leaves the outcome uncertain. Inspect history or replay the
  identical request/key. Never retry with a newly generated key.
- Validation and authorization errors use the SDK's existing HTTP error handling.

The SDK permits one authentication refresh following an explicit 401, preserving
body and key. Missing usage is unknown, not evidence of a free call.

```python
client.conversations(limit=25, offset=0)
client.conversation(result.conversation_uid)
client.request(result.request_uid)
client.history(result.conversation_uid, limit=25, offset=0)
client.insights(result.conversation_uid)
client.delete_content(result.conversation_uid)
```

The owner and authorized Organization administrators can inspect/delete content.
Only the owner can append. Deletion removes protected content while retaining
non-content outcomes, usage and idempotency identity. A replay of deleted content
returns a recorded 410 error and never executes the model again. Content deleted
during an active call is not recreated by the eventual provider response.


## Agent scaffold skill

The SDK bundles `agent_scaffold/skills/mainsequence-inference/SKILL.md`.
It explains client/Environment setup, full-context messages, image and PDF parts, thinking levels,
native options for OpenAI/Anthropic/Meta/Ollama/OpenRouter, provider storage versus
Main Sequence history, structured results, idempotent replay, inspection and
explicit deletion. The scaffold's managed instructions route direct model work
to this skill.

Inspect the installed copy without changing a repository:

```bash
mainsequence skills path mainsequence-inference
```

The existing explicit `mainsequence code-repository update-agent-skills --path .`
workflow copies the bundled skill to
`.agents/skills/mainsequence/mainsequence-inference/SKILL.md`. Run that update
only when requested; adding the SDK skill does not refresh consumer repositories.
