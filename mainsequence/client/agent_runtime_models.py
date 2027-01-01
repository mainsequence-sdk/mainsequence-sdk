from __future__ import annotations

import base64
import datetime
import json
import math
import pathlib
import time
import uuid
from typing import Any, ClassVar, Literal

import requests
from pydantic import ConfigDict, Field, model_validator

from .._request_deadline import DEADLINE_HEADER, format_timeout_ms, remaining_request_seconds
from .._transport import budget_remaining_seconds, request_budget, request_within_budget
from ..instrumentation.utils import DependencyCall
from ..logconf import logger
from .base import (
    BaseObjectOrm,
    BasePydanticModel,
    CurrentCodeRepositoryEnvironmentResourceMixin,
)
from .exceptions import ApiError, ConflictError, ServerError, raise_for_response
from .object_access import AccessManagedObjectMixin
from .observability import (
    EnvironmentLogSearchMixin,
    EnvironmentLogSearchPage,
    LogSearchOutcome,
    LogTime,
    ObservabilityLinks,
    OwnerLogMixin,
    OwnerLogPage,
    OwnerResourceUsageMixin,
    PublicLogLevel,
)
from .utils import make_request, serialize_to_json, uses_program_identity
from .value_sets import OpenStrEnum, OpenValueSet

DEFAULT_AGENT_SESSION_LONG_REQUEST_TIMEOUT = (5.0, 900.0)
DEFAULT_AGENT_RUNTIME_ACCESS_CACHE_TTL_SECONDS = 60.0
DEFAULT_AGENT_RUNTIME_ACCESS_CACHE_EXPIRY_SKEW_SECONDS = 30.0
STANDARD_A2A_MESSAGE_SEND_PATH = "/api/a2a/v1/message:send"
STANDARD_A2A_TASKS_PATH = "/api/a2a/v1/tasks"
STANDARD_A2A_CONTENT_TYPE = "application/a2a+json"
# Public A2A v1 roles; requester/responder directions belong to the runtime binding.
STANDARD_A2A_REQUESTER_ROLE = "ROLE_USER"
STANDARD_A2A_RESPONDER_ROLE = "ROLE_AGENT"
STANDARD_A2A_RESPONSE_KIND_EXTENSION_URI = "https://mainsequence.ai/a2a/extensions/response-kind/v1"
STANDARD_A2A_OUTPUT_CONTRACT_METADATA_KEY = (
    "https://mainsequence.ai/a2a/extensions/output-contract/v1"
)
MAX_INLINE_A2A_FILE_BYTES = 15 * 1024 * 1024
TRANSIENT_RUNTIME_INTERACTION_STATES = frozenset({"checking", "starting", "waking", "updating"})
MIN_RUNTIME_INTERACTION_RETRY_SECONDS = 0.5
MAX_RUNTIME_INTERACTION_RETRY_SECONDS = 30.0


class AgentSessionStatus(OpenStrEnum):
    PENDING = "pending"
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"
    CANCELED = "canceled"


class A2AResponseKind(OpenStrEnum):
    MESSAGE = "message"
    TASK = "task"


class AgentA2AProfile(BasePydanticModel):
    response_kind_extension_uri: str = STANDARD_A2A_RESPONSE_KIND_EXTENSION_URI
    supported_response_kinds: list[A2AResponseKind] = Field(
        default_factory=lambda: [A2AResponseKind.MESSAGE]
    )
    default_response_kind: A2AResponseKind = A2AResponseKind.MESSAGE

    @model_validator(mode="after")
    def _validate_default(self) -> AgentA2AProfile:
        if self.response_kind_extension_uri != STANDARD_A2A_RESPONSE_KIND_EXTENSION_URI:
            raise ValueError("response_kind_extension_uri is not supported")
        self.supported_response_kinds = list(dict.fromkeys(self.supported_response_kinds))
        if not self.supported_response_kinds:
            raise ValueError("supported_response_kinds must not be empty")
        if A2AResponseKind.MESSAGE not in self.supported_response_kinds:
            raise ValueError("supported_response_kinds must include 'message'")
        if self.default_response_kind is not A2AResponseKind.MESSAGE:
            raise ValueError("default_response_kind must be 'message'")
        return self


class A2ATaskStatus(BasePydanticModel):
    model_config = ConfigDict(extra="allow")

    state: str
    timestamp: str | None = None
    message: Any | None = None


class A2ATask(BasePydanticModel):
    model_config = ConfigDict(extra="allow", populate_by_name=True, serialize_by_alias=True)

    kind: Literal["task"] = "task"
    id: str
    context_id: str = Field(alias="contextId")
    status: A2ATaskStatus
    artifacts: list[dict[str, Any]] = Field(default_factory=list)


class A2AMessageSendResult(BasePydanticModel):
    model_config = ConfigDict(serialize_by_alias=True)

    message: dict[str, Any] | None = None
    task: A2ATask | None = None

    @model_validator(mode="after")
    def _require_exact_result(self) -> A2AMessageSendResult:
        if (self.message is None) == (self.task is None):
            raise ValueError("A2A message-send result must contain exactly one of message or task")
        if self.message is not None:
            if self.message.get("role") != STANDARD_A2A_RESPONDER_ROLE:
                raise ValueError(f"A2A message result role must be {STANDARD_A2A_RESPONDER_ROLE}.")
            message_id = self.message.get("messageId")
            if not isinstance(message_id, str) or not message_id.strip():
                raise ValueError("A2A message result messageId must be a non-empty string.")
            parts = self.message.get("parts")
            if not isinstance(parts, list) or not parts:
                raise ValueError("A2A message result parts must be a non-empty array.")
        return self

    @property
    def response_kind(self) -> A2AResponseKind:
        return A2AResponseKind.TASK if self.task is not None else A2AResponseKind.MESSAGE


class AgentHarnessKind(OpenStrEnum):
    PI = "pi"
    TAU = "tau"


class AgentHarnessProtocol(OpenStrEnum):
    PI_CHECKPOINT_V1 = "pi-checkpoint-v1"
    TAU_SESSION_V1 = "tau-session-v1"


class AgentSemanticSearchResult(BasePydanticModel):
    uid: str = Field(..., description="Public UID of the matched agent.")
    name: str = Field(..., description="Human-readable display name of the matched agent.")
    description: str = Field(
        "",
        description="Short description returned by semantic search for the matched agent.",
    )
    a2a_profile: AgentA2AProfile = Field(default_factory=AgentA2AProfile)
    code_repository_branch_uid: str = Field(
        ...,
        description="Public UID of the CodeRepositoryBranch that owns the matched CodeRepository Coding Agent.",
    )
    repository_branch: str = Field(
        ...,
        description="Repository branch of the matched CodeRepository Coding Agent.",
    )
    organization_environment_uid: str = Field(
        ...,
        description="Public UID of the Organization Environment that scoped the search result.",
    )
    organization_environment_name: str = Field(
        ...,
        description="Name of the Organization Environment that scoped the search result.",
    )
    semantic_score: float = Field(
        ...,
        description="Vector similarity component of the semantic-search ranking.",
    )
    text_score: float = Field(
        ...,
        description="Lexical similarity component of the semantic-search ranking.",
    )
    combined_score: float = Field(
        ...,
        description="Final weighted ranking score returned by the semantic-search endpoint.",
    )


class AgentRuntimeImageDriftCheck(BasePydanticModel):
    key: str = Field(..., description="Machine-readable identifier for the drift check.")
    label: str = Field(..., description="Human-readable label for the drift check.")
    status: str = Field(..., description="Backend status for this drift check.")
    has_drift: bool = Field(..., description="Whether this check detected runtime drift.")
    matches: bool = Field(
        ..., description="Whether the actual runtime state matches the expected state."
    )
    reason: str = Field("", description="Machine-readable explanation for the status.")
    message: str = Field("", description="Human-readable explanation for this drift check.")
    autoheal_supported: bool = Field(
        False,
        description="Whether the backend can automatically repair this specific drift condition.",
    )
    autoheal_mode: str | None = Field(
        None,
        description="Backend repair mode for this check when automatic repair is supported.",
    )
    autoheal_message: str | None = Field(
        None,
        description="Human-readable automatic repair guidance for this check.",
    )
    expected_image_uri: str = Field(
        "", description="Expected runtime image URI, when the check is image-based."
    )
    actual_image_uri: str = Field(
        "", description="Actual runtime image URI, when the check is image-based."
    )
    expected_commit_hash: str = Field(
        "", description="Expected CodeRepository commit hash, when the check is commit-based."
    )
    actual_commit_hash: str = Field(
        "", description="Actual runtime commit hash, when the check is commit-based."
    )


class AgentRuntimeImageDrift(BasePydanticModel):
    agent_kind: str = Field("", description="Runtime family that produced the drift payload.")
    available: bool = Field(True, description="Whether drift information could be resolved.")
    has_drift: bool = Field(
        False, description="Whether any included drift check is currently drifting."
    )
    requires_user_action: bool = Field(
        False,
        description=(
            "Whether at least one current drift condition requires explicit user "
            "action instead of backend autohealing."
        ),
    )
    autoheal_available: bool = Field(
        False,
        description="Whether all currently drifting checks can be repaired automatically by the backend.",
    )
    autoheal_message: str | None = Field(
        None,
        description="Human-readable summary of automatic repair availability.",
    )
    checks: list[AgentRuntimeImageDriftCheck] = Field(
        default_factory=list,
        description="Individual runtime drift checks returned by the backend.",
    )
    detail: str | None = Field(
        None,
        description="Additional backend detail when drift information is unavailable or degraded.",
    )
    catalog_state: dict[str, Any] | None = Field(
        None,
        description="Platform catalog freshness state returned by the backend, when available.",
    )


class AgentRuntimePaths(BasePydanticModel):
    model_config = ConfigDict(extra="allow")

    pass


class AgentRuntimeInteractionNotice(BasePydanticModel):
    model_config = ConfigDict(extra="allow")

    code: str
    severity: str
    title: str
    message: str


class AgentRuntimeInteractionOperation(BasePydanticModel):
    model_config = ConfigDict(extra="allow")

    uid: str
    status: str
    created_at: str
    started_at: str | None = None
    finished_at: str | None = None
    support_reference: str


class AgentRuntimeInteraction(BasePydanticModel):
    model_config = ConfigDict(extra="allow")

    state: OpenValueSet[
        Literal[
            "ready",
            "warning",
            "checking",
            "starting",
            "waking",
            "update_required",
            "updating",
            "update_failed",
            "unavailable",
        ]
    ]
    can_submit: bool
    notice: AgentRuntimeInteractionNotice | None
    operation: AgentRuntimeInteractionOperation | None
    retry_after_ms: int | None = Field(None, ge=0)


class AgentRuntimePresenceReplicas(BasePydanticModel):
    desired: int | None = Field(None, ge=0)
    actual: int | None = Field(None, ge=0)


class AgentRuntimePresenceWake(BasePydanticModel):
    operation_uid: str
    state: OpenValueSet[
        Literal[
            "requested",
            "in_progress",
            "serving",
            "failed",
            "expired",
            "superseded",
        ]
    ]
    requested_at: str
    deadline_at: str


class AgentRuntimePresence(BasePydanticModel):
    phase: OpenValueSet[
        Literal[
            "not_deployed",
            "observing",
            "idle",
            "provisioning",
            "pulling_image",
            "starting",
            "serving",
            "redeploying",
            "failed",
        ]
    ]
    replicas: AgentRuntimePresenceReplicas
    detail: str
    observed_at: str | None
    wake: AgentRuntimePresenceWake | None


class AgentSessionRuntimeAccess(BasePydanticModel):
    # A validation error must not echo the input: it holds the bearer token.
    model_config = ConfigDict(extra="allow", hide_input_in_errors=True)

    coding_agent_service_uid: str | None = Field(
        None,
        description="Canonical public UID of the coding-agent service that owns the runtime.",
    )
    mode: OpenValueSet[Literal["token", "unavailable"]] = Field(
        "token",
        description="Runtime access mode returned by the backend.",
    )
    rpc_url: str | None = Field(
        None,
        description=(
            "Opaque, server-issued gateway RPC URL for the coding-agent runtime. "
            "Callers must not derive it from tenancy, names, numeric IDs, or subdomains."
        ),
    )
    token: str | None = Field(
        None,
        description="Bearer token that authorizes calls to the coding-agent gateway.",
        repr=False,
    )
    expires_at: str | None = Field(
        None,
        description="UTC expiry timestamp for this runtime access token, when returned by the backend.",
    )
    is_ready: bool = Field(
        False,
        description="Whether the resolved coding-agent runtime is currently routable.",
    )
    ready: Any | None = Field(
        None,
        description="Backend readiness metadata returned by runtime access resolution.",
    )
    reconciliation: dict[str, Any] | None = Field(
        None,
        description="Backend reconciliation metadata when runtime access is unavailable or stale.",
    )
    detail: str | None = Field(
        None,
        description="Human-readable runtime access detail returned by the backend.",
    )
    runtime_paths: AgentRuntimePaths = Field(
        default_factory=AgentRuntimePaths,
        description="Runtime-relative paths returned by the control plane.",
    )
    service_runtime_uid: str | None = Field(
        None,
        description="Public UID of the linked service runtime, when the backend has one.",
    )
    knative_service_runtime_uid: str | None = Field(
        None,
        description="Deprecated alias for service_runtime_uid kept for older SDK callers.",
    )
    image_drift: AgentRuntimeImageDrift | None = Field(
        None,
        description="Runtime image drift payload for the resolved coding-agent runtime.",
    )
    runtime_interaction: AgentRuntimeInteraction = Field(
        ...,
        description=(
            "Authoritative backend decision for whether a new runtime message may be submitted."
        ),
    )
    runtime_presence: AgentRuntimePresence = Field(
        ...,
        description="Sanitized diagnostic runtime-presence evidence.",
    )

    @property
    def image_drift_dict(self) -> dict[str, Any] | None:
        if self.image_drift is None:
            return None
        return self.image_drift.model_dump()

    @model_validator(mode="after")
    def _mirror_service_runtime_uid(self) -> AgentSessionRuntimeAccess:
        if self.service_runtime_uid is None and self.knative_service_runtime_uid is not None:
            self.service_runtime_uid = self.knative_service_runtime_uid
        elif self.knative_service_runtime_uid is None and self.service_runtime_uid is not None:
            self.knative_service_runtime_uid = self.service_runtime_uid
        return self


def _join_runtime_url(rpc_url: str, runtime_path: str) -> str:
    if not isinstance(rpc_url, str) or not rpc_url.strip():
        raise ApiError("Runtime access response is missing rpc_url.")
    if not isinstance(runtime_path, str) or not runtime_path.strip():
        raise ApiError("Runtime access response is missing a runtime path.")
    if runtime_path.startswith(("http://", "https://")):
        return runtime_path
    return f"{rpc_url.rstrip('/')}/{runtime_path.lstrip('/')}"


def _runtime_access_blocked_message(access: AgentSessionRuntimeAccess) -> str:
    notice = access.runtime_interaction.notice
    if notice is not None and notice.message.strip():
        return notice.message.strip()
    if access.detail and access.detail.strip():
        return f"Coding-agent runtime access is unavailable. {access.detail.strip()}"
    return "Coding-agent runtime access is unavailable."


def _a2a_call_timeout(timeout):
    """The total budget of one A2A call: the caller's timeout or the A2A default."""
    return DEFAULT_AGENT_SESSION_LONG_REQUEST_TIMEOUT if timeout is None else timeout


class AgentRuntimeNotReadyError(ApiError):
    """The Agent runtime did not become ready within the call's budget.

    Nothing was sent to the runtime, so sending again later is safe. ``state``
    is the last runtime interaction state the platform reported, for example
    ``"waking"``.
    """

    def __init__(self, message: str, *, state: str):
        super().__init__(message)
        self.state = state


class AgentSessionBusyError(ConflictError):
    """The session's model cannot change while one of its turns is running.

    The platform answers ``409`` with ``error_code``
    ``agent_session_selection_runtime_active``. Change the model again once the
    turn has finished.
    """


SESSION_SELECTION_RUNTIME_ACTIVE = "agent_session_selection_runtime_active"


class A2AMessageLimitExceededError(ServerError):
    """The target Agent did not answer a direct Message within the platform's limit.

    The platform answers a direct A2A Message within its Message limit, or the
    target Agent stops the turn and answers ``504`` with this error; work the
    turn already did is not undone. The SDK never retries it and never turns
    it into a Task: send longer work in Task mode, ``response_kind="task"``
    (CLI ``--response-kind task``). ``limit_seconds`` is the limit that
    expired as the Agent reported it, or ``None`` when it reported none.
    """

    def __init__(
        self,
        *,
        limit_seconds: float | None,
        response: requests.Response | None = None,
        payload: Any = None,
    ):
        limit = (
            "the platform's limit"
            if limit_seconds is None
            else f"the platform's {limit_seconds:g}-second limit"
        )
        super().__init__(
            f"The Agent did not answer within {limit} for a direct Message and stopped "
            "the turn; work it already did is not undone. Send longer work in Task "
            'mode: response_kind="task" in Python, --response-kind task in the CLI.',
            response=response,
            payload=payload,
        )
        self.limit_seconds = limit_seconds


def _message_limit_error(response: requests.Response) -> A2AMessageLimitExceededError | None:
    """Return the typed error when the target answered a direct Message at its limit.

    That answer is ``504`` with the A2A ``google.rpc`` error whose ``ErrorInfo``
    has reason ``MESSAGE_RESPONSE_LIMIT_EXCEEDED`` and domain
    ``mainsequence.ai``. Any other ``502`` or ``504``, for example from a
    gateway, is not that answer and keeps the ordinary error.
    """
    if response.status_code != 504:
        return None
    try:
        payload = response.json()
    except ValueError:
        return None
    error = payload.get("error") if isinstance(payload, dict) else None
    details = error.get("details") if isinstance(error, dict) else None
    for detail in details if isinstance(details, list) else []:
        if (
            isinstance(detail, dict)
            and detail.get("@type") == "type.googleapis.com/google.rpc.ErrorInfo"
            and detail.get("reason") == "MESSAGE_RESPONSE_LIMIT_EXCEEDED"
            and detail.get("domain") == "mainsequence.ai"
        ):
            metadata = detail.get("metadata")
            raw_limit = metadata.get("limitSeconds") if isinstance(metadata, dict) else None
            try:
                limit_seconds = float(raw_limit)
            except (TypeError, ValueError):
                limit_seconds = None
            if limit_seconds is not None and not (
                math.isfinite(limit_seconds) and limit_seconds > 0
            ):
                limit_seconds = None
            return A2AMessageLimitExceededError(
                limit_seconds=limit_seconds, response=response, payload=payload
            )
    return None


def _runtime_not_ready_error(access: AgentSessionRuntimeAccess) -> AgentRuntimeNotReadyError:
    state = str(access.runtime_interaction.state)
    message = (
        f"The Agent runtime did not become ready within this call's timeout budget "
        f"(last state: {state}). Nothing was sent to it."
    )
    notice = access.runtime_interaction.notice
    if notice is not None and notice.message.strip():
        message = f"{message} {notice.message.strip()}"
    return AgentRuntimeNotReadyError(message, state=state)


def _runtime_access_retry_seconds(access: AgentSessionRuntimeAccess) -> float:
    retry_after_ms = access.runtime_interaction.retry_after_ms
    if retry_after_ms is None:
        raise ApiError(
            "Transient runtime access response is missing runtime_interaction.retry_after_ms."
        )
    return min(
        MAX_RUNTIME_INTERACTION_RETRY_SECONDS,
        max(MIN_RUNTIME_INTERACTION_RETRY_SECONDS, retry_after_ms / 1000.0),
    )


class Agent(
    CurrentCodeRepositoryEnvironmentResourceMixin,
    EnvironmentLogSearchMixin,
    OwnerLogMixin,
    OwnerResourceUsageMixin,
    AccessManagedObjectMixin,
    BaseObjectOrm,
    BasePydanticModel,
):
    """A Harness Agent that people talk to and give Tasks to, running as its own workload.

    Who may use an Agent is decided by its policies: `viewer` talks to it,
    gives it Tasks, sees all its Tasks and outputs and reads your own log
    lines; `user` talks to it and gives it Tasks without seeing other people's
    Tasks; `operator` also stops any Task or session run; `editor` also
    configures the Agent and moves it to a new runtime, deletes it, manages
    what its workload can reach and sees who has access; `owner` also decides
    who has access. The Agent's creator holds `owner`, except the
    Organization's automation identity, which creates the Agents of repository
    workflows, and a policy on the Agent's branch gives nothing on it.
    Organization admins hold every action, and only they turn on acting for the
    requester. A session stays its owner's whatever the Agent's policies.

    The Agent's policies also decide its runtime release and that release's
    backing Job: `viewer` and `operator` give `viewer` on the release, `editor`
    and `owner` give `editor`, and `user` gives nothing there. The release takes
    no policy of its own, so give access on the Agent.

    The access methods (`get_access()`, `attach_policy()`, `detach_policy()` and
    the others) read and change the policies. They address the Agent by its UID
    alone and take no Environment; with a workload's runtime credentials they
    reach only the Agents of that workload's Environment.
    """

    ENDPOINT: ClassVar[str] = "agents"

    @classmethod
    def create(cls, *args: Any, **kwargs: Any) -> Agent:
        raise ApiError(
            "Agents are created by CodeRepository branch harness_agent workflow reconciliation."
        )

    FILTERSET_FIELDS: ClassVar[dict[str, list[str]] | None] = {
        "uid": ["exact", "in"],
        "name": ["exact"],
        "search": ["exact"],
    }
    FILTER_VALUE_NORMALIZERS: ClassVar[dict[str, str]] = {
        "uid": "uid",
        "uid__in": "uid",
        "name": "str",
        "search": "str",
    }

    @classmethod
    def _sdk_owned_query_context(cls, operation: str) -> dict[str, str]:
        if operation in {f"{cls.__name__}.filter", f"{cls.__name__}.semantic_search"}:
            return super()._sdk_owned_query_context(operation)
        return {}

    @classmethod
    def search_logs(
        cls,
        *,
        organization_environment_uid: str | uuid.UUID,
        start_time: LogTime,
        end_time: LogTime,
        agent_uid: str | uuid.UUID | None = None,
        agent_session_uid: str | uuid.UUID | None = None,
        cursor: str | None = None,
        limit: int | None = None,
        level: PublicLogLevel | None = None,
        event: str | None = None,
        request_id: str | None = None,
        outcome: LogSearchOutcome | None = None,
        trace_id: str | None = None,
        timeout: int | float | tuple[float, float] | None = None,
    ) -> EnvironmentLogSearchPage:
        return cls._search_environment_logs(
            organization_environment_uid=organization_environment_uid,
            start_time=start_time,
            end_time=end_time,
            agent_uid=agent_uid,
            agent_session_uid=agent_session_uid,
            cursor=cursor,
            limit=limit,
            level=level,
            event=event,
            request_id=request_id,
            outcome=outcome,
            trace_id=trace_id,
            timeout=timeout,
        )

    uid: str | None = Field(None, description="Public UID of the agent resource.")
    name: str = Field(
        ..., description="Human-readable display name for the agent inside the organization."
    )
    description: str = Field(
        ..., description="Human-facing description synchronized from the required Agent Card."
    )
    agent_card: dict[str, Any] = Field(
        ...,
        description="Required canonical Agent Card; its name and description define Agent identity.",
    )
    a2a_profile: AgentA2AProfile = Field(default_factory=AgentA2AProfile)

    llm_thinking: str
    llm_provider: str = Field(
        "",
        description="Optional default model provider for new sessions, for example openai, anthropic, or google. This is only a default on the Agent.",
    )
    llm_model: str = Field(
        "",
        description="Optional default model identifier for new sessions, for example gpt-5.4. This is only a default on the Agent.",
    )

    runtime_config: dict[str, Any] = Field(
        default_factory=dict,
        description="Optional default runtime configuration for new sessions. Store provider-specific or engine-specific settings here when they do not deserve their own top-level field.",
    )
    configuration: dict[str, Any] = Field(
        default_factory=dict,
        description="Additional agent configuration unrelated to runtime resolution.",
    )

    last_session_at: datetime.datetime | None = Field(
        None,
        description="Timestamp of the most recent session recorded for this agent.",
    )
    runtime_release_uid: str | None = Field(
        None,
        description=(
            "Read-only public UID of the ResourceRelease currently bound to this Agent, "
            "or null when the Agent has no deployed runtime release."
        ),
    )
    workload_user_uid: str | None = Field(
        None,
        description=(
            "Read-only UID of the workload identity, the User this Agent runs as; the "
            "same value its runtime release reports. Pass it to `User.get_by_uid` and "
            "as the `principal_uid` of `attach_policy()`. None when the Agent has no "
            "runtime release."
        ),
    )
    code_repository_branch_uid: str | None = Field(
        None,
        description=(
            "Public UID of the canonical CodeRepositoryBranch attached through the "
            "typed CodeRepository Executor service, or null when the agent is not "
            "CodeRepositoryBranch-scoped."
        ),
    )
    repository_branch: str | None = Field(
        ...,
        description=(
            "Read-only repository branch projected from the canonical CodeRepositoryBranch, "
            "or null when the Agent is not CodeRepositoryBranch-scoped."
        ),
    )
    organization_environment_uid: str | None = Field(
        ...,
        description=(
            "Read-only public UID of the Organization Environment derived from the "
            "canonical CodeRepositoryBranch, or null when the Agent is not environment-scoped."
        ),
    )
    organization_environment_name: str | None = Field(
        ...,
        description=(
            "Read-only name of the Organization Environment derived from the canonical "
            "CodeRepositoryBranch, or null when the Agent is not environment-scoped."
        ),
    )
    observability: ObservabilityLinks | None = Field(
        default=None,
        description="Backend-owned runtime observability and related-resource capabilities.",
    )

    @model_validator(mode="after")
    def _require_card_identity(self) -> Agent:
        if (
            not isinstance(self.agent_card.get("name"), str)
            or not self.agent_card["name"].strip()
            or not isinstance(self.agent_card.get("description"), str)
            or not self.agent_card["description"].strip()
        ):
            raise ValueError("Agent Card must have a name and description")
        if (
            self.name != self.agent_card["name"]
            or self.description != self.agent_card["description"]
        ):
            raise ValueError("Agent name and description must match the Agent Card")
        return self

    def get_logs(
        self,
        *,
        start_time: LogTime | None = None,
        end_time: LogTime | None = None,
        start: int | float | None = None,
        end: int | float | None = None,
        cursor: str | None = None,
        limit: int | None = None,
        level: PublicLogLevel | None = None,
        severity: str | None = None,
        request_id: str | None = None,
        event: str | None = None,
        outcome: LogSearchOutcome | None = None,
        agent_session_uid: str | None = None,
        trace_id: str | None = None,
        timeout: int | float | tuple[float, float] | None = None,
    ) -> OwnerLogPage:
        return self._get_owner_logs(
            start_time=start_time,
            end_time=end_time,
            start=start,
            end=end,
            cursor=cursor,
            limit=limit,
            level=level,
            severity=severity,
            request_id=request_id,
            event=event,
            outcome=outcome,
            agent_session_uid=agent_session_uid,
            trace_id=trace_id,
            timeout=timeout,
        )

    @classmethod
    def semantic_search(
        cls,
        q: str,
        *,
        limit: int = 20,
        timeout=None,
    ) -> list[AgentSemanticSearchResult]:
        """
        Hits:
            POST <object_url>/semantic-search/

        Server behavior:
        - results stay scoped to the requested Organization Environment
        - returns ranked lightweight agent search rows, not full Agent records
        """
        q = (q or "").strip()
        if not q:
            raise ValueError("q is required")

        limit = int(limit)
        if limit < 1 or limit > 100:
            raise ValueError("limit must be between 1 and 100")

        body: dict[str, Any] = {
            "q": q,
            "limit": limit,
            **cls._sdk_owned_query_context(f"{cls.__name__}.semantic_search"),
        }

        payload = {"json": serialize_to_json(body)}
        url = f"{cls.get_object_url()}/semantic-search/"
        response = make_request(
            s=cls.build_session(),
            loaders=cls.LOADERS,
            r_type="POST",
            url=url,
            payload=payload,
            time_out=timeout,
        )
        if response.status_code != 200:
            raise_for_response(response, payload=payload)

        data = response.json()
        if isinstance(data, dict) and isinstance(data.get("results"), list):
            data = data["results"]
        if not isinstance(data, list):
            raise TypeError("semantic-search response must be a list of result rows")

        return [AgentSemanticSearchResult(**item) for item in data]

    def get_or_create_session(
        self,
        *,
        session_uid: str | None = None,
        handle_unique_id: str | None = None,
        name: str | None = None,
        parent_session_uid: str | None = None,
        llm_provider: str | None = None,
        llm_model: str | None = None,
        llm_thinking: str | None = None,
        custom_id: str | None = None,
        timeout=None,
    ) -> AgentSession:
        """
        Get an existing session by UID, or get/create one by handle for this Agent.

        Hits:
            POST <detail_url>sessions/get-or-create-session/

        Request contract:
        - Send exactly one lookup key: `session_uid` or `handle_unique_id`.
        - `session_uid` resolves an existing AgentSession for this Agent.
        - `handle_unique_id` gets or creates a reusable session handle.
        - For ordinary User requests, the backend owns a root session with that User.
        - For runtime A2A requests, `parent_session_uid` proves the calling Agent;
          the backend inherits the parent session User into the child and handle.
        - The SDK never supplies a credential owner or forwards provider credentials.
        - Creation options are valid only with `handle_unique_id`.
        - Response is the canonical AgentSessionSerializer payload.

        Creation options (`name`, `parent_session_uid`, `llm_provider`,
        `llm_model`, `llm_thinking`, `custom_id`) apply only when the call
        creates the session. For a handle that already has one, the existing
        session is returned unchanged, on the model it already had; a warning
        is logged when the requested `llm_*` differ from it. To change an
        existing session's model, use `AgentSession.select_model`.
        """
        resolved_session_uid = str(session_uid or "").strip() if session_uid is not None else ""
        resolved_handle_unique_id = (
            str(handle_unique_id or "").strip() if handle_unique_id is not None else ""
        )
        if bool(resolved_session_uid) == bool(resolved_handle_unique_id):
            raise ValueError("Provide exactly one of session_uid or handle_unique_id")

        creation_options = {
            "name": name,
            "parent_session_uid": parent_session_uid,
            "llm_provider": llm_provider,
            "llm_model": llm_model,
            "llm_thinking": llm_thinking,
            "custom_id": (custom_id if custom_id is not None else None),
        }
        if resolved_session_uid and any(value is not None for value in creation_options.values()):
            raise ValueError("Creation options require handle_unique_id, not session_uid")

        if resolved_session_uid:
            body: dict[str, Any] = {"session_uid": resolved_session_uid}
        else:
            body = {"handle_unique_id": resolved_handle_unique_id}
            for key, value in creation_options.items():
                if value is not None:
                    body[key] = str(value)

        url = f"{self.get_detail_url()}sessions/get-or-create-session/"
        payload = {"json": serialize_to_json(body)}
        response = make_request(
            s=self.build_session(),
            loaders=self.LOADERS,
            r_type="POST",
            url=url,
            payload=payload,
            time_out=timeout,
        )
        if response.status_code not in (200, 201):
            raise_for_response(response, payload=payload)

        session_payload = response.json()
        if not isinstance(session_payload, dict):
            raise TypeError("get_or_create_session response must be an AgentSession object")
        session = AgentSession(**session_payload)
        if custom_id is not None and session.custom_id != creation_options["custom_id"]:
            raise ValueError("The returned session does not use the requested configured provider")
        if response.status_code == 200:
            requested = {
                "llm_provider": llm_provider,
                "llm_model": llm_model,
                "llm_thinking": llm_thinking,
            }
            ignored = {
                key: value
                for key, value in requested.items()
                if value is not None and str(value) != str(getattr(session, key, "") or "")
            }
            if ignored:
                logger.warning(
                    "agent.session.model_not_applied",
                    agent_session_uid=session.uid,
                    requested=ignored,
                    session_llm_provider=session.llm_provider,
                    session_llm_model=session.llm_model,
                    session_llm_thinking=session.llm_thinking,
                    hint="The session already existed; use AgentSession.select_model to change it.",
                )
        return session


class AgentSessionInsightsBase(BasePydanticModel):
    has_insights: bool = Field(
        True,
        description="Whether the session currently has an insights projection.",
    )
    agent_session_uid: str = Field(
        ...,
        description="Public UID of the AgentSession represented by this response.",
    )
    harness_version: str = Field(
        "",
        description="Version of the harness runtime that produced the session history.",
    )
    computed_at: datetime.datetime | None = Field(
        None,
        description="Timestamp when the insights projection was computed.",
    )
    reason: str | None = Field(
        None,
        description="Backend reason describing how the insights projection was produced.",
    )
    updated_at: datetime.datetime | None = Field(
        None,
        description="Timestamp of the newest state represented by the projection.",
    )


class PiAgentSessionInsights(AgentSessionInsightsBase):
    harness: Literal["pi"] = "pi"
    harness_protocol: Literal["pi-checkpoint-v1"] = "pi-checkpoint-v1"
    checkpoint_version: int | None = Field(
        None,
        description="Pi checkpoint version used to calculate these insights.",
    )
    bundle_hash: str = Field(
        "",
        description="Hash of the Pi checkpoint bundle used to calculate these insights.",
    )
    flushed_at: datetime.datetime | None = Field(
        None,
        description="Timestamp when the source Pi checkpoint was flushed.",
    )
    insights: dict[str, Any] = Field(
        default_factory=dict,
        description="Pi-native checkpoint insights payload.",
    )


class TauAgentSessionInsightsTokenTotals(BasePydanticModel):
    model_config = ConfigDict(populate_by_name=True)

    input: int = 0
    output: int = 0
    cache_read: int = Field(0, alias="cacheRead")
    cache_write: int = Field(0, alias="cacheWrite")
    total: int = 0


class TauAgentSessionInsightsModel(BasePydanticModel):
    model_config = ConfigDict(populate_by_name=True)

    provider: str | None = None
    model: str | None = None
    reasoning_effort: str | None = Field(None, alias="reasoningEffort")


class TauAgentSessionInsightsSession(BasePydanticModel):
    model_config = ConfigDict(populate_by_name=True)

    agent_session_id: str = Field(..., alias="agentSessionId")
    session_id: str | None = Field(None, alias="sessionId")
    thread_id: str | None = Field(None, alias="threadId")
    status: OpenValueSet[Literal["running", "completed", "error"]]
    started_at: datetime.datetime | None = Field(None, alias="startedAt")
    updated_at: datetime.datetime | None = Field(None, alias="updatedAt")
    last_error: str | None = Field(None, alias="lastError")


class TauAgentSessionInsightsUsage(BasePydanticModel):
    model_config = ConfigDict(populate_by_name=True)

    total_messages: int = Field(0, alias="totalMessages")
    user_messages: int = Field(0, alias="userMessages")
    assistant_messages: int = Field(0, alias="assistantMessages")
    assistant_turns: int = Field(0, alias="assistantTurns")
    tool_calls: int = Field(0, alias="toolCalls")
    tool_results: int = Field(0, alias="toolResults")
    estimated_cost_usd: float = Field(0, alias="estimatedCostUsd")
    tokens: TauAgentSessionInsightsTokenTotals


class TauAgentSessionInsightsContext(BasePydanticModel):
    model_config = ConfigDict(populate_by_name=True)

    source: str
    status: str
    tokens: int | None = None
    latest_compaction: datetime.datetime | None = Field(None, alias="latestCompaction")


class TauAgentSessionInsightsLastTurnModel(BasePydanticModel):
    provider: str | None = None
    model: str | None = None


class TauAgentSessionInsightsLastTurn(BasePydanticModel):
    model_config = ConfigDict(populate_by_name=True)

    completed_at: datetime.datetime | None = Field(None, alias="completedAt")
    finish_reason: str | None = Field(None, alias="finishReason")
    error_message: str | None = Field(None, alias="errorMessage")
    model: TauAgentSessionInsightsLastTurnModel
    tokens: TauAgentSessionInsightsTokenTotals


class TauAgentSessionInsightsDetails(BasePydanticModel):
    model_config = ConfigDict(populate_by_name=True)

    version: int
    model: TauAgentSessionInsightsModel
    session: TauAgentSessionInsightsSession
    usage: TauAgentSessionInsightsUsage
    context: TauAgentSessionInsightsContext
    last_turn: TauAgentSessionInsightsLastTurn | None = Field(None, alias="lastTurn")


class TauAgentSessionInsights(AgentSessionInsightsBase):
    harness: Literal["tau"] = "tau"
    harness_protocol: Literal["tau-session-v1"] = "tau-session-v1"
    entry_count: int = 0
    last_sequence: int | None = None
    active_branch_entry_count: int = 0
    entry_type_counts: dict[str, int] = Field(default_factory=dict)
    title: str | None = None
    insights: TauAgentSessionInsightsDetails


AgentSessionInsights = PiAgentSessionInsights | TauAgentSessionInsights


class AgentSession(
    CurrentCodeRepositoryEnvironmentResourceMixin,
    EnvironmentLogSearchMixin,
    OwnerLogMixin,
    BaseObjectOrm,
    BasePydanticModel,
):
    ENDPOINT: ClassVar[str] = "agent-sessions"
    _RUNTIME_ACCESS_CACHE: ClassVar[dict[str, tuple[float | None, AgentSessionRuntimeAccess]]] = {}
    FILTERSET_FIELDS: ClassVar[dict[str, list[str]] | None] = {
        "uid": ["exact", "in"],
        "agent_uid": ["exact", "in"],
        "agent_name": ["exact"],
        "created_by_user_uid": ["exact"],
        "is_archived": ["exact"],
        "status": ["exact"],
        "changed_after": ["exact"],
        "search": ["exact"],
        "q": ["exact"],
    }
    FILTER_VALUE_NORMALIZERS: ClassVar[dict[str, str]] = {
        "uid": "uid",
        "uid__in": "uid",
        "agent_uid": "uid",
        "agent_uid__in": "uid",
        "agent_name": "str",
        "created_by_user_uid": "uid",
        "is_archived": "bool",
        "status": "str",
        "changed_after": "str",
        "search": "str",
        "q": "str",
    }

    @classmethod
    def _sdk_owned_query_context(cls, operation: str) -> dict[str, str]:
        # Only the list needs an Environment, and only from a person. The platform
        # takes a program's from its credential, so a program can list sessions
        # without a Git checkout or a registered branch.
        if operation != f"{cls.__name__}.filter" or uses_program_identity():
            return {}
        return super()._sdk_owned_query_context(operation)

    @classmethod
    def search_logs(
        cls,
        *,
        organization_environment_uid: str | uuid.UUID,
        start_time: LogTime,
        end_time: LogTime,
        agent_session_uid: str | uuid.UUID | None = None,
        agent_uid: str | uuid.UUID | None = None,
        cursor: str | None = None,
        limit: int | None = None,
        level: PublicLogLevel | None = None,
        event: str | None = None,
        request_id: str | None = None,
        outcome: LogSearchOutcome | None = None,
        trace_id: str | None = None,
        timeout: int | float | tuple[float, float] | None = None,
    ) -> EnvironmentLogSearchPage:
        return cls._search_environment_logs(
            organization_environment_uid=organization_environment_uid,
            start_time=start_time,
            end_time=end_time,
            agent_session_uid=agent_session_uid,
            agent_uid=agent_uid,
            cursor=cursor,
            limit=limit,
            level=level,
            event=event,
            request_id=request_id,
            outcome=outcome,
            trace_id=trace_id,
            timeout=timeout,
        )

    READ_QUERY_PARAMS: ClassVar[dict[str, str]] = {
        "ordering": "str",
        "limit": "str",
        "offset": "str",
    }

    def select_model(
        self,
        provider: str,
        model: str,
        thinking: str | None = None,
    ) -> AgentSession:
        """Change this session's LLM provider, model and, when given, thinking level.

        Returns the session as the platform stored it. ``thinking=None`` keeps
        the current thinking level. Raises ``AgentSessionBusyError`` (a
        ``ConflictError``, status 409) while one of the session's turns is
        running: nothing changed, and the call can be made again once the turn
        has finished.
        """
        if not self.uid:
            raise ValueError("AgentSession.uid is required to select its model")
        fields: dict[str, str] = {}
        for key, value in (("llm_provider", provider), ("llm_model", model)):
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"{key.removeprefix('llm_')} must be a non-empty string")
            fields[key] = value.strip()
        if thinking is not None:
            if not isinstance(thinking, str) or not thinking.strip():
                raise ValueError("thinking must be a non-empty string or None")
            fields["llm_thinking"] = thinking.strip()
        try:
            return type(self).patch_by_uid(self.uid, **fields)
        except ConflictError as error:
            payload = error.payload if isinstance(error.payload, dict) else {}
            if payload.get("error_code") != SESSION_SELECTION_RUNTIME_ACTIVE:
                raise
            raise AgentSessionBusyError(
                f"The model of session {self.uid} cannot change while one of its turns "
                "is running. Nothing changed; select it again once the turn has finished.",
                response=error.response,
                payload=error.payload,
            ) from error

    @classmethod
    def _resolve_agent_session_uid(cls, agent_session: str | AgentSession) -> str:
        return cls._coerce_filter_uid(agent_session, field_name="agent_session")

    @classmethod
    def _coerce_runtime_access(
        cls,
        runtime_access: AgentSessionRuntimeAccess | dict[str, Any],
    ) -> AgentSessionRuntimeAccess:
        if isinstance(runtime_access, AgentSessionRuntimeAccess):
            access = runtime_access
        elif isinstance(runtime_access, dict):
            access = AgentSessionRuntimeAccess(**runtime_access)
        else:
            raise TypeError("runtime_access must be an AgentSessionRuntimeAccess or dict")
        return access

    @staticmethod
    def _parse_runtime_access_expires_at(expires_at: str | None) -> float | None:
        if not expires_at:
            return None
        raw = str(expires_at).strip()
        if not raw:
            return None
        if raw.endswith("Z"):
            raw = f"{raw[:-1]}+00:00"
        try:
            parsed = datetime.datetime.fromisoformat(raw)
        except ValueError:
            return None
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=datetime.UTC)
        return parsed.timestamp()

    @classmethod
    def _runtime_access_cache_expiry_epoch(
        cls,
        access: AgentSessionRuntimeAccess,
    ) -> float | None:
        expires_at_epoch = cls._parse_runtime_access_expires_at(access.expires_at)
        if expires_at_epoch is not None:
            return max(
                time.time(),
                expires_at_epoch - DEFAULT_AGENT_RUNTIME_ACCESS_CACHE_EXPIRY_SKEW_SECONDS,
            )
        return time.time() + DEFAULT_AGENT_RUNTIME_ACCESS_CACHE_TTL_SECONDS

    @classmethod
    def cache_runtime_access(
        cls,
        agent_session: str | AgentSession,
        runtime_access: AgentSessionRuntimeAccess | dict[str, Any],
    ) -> AgentSessionRuntimeAccess:
        session_uid = cls._resolve_agent_session_uid(agent_session)
        access = cls._coerce_runtime_access(runtime_access)
        cls._RUNTIME_ACCESS_CACHE[session_uid] = (
            cls._runtime_access_cache_expiry_epoch(access),
            access,
        )
        return access

    @classmethod
    def get_cached_runtime_access(
        cls,
        agent_session: str | AgentSession,
    ) -> AgentSessionRuntimeAccess | None:
        session_uid = cls._resolve_agent_session_uid(agent_session)
        cached = cls._RUNTIME_ACCESS_CACHE.get(session_uid)
        if cached is None:
            return None
        expires_at_epoch, access = cached
        if expires_at_epoch is not None and expires_at_epoch <= time.time():
            cls._RUNTIME_ACCESS_CACHE.pop(session_uid, None)
            return None
        return access

    @classmethod
    def clear_cached_runtime_access(
        cls,
        agent_session: str | AgentSession,
    ) -> None:
        session_uid = cls._resolve_agent_session_uid(agent_session)
        cls._RUNTIME_ACCESS_CACHE.pop(session_uid, None)

    @classmethod
    def _require_runtime_access(
        cls,
        agent_session: str | AgentSession,
        runtime_access: AgentSessionRuntimeAccess | dict[str, Any] | None,
    ) -> AgentSessionRuntimeAccess:
        if runtime_access is not None:
            return cls.cache_runtime_access(agent_session, runtime_access)
        cached = cls.get_cached_runtime_access(agent_session)
        if cached is None:
            raise ApiError(
                "Runtime access has not been resolved for this agent session. "
                "Call AgentSession.resolve_runtime_access(...) first and reuse the returned access."
            )
        return cached

    @classmethod
    def _resolve_runtime_access_for_message_send(
        cls,
        agent_session: str | AgentSession,
        *,
        timeout=None,
    ) -> AgentSessionRuntimeAccess:
        session_uid = cls._resolve_agent_session_uid(agent_session)
        access = cls.get_cached_runtime_access(session_uid)
        # Waiting for a transient runtime spends the call's own total budget.
        with request_budget(_a2a_call_timeout(timeout)) as budget:
            while True:
                if access is None:
                    access = cls.resolve_runtime_access(
                        session_uid,
                        cache=True,
                        timeout=timeout,
                    )
                interaction = access.runtime_interaction
                if interaction.can_submit:
                    return access
                # The retry hint decides: any state that carries one is asked again.
                if (
                    interaction.retry_after_ms is None
                    and interaction.state not in TRANSIENT_RUNTIME_INTERACTION_STATES
                ):
                    raise ApiError(_runtime_access_blocked_message(access))
                delay = _runtime_access_retry_seconds(access)
                if delay >= budget.remaining:
                    raise _runtime_not_ready_error(access)
                time.sleep(delay)
                access = None

    @staticmethod
    def _build_standard_a2a_message_send_body(
        *,
        agent_session_uid: str,
        message: str,
        files: list[Any] | None = None,
        message_id: str | None = None,
        strict_dictionary: bool = False,
        json_repair_attempts: int = 3,
        response_kind: A2AResponseKind = A2AResponseKind.MESSAGE,
    ) -> dict[str, Any]:
        normalized_message = str(message)
        if not normalized_message.strip():
            raise ValueError("message must not be empty")
        if json_repair_attempts < 1:
            raise ValueError("json_repair_attempts must be greater than 0")
        normalized_message_id = str(message_id).strip() if message_id is not None else ""
        if not normalized_message_id:
            normalized_message_id = f"msg-{uuid.uuid4()}"

        accepted_output_modes = ["application/json"] if strict_dictionary else ["text/plain"]
        try:
            normalized_response_kind = A2AResponseKind(response_kind)
        except ValueError as exc:
            raise ValueError("response_kind must be 'message' or 'task'") from exc
        parts: list[dict[str, Any]] = [{"text": normalized_message}]
        for file_spec in files or []:
            parts.append(AgentSession._build_standard_a2a_raw_file_part(file_spec))

        body: dict[str, Any] = {
            "message": {
                "messageId": normalized_message_id,
                "role": STANDARD_A2A_REQUESTER_ROLE,
                "contextId": agent_session_uid,
                "parts": parts,
            },
            "configuration": {
                "acceptedOutputModes": accepted_output_modes,
                "responseKind": normalized_response_kind.value,
            },
        }
        if strict_dictionary:
            body["metadata"] = {
                STANDARD_A2A_OUTPUT_CONTRACT_METADATA_KEY: {
                    "response_format": {
                        "type": "dictionary",
                        "strict": True,
                    },
                    "jsonRepairAttempts": int(json_repair_attempts),
                }
            }
        return body

    @staticmethod
    def _build_standard_a2a_raw_file_part(file_spec: Any) -> dict[str, Any]:
        if isinstance(file_spec, (str, pathlib.Path)):
            path = pathlib.Path(file_spec).expanduser()
            media_type = "application/pdf" if path.suffix.lower() == ".pdf" else ""
            filename = path.name
        elif isinstance(file_spec, dict):
            raw_path = file_spec.get("path")
            if raw_path is None:
                raise ValueError("A2A file attachment requires a path")
            path = pathlib.Path(str(raw_path)).expanduser()
            media_type = str(
                file_spec.get("media_type") or file_spec.get("mediaType") or ""
            ).strip()
            if not media_type and path.suffix.lower() == ".pdf":
                media_type = "application/pdf"
            filename = str(file_spec.get("filename") or path.name).strip()
        else:
            raise TypeError("A2A file attachment must be a path or dict")

        if not media_type:
            raise ValueError(f"A2A file attachment '{path}' requires media_type")
        if not filename:
            raise ValueError(f"A2A file attachment '{path}' requires filename")

        file_bytes = path.read_bytes()
        if len(file_bytes) > MAX_INLINE_A2A_FILE_BYTES:
            size_mib = len(file_bytes) / (1024 * 1024)
            limit_mib = MAX_INLINE_A2A_FILE_BYTES / (1024 * 1024)
            raise ValueError(
                f"A2A attachment '{filename}' is {size_mib:.1f} MiB; "
                f"inline attachments are limited to {limit_mib:.0f} MiB."
            )

        return {
            "raw": base64.b64encode(file_bytes).decode("ascii"),
            "filename": filename,
            "mediaType": media_type,
        }

    @classmethod
    def _post_standard_a2a_message(
        cls,
        access: AgentSessionRuntimeAccess,
        *,
        body: dict[str, Any],
        timeout=None,
        agent_session_uid: str | None = None,
    ) -> requests.Response:
        if access.mode != "token":
            detail = str(access.detail or "").strip()
            message = "Coding-agent runtime access is unavailable."
            if detail:
                message = f"{message} {detail}"
            raise ApiError(message)
        if not isinstance(access.token, str) or not access.token.strip():
            raise ApiError("Runtime access response is missing token.")
        url = _join_runtime_url(access.rpc_url, STANDARD_A2A_MESSAGE_SEND_PATH)
        headers = {
            "Authorization": f"Bearer {access.token.strip()}",
            "Content-Type": STANDARD_A2A_CONTENT_TYPE,
            "Accept": STANDARD_A2A_CONTENT_TYPE,
            "A2A-Extensions": STANDARD_A2A_RESPONSE_KIND_EXTENSION_URI,
        }
        # How long this call will still wait, so the runtime can stop a turn nobody waits for
        # (ADR 0041): what is left of the call's budget and of the current request's caller.
        waits = [
            seconds
            for seconds in (budget_remaining_seconds(), remaining_request_seconds())
            if seconds is not None and seconds > 0
        ]
        if waits:
            headers[DEADLINE_HEADER] = format_timeout_ms(min(waits))
        return request_within_budget(
            "POST",
            url,
            headers=headers,
            data=json.dumps(serialize_to_json(body)),
            timeout=_a2a_call_timeout(timeout),
            # The runtime's address is the one the platform gave (ADR 0042).
            dependency=DependencyCall(
                "agent",
                "POST",
                STANDARD_A2A_MESSAGE_SEND_PATH,
                name=agent_session_uid,
            ),
        )

    @staticmethod
    def extract_a2a_message_text(
        payload: dict[str, Any] | A2AMessageSendResult,
    ) -> str:
        message = (
            payload.message if isinstance(payload, A2AMessageSendResult) else payload.get("message")
        )
        if not isinstance(message, dict):
            return ""
        parts = message.get("parts")
        if not isinstance(parts, list):
            return ""
        chunks: list[str] = []
        for part in parts:
            if isinstance(part, dict) and isinstance(part.get("text"), str):
                chunks.append(part["text"])
        return "".join(chunks)

    @classmethod
    def send_a2a_message(
        cls,
        agent_session: str | AgentSession,
        *,
        message: str,
        files: list[Any] | None = None,
        message_id: str | None = None,
        strict_dictionary: bool = False,
        json_repair_attempts: int = 3,
        response_kind: A2AResponseKind = A2AResponseKind.MESSAGE,
        a2a_profile: AgentA2AProfile | dict[str, Any] | None = None,
        timeout=None,
    ) -> A2AMessageSendResult:
        """
        Send one standard A2A message to the runtime for this agent session.

        A direct Message (``response_kind="message"``) holds the request open
        until the Agent answers. The platform answers it within its Message
        limit, or the Agent stops the turn and the call raises
        ``A2AMessageLimitExceededError``; it is never retried or turned into a
        Task. Send longer work with ``response_kind="task"``.

        ``timeout`` is one total budget for the whole call: a number of seconds,
        or a ``(connect, read)`` tuple whose total is their sum. It covers Agent
        discovery for Task mode, resolving runtime access and waiting for the
        runtime to become ready, the request and the whole response, and is
        ``(5, 900)`` when omitted. It can only shorten the wait; it cannot
        extend a platform limit. If the runtime is still starting or waking
        when the platform's next retry no longer fits in the budget, the call
        raises ``AgentRuntimeNotReadyError`` and sends nothing. When the budget
        runs out later the call raises ``requests.Timeout``, and the message
        may already have reached the runtime. The message is never sent again
        automatically, except once with the same ``messageId`` after the
        runtime rejects the credentials with ``401`` or ``403``.
        """
        session_uid = cls._resolve_agent_session_uid(agent_session)
        normalized_response_kind = A2AResponseKind(response_kind)
        with request_budget(_a2a_call_timeout(timeout)):
            resolved_profile: AgentA2AProfile | None = None
            if a2a_profile is not None:
                resolved_profile = (
                    a2a_profile
                    if isinstance(a2a_profile, AgentA2AProfile)
                    else AgentA2AProfile.model_validate(a2a_profile)
                )
            elif normalized_response_kind is A2AResponseKind.TASK:
                session = (
                    agent_session
                    if isinstance(agent_session, AgentSession)
                    else cls.get(pk=session_uid, timeout=timeout)
                )
                if not session.agent_uid:
                    raise ValueError("Task response_kind requires a session with an agent_uid")
                resolved_profile = Agent.get(pk=session.agent_uid, timeout=timeout).a2a_profile
            if (
                resolved_profile is not None
                and normalized_response_kind not in resolved_profile.supported_response_kinds
            ):
                raise ValueError(
                    f"response_kind {normalized_response_kind.value!r} is not advertised by the agent"
                )
            body = cls._build_standard_a2a_message_send_body(
                agent_session_uid=session_uid,
                message=message,
                files=files,
                message_id=message_id,
                strict_dictionary=strict_dictionary,
                json_repair_attempts=json_repair_attempts,
                response_kind=normalized_response_kind,
            )
            access = cls._resolve_runtime_access_for_message_send(session_uid, timeout=timeout)
            response = cls._post_standard_a2a_message(
                access,
                body=body,
                timeout=timeout,
                agent_session_uid=session_uid,
            )
            if response.status_code in (401, 403):
                cls.clear_cached_runtime_access(session_uid)
                access = cls._resolve_runtime_access_for_message_send(
                    session_uid,
                    timeout=timeout,
                )
                response = cls._post_standard_a2a_message(
                    access,
                    body=body,
                    timeout=timeout,
                    agent_session_uid=session_uid,
                )
                if response.status_code in (401, 403):
                    cls.clear_cached_runtime_access(session_uid)
        if not (200 <= response.status_code < 300):
            if normalized_response_kind is A2AResponseKind.MESSAGE:
                limit_error = _message_limit_error(response)
                if limit_error is not None:
                    raise limit_error
            raise_for_response(response, payload=body)
        try:
            payload = response.json()
        except Exception as exc:
            raise ApiError(
                "Standard A2A response must be a JSON object.",
                response=response,
                payload=body,
            ) from exc
        if not isinstance(payload, dict):
            raise TypeError("Standard A2A response must be a JSON object")
        try:
            result = A2AMessageSendResult.model_validate(payload)
        except ValueError as exc:
            raise ApiError(
                "Standard A2A response must contain exactly one valid message or task result.",
                response=response,
                payload=body,
            ) from exc
        if result.response_kind is not normalized_response_kind:
            raise ApiError(
                "Standard A2A response kind does not match the requested response_kind.",
                response=response,
                payload=body,
            )
        if result.message is not None and result.message.get("contextId") != session_uid:
            raise ApiError(
                "Standard A2A message response contextId does not match the target AgentSession.",
                response=response,
                payload=body,
            )
        return result

    @classmethod
    def _request_a2a_task(
        cls,
        agent_session: str | AgentSession,
        *,
        task_id: str,
        cancel: bool,
        timeout=None,
    ) -> A2ATask:
        session_uid = cls._resolve_agent_session_uid(agent_session)
        normalized_task_id = str(task_id or "").strip()
        if not normalized_task_id or "/" in normalized_task_id:
            raise ValueError("task_id must be a non-empty A2A task identifier")

        def request(access: AgentSessionRuntimeAccess) -> requests.Response:
            if access.mode != "token":
                raise ApiError("Coding-agent runtime access is unavailable.")
            if not isinstance(access.token, str) or not access.token.strip():
                raise ApiError("Runtime access response is missing token.")
            path = f"{STANDARD_A2A_TASKS_PATH}/{normalized_task_id}"
            method = "GET"
            if cancel:
                path = f"{path}:cancel"
                method = "POST"
            return request_within_budget(
                method,
                _join_runtime_url(access.rpc_url, path),
                headers={
                    "Authorization": f"Bearer {access.token.strip()}",
                    "Accept": STANDARD_A2A_CONTENT_TYPE,
                },
                timeout=_a2a_call_timeout(timeout),
                # The runtime's address is the one the platform gave (ADR 0042).
                dependency=DependencyCall("agent", method, path, name=session_uid),
            )

        # One total budget for the whole call, as for send_a2a_message.
        with request_budget(_a2a_call_timeout(timeout)):
            access = cls._resolve_runtime_access_for_message_send(session_uid, timeout=timeout)
            response = request(access)
            if response.status_code in (401, 403):
                cls.clear_cached_runtime_access(session_uid)
                access = cls._resolve_runtime_access_for_message_send(
                    session_uid,
                    timeout=timeout,
                )
                response = request(access)
                if response.status_code in (401, 403):
                    cls.clear_cached_runtime_access(session_uid)
        if not (200 <= response.status_code < 300):
            raise_for_response(response)
        try:
            payload = response.json()
        except Exception as exc:
            raise ApiError(
                "Standard A2A task response must be a JSON object.",
                response=response,
            ) from exc
        task_payload = payload.get("task") if isinstance(payload, dict) else None
        if not isinstance(task_payload, dict):
            raise ApiError(
                "Standard A2A task response must contain a task object.",
                response=response,
            )
        return A2ATask.model_validate(task_payload)

    @classmethod
    def get_a2a_task(
        cls,
        agent_session: str | AgentSession,
        *,
        task_id: str,
        timeout=None,
    ) -> A2ATask:
        """Read one A2A Task; ``timeout`` is one total budget, as for ``send_a2a_message``."""
        return cls._request_a2a_task(
            agent_session,
            task_id=task_id,
            cancel=False,
            timeout=timeout,
        )

    @classmethod
    def cancel_a2a_task(
        cls,
        agent_session: str | AgentSession,
        *,
        task_id: str,
        timeout=None,
    ) -> A2ATask:
        """Cancel one A2A Task; ``timeout`` is one total budget, as for ``send_a2a_message``."""
        return cls._request_a2a_task(
            agent_session,
            task_id=task_id,
            cancel=True,
            timeout=timeout,
        )

    @classmethod
    def wait_for_a2a_task(
        cls,
        agent_session: str | AgentSession,
        *,
        task_id: str,
        poll_interval_seconds: float = 1.0,
        wait_timeout_seconds: float = 900.0,
        timeout=None,
    ) -> A2ATask:
        if poll_interval_seconds <= 0:
            raise ValueError("poll_interval_seconds must be greater than 0")
        if wait_timeout_seconds <= 0:
            raise ValueError("wait_timeout_seconds must be greater than 0")
        deadline = time.monotonic() + wait_timeout_seconds
        terminal_states = {
            "completed",
            "failed",
            "canceled",
            "rejected",
            "TASK_STATE_COMPLETED",
            "TASK_STATE_FAILED",
            "TASK_STATE_CANCELED",
            "TASK_STATE_REJECTED",
        }
        while True:
            task = cls.get_a2a_task(
                agent_session,
                task_id=task_id,
                timeout=timeout,
            )
            if task.status.state in terminal_states:
                return task
            if time.monotonic() >= deadline:
                raise TimeoutError(f"Timed out waiting for A2A task {task_id}")
            time.sleep(poll_interval_seconds)

    @classmethod
    def resolve_runtime_access(
        cls,
        agent_session: str | AgentSession,
        *,
        cache: bool = True,
        timeout=None,
    ) -> AgentSessionRuntimeAccess:
        """
        Hits:
            POST <object_url>/<session_uid>/resolve-runtime-access/

        Server behavior:
        - resolves the coding-agent runtime that owns the session
        - returns the gateway RPC URL plus a bearer token for A2A calls
        """
        if isinstance(agent_session, AgentSession):
            session_uid = getattr(agent_session, "uid", None)
        else:
            session_uid = agent_session

        if session_uid is None:
            raise ValueError("agent_session must be an AgentSession or a session uid")
        session_uid = cls._coerce_filter_uid(session_uid, field_name="agent_session")

        body: dict[str, Any] = {}
        payload: dict[str, Any] = {"json": serialize_to_json(body)}
        url = f"{cls.get_object_url()}/{session_uid}/resolve-runtime-access/"
        response = make_request(
            s=cls.build_session(),
            loaders=cls.LOADERS,
            r_type="POST",
            url=url,
            payload=payload,
            time_out=timeout,
        )
        if response.status_code != 200:
            raise_for_response(response, payload=payload)
        data = response.json()
        if not isinstance(data, dict):
            raise TypeError("Agent session runtime access response must be a JSON object")
        access = AgentSessionRuntimeAccess(**data)
        if cache:
            cls.cache_runtime_access(session_uid, access)
        return access

    @classmethod
    def get_insights(
        cls,
        agent_session: str | AgentSession,
        *,
        timeout=None,
    ) -> AgentSessionInsights:
        session_uid = cls._resolve_agent_session_uid(agent_session)
        url = f"{cls.get_object_url().rstrip('/')}/{session_uid}/insights/"
        response = make_request(
            s=cls.build_session(),
            loaders=cls.LOADERS,
            r_type="GET",
            url=url,
            payload={},
            time_out=timeout,
        )
        if response.status_code != 200:
            raise_for_response(response)
        data = response.json()
        if not isinstance(data, dict):
            raise TypeError("Agent session insights response must be a JSON object")

        harness = data.get("harness")
        if harness == AgentHarnessKind.PI.value:
            return PiAgentSessionInsights(**data)
        if harness == AgentHarnessKind.TAU.value:
            return TauAgentSessionInsights(**data)
        raise TypeError(
            "Agent session insights response must include a supported "
            f"harness discriminator. Got: {harness!r}"
        )

    def insights(self, *, timeout=None) -> AgentSessionInsights:
        return type(self).get_insights(self, timeout=timeout)

    @classmethod
    def _set_archive_state(
        cls,
        agent_session: str | AgentSession,
        *,
        action: Literal["archive", "unarchive"],
        timeout=None,
    ) -> AgentSession:
        session_uid = cls._resolve_agent_session_uid(agent_session)
        url = f"{cls.get_object_url().rstrip('/')}/{session_uid}/{action}/"
        response = make_request(
            s=cls.build_session(),
            loaders=cls.LOADERS,
            r_type="POST",
            url=url,
            payload={},
            time_out=timeout,
        )
        if response.status_code != 200:
            raise_for_response(response)
        data = response.json()
        if not isinstance(data, dict):
            raise TypeError(f"Agent session {action} response must be a JSON object")
        return cls(**data)

    @classmethod
    def archive_by_uid(cls, uid: str, *, timeout=None) -> AgentSession:
        return cls._set_archive_state(uid, action="archive", timeout=timeout)

    @classmethod
    def unarchive_by_uid(cls, uid: str, *, timeout=None) -> AgentSession:
        return cls._set_archive_state(uid, action="unarchive", timeout=timeout)

    def archive(self, *, timeout=None) -> AgentSession:
        return type(self)._set_archive_state(self, action="archive", timeout=timeout)

    def unarchive(self, *, timeout=None) -> AgentSession:
        return type(self)._set_archive_state(self, action="unarchive", timeout=timeout)

    uid: str | None = Field(None, description="Public UID of the agent session.")
    observability: ObservabilityLinks | None = Field(
        default=None,
        description="Backend-owned application-log capability for this exact session.",
    )
    runtime_capabilities: dict[str, str] = Field(
        default_factory=dict,
        description=(
            "Read-only versioned runtime capabilities advertised by the session "
            "harness. Capability names are backend-extensible."
        ),
    )
    catalog_digest: str | None = Field(
        ...,
        pattern=r"^sha256:[0-9a-f]{64}$",
        description=(
            "Read-only digest of the model-provider catalog used to resolve the "
            "session, or null when no provider-control projection is available."
        ),
    )
    agent_uid: str | None = Field(
        None, description="Public UID of the agent definition used for this session."
    )
    created_by_user_uid: str | None = Field(
        None,
        description=(
            "Public UID of the session invocation and model-provider credential "
            "owner. For delegated sessions this is inherited from the immediate "
            "parent and may differ from the runtime responsible User."
        ),
    )
    parent_session_uid: str | None = Field(
        None, description="Public UID of the parent session, if any."
    )
    name: str = Field(
        "",
        description="Optional human-readable session name for UI and user-facing history.",
    )
    created_by_user: int | None = Field(
        None,
        exclude=True,
        description="Legacy internal user id for the session owner.",
    )
    agent: int | Agent | None = Field(
        None,
        exclude=True,
        description="Agent definition used for this session.",
    )
    agent_name: str = Field(
        "",
        description="Read-only helper with the agent display name for rendering session results.",
    )
    organization_environment_uid: str = Field(
        ...,
        description=(
            "Read-only public UID of the Organization Environment that owns the "
            "session through its Agent."
        ),
    )
    organization_environment_name: str = Field(
        ...,
        description=(
            "Read-only name of the Organization Environment that owns the session "
            "through its Agent."
        ),
    )
    harness: AgentHarnessKind | None = Field(
        None,
        description=(
            "Harness that owns session persistence. None means the connected backend "
            "predates the multi-harness contract."
        ),
    )
    harness_protocol: AgentHarnessProtocol | None = Field(
        None,
        description="Harness persistence protocol advertised by the backend.",
    )
    harness_version: str = Field(
        "",
        description="Version of the harness runtime that owns the session.",
    )
    parent_session: int | AgentSession | None = Field(
        None,
        exclude=True,
        description="Optional parent session when this session was spawned as a subagent execution by another session.",
    )
    root_session: int | AgentSession | None = Field(
        None,
        exclude=True,
        description="Root session of the session tree. Child and descendant sessions point back to the same root for visualization and querying.",
    )
    spawned_by_step: int | None = Field(
        None,
        description="Identifier of the session step that spawned this session, when applicable.",
    )
    status: AgentSessionStatus = Field(
        AgentSessionStatus.PENDING,
        description="Lifecycle status of the session.",
    )
    runtime_state: str = Field("", description="Computed runtime state of the session.")
    working: bool | None = Field(
        None, description="Whether the backend considers the session actively working."
    )
    started_at: datetime.datetime | None = Field(
        None,
        description="Timestamp when the session started.",
    )
    ended_at: datetime.datetime | None = Field(
        None,
        description="Timestamp when the session ended.",
    )
    is_archived: bool | None = Field(
        None,
        description="Whether the session is archived. None means the backend omitted archive state.",
    )
    archived_at: datetime.datetime | None = Field(
        None,
        description="Timestamp when the session was archived.",
    )
    model_provider_credential_uid: str | None = None
    custom_id: str | None = Field(
        None, description="Resolved configured provider name; None for custom endpoints."
    )
    llm_provider: str = Field(
        ...,
        description="Resolved LLM provider actually used for this session. Unlike Agent defaults, this is intended to be the authoritative runtime record.",
    )
    llm_model: str = Field(
        ...,
        description="Resolved LLM model actually used for this session. Unlike Agent defaults, this is intended to be the authoritative runtime record.",
    )
    llm_thinking: str = Field(
        "", description="Resolved thinking/reasoning setting used for this session."
    )
    active_provider: str | None = Field(
        None,
        description="Read-only active provider projection for the session.",
    )
    active_model: str | None = Field(
        None,
        description="Read-only active model projection for the session.",
    )
    active_thinking: str | None = Field(
        None,
        description="Read-only active thinking level projection for the session.",
    )
    engine_name: str = Field(
        "",
        description="Resolved higher-level runtime or engine actually used for this session. This records the wrapper above the raw model, such as the agent runtime, workflow engine, router, or orchestration layer.",
    )
    runtime_config_snapshot: dict[str, Any] = Field(
        default_factory=dict,
        description="Immutable runtime configuration snapshot used by this session after defaults and overrides were resolved.",
    )
    error_detail: str = Field(
        "",
        description="Error detail captured for failed sessions.",
    )
    external_session_id: str = Field(
        "",
        description="External provider session identifier, if any.",
    )
    runtime_session_id: str = Field(
        "",
        description="Runtime session identifier associated with the session.",
    )
    thread_id: str = Field(
        "",
        description="Conversation or thread identifier associated with the session.",
    )
    usage_summary: dict[str, Any] = Field(
        default_factory=dict,
        description="Usage, cost, or token accounting captured for the session.",
    )
    session_metadata: dict[str, Any] = Field(
        default_factory=dict,
        description="Additional session metadata.",
    )
    bound_handle: dict[str, Any] | None = Field(
        None,
        description="Agent session handle currently bound to this session, if any.",
    )


__all__ = [
    "A2AMessageLimitExceededError",
    "A2AMessageSendResult",
    "A2AResponseKind",
    "A2ATask",
    "A2ATaskStatus",
    "Agent",
    "AgentA2AProfile",
    "AgentRuntimeImageDrift",
    "AgentRuntimeImageDriftCheck",
    "AgentRuntimeNotReadyError",
    "AgentHarnessKind",
    "AgentHarnessProtocol",
    "AgentSessionInsights",
    "AgentSessionInsightsBase",
    "PiAgentSessionInsights",
    "TauAgentSessionInsights",
    "TauAgentSessionInsightsContext",
    "TauAgentSessionInsightsDetails",
    "TauAgentSessionInsightsLastTurn",
    "TauAgentSessionInsightsLastTurnModel",
    "TauAgentSessionInsightsModel",
    "TauAgentSessionInsightsSession",
    "TauAgentSessionInsightsTokenTotals",
    "TauAgentSessionInsightsUsage",
    "AgentSemanticSearchResult",
    "AgentSessionRuntimeAccess",
    "AgentSession",
    "AgentSessionBusyError",
    "AgentSessionStatus",
]
