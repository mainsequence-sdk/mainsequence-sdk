from __future__ import annotations

import datetime
import os
from typing import Any, ClassVar, Literal
from uuid import UUID

from pydantic import Field

from . import utils as client_utils
from .base import BasePydanticModel
from .exceptions import raise_for_response
from .utils import make_request
from .value_sets import OpenValueSet

TicketState = Literal["open", "in_progress", "resolved", "closed"]
TicketAddressee = Literal["organization", "support"]
TicketCommentVisibility = Literal["everyone", "customer", "support"]
TicketCommentSide = Literal["customer", "support"]
TicketRecordType = Literal[
    "deployment-runs",
    "resource-releases",
    "job-runs",
    "jobs",
    "agents",
    "agent-sessions",
    "github-issues",
    "artifacts",
]


class _UnsetType:
    __slots__ = ()


_UNSET = _UnsetType()


def _api_url(path: str) -> str:
    return f"{client_utils.API_ENDPOINT.rstrip('/')}/{path.lstrip('/')}"


def _public_uid(value: str | UUID, *, field_name: str) -> str:
    try:
        return str(UUID(str(value)))
    except (TypeError, ValueError, AttributeError) as exc:
        raise ValueError(f"{field_name} must be a valid public UUID.") from exc


def _timestamp(value: datetime.datetime, *, field_name: str) -> str:
    if not isinstance(value, datetime.datetime):
        raise TypeError(f"{field_name} must be a datetime.")
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError(f"{field_name} must include an explicit timezone.")
    return value.isoformat()


def _title(value: str) -> str:
    if not isinstance(value, str) or not value.strip() or len(value) > 255:
        raise ValueError("title must contain between 1 and 255 characters, not only whitespace.")
    return value


def _request_json(
    *,
    method: str,
    url: str,
    payload: dict[str, Any] | None,
    timeout: int | float | tuple[float, float] | None,
    expected_statuses: tuple[int, ...],
) -> Any:
    request_payload = payload or {}
    response = make_request(
        s=client_utils.session,
        loaders=client_utils.loaders,
        r_type=method,
        url=url,
        payload=request_payload,
        time_out=timeout,
    )
    if response.status_code not in expected_statuses:
        raise_for_response(response, payload=request_payload or None)
    if response.status_code == 204:
        return None
    return response.json()


class TicketAttachment(BasePydanticModel):
    """A record a ticket points at.

    When the reader cannot open the record, only `record_type` is shown:
    `readable` is false and `record_uid` and the log window are empty.
    `deleted` is true once the record is gone; the attachment stays.
    """

    uid: str
    record_type: OpenValueSet[TicketRecordType]
    record_uid: str | None
    readable: bool
    deleted: bool
    log_start_time: datetime.datetime | None
    log_end_time: datetime.datetime | None
    log_filters: dict[str, Any] = Field(default_factory=dict)
    attached_by_user_uid: str | None
    attached_by_agent_uid: str | None
    creation_date: datetime.datetime


class TicketFile(BasePydanticModel):
    """A file of a ticket, stored in the Organization's own storage."""

    uid: str
    name: str
    media_type: str
    size_bytes: int
    uploaded_by_user_uid: str | None
    uploaded_by_agent_uid: str | None
    creation_date: datetime.datetime


class TicketComment(BasePydanticModel):
    """A comment on a ticket, with its visibility and the side it was written from."""

    uid: str
    body: str
    visibility: OpenValueSet[TicketCommentVisibility]
    side: OpenValueSet[TicketCommentSide]
    created_by_user_uid: str | None
    created_by_agent_uid: str | None
    creation_date: datetime.datetime


class TicketPage(BasePydanticModel):
    """One page of tickets."""

    count: int
    next: str | None
    previous: str | None
    results: list[Ticket] = Field(default_factory=list)


class Ticket(BasePydanticModel):
    """A problem written down in an Organization Environment.

    It is addressed to the Organization itself or to Main Sequence support.
    `attachments` and `files` are filled when the ticket is read on its own
    (`get_by_uid`, `create`, `update`, `escalate`) and empty in a list.
    """

    ENDPOINT: ClassVar[str] = "tickets"

    uid: str
    title: str
    description: str
    state: OpenValueSet[TicketState]
    addressed_to: OpenValueSet[TicketAddressee]
    organization_environment_uid: str
    created_by_user_uid: str | None
    created_by_agent_uid: str | None
    creation_date: datetime.datetime
    updated_at: datetime.datetime
    escalated_at: datetime.datetime | None
    escalated_by_user_uid: str | None
    attachments: list[TicketAttachment] = Field(default_factory=list)
    files: list[TicketFile] = Field(default_factory=list)

    @classmethod
    def create(
        cls,
        *,
        title: str,
        description: str = "",
        addressed_to: TicketAddressee = "organization",
        organization_environment_uid: str | UUID | None = None,
        timeout: int | float | tuple[float, float] | None = None,
    ) -> Ticket:
        """Open a ticket.

        A person names `organization_environment_uid`. A job run or an Agent
        leaves it out and opens the ticket in its own Environment; the platform
        then attaches the caller's run, or its session when the request carries
        the session proof.
        """

        if addressed_to not in {"organization", "support"}:
            raise ValueError("addressed_to must be 'organization' or 'support'.")
        if not isinstance(description, str):
            raise TypeError("description must be a string.")
        body: dict[str, Any] = {
            "title": _title(title),
            "description": description,
            "addressed_to": addressed_to,
        }
        if organization_environment_uid is not None:
            body["organization_environment_uid"] = _public_uid(
                organization_environment_uid, field_name="organization_environment_uid"
            )
        data = _request_json(
            method="POST",
            url=_api_url(f"{cls.ENDPOINT}/"),
            payload={"json": body},
            timeout=timeout,
            expected_statuses=(201,),
        )
        return cls.model_validate(data)

    @classmethod
    def list_tickets(
        cls,
        *,
        organization_environment_uid: str | UUID | None = None,
        state: TicketState | None = None,
        addressed_to: TicketAddressee | None = None,
        limit: int = 100,
        offset: int = 0,
        timeout: int | float | tuple[float, float] | None = None,
    ) -> TicketPage:
        """List the tickets you may read, newest first."""

        if isinstance(limit, bool) or not isinstance(limit, int) or not 1 <= limit <= 500:
            raise ValueError("limit must be an integer between 1 and 500.")
        if isinstance(offset, bool) or not isinstance(offset, int) or offset < 0:
            raise ValueError("offset must be a non-negative integer.")
        params: dict[str, Any] = {"limit": limit, "offset": offset}
        if organization_environment_uid is not None:
            params["organization_environment_uid"] = _public_uid(
                organization_environment_uid, field_name="organization_environment_uid"
            )
        if state is not None:
            params["state"] = state
        if addressed_to is not None:
            params["addressed_to"] = addressed_to
        data = _request_json(
            method="GET",
            url=_api_url(f"{cls.ENDPOINT}/"),
            payload={"params": params},
            timeout=timeout,
            expected_statuses=(200,),
        )
        return TicketPage.model_validate(data)

    @classmethod
    def get_by_uid(
        cls,
        uid: str | UUID,
        *,
        timeout: int | float | tuple[float, float] | None = None,
    ) -> Ticket:
        """Read one ticket with its attachments and files."""

        ticket_uid = _public_uid(uid, field_name="ticket_uid")
        data = _request_json(
            method="GET",
            url=_api_url(f"{cls.ENDPOINT}/{ticket_uid}/"),
            payload=None,
            timeout=timeout,
            expected_statuses=(200,),
        )
        return cls.model_validate(data)

    def update(
        self,
        *,
        title: str | _UnsetType = _UNSET,
        description: str | _UnsetType = _UNSET,
        state: TicketState | _UnsetType = _UNSET,
        timeout: int | float | tuple[float, float] | None = None,
    ) -> Ticket:
        """Change only the fields you supply."""

        change: dict[str, Any] = {}
        if title is not _UNSET:
            change["title"] = _title(title)
        if description is not _UNSET:
            if not isinstance(description, str):
                raise TypeError("description must be a string.")
            change["description"] = description
        if state is not _UNSET:
            if state not in {"open", "in_progress", "resolved", "closed"}:
                raise ValueError("state must be 'open', 'in_progress', 'resolved' or 'closed'.")
            change["state"] = state
        if not change:
            raise ValueError("Supply at least one of title, description or state.")
        ticket_uid = _public_uid(self.uid, field_name="ticket_uid")
        data = _request_json(
            method="PATCH",
            url=_api_url(f"{self.ENDPOINT}/{ticket_uid}/"),
            payload={"json": change},
            timeout=timeout,
            expected_statuses=(200,),
        )
        return type(self).model_validate(data)

    def escalate(
        self,
        *,
        timeout: int | float | tuple[float, float] | None = None,
    ) -> Ticket:
        """Send this Organization ticket to Main Sequence support.

        Support staff then read it, and the records and logs it points at. It
        can't be taken back.
        """

        ticket_uid = _public_uid(self.uid, field_name="ticket_uid")
        data = _request_json(
            method="POST",
            url=_api_url(f"{self.ENDPOINT}/{ticket_uid}/escalate/"),
            payload=None,
            timeout=timeout,
            expected_statuses=(200,),
        )
        return type(self).model_validate(data)

    def list_comments(
        self,
        *,
        timeout: int | float | tuple[float, float] | None = None,
    ) -> list[TicketComment]:
        """The comments you may read, oldest first."""

        ticket_uid = _public_uid(self.uid, field_name="ticket_uid")
        data = _request_json(
            method="GET",
            url=_api_url(f"{self.ENDPOINT}/{ticket_uid}/comments/"),
            payload=None,
            timeout=timeout,
            expected_statuses=(200,),
        )
        return [TicketComment.model_validate(row) for row in data]

    def add_comment(
        self,
        *,
        body: str,
        visibility: TicketCommentVisibility = "everyone",
        timeout: int | float | tuple[float, float] | None = None,
    ) -> TicketComment:
        """Write a comment seen by everyone, by the customer only, or by support only."""

        if not isinstance(body, str) or not body.strip():
            raise ValueError("body must contain text.")
        if visibility not in {"everyone", "customer", "support"}:
            raise ValueError("visibility must be 'everyone', 'customer' or 'support'.")
        ticket_uid = _public_uid(self.uid, field_name="ticket_uid")
        data = _request_json(
            method="POST",
            url=_api_url(f"{self.ENDPOINT}/{ticket_uid}/comments/"),
            payload={"json": {"body": body, "visibility": visibility}},
            timeout=timeout,
            expected_statuses=(201,),
        )
        return TicketComment.model_validate(data)

    def list_attachments(
        self,
        *,
        timeout: int | float | tuple[float, float] | None = None,
    ) -> list[TicketAttachment]:
        ticket_uid = _public_uid(self.uid, field_name="ticket_uid")
        data = _request_json(
            method="GET",
            url=_api_url(f"{self.ENDPOINT}/{ticket_uid}/attachments/"),
            payload=None,
            timeout=timeout,
            expected_statuses=(200,),
        )
        return [TicketAttachment.model_validate(row) for row in data]

    def attach(
        self,
        *,
        record_type: TicketRecordType,
        record_uid: str | UUID,
        log_start_time: datetime.datetime | None = None,
        log_end_time: datetime.datetime | None = None,
        log_filters: dict[str, str] | None = None,
        timeout: int | float | tuple[float, float] | None = None,
    ) -> TicketAttachment:
        """Point this ticket at a record of its Organization that you can open now.

        A deployment run, resource release, job run, Agent or Agent session may
        carry a log window of at most seven days and the exact filters of its
        log routes (`level`, `event`, `request_id`, `trace_id`, `outcome`). The
        ticket stores no log text: read the logs through the record's own log
        method with that window.
        """

        body: dict[str, Any] = {
            "record_type": record_type,
            "record_uid": _public_uid(record_uid, field_name="record_uid"),
        }
        if (log_start_time is None) != (log_end_time is None):
            raise ValueError("log_start_time and log_end_time must be supplied together.")
        if log_start_time is not None:
            body["log_start_time"] = _timestamp(log_start_time, field_name="log_start_time")
            body["log_end_time"] = _timestamp(log_end_time, field_name="log_end_time")
        if log_filters:
            body["log_filters"] = dict(log_filters)
        ticket_uid = _public_uid(self.uid, field_name="ticket_uid")
        data = _request_json(
            method="POST",
            url=_api_url(f"{self.ENDPOINT}/{ticket_uid}/attachments/"),
            payload={"json": body},
            timeout=timeout,
            expected_statuses=(201,),
        )
        return TicketAttachment.model_validate(data)

    def detach(
        self,
        attachment_uid: str | UUID,
        *,
        timeout: int | float | tuple[float, float] | None = None,
    ) -> None:
        """Remove an attachment. The record itself is untouched."""

        uid = _public_uid(attachment_uid, field_name="attachment_uid")
        ticket_uid = _public_uid(self.uid, field_name="ticket_uid")
        _request_json(
            method="DELETE",
            url=_api_url(f"{self.ENDPOINT}/{ticket_uid}/attachments/{uid}/"),
            payload=None,
            timeout=timeout,
            expected_statuses=(204,),
        )

    def list_files(
        self,
        *,
        timeout: int | float | tuple[float, float] | None = None,
    ) -> list[TicketFile]:
        ticket_uid = _public_uid(self.uid, field_name="ticket_uid")
        data = _request_json(
            method="GET",
            url=_api_url(f"{self.ENDPOINT}/{ticket_uid}/files/"),
            payload=None,
            timeout=timeout,
            expected_statuses=(200,),
        )
        return [TicketFile.model_validate(row) for row in data]

    def upload_file(
        self,
        filepath: str | os.PathLike,
        *,
        name: str | None = None,
        timeout: int | float | tuple[float, float] | None = None,
    ) -> TicketFile:
        """Upload a file to this ticket, straight to the Organization's own storage.

        Three requests, as for an Artifact: an upload address from the
        ticket, the file streamed to that address, then the call that records
        it. A file that does not reach the storage raises
        `ArtifactStorageUploadError` and nothing is recorded. An Organization
        that has not connected its cloud gets a `400` from the first request.
        """

        from .models_foundry import _send_to_storage

        file_name = name if name is not None else os.path.basename(os.fspath(filepath))
        if not isinstance(file_name, str) or not file_name or len(file_name) > 255:
            raise ValueError("name must contain between 1 and 255 characters.")
        ticket_uid = _public_uid(self.uid, field_name="ticket_uid")
        address = _request_json(
            method="POST",
            url=_api_url(f"{self.ENDPOINT}/{ticket_uid}/files/upload-address/"),
            payload=None,
            timeout=timeout,
            expected_statuses=(200,),
        )
        _send_to_storage(filepath, address)
        ticket_uid = _public_uid(self.uid, field_name="ticket_uid")
        data = _request_json(
            method="POST",
            url=_api_url(f"{self.ENDPOINT}/{ticket_uid}/files/"),
            payload={"json": {"upload_uid": address["upload_uid"], "name": file_name}},
            timeout=timeout,
            expected_statuses=(201,),
        )
        return TicketFile.model_validate(data)

    def file_download_url(
        self,
        file_uid: str | UUID,
        *,
        timeout: int | float | tuple[float, float] | None = None,
    ) -> str:
        """A short-lived link that downloads one of this ticket's files."""

        uid = _public_uid(file_uid, field_name="file_uid")
        ticket_uid = _public_uid(self.uid, field_name="ticket_uid")
        data = _request_json(
            method="GET",
            url=_api_url(f"{self.ENDPOINT}/{ticket_uid}/files/{uid}/download/"),
            payload=None,
            timeout=timeout,
            expected_statuses=(200,),
        )
        return data["url"]


TicketPage.model_rebuild()


__all__ = [
    "Ticket",
    "TicketAddressee",
    "TicketAttachment",
    "TicketComment",
    "TicketCommentSide",
    "TicketCommentVisibility",
    "TicketFile",
    "TicketPage",
    "TicketRecordType",
    "TicketState",
]
