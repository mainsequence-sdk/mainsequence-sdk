from __future__ import annotations

import datetime

import pytest

import mainsequence.client.models_foundry as models_foundry
import mainsequence.client.tickets as tickets
from mainsequence.client import Ticket, TicketAttachment, TicketComment, TicketFile
from mainsequence.client.exceptions import ApiError

TICKET_UID = "31c15ea4-d785-4df7-9f93-d4d8a420ab6e"
ENVIRONMENT_UID = "a5e95092-a77a-45a6-835c-46d327e8b5e7"
ATTACHMENT_UID = "79fd4d2e-3dd6-4da8-9e5a-d6137240e092"
RECORD_UID = "e0d34d4a-d30a-4f2f-b46f-c2e496eb7bc9"
FILE_UID = "0d381b55-255d-4387-aabb-3bb4f0a31d18"
UPLOAD_UID = "9bcaaf64-3af8-4a55-a9e1-cc7b0898fd48"


class Response:
    def __init__(self, status_code: int, data):
        self.status_code = status_code
        self._data = data
        self.content = b"{}"
        self.text = ""
        self.headers = {}

    def json(self):
        return self._data


def _attachment(**extra):
    return {
        "uid": ATTACHMENT_UID,
        "record_type": "job-runs",
        "record_uid": RECORD_UID,
        "readable": True,
        "deleted": False,
        "log_start_time": "2026-12-18T09:00:00Z",
        "log_end_time": "2026-12-18T10:00:00Z",
        "log_filters": {},
        "attached_by_user_uid": None,
        "attached_by_agent_uid": None,
        "creation_date": "2026-12-18T10:00:00Z",
        **extra,
    }


def _file():
    return {
        "uid": FILE_UID,
        "name": "trace.txt",
        "media_type": "text/plain",
        "size_bytes": 12,
        "uploaded_by_user_uid": None,
        "uploaded_by_agent_uid": None,
        "creation_date": "2026-12-18T10:00:00Z",
    }


def _ticket(**extra):
    return {
        "uid": TICKET_UID,
        "title": "The nightly job fails",
        "description": "It stopped on Tuesday.",
        "state": "open",
        "addressed_to": "organization",
        "organization_environment_uid": ENVIRONMENT_UID,
        "created_by_user_uid": None,
        "created_by_agent_uid": None,
        "creation_date": "2026-12-18T10:00:00Z",
        "updated_at": "2026-12-18T10:00:00Z",
        "escalated_at": None,
        "escalated_by_user_uid": None,
        **extra,
    }


def _comment():
    return {
        "uid": ATTACHMENT_UID,
        "body": "Looking into it",
        "visibility": "everyone",
        "side": "support",
        "created_by_user_uid": None,
        "created_by_agent_uid": None,
        "creation_date": "2026-12-18T10:00:00Z",
    }


@pytest.fixture
def requests_sent(monkeypatch):
    sent = []
    answers = []

    def fake_make_request(**kwargs):
        sent.append(kwargs)
        return answers.pop(0)

    monkeypatch.setattr(tickets, "make_request", fake_make_request)
    return sent, answers


def _ticket_object():
    return Ticket.model_validate(_ticket(attachments=[], files=[]))


def test_create_sends_the_environment_and_the_addressee(requests_sent):
    sent, answers = requests_sent
    answers.append(Response(201, _ticket(attachments=[_attachment()], files=[])))

    ticket = Ticket.create(
        title="The nightly job fails",
        description="It stopped on Tuesday.",
        addressed_to="support",
        organization_environment_uid=ENVIRONMENT_UID,
    )

    assert sent[0]["r_type"] == "POST"
    assert sent[0]["url"].endswith("/tickets/")
    assert sent[0]["payload"] == {
        "json": {
            "title": "The nightly job fails",
            "description": "It stopped on Tuesday.",
            "addressed_to": "support",
            "organization_environment_uid": ENVIRONMENT_UID,
        }
    }
    assert isinstance(ticket.attachments[0], TicketAttachment)
    assert ticket.attachments[0].record_type == "job-runs"


def test_a_runtime_opens_a_ticket_without_naming_its_environment(requests_sent):
    sent, answers = requests_sent
    answers.append(Response(201, _ticket(attachments=[], files=[])))

    Ticket.create(title="The run failed")

    assert "organization_environment_uid" not in sent[0]["payload"]["json"]


def test_create_refuses_a_blank_title_and_an_unknown_addressee():
    with pytest.raises(ValueError):
        Ticket.create(title="   ")
    with pytest.raises(ValueError):
        Ticket.create(title="Problem", addressed_to="everyone")


def test_list_and_get_use_the_ticket_routes(requests_sent):
    sent, answers = requests_sent
    answers.append(
        Response(200, {"count": 1, "next": None, "previous": None, "results": [_ticket()]})
    )
    answers.append(Response(200, _ticket(attachments=[], files=[_file()])))

    page = Ticket.list_tickets(addressed_to="support", state="open", limit=10)
    ticket = Ticket.get_by_uid(TICKET_UID)

    assert sent[0]["payload"] == {
        "params": {"limit": 10, "offset": 0, "state": "open", "addressed_to": "support"}
    }
    assert page.results[0].uid == TICKET_UID
    assert page.results[0].attachments == []
    assert sent[1]["url"].endswith(f"/tickets/{TICKET_UID}/")
    assert isinstance(ticket.files[0], TicketFile)


def test_update_sends_only_what_is_supplied_and_escalate_posts_nothing(requests_sent):
    sent, answers = requests_sent
    answers.append(Response(200, _ticket(state="resolved", attachments=[], files=[])))
    answers.append(Response(200, _ticket(addressed_to="support", attachments=[], files=[])))
    ticket = _ticket_object()

    resolved = ticket.update(state="resolved")
    escalated = ticket.escalate()

    assert sent[0]["r_type"] == "PATCH"
    assert sent[0]["payload"] == {"json": {"state": "resolved"}}
    assert resolved.state == "resolved"
    assert sent[1]["url"].endswith(f"/tickets/{TICKET_UID}/escalate/")
    assert sent[1]["payload"] == {}
    assert escalated.addressed_to == "support"
    with pytest.raises(ValueError):
        ticket.update()


def test_comments_carry_their_visibility(requests_sent):
    sent, answers = requests_sent
    answers.append(Response(201, _comment()))
    answers.append(Response(200, [_comment()]))
    ticket = _ticket_object()

    comment = ticket.add_comment(body="Looking into it", visibility="customer")
    comments = ticket.list_comments()

    assert sent[0]["payload"] == {"json": {"body": "Looking into it", "visibility": "customer"}}
    assert isinstance(comment, TicketComment)
    assert comments[0].side == "support"
    with pytest.raises(ValueError):
        ticket.add_comment(body="x", visibility="staff")


def test_attach_sends_the_log_window_with_timezones(requests_sent):
    sent, answers = requests_sent
    answers.append(Response(201, _attachment()))
    answers.append(Response(204, None))
    ticket = _ticket_object()
    start = datetime.datetime(2026, 12, 18, 9, tzinfo=datetime.UTC)

    ticket.attach(
        record_type="job-runs",
        record_uid=RECORD_UID,
        log_start_time=start,
        log_end_time=start + datetime.timedelta(hours=1),
        log_filters={"level": "error"},
    )
    ticket.detach(ATTACHMENT_UID)

    assert sent[0]["payload"]["json"] == {
        "record_type": "job-runs",
        "record_uid": RECORD_UID,
        "log_start_time": "2026-12-18T09:00:00+00:00",
        "log_end_time": "2026-12-18T10:00:00+00:00",
        "log_filters": {"level": "error"},
    }
    assert sent[1]["r_type"] == "DELETE"
    assert sent[1]["url"].endswith(f"/tickets/{TICKET_UID}/attachments/{ATTACHMENT_UID}/")
    with pytest.raises(ValueError):
        ticket.attach(record_type="job-runs", record_uid=RECORD_UID, log_start_time=start)


def test_an_unreadable_attachment_parses_with_its_type_alone():
    attachment = TicketAttachment.model_validate(
        _attachment(record_uid=None, readable=False, log_start_time=None, log_end_time=None)
    )

    assert attachment.record_uid is None
    assert attachment.readable is False


def test_upload_file_goes_straight_to_storage(requests_sent, monkeypatch, tmp_path):
    sent, answers = requests_sent
    answers.append(
        Response(
            200,
            {
                "upload_uid": UPLOAD_UID,
                "url": "https://storage.example/upload",
                "method": "PUT",
                "headers": {},
                "expires_at": "2026-12-18T10:15:00Z",
            },
        )
    )
    answers.append(Response(201, _file()))
    stored = []
    monkeypatch.setattr(
        models_foundry, "_send_to_storage", lambda filepath, address: stored.append(address["url"])
    )
    path = tmp_path / "trace.txt"
    path.write_text("hello world!")

    ticket_file = _ticket_object().upload_file(path)

    assert sent[0]["url"].endswith(f"/tickets/{TICKET_UID}/files/upload-address/")
    assert stored == ["https://storage.example/upload"]
    assert sent[1]["payload"] == {"json": {"upload_uid": UPLOAD_UID, "name": "trace.txt"}}
    assert ticket_file.size_bytes == 12


def test_file_download_url_and_refusals(requests_sent):
    sent, answers = requests_sent
    answers.append(Response(200, {"url": "https://storage.example/signed"}))

    url = _ticket_object().file_download_url(FILE_UID)

    assert url == "https://storage.example/signed"
    assert sent[0]["url"].endswith(f"/tickets/{TICKET_UID}/files/{FILE_UID}/download/")

    answers.append(
        Response(
            403, {"detail": "You do not have the action.", "required_action": "tickets.attach"}
        )
    )
    with pytest.raises(ApiError):
        _ticket_object().escalate()
