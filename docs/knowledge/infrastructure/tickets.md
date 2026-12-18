# Tickets

A ticket is a problem written down in one Organization Environment. It is
addressed to the Organization itself, as an internal tracker, or to Main
Sequence support, whose staff then read it. `Ticket` and its methods are in
`mainsequence.client`.

## Open A Ticket

```python
from mainsequence.client import Ticket

ticket = Ticket.create(
    title="The nightly job fails",
    description="It stopped on Tuesday with an out-of-memory error.",
    organization_environment_uid="<ENVIRONMENT_UID>",
)
```

- A person names `organization_environment_uid` and needs the Environment's
  `organization-environments.create_ticket` action, which the Environment
  `member` policy gives.
- Code running as a Job run or an Agent leaves `organization_environment_uid`
  out: the ticket opens in its own Environment. A Job run's ticket has that run
  attached, with a log window from the run's start to the moment the ticket was
  opened (at most seven days). An Agent's ticket has its session attached the
  same way when the request acts for a person.
- `addressed_to="support"` sends the ticket to Main Sequence support at once.
  The default is `"organization"`.

Whoever opens a ticket holds its `owner` policy. Organization admins and the
people it is shared with read it too; nobody else does. Share it as any object
([Who Has Access to an Object](object_access.md)), with the `tickets`
resource type and the policies `viewer`, `editor` and `owner`.

## Read And Change

```python
page = Ticket.list_tickets(addressed_to="support", state="open", limit=50)
ticket = Ticket.get_by_uid("<TICKET_UID>")

ticket = ticket.update(state="in_progress")
ticket = ticket.escalate()
```

- `Ticket.list_tickets()` returns a `TicketPage` (`count`, `next`, `previous`,
  `results`), newest first. Rows in a list carry no attachments or files; read
  a ticket on its own to get them.
- `update()` sends only the fields you supply: `title`, `description`, `state`
  (`open`, `in_progress`, `resolved`, `closed`).
- `escalate()` sends an Organization ticket to Main Sequence support. Support
  staff then read it, the records it points at and their logs. It can't be
  taken back; a ticket already with support answers `400`.

A missing action raises `PermissionDeniedError` with `required_action`, for
example `tickets.update`; a ticket you cannot read raises `NotFoundError`.

## Comments

```python
ticket.add_comment(body="It also fails on Fridays.")
ticket.add_comment(body="Only for us: the vendor contract ends in March.", visibility="customer")

for comment in ticket.list_comments():
    print(comment.side, comment.visibility, comment.body)
```

| `visibility` | Seen by |
| --- | --- |
| `everyone` | everyone who can read the ticket |
| `customer` | the Organization's readers only; never Main Sequence support |
| `support` | Main Sequence support only; written by support |

`list_comments()` returns only the comments you may read. Each carries its
author and its `side`: `support` for a comment written by Main Sequence
support, `customer` otherwise.

## Attach Records

```python
import datetime

end = datetime.datetime.now(datetime.timezone.utc)
ticket.attach(
    record_type="job-runs",
    record_uid="<JOB_RUN_UID>",
    log_start_time=end - datetime.timedelta(hours=2),
    log_end_time=end,
    log_filters={"level": "error"},
)
```

`record_type` is one of `deployment-runs`, `resource-releases`, `job-runs`,
`jobs`, `agents`, `agent-sessions`, `github-issues` or `artifacts`. You attach
only a record of the ticket's Organization that you can open now.

- A deployment run, resource release, job run, Agent or Agent session may carry
  a log window: `log_start_time` and `log_end_time` together, with a timezone,
  at most seven days apart, and `log_filters` with any of `level`, `event`,
  `request_id`, `trace_id` and `outcome`. The ticket stores no log text: read
  the logs through the record's own log method with that window. Logs past the
  Organization's retention are gone.
- An attachment whose record you cannot open shows its `record_type` with
  `readable` false and no `record_uid` or log window. `deleted` is true when
  the record was deleted; the attachment stays.
- `ticket.detach(attachment_uid)` removes an attachment and leaves the record
  untouched.

To turn a ticket into a GitHub issue, create the issue on its branch
([GitHub Issues](github_issues.md)) and attach it with
`record_type="github-issues"`.

## Files

```python
ticket_file = ticket.upload_file("trace.txt")
url = ticket.file_download_url(ticket_file.uid)
```

A file goes straight to the Organization's own storage, as an Artifact's does
([Artifacts](artifacts.md)): `upload_file()` asks the ticket for an upload
address, streams the file there with a plain request that carries none of the
platform's credentials, then records it. A file that does not reach the
storage raises `ArtifactStorageUploadError` and nothing is recorded. An
Organization that has not connected its cloud answers the first request with
`400`; its tickets still take comments and attachments.

Whoever reads the ticket reads its files. `file_download_url()` returns a
short-lived link. Files are not deleted while their ticket exists.
