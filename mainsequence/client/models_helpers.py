from __future__ import annotations

import asyncio
import datetime
from decimal import Decimal
from typing import Any, ClassVar, Literal
from uuid import UUID

import requests
from pydantic import BaseModel, ConfigDict, Field, PositiveInt

from mainsequence._request_identity import _assertion_header

from .base import (
    BaseObjectOrm,
    BasePydanticModel,
    CurrentCodeRepositoryBranchCollectionMixin,
)
from .exceptions import ServerError, raise_for_response
from .object_access import AccessManagedObjectMixin
from .observability import (
    EnvironmentLogSearchMixin,
    EnvironmentLogSearchPage,
    LogSearchOutcome,
    LogTime,
    ObservabilityLinks,
    OwnerLogMixin,
    OwnerResourceUsageMixin,
    PublicLogLevel,
)
from .release_calls import (
    ReleaseCall as ReleaseCall,
)
from .release_calls import (
    ReleaseCallError as ReleaseCallError,
)
from .release_calls import (
    ReleaseColdStartTimeoutError as ReleaseColdStartTimeoutError,
)
from .release_calls import (
    ReleaseDeadlineTooShortError as ReleaseDeadlineTooShortError,
)
from .release_calls import (
    ReleaseNotDeployedError as ReleaseNotDeployedError,
)
from .release_calls import (
    ReleaseReadinessTimeoutError as ReleaseReadinessTimeoutError,
)
from .release_calls import (
    ReleaseRequesterError as ReleaseRequesterError,
)
from .release_calls import (
    ReleaseRequestTimeoutError as ReleaseRequestTimeoutError,
)
from .release_calls import (
    ReleaseRuntimeStatus as ReleaseRuntimeStatus,
)
from .release_calls import (
    ReleaseUnavailableError as ReleaseUnavailableError,
)
from .release_calls import _Delegation, _response_code
from .release_calls import (
    prewarm_releases as prewarm_releases,
)
from .release_calls import (
    release_runtime_cache as release_runtime_cache,
)
from .release_calls import (
    request_release as _request_release,
)
from .release_calls import (
    wait_for_release as _wait_for_release,
)
from .utils import make_request
from .value_sets import OpenStrEnum, OpenValueSet


def get_model_class(model_class: str):
    local_model = globals().get(model_class)
    if local_model is not None:
        return local_model

    raise KeyError(f"Unknown mainsequence SDK model class {model_class!r}.")


class CrontabSchedule(BaseModel):
    type: Literal["crontab"] = Field(
        default="crontab",
        description="Schedule type for cron-style execution.",
        examples=["crontab"],
    )
    start_time: datetime.datetime | None = Field(
        default=None,
        description="Optional ISO datetime when the schedule becomes active.",
        examples=["2026-03-14T09:00:00Z"],
    )
    expression: str = Field(
        ...,
        min_length=1,
        description="Five-field crontab expression: minute hour day_of_month month_of_year day_of_week.",
        examples=["0 * * * *", "0 0 * * 1-5"],
    )


class IntervalSchedule(BaseModel):
    type: Literal["interval"] = Field(
        default="interval",
        description="Schedule type for fixed-interval execution.",
        examples=["interval"],
    )
    start_time: datetime.datetime | None = Field(
        default=None,
        description="Optional ISO datetime when the schedule becomes active.",
        examples=["2026-03-14T09:00:00Z"],
    )
    every: PositiveInt = Field(
        ...,
        description="Run every N units of the selected period.",
        examples=[1, 5, 15],
    )
    period: Literal["seconds", "minutes", "hours", "days"] = Field(
        ...,
        description="Unit used by the interval schedule.",
        examples=["hours", "days"],
    )


Schedule = CrontabSchedule | IntervalSchedule


class PeriodicTask(BasePydanticModel):
    name: str = Field(
        ...,
        description="Display name for the periodic task.",
        examples=["Nightly build"],
    )
    task: str = Field(
        ...,
        description="Backend task identifier executed by the scheduler.",
        examples=["tdag.pod_manager.tasks.run_job_in_celery"],
    )
    schedule: Schedule | None = Field(
        default=None,
        description="Nested schedule definition for the periodic task.",
        examples=[{"type": "crontab", "expression": "0 2 * * *"}],
    )


class AutomaticRedeploymentPolicy(BaseModel):
    tag_regex: str | None = Field(
        ...,
        title="Tag Regex",
        description=(
            "Regular expression matched against repository tags, set by `tag_regex` "
            "in the repository's `.mainsequence/workflows/*.yaml`. Null deploys every "
            "push; a regex deploys the commit a matching tag points at, whether it is "
            "the branch's latest commit or an older commit on the branch."
        ),
        examples=[None, r"^v(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)$"],
    )
    policy_revision: PositiveInt | None = Field(
        default=None,
        title="Policy Revision",
        description="Read-only backend-owned immutable revision.",
        examples=[1, 3],
    )


class Job(
    CurrentCodeRepositoryBranchCollectionMixin,
    AccessManagedObjectMixin,
    BaseObjectOrm,
    BasePydanticModel,
):
    """A runnable task from a code repository branch, with its schedule, runs and outputs.

    Who may use a Job is decided by its policies: `viewer` sees the Job, its
    schedule, runs, logs and outputs, including the Artifacts its runs
    published; `runner` also runs it and stops its runs; `sized_runner` also
    chooses each run's CPU, memory and GPUs, without changing the Job; `editor`
    also changes it (name, description, resources, schedule, arguments, image),
    reports a run's status and outputs by hand, deletes it, manages what its
    workload can reach and sees who has access; `owner` also decides who has
    access. The Job's creator holds `owner`, except the Organization's
    automation identity, which creates the Jobs of repository workflows, and
    Organization admins hold every action.

    A Job also takes the policies held above it. A standalone Job takes its
    branch's: `reader` on the branch gives `viewer`, and `editor` or `owner`
    gives `editor`. A release's backing Job takes its release's instead:
    `viewer` gives `viewer`, `editor` and `owner` give `editor`, and `user`
    gives nothing. A backing Job is changed, run and deleted with its release,
    so those requests are refused on it whatever you hold.

    The access methods (`get_access()`, `attach_policy()`, `detach_policy()` and
    the others) read and change the policies. They address the Job by its UID
    alone and take no Environment; with a workload's runtime credentials they
    reach only the Jobs of that workload's Environment.
    """

    COLLECTION_CREATE_SUPPORTED: ClassVar[bool] = False
    FILTERSET_FIELDS: ClassVar[dict[str, list[str]]] = {
        "uid": ["in", "exact"],
        "code_repository_branch_uid": ["in", "exact"],
        "name": ["in", "exact", "contains"],
    }
    FILTER_VALUE_NORMALIZERS: ClassVar[dict[str, str]] = {
        "uid": "uid",
        "uid__in": "uid",
        "code_repository_branch_uid": "uid",
        "code_repository_branch_uid__in": "uid",
        "name": "str",
        "name__in": "str",
        "name__contains": "str",
    }

    uid: str | None = Field(
        default=None,
        description="Public UID of the job.",
        examples=["7d0ab07c-d1c0-4b7f-9c69-3c1a41c0a4da"],
    )

    name: str = Field(
        ...,
        min_length=1,
        description="Human-readable job name.",
        examples=["Daily feature build"],
    )

    description: str = Field(
        default="",
        description=(
            "Optional human-readable purpose or context for the Job. "
            "It does not affect execution behavior."
        ),
        examples=["Refresh the daily prices dataset."],
    )

    code_repository_branch_uid: str | None = Field(
        default=None,
        description="Public UID of the owning CodeRepositoryBranch.",
        examples=["5a28020a-0f1b-47ee-aab8-334286234bea"],
    )

    organization_environment_uid: str | None = Field(
        default=None,
        description=(
            "Read-only Organization Environment UID derived by the backend "
            "from the owning CodeRepositoryBranch."
        ),
        examples=["58218213-5e4e-43de-a5bd-6757f4e1c8f6"],
    )

    workload_user_uid: str | None = Field(
        default=None,
        description=(
            "Read-only UID of the workload identity, the User this Job runs as. "
            "Pass it to `User.get_by_uid` and as the `principal_uid` of "
            "`attach_policy()`. None when the Job has no workload identity, for "
            "example a release's backing Job."
        ),
        examples=["88888888-8888-4888-8888-888888888888"],
    )

    code_repository_commit_hash: str | None = Field(
        default=None,
        description=(
            "Exact full Git commit represented by the selected CodeRepositoryImage. "
            "The backend derives this field; null is reserved for platform-maintenance Jobs."
        ),
        examples=["4f3c2b1a9d8e7f6c5b4a39281716151413121110"],
    )

    execution_path: str | None = Field(
        default=None,
        description=(
            "Repository-relative file path from the content root. Allowed extensions are .py and .yaml."
        ),
        examples=["scripts/test.py", "jobs/train_model.py"],
    )

    task_schedule: PeriodicTask | None = Field(
        default=None,
        description="Nested periodic task configuration returned by the API.",
        examples=[
            {
                "name": "Nightly build",
                "task": "tdag.pod_manager.tasks.run_job_in_celery",
                "schedule": {
                    "type": "crontab",
                    "expression": "0 2 * * *",
                },
            }
        ],
    )

    scheduled_command_args: list[str] = Field(
        default_factory=list,
        description=(
            "Opaque argv entries copied into each future scheduler-created JobRun. "
            "Manual runs use only the command_args supplied to Job.run_job()."
        ),
        examples=[["--start-date", "2026-09-08T16:43:00Z", "--family", "jobs"]],
    )

    cpu_request: str | None = Field(
        default=None,
        description="Requested CPU in vCPU units, stored as a normalized string.",
        examples=["0.25", "1", "4"],
    )

    cpu_limit: str | None = Field(
        default=None,
        description="CPU limit in vCPU units, stored as a normalized string.",
        examples=["0.25", "1", "4"],
    )

    memory_request: str | None = Field(
        default=None,
        description="Requested memory in GiB, stored as a normalized string.",
        examples=["0.5", "2", "16"],
    )

    memory_limit: str | None = Field(
        default=None,
        description="Memory limit in GiB, stored as a normalized string.",
        examples=["0.5", "2", "16"],
    )

    gpu_request: str | None = Field(
        default=None,
        description="Requested GPU count, stored as a string.",
        examples=["1", "2"],
    )

    gpu_type: str | None = Field(
        default=None,
        description="GPU accelerator type.",
        examples=["nvidia-tesla-t4", "nvidia-l4"],
    )

    spot: bool = Field(
        default=False,
        description=(
            "Always false. Spot capacity is not offered, and the API refuses "
            "`spot: true`."
        ),
        examples=[False],
    )

    max_runtime_seconds: int | None = Field(
        default=None,
        gt=0,
        description="Maximum allowed runtime in seconds before the job is aborted.",
        examples=[3600, 14400],
    )

    related_image_uid: str | None = Field(
        ...,
        description=(
            "Public UID of the exact persisted execution image. Null while the "
            "backend has not bound one to the job."
        ),
        examples=["f3cb8477-df47-49cb-a151-80b746fb1243", None],
    )
    image_status: str = Field(
        ...,
        description="Canonical backend readiness state for the exact Job image.",
        examples=["ready", "building", "error"],
    )
    automatic_deployment: bool = Field(
        default=False,
        description=(
            "Read-only. Whether future qualifying repository pushes may promote "
            "this Job to another exact image. It never selects an initial image. "
            "It is set in the repository's `.mainsequence/workflows/*.yaml`; a Job "
            "update does not accept it."
        ),
    )
    automatic_redeployment_policy: AutomaticRedeploymentPolicy | None = Field(
        default=None,
        description=(
            "Read-only standalone Job promotion policy, set in the repository's "
            "workflow file. Target-owned backing Jobs return null."
        ),
    )


    @staticmethod
    def _normalize_command_args(value: Any, *, field_name: str) -> list[str]:
        if not isinstance(value, list) or not all(isinstance(arg, str) for arg in value):
            raise TypeError(f"{field_name} must be a list of strings.")
        return list(value)


    @classmethod
    def patch_by_uid(cls, uid: str, *args, _into=None, **kwargs):
        if "scheduled_command_args" in kwargs:
            kwargs["scheduled_command_args"] = cls._normalize_command_args(
                kwargs["scheduled_command_args"],
                field_name="scheduled_command_args",
            )
        return super().patch_by_uid(uid, *args, _into=_into, **kwargs)

    def run_job(
        self,
        *,
        timeout: int | None = None,
        command_args: list[str] | None = None,
        cpu_request: str | int | float | None = None,
        memory_request: str | int | float | None = None,
        gpu_request: str | int | None = None,
        gpu_type: str | None = None,
    ) -> dict[str, Any]:
        """Start a manual run, with optional argv entries and compute for this run.

        ``command_args`` applies only to this run. It does not configure
        arguments for scheduler-created runs.

        ``cpu_request``, ``memory_request``, ``gpu_request`` and ``gpu_type``
        size this run only; the Job is not changed. A field left out, or
        ``None``, takes the Job's value. The API checks the resulting set:

        - ``cpu_request`` is a decimal number of vCPU with at most two places,
          from 0.25 to 30, for example ``"8"`` or ``0.5``;
        - ``memory_request`` is a decimal number of GiB, from 0.5 to 110, and
          from 1 to 6.5 times the CPU;
        - CPU and memory go together: a run has both or neither;
        - ``gpu_request`` is a whole number from 1 to 8 and needs a
          ``gpu_type`` the Job's cluster offers.

        The values are sent as given and the SDK does not check them. A set the
        API refuses raises ``BadRequestError``, whose ``payload`` holds the
        errors by field, and no run starts.

        Running a Job needs its ``runner`` policy or more. A call that passes
        one of the four compute fields also needs the Job's ``run_sized``
        action, which the policies ``sized_runner``, ``editor`` and ``owner``
        hold and ``runner`` does not; without it the call raises
        ``PermissionDeniedError``, whose ``payload`` carries the code
        ``missing_action``, and no run starts.

        ``timeout`` is the timeout of this HTTP request in seconds, not a limit
        on the run.

        Returns the API's answer, with ``message`` and ``job_run_uid``. The
        compute the run got is on the run: read ``cpu_request``,
        ``memory_request``, ``gpu_request`` and ``gpu_type`` from
        ``JobRun.get_by_uid(job_run_uid)``.
        """
        job_uid = self._public_detail_reference()
        if command_args is not None:
            command_args = self._normalize_command_args(
                command_args,
                field_name="command_args",
            )

        url = f"{self.get_object_url()}/{job_uid}/run-job/"
        s = self.build_session()

        body: dict[str, Any] = {}
        if command_args is not None:
            body["command_args"] = list(command_args)
        run_compute = {
            "cpu_request": cpu_request,
            "memory_request": memory_request,
            "gpu_request": gpu_request,
            "gpu_type": gpu_type,
        }
        body.update({field: value for field, value in run_compute.items() if value is not None})

        payload: dict[str, Any] = {}
        if body:
            payload["json"] = body

        r = make_request(
            s=s,
            loaders=self.LOADERS,
            r_type="POST",
            url=url,
            payload=payload,
            time_out=timeout,
        )

        if r.status_code not in (200, 201, 202):
            raise_for_response(r)

        return r.json()


JOB_RUN_ABORT_FAILED = "job_run_abort_failed"


class JobRunAbortFailedError(ServerError):
    """The platform could not stop a run, and recorded nothing.

    The platform answers ``503`` with ``code`` ``job_run_abort_failed`` when the
    cluster does not accept the stop. The run keeps its status and may still be
    running. Abort it again: the call is safe to repeat, and a run that has
    finished meanwhile answers ``200`` with its status.
    """

    def __init__(self, message: str, *, job_run_uid: str, response=None, payload=None):
        super().__init__(message, response=response, payload=payload)
        self.job_run_uid = job_run_uid


class JobRun(
    EnvironmentLogSearchMixin,
    OwnerLogMixin,
    OwnerResourceUsageMixin,
    BaseObjectOrm,
    BasePydanticModel,
):
    _OBSERVABILITY_ENVIRONMENT_OPTIONAL_FIELDS: ClassVar[frozenset[str]] = frozenset(
        {"application_logs_url"}
    )
    PUBLIC_LOOKUP_FIELD: ClassVar[str] = "uid"
    FILTERSET_FIELDS: ClassVar[dict[str, list[str]]] = {
        "job__uid": ["in", "exact"],
        "uid": ["in", "exact"],
        "organization_environment_uid": ["exact"],
        "changed_after": ["exact"],
    }
    FILTER_VALUE_NORMALIZERS: ClassVar[dict[str, str]] = {
        "job__uid": "str",
        "uid": "str",
        "organization_environment_uid": "uid",
        "changed_after": "str",
    }

    @classmethod
    def search_logs(
        cls,
        *,
        organization_environment_uid: str | UUID,
        start_time: LogTime,
        end_time: LogTime,
        job_run_uid: str | UUID | None = None,
        job_uid: str | UUID | None = None,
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
            job_run_uid=job_run_uid,
            job_uid=job_uid,
            cursor=cursor,
            limit=limit,
            level=level,
            event=event,
            request_id=request_id,
            outcome=outcome,
            trace_id=trace_id,
            timeout=timeout,
        )

    uid: str | None = Field(
        default=None,
        description="Public UID of the job run. This is the identifier used by JobRun detail endpoints.",
        examples=["4c1d77c8-8a42-42b8-a9c1-06be9a336e5d"],
    )
    name: str = Field(
        ...,
        min_length=1,
        description="The name of the job run.",
        examples=["daily-training-run"],
    )
    unique_identifier: str = Field(
        ...,
        min_length=1,
        description="Runtime workload identifier for this specific job run. This is not the public API identifier.",
        examples=["jobrun_2026_03_14_abc123"],
    )

    job_uid: str | None = Field(
        default=None,
        description="Public UID of the associated job.",
        examples=["ab6a5d50-8a3e-4f0d-a9bb-7e84180bd50e"],
    )
    job_name: str | None = Field(
        default=None,
        description="Read-only helper field containing the associated job name.",
        examples=["daily-training-job"],
    )
    code_repository_uid: str | None = Field(
        ...,
        description="Read-only public UID of the associated CodeRepository, or null for an unscoped run.",
        examples=["1d0530c0-65d1-4db0-856b-dc29d8260a09"],
    )
    code_repository_name: str | None = Field(
        ...,
        description="Read-only name of the associated CodeRepository, or null for an unscoped run.",
        examples=["market-data-service"],
    )
    code_repository_branch_uid: str | None = Field(
        ...,
        description="Read-only public UID of the associated CodeRepositoryBranch, or null for an unscoped run.",
        examples=["5a28020a-0f1b-47ee-aab8-334286234bea"],
    )
    code_repository_branch_name: str | None = Field(
        ...,
        description="Read-only repository branch name associated with the run, or null for an unscoped run.",
        examples=["main"],
    )
    organization_environment_uid: str = Field(
        ...,
        description=(
            "Read-only public UID of the Organization Environment resolved from the "
            "JobRun's owning CodeRepositoryBranch."
        ),
        examples=["58218213-5e4e-43de-a5bd-6757f4e1c8f6"],
    )
    observability: ObservabilityLinks | None = Field(
        default=None,
        description="Backend-owned application log and resource-usage capabilities.",
    )

    execution_start: datetime.datetime | None = Field(
        default=None,
        description="The timestamp when execution started.",
        examples=["2026-03-14T09:12:00Z"],
    )
    execution_end: datetime.datetime | None = Field(
        default=None,
        description="The timestamp when execution finished.",
        examples=["2026-03-14T09:47:32Z"],
    )

    response_status: str | None = Field(
        default=None,
        description="The response status returned by the backend or execution system.",
        examples=["success"],
    )
    response_error: str | None = Field(
        default=None,
        description="Error text captured by the backend or execution system, when available.",
        examples=["Container exited with code 1"],
    )
    status: str | None = Field(
        default=None,
        description="The current lifecycle status of the job run.",
        examples=["completed"],
    )

    cpu_usage: float | None = Field(
        default=None,
        description="Observed CPU usage for the job run.",
        examples=[1.37],
    )
    memory_usage: float | None = Field(
        default=None,
        description="Observed memory usage for the job run.",
        examples=[2.84],
    )

    cpu_request: str | None = Field(
        default=None,
        description="The CPU request applied to this job run.",
        examples=["1"],
    )
    cpu_limit: str | None = Field(
        default=None,
        description="The CPU limit applied to this job run.",
        examples=["2"],
    )
    memory_request: str | None = Field(
        default=None,
        description="The memory request applied to this job run.",
        examples=["4Gi"],
    )
    memory_limit: str | None = Field(
        default=None,
        description="The memory limit applied to this job run.",
        examples=["8Gi"],
    )
    gpu_request: str | None = Field(
        default=None,
        description="Number of GPUs requested for this job run.",
        examples=["1"],
    )
    gpu_type: str | None = Field(
        default=None,
        description="GPU type requested for this job run.",
        examples=["nvidia-l4"],
    )

    triggered_by: str | None = Field(
        default=None,
        description="A string describing what or who triggered this run.",
        examples=["user"],
    )
    triggered_by_id: int | None = Field(
        default=None,
        description="The ID of the object or user that triggered this run.",
        examples=[7],
    )

    commit_hash: str | None = Field(
        default=None,
        description="The commit hash associated with the code version used for this run.",
        examples=["a1b2c3d4e5f6g7h8i9j0"],
    )
    runtime_image_uid: str | None = Field(
        ...,
        description=(
            "Public UID of the immutable image snapshot executed by this run. "
            "Null for a run the backend has not resolved an image for."
        ),
        examples=["6cfdb152-923e-45b9-a150-c4541c68b0d1", None],
    )
    runtime_image_digest: str | None = Field(
        ...,
        description=(
            "Immutable digest of the image snapshot executed by this run. Null "
            "for a run the backend has not resolved an image for."
        ),
        examples=["sha256:" + "a" * 64, None],
    )

    command_args: list[str] = Field(
        default_factory=list,
        description="Per-run command arguments requested for this job run.",
        examples=[["sync", "--from", "2026-04-01"]],
    )

    def job_run_status(
        self,
        *,
        status: str | None = None,
        git_hash: str | None = None,
        timeout: int | None = None,
    ) -> dict[str, Any]:
        """
        Update the backend job-run status detail action for this run.

        This hits:
            POST /job-runs/{uid}/status/

        ``status`` and ``git_hash`` are sent in the JSON body; one left out, or
        ``None``, is not sent.
        """
        job_run_uid = self._public_detail_reference()
        url = f"{self.get_object_url()}/{job_run_uid}/status/"
        s = self.build_session()
        body: dict[str, Any] = {}
        if status is not None:
            body["status"] = status
        if git_hash is not None:
            body["git_hash"] = git_hash

        r = make_request(
            s=s,
            loaders=self.LOADERS,
            r_type="POST",
            url=url,
            payload={"json": body},
            time_out=timeout,
        )

        if r.status_code != 200:
            raise_for_response(r)

        return r.json()

    def abort(self, *, timeout: int | float | None = None) -> dict[str, Any]:
        """Stop this run. The same call as :meth:`abort_by_uid` with this run's UID."""
        return type(self).abort_by_uid(self._public_detail_reference(), timeout=timeout)

    @classmethod
    def abort_by_uid(
        cls,
        uid: str | UUID,
        *,
        timeout: int | float | None = None,
    ) -> dict[str, Any]:
        """Stop a run that has not finished, by its UID, without reading it first.

        Sends ``POST /job-runs/{uid}/abort-run/`` with no body, as the session's
        own credential. The platform deletes the run's Kubernetes Job, so its
        process gets ``SIGTERM`` and 30 seconds before it is killed, and records
        the run ``ABORTED``. The call returns once the platform has done that; it
        does not wait for the process to exit.

        Returns the platform's answer, with ``message``, ``job_run_uid`` and
        ``status``. ``status`` is ``"ABORTED"`` when this call stopped the run.
        A run that had already finished, or finishes while the abort runs, keeps
        its status (``SUCCEEDED``, ``FAILED`` or ``ABORTED``) and is answered
        the same way, without raising.

        Stopping a run needs the ``jobs.abort`` action on its Job, which the
        policies ``runner``, ``sized_runner``, ``editor`` and ``owner`` hold and
        ``viewer`` does not.

        Raises:
            JobRunAbortFailedError: the platform could not stop the run (``503``
                ``job_run_abort_failed``). Nothing was recorded and the run keeps
                its status; call again.
            PermissionDeniedError: the caller sees the run but lacks
                ``jobs.abort`` (``403`` ``missing_action``).
            NotFoundError: the caller does not see the run (``404``); it is a
                ``DoesNotExist``.

        ``timeout`` is the timeout of this HTTP request in seconds. The SDK sends
        the request once and does not retry it.
        """
        job_run_uid = cls._coerce_filter_uid(uid, field_name="uid")
        r = make_request(
            s=cls.build_session(),
            loaders=cls.LOADERS,
            r_type="POST",
            url=f"{cls.get_object_url()}/{job_run_uid}/abort-run/",
            payload={},
            time_out=timeout,
        )
        if r.status_code == 200:
            return r.json()
        if r.status_code == 503:
            try:
                answer = r.json()
            except ValueError:
                answer = None
            if isinstance(answer, dict) and answer.get("code") == JOB_RUN_ABORT_FAILED:
                raise JobRunAbortFailedError(
                    f"Job run {job_run_uid} could not be stopped and was not aborted. "
                    "It keeps its status; call abort again.",
                    job_run_uid=job_run_uid,
                    response=r,
                    payload=answer,
                )
        raise_for_response(r)
        raise ServerError(f"Unexpected answer {r.status_code} to abort-run", response=r)


class CodeRepositoryResource(CurrentCodeRepositoryBranchCollectionMixin, BaseObjectOrm, BasePydanticModel):
    SEARCH_FIELDS: ClassVar[list[str]] = [
        "code_repository_branch_uid",
        "uid",
        "repo_commit_sha",
        "resource_type",
    ]
    FILTERSET_FIELDS: ClassVar[dict[str, list[str]]] = {
        "code_repository_branch_uid": ["exact"],
        "uid": ["in", "exact"],
        "repo_commit_sha": ["exact"],
        "resource_type": ["exact"],
    }
    FILTER_VALUE_NORMALIZERS: ClassVar[dict[str, str]] = {
        "code_repository_branch_uid": "uid",
        "uid": "uid",
    }
    CODE_REPOSITORY_BRANCH_FILTER_FIELD: ClassVar[str] = "code_repository_branch_uid"

    uid: str | None = Field(
        None,
        title="CodeRepository Resource UID",
        description="Public UID of the CodeRepository resource.",
        examples=["857bec7b-dd77-4272-aecd-13fc2138eacc"],
    )
    code_repository_branch_uid: str | None = Field(
        None,
        title="CodeRepositoryBranch UID",
        description="Public UID of the CodeRepositoryBranch this resource belongs to.",
        examples=["5a28020a-0f1b-47ee-aab8-334286234bea"],
    )
    name: str | None = Field(
        None,
        title="Resource Name",
        description="Display name of the resource discovered in the CodeRepository checkout.",
        examples=["main.py"],
    )
    resource_type: (
        Literal[
            "configuration",
            "notebook",
            "script",
            "agent",
            "fastapi",
            "code_repository_agent_card",
            "markdown",
        ]
        | None
    ) = Field(
        None,
        title="Resource Type",
        description=(
            "Canonical backend discriminator for the discovered CodeRepository resource. "
            "Allowed values are `configuration`, `notebook`, `script`, `agent`, "
            "`fastapi`, `code_repository_agent_card`, and `markdown`."
        ),
        examples=[
            "configuration",
            "notebook",
            "script",
            "agent",
            "fastapi",
            "code_repository_agent_card",
            "markdown",
        ],
    )
    code: str | None = Field(
        None,
        title="Code",
        description="Raw file contents of the resource, when available.",
        examples=["print('hello world')"],
    )
    path: str | None = Field(
        None,
        title="Path",
        description="Repository path where the resource was discovered.",
        examples=["api/pricing/main.py"],
    )
    filesize: int | None = Field(
        None,
        title="File Size",
        description="Size of the resource file in bytes.",
        examples=[2048],
    )
    last_modified: datetime.datetime | None = Field(
        None,
        title="Last Modified",
        description="Timestamp of the last known modification to the resource.",
        examples=["2026-03-15T10:30:00Z"],
    )
    created_at: datetime.datetime | None = Field(
        None,
        title="Created At",
        description="Timestamp when the CodeRepository resource record was created.",
        examples=["2026-03-14T09:00:00Z"],
    )
    updated_at: datetime.datetime | None = Field(
        None,
        title="Updated At",
        description="Timestamp when the CodeRepository resource record was last updated.",
        examples=["2026-03-15T11:45:00Z"],
    )
    repo_commit_sha: str | None = Field(
        None,
        title="Repository Commit SHA",
        description="Repository commit SHA associated with this discovered resource, if available.",
        examples=["a1b2c3d4e5f678901234567890abcdef12345678"],
    )


class ResourceReleaseKind(OpenStrEnum):
    """The backend's canonical release-kind vocabulary.

    Open (ADR 0033): a kind a later backend adds is read as sent, rather than
    failing the release that carries it and the listing that release is in.
    """

    AGENT = "agent"
    FAST_API = "fastapi"
    HARNESS_AGENT = "harness_agent"
    STATIC_SITE = "static_site"


class ResourceReleaseRuntimeRouting(BasePydanticModel):
    state: OpenValueSet[Literal["routable", "unavailable"]]
    active_revision_uid: str | None = None


class ResourceReleaseRuntimeNotice(BasePydanticModel):
    code: str
    severity: OpenValueSet[Literal["info", "warning", "error"]]
    title: str
    message: str


class ResourceReleaseRuntimeOperation(BasePydanticModel):
    uid: str
    status: OpenValueSet[Literal["queued", "running", "succeeded", "failed", "superseded"]]
    created_at: datetime.datetime
    started_at: datetime.datetime | None = None
    finished_at: datetime.datetime | None = None
    support_reference: str


class ResourceReleaseRuntimeAdmission(BasePydanticModel):
    state: OpenValueSet[Literal["ready", "waking", "unavailable"]]
    can_request: bool
    notice: ResourceReleaseRuntimeNotice | None = None
    operation: ResourceReleaseRuntimeOperation | None = None
    retry_after_ms: int | None = Field(default=None, ge=0)


class ResourceReleaseRuntimeReplicas(BasePydanticModel):
    desired: int | None = Field(default=None, ge=0)
    actual: int | None = Field(default=None, ge=0)


class ResourceReleaseRuntimeWake(BasePydanticModel):
    operation_uid: str
    state: OpenValueSet[
        Literal[
            "requested", "in_progress", "serving", "failed", "expired", "superseded"
        ]
    ]
    requested_at: datetime.datetime
    deadline_at: datetime.datetime


class ResourceReleaseRuntimePresence(BasePydanticModel):
    phase: OpenValueSet[
        Literal[
            "not_deployed",
            "idle",
            "observing",
            "provisioning",
            "pulling_image",
            "starting",
            "serving",
            "redeploying",
            "failed",
        ]
    ]
    replicas: ResourceReleaseRuntimeReplicas
    detail: str
    observed_at: datetime.datetime | None = None
    wake: ResourceReleaseRuntimeWake | None = None


class ResourceReleaseScaling(BasePydanticModel):
    """How a release scales, as the platform states it (ADR 0041).

    Every field is ``None`` when the platform does not state it.
    """

    min_instances: int | None = Field(
        default=None, ge=0, description="Replicas kept when idle. 0 scales to zero."
    )
    idle_timeout_seconds: float | None = Field(
        default=None, ge=0, description="How long the last replica stays after its last request."
    )
    expected_cold_start_seconds: float | None = Field(
        default=None, ge=0, description="The platform's measured time from wake to serving."
    )
    serving_since: datetime.datetime | None = Field(
        default=None, description="When the oldest current replica began serving."
    )


class ResourceReleaseRuntimeAccess(BasePydanticModel):
    # `access` holds the runtime's bearer token, so neither repr() nor a
    # validation error shows it.
    model_config = ConfigDict(hide_input_in_errors=True)

    resource_release_uid: str
    # The canonical vocabulary ResourceRelease.release_kind reads (#119): this
    # payload names a release kind, so it names it the same way.
    release_kind: ResourceReleaseKind
    routing: ResourceReleaseRuntimeRouting
    runtime_access: ResourceReleaseRuntimeAdmission
    runtime_presence: ResourceReleaseRuntimePresence
    scaling: ResourceReleaseScaling | None = None
    access: dict[str, Any] | None = Field(default=None, repr=False)


class ResourceReleaseMcpConnection(BasePydanticModel):
    """How to connect to the MCP endpoint of a FastAPI release's active revision."""

    url: str = Field(
        ...,
        description="Public MCP endpoint: the release URL plus `/mcp`.",
        examples=["https://prices.example.test/mcp"],
    )
    transport: OpenValueSet[Literal["streamable-http"]] = Field(
        ...,
        description=(
            "MCP transport of the endpoint. A value this SDK does not declare is kept "
            "but is not a transport to connect with."
        ),
        examples=["streamable-http"],
    )
    resource_metadata_url: str | None = Field(
        None,
        description="OAuth protected-resource metadata URL the endpoint's challenge points to.",
    )
    organization_environment_uid: str | None = Field(
        None, description="Public UID of the connection's Organization Environment."
    )
    active_revision_uid: str | None = Field(
        None, description="Public UID of the revision that advertises the endpoint."
    )


class ResourceRelease(
    CurrentCodeRepositoryBranchCollectionMixin,
    EnvironmentLogSearchMixin,
    OwnerLogMixin,
    OwnerResourceUsageMixin,
    AccessManagedObjectMixin,
    BaseObjectOrm,
    BasePydanticModel,
):
    """Discover deployment releases by public UID or exact name.

    ``filter(name=...)`` and ``get(name=...)`` retain the current
    CodeRepositoryBranch context. Names can repeat across branches and release
    kinds; filtered ``get`` requires exactly one match.

    For a shared deployment owned by another repository, use the existing
    ``filter_admin(name=..., code_repository_branch_uid=..., release_kind=...)``
    path with its owning branch UID. This explicit query scope does not expand
    server authorization. Retrieve the returned UID with ``get(pk=...)`` when
    full release details are needed.

    Who may use a release is decided by its policies: `viewer` sees its
    configuration, revisions and logs and calls it, its API, site or MCP
    endpoint; `user` sees it and calls it, without its logs; `editor` also
    changes its configuration (scaling, timeouts, CORS, public paths, MCP),
    activates static deployments, deletes it, manages what its workload can
    reach and sees who has access; `owner` also decides who has access. A call
    reaches the application as the caller, and the application decides what
    they may do in it. The release's creator holds `owner`, except the
    Organization's automation identity, which creates the releases of
    repository workflows. Organization admins hold every action, and only they
    turn on acting for the requester.

    A release also takes the policies of the branch that declares it: `reader`
    on the branch gives `viewer`, and `editor` or `owner` gives `editor`. A
    release that backs an Agent follows the Agent instead, and branch access
    does not reach it: the Agent's `viewer` and `operator` give `viewer`, its
    `editor` and `owner` give `editor`, and its `user` gives nothing. Such a
    release takes no policy of its own: attaching one raises `BadRequestError`
    with `code` `sharing_managed_by_owner`; give access on the Agent.

    The access methods (`get_access()`, `attach_policy()`, `detach_policy()` and
    the others) read and change the policies. They address the release by its
    UID alone and take no Environment; with a workload's runtime credentials
    they reach only the releases of that workload's Environment.

    See the SDK's Resource releases guide for supported filters and examples.
    """

    FILTERSET_FIELDS: ClassVar[dict[str, list[str]]] = {
        "uid": ["exact", "in"],
        "name": ["exact"],
        "code_repository_branch_uid": ["exact"],
        "resource__uid": ["exact", "in"],
        "related_job__uid": ["exact", "in"],
        "release_kind": ["exact", "in"],
        "mcp_available": ["exact"],
    }
    FILTER_VALUE_NORMALIZERS: ClassVar[dict[str, str]] = {
        "uid": "uid",
        "name": "str",
        "code_repository_branch_uid": "uid",
        "resource__uid": "uid",
        "related_job__uid": "uid",
        "release_kind": "str",
        "mcp_available": "bool",
    }

    @classmethod
    def search_logs(
        cls,
        *,
        organization_environment_uid: str | UUID,
        start_time: LogTime,
        end_time: LogTime,
        resource_release_uid: str | UUID | None = None,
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
            resource_release_uid=resource_release_uid,
            cursor=cursor,
            limit=limit,
            level=level,
            event=event,
            request_id=request_id,
            outcome=outcome,
            trace_id=trace_id,
            timeout=timeout,
        )

    def resolve_runtime_access(
        self,
        *,
        static_site_release_uid: str | UUID | None = None,
        timeout: int | float | tuple[float, float] | None = None,
        act_for_requester: bool = False,
    ) -> ResourceReleaseRuntimeAccess:
        """Ask the platform for the deployed runtime's current admission decision.

        ``act_for_requester=True`` asks for access for the person whose request
        the application is serving: it sends that request's caller assertion,
        to the platform only, and the token in ``access`` names the person as
        its requester. See ``request`` for when it may be used.
        """

        if self.uid is None:
            raise ValueError("ResourceRelease.uid is required to resolve runtime access")
        if act_for_requester and static_site_release_uid is not None:
            raise ValueError("act_for_requester cannot be combined with static_site_release_uid.")
        url = f"{self.get_detail_url()}resolve-runtime-access/"
        body = {}
        if static_site_release_uid is not None:
            body["static_site_release_uid"] = str(static_site_release_uid)
        payload = {"json": self.serialize_for_json(body)}
        if act_for_requester:
            payload["headers"] = _assertion_header(
                url, type(self).get_object_url(), option="act_for_requester=True"
            )
        response = make_request(
            s=self.build_session(),
            loaders=self.LOADERS,
            r_type="POST",
            url=url,
            payload=payload,
            time_out=timeout,
        )
        if response.status_code != 200:
            if act_for_requester and response.status_code == 403:
                refused = _response_code(response)
                if refused == "requester_binding_invalid":
                    raise ReleaseRequesterError(
                        f"The platform refused to give access to release {self.uid} for the "
                        "person this request serves (requester_binding_invalid). Nothing "
                        "was sent, and the call is not made as the application instead.",
                        resource_release_uid=str(self.uid),
                    )
            raise_for_response(response, payload={"json": payload["json"]})
        data = response.json()
        if not isinstance(data, dict):
            raise TypeError("ResourceRelease runtime access response must be a JSON object")
        return ResourceReleaseRuntimeAccess.model_validate(data)

    def wait_for_runtime_access(
        self,
        *,
        static_site_release_uid: str | UUID | None = None,
        wait_timeout_seconds: float = 600.0,
        timeout: int | float | tuple[float, float] | None = None,
        act_for_requester: bool = False,
    ) -> ResourceReleaseRuntimeAccess:
        """Wait until the platform admits requests to the deployed runtime.

        Asking also starts a release that is scaled to zero. It asks again
        while the platform's answer carries ``retry_after_ms``, and after a
        failed ask. Raises ``ReleaseReadinessTimeoutError`` (a
        ``TimeoutError``) when ``wait_timeout_seconds`` ends first, and
        ``ReleaseUnavailableError`` (a ``RuntimeError``) when the platform
        answers that it cannot take requests and gives no retry hint;
        ``ReleaseNotDeployedError``, a subclass, when the release has no active
        revision. ``act_for_requester=True`` waits for access for the request's
        person, as ``resolve_runtime_access`` asks for it; the wait also ends
        with ``ReleaseRequesterError`` when the person's assertion expires
        first. To send a request, use ``request``, which waits by itself.
        """

        if wait_timeout_seconds <= 0:
            raise ValueError("wait_timeout_seconds must be greater than 0")
        if act_for_requester and static_site_release_uid is not None:
            raise ValueError("act_for_requester cannot be combined with static_site_release_uid.")
        delegation = _Delegation.current() if act_for_requester else None
        access, _ = _wait_for_release(
            self,
            ready_timeout=wait_timeout_seconds,
            # A static site's access is its own, never the release's kept token.
            cache=release_runtime_cache if static_site_release_uid is None else None,
            resolve=lambda seconds: self.resolve_runtime_access(
                static_site_release_uid=static_site_release_uid,
                timeout=seconds if timeout is None else timeout,
                **({"act_for_requester": True} if act_for_requester else {}),
            ),
            # A person's token is never the release's kept access (#272).
            keep_grant=delegation is None,
            expires_at=delegation.expires_at if delegation is not None else None,
        )
        return access

    @classmethod
    def by_uid(cls, uid: str | UUID) -> ResourceRelease:
        """A handle to call a release by its UID, without asking the platform for it.

        Only ``uid`` is set: use it for ``request``, ``arequest``,
        ``runtime_status`` and the runtime access methods. Use ``get(pk=...)``
        to read the release's details.
        """
        if uid in (None, ""):
            raise ValueError("A release UID is required")
        return cls.model_construct(uid=str(uid))

    def request(
        self,
        method: str,
        path: str,
        *,
        timeout: float | tuple[float, float],
        ready_timeout: float | None = None,
        idempotent: bool = False,
        stream: bool = False,
        expected_rpc_url: str | None = None,
        headers: dict[str, str] | None = None,
        act_for_requester: bool = False,
        **kwargs: Any,
    ) -> requests.Response:
        """Send one HTTP request to this release's application (ADR 0041).

        The release may be scaled to zero. The call first makes sure it is
        ready, asking the platform, which also starts it, unless this process
        knows it is warm. Only then is the request sent, so ``timeout`` measures
        the application's own work and never its start. ``timeout`` is a total
        in seconds, or a ``(connect, read)`` tuple.

        ``ready_timeout`` limits the wait for a starting release. By default it
        is twice the start time the platform expects, at least 30 seconds, or
        ``MAINSEQUENCE_RELEASE_READY_TIMEOUT_SECONDS`` (300) when the platform
        states none.

        The request is sent once. ``idempotent=True`` allows one more send, and
        only when the first timed out while the release was starting. Pass it
        only for a call that is safe to repeat.

        Inside a request handled by an application with
        ``install_request_identity``, the time the handler's own caller will
        still wait bounds both limits, and what remains is sent on.

        ``act_for_requester=True`` makes the call for the person whose request
        the handler serves: the platform gives a token that names this
        application as the caller and the person as the requester, and the
        called release sees the person in ``User.get_requester()``. The token
        is kept for this request only, never for the process. It raises
        ``RequestIdentityError`` before any platform call outside an
        authenticated request, in local mode or on a WebSocket, and in a
        requester-bound request; ``ReleaseRequesterError`` when the platform
        refuses (for example when the caller is a workload, not a person) or
        the person's assertion, at most 300 seconds old, expires. It never
        falls back to the application's own access. Use it on routes people
        call, not for background work.

        With ``stream=True``, use the response as a context manager and read
        chunks with ``iter_content()``. The original timeout includes the body.
        After headers reach the caller a read failure never replays the request.
        A caller that pins its deployment can pass ``expected_rpc_url`` to
        reject a changed address before sending (ADR 0044).

        ``kwargs`` go to ``requests`` (``json``, ``params``, ``data``, …). The
        response is returned whatever its status. Raises
        ``ReleaseReadinessTimeoutError``, ``ReleaseUnavailableError``,
        ``ReleaseDeadlineTooShortError``, ``ReleaseColdStartTimeoutError`` or
        ``ReleaseRequestTimeoutError``, all ``ReleaseCallError``.
        """
        return _request_release(
            self,
            method,
            path,
            timeout=timeout,
            ready_timeout=ready_timeout,
            idempotent=idempotent,
            stream=stream,
            expected_rpc_url=expected_rpc_url,
            headers=headers,
            act_for_requester=act_for_requester,
            **kwargs,
        )

    async def arequest(self, method: str, path: str, **kwargs: Any) -> requests.Response:
        """``request`` for asynchronous code: it runs on a worker thread."""
        return await asyncio.to_thread(self.request, method, path, **kwargs)

    def call(
        self,
        method: str,
        path: str,
        *,
        timeout: float,
        ready_timeout: float | None = None,
        act_for_requester: bool = False,
    ) -> ReleaseCall:
        """Prepare one request that your own HTTP client sends to this release.

        For a client library that keeps its own ``requests`` or ``httpx``
        client, for its connection pool, its streaming or its test seams.
        The block does around your send what ``request`` does around its own:
        it reuses the access this process keeps while the release is warm,
        or waits while it starts; it bounds ``timeout`` (seconds) by the time
        the current request's caller will still wait and passes that on; it
        makes the call a span in the caller's trace; and it records the
        answer for ``runtime_status`` and later calls::

            with release.call("GET", "/v1/prices", timeout=30) as call:
                response = client.get(call.url, headers=call.headers, timeout=call.timeout)
                call.record(response)

        ``async with`` works the same way. Entering raises what ``request``
        raises before it sends: ``ReleaseReadinessTimeoutError``,
        ``ReleaseUnavailableError`` or ``ReleaseDeadlineTooShortError``. What
        the send raises is your client's own exception. Use ``request`` when
        you need no client of your own: it also resends after a refused token
        and tells a timeout held by a start from a slow application.

        ``act_for_requester=True`` prepares the send for the request's person,
        as ``request`` does.
        """
        return ReleaseCall(
            self,
            method,
            path,
            timeout=timeout,
            ready_timeout=ready_timeout,
            act_for_requester=act_for_requester,
        )

    def runtime_status(self) -> ReleaseRuntimeStatus:
        """What this process knows about the release's runtime, without asking the platform.

        Read it to decide something from the release's state, such as showing
        "starting". It never starts the release.
        """
        if self.uid is None:
            raise ValueError("ResourceRelease.uid is required to read its runtime status")
        return release_runtime_cache.status(str(self.uid))


    uid: str | None = Field(
        None,
        title="Resource Release UID",
        description="Public UID of the resource release.",
        examples=["0ce33c15-e3b1-4677-a66e-70460b89198f"],
    )
    code_repository_branch_uid: str | None = Field(
        None,
        title="CodeRepositoryBranch UID",
        description="Public UID of the CodeRepositoryBranch that owns this release.",
        examples=["9d81d63f-b8c9-404d-9f1a-5f2ad29dbf16"],
    )
    name: str | None = Field(
        None,
        title="Name",
        description="Display name of the release. Present on collection rows.",
        examples=["Competition Analysis"],
    )
    resource_uid: str | None = Field(
        None,
        title="Resource UID",
        description="Public UID of the primary CodeRepository resource for this release.",
        examples=["857bec7b-dd77-4272-aecd-13fc2138eacc"],
    )
    readme_resource_uid: str | None = Field(
        None,
        title="README Resource UID",
        description="Public UID of the optional README/supporting CodeRepository resource.",
        examples=["b50b17b4-9a47-4b0e-b75a-b65fbdf81b0d"],
    )
    related_job_uid: str | None = Field(
        None,
        title="Related Job UID",
        description="Public UID of the job associated with this resource release.",
        examples=["7d0ab07c-d1c0-4b7f-9c69-3c1a41c0a4da"],
    )
    workload_user_uid: str | None = Field(
        None,
        title="Workload User UID",
        description=(
            "Read-only UID of the workload identity, the User this release runs as. "
            "Pass it to `User.get_by_uid` and as the `principal_uid` of "
            "`attach_policy()`. None when the release has no workload identity, for "
            "example a static-site release."
        ),
        examples=["88888888-8888-4888-8888-888888888888"],
    )
    mcp_enabled: bool = Field(
        False,
        title="MCP Enabled",
        description=(
            "Desired MCP capability of a FastAPI release, applied by its next successful "
            "deployment. False when the response does not carry it."
        ),
        examples=[True],
    )
    mcp_connection: ResourceReleaseMcpConnection | None = Field(
        None,
        title="MCP Connection",
        description=(
            "MCP endpoint of the active MCP-enabled revision; None when no active revision "
            "advertises one. An advertised capability, not a health check."
        ),
    )
    observability: ObservabilityLinks | None = Field(
        default=None,
        description="Backend-owned runtime observability and related-history capabilities.",
    )
    release_kind: ResourceReleaseKind = Field(
        ...,
        title="Release Kind",
        description="Type of resource release.",
        examples=["fastapi"],
    )
    cpu_request: str | None = Field(
        None,
        title="CPU Request",
        description="Requested CPU for the release. Accepts decimal vCPU values or Kubernetes quantities such as 500m.",
        examples=["500m", "1"],
    )
    memory_request: str | None = Field(
        None,
        title="Memory Request",
        description="Requested memory for the release. Accepts decimal GiB values or Kubernetes quantities such as 1Gi.",
        examples=["1Gi", "2Gi"],
    )
    gpu_request: str | None = Field(
        None,
        title="GPU Request",
        description="Requested GPU count, stored as a string.",
        examples=["1", None],
    )
    gpu_type: str | None = Field(
        None,
        title="GPU Type",
        description="GPU accelerator type.",
        examples=["nvidia-tesla-t4", None],
    )
    spot: bool = Field(
        default=False,
        title="Spot",
        description=(
            "Always false. Spot capacity is not offered, and the API refuses "
            "`spot: true`."
        ),
        examples=[False],
    )
    automatic_deployment: bool = Field(
        default=False,
        title="Automatic Deployment",
        description=(
            "Read-only. Whether repository pushes rotate this release to the pushed "
            "commit. It is set in the repository's `.mainsequence/workflows/*.yaml`; "
            "a release update does not accept it."
        ),
        examples=[False, True],
    )
    automatic_redeployment_policy: AutomaticRedeploymentPolicy | None = Field(
        default=None,
        title="Automatic Redeployment Policy",
        description=(
            "Read-only tag matching policy and its current immutable revision, set "
            "by `tag_regex` in the repository's workflow file."
        ),
    )
    COLLECTION_CREATE_SUPPORTED: ClassVar[bool] = False

    revision_retention_count: PositiveInt = Field(
        default=3,
        title="Revision Retention Count",
        description=(
            "Number of immutable release revisions retained by the platform. "
            "This positive release setting can be supplied in a workflow or patch."
        ),
        examples=[3],
    )
    active_revision: str | None = Field(
        default=None,
        title="Active Revision UID",
        description=(
            "Public UID of the ready immutable revision currently serving behind "
            "the stable release URL."
        ),
        examples=["19128ab6-d72f-460c-8525-d758fa92676a", None],
    )
    desired_revision: str | None = Field(
        default=None,
        title="Desired Revision UID",
        description=(
            "Public UID of the accepted immutable revision currently being "
            "materialized. It may differ from the active revision during deployment."
        ),
        examples=["2a9370a7-c07f-439c-bcd9-629e3e916699", None],
    )
    cors_allowed_origins: list[str] | None = Field(
        default=None,
        title="CORS Allowed Origins",
        description=(
            "Browser origins allowed to call a FastAPI release. The backend omits "
            "this field for other release kinds."
        ),
        examples=[["https://app.example.com", "https://*.site-dev.main-sequence.app"]],
    )


    @staticmethod
    def _normalize_revision_retention_count(value: int) -> int:
        if isinstance(value, bool) or not isinstance(value, int) or value < 1:
            raise ValueError("revision_retention_count must be a positive integer.")
        return value

    @classmethod
    def patch_by_uid(cls, uid: str, *args, _into=None, **kwargs):
        if "revision_retention_count" in kwargs:
            kwargs["revision_retention_count"] = cls._normalize_revision_retention_count(
                kwargs["revision_retention_count"]
            )
        return super().patch_by_uid(uid, *args, _into=_into, **kwargs)



class DeploymentRunTarget(BaseModel):
    uid: str | None = None
    name: str = ""
    kind: str = ""


class DeploymentRunLogReference(BaseModel):
    state: str
    url: str
    retention_expires_at: datetime.datetime | None = None


class DeploymentRunError(BaseModel):
    code: str = ""
    detail: str = ""


class DeploymentRunStep(BaseModel):
    uid: str
    sequence: PositiveInt
    key: str
    name: str = ""
    kind: OpenValueSet[
        Literal[
            "source",
            "image_build",
            "validation",
            "runtime_deploy",
            "runtime_readiness",
            "publish",
            "cleanup",
            "orchestration",
        ]
    ]
    required: bool = True
    state: OpenValueSet[
        Literal[
            "pending",
            "running",
            "succeeded",
            "failed",
            "cancelled",
            "skipped",
            "blocked",
            "superseded",
        ]
    ]
    outcome: str = ""
    artifact_context: dict[str, Any] = Field(default_factory=dict)
    started_at: datetime.datetime | None = None
    finished_at: datetime.datetime | None = None
    error: DeploymentRunError | None = None


class DeploymentRunPipeline(BaseModel):
    key: str
    version: PositiveInt
    current_step_key: str | None = None
    steps: list[DeploymentRunStep] = Field(default_factory=list)


class DeploymentRunBillingComponents(BasePydanticModel):
    image_build: Decimal | None = Field(max_digits=18, decimal_places=6)
    image_registry_storage: Decimal | None = Field(max_digits=18, decimal_places=6)
    image_registry_service: Decimal | None = Field(max_digits=18, decimal_places=6)


DeploymentRunPricingState = OpenValueSet[
    Literal[
        "priced",
        "partial",
        "pending",
        "unavailable",
        "failed",
    ]
]


class DeploymentRunBilling(BasePydanticModel):
    scope: Literal["image_lifecycle"]
    total_cost: Decimal | None = Field(max_digits=18, decimal_places=6)
    currency: str = Field(min_length=1)
    pricing_state: DeploymentRunPricingState
    components: DeploymentRunBillingComponents
    priced_rows: int = Field(ge=0)
    unpriced_rows: int = Field(ge=0)
    reused_image_count: int = Field(ge=0)


class DeploymentRunRuntimeBilling(BasePydanticModel):
    scope: Literal["knative_runtime"]
    total_cost: Decimal | None = Field(max_digits=18, decimal_places=6)
    currency: str = Field(min_length=1)
    pricing_state: DeploymentRunPricingState
    priced_rows: int = Field(ge=0)
    unpriced_rows: int = Field(ge=0)
    is_complete: bool


class DeploymentRunCostSummary(BasePydanticModel):
    total_cost: Decimal | None = Field(max_digits=18, decimal_places=6)
    currency: str = Field(min_length=1)
    is_complete: bool


class DeploymentRunLogEntry(BaseModel):
    sequence: int
    timestamp: datetime.datetime | None = None
    step_uid: str | None = None
    source: str
    stream: OpenValueSet[Literal["stdout", "stderr"]]
    level: OpenValueSet[Literal["debug", "info", "warning", "error"]]
    text: str = ""


class DeploymentRunLogSource(BaseModel):
    source: str
    state: OpenValueSet[Literal["pending", "available", "partial", "expired", "unavailable"]]


class DeploymentRunLogPage(BaseModel):
    run_uid: str
    start_time: datetime.datetime | None = None
    end_time: datetime.datetime | None = None
    entries: list[DeploymentRunLogEntry] = Field(default_factory=list)
    sources: list[DeploymentRunLogSource] = Field(default_factory=list)
    next_cursor: str | None = None
    complete: bool
    retention_expires_at: datetime.datetime | None = None


class DeploymentRun(
    CurrentCodeRepositoryBranchCollectionMixin,
    EnvironmentLogSearchMixin,
    BaseObjectOrm,
    BasePydanticModel,
):
    ENDPOINT: ClassVar[str] = "deployment-runs"
    FILTERSET_FIELDS: ClassVar[dict[str, list[str]]] = {
        "code_repository_branch_uid": ["exact", "in"],
        "target_type": ["exact", "in"],
        "target_uid": ["exact", "in"],
        "target_kind": ["exact", "in"],
        "operation": ["exact", "in"],
        "state": ["exact", "in"],
        "source": ["exact", "in"],
        "commit_sha": ["exact", "in"],
        "changed_after": ["exact"],
    }
    FILTER_VALUE_NORMALIZERS: ClassVar[dict[str, str]] = {
        "code_repository_branch_uid": "uid",
        "target_type": "str",
        "target_uid": "uid",
        "target_kind": "str",
        "operation": "str",
        "state": "str",
        "source": "str",
        "commit_sha": "str",
        "changed_after": "str",
    }
    READ_QUERY_PARAMS: ClassVar[dict[str, str]] = {
        "created_after": "str",
        "created_before": "str",
        "ordering": "str",
        "search": "str",
    }

    @classmethod
    def search_logs(
        cls,
        *,
        organization_environment_uid: str | UUID,
        start_time: LogTime,
        end_time: LogTime,
        deployment_run_uid: str | UUID | None = None,
        target_type: Literal[
            "job",
            "code_repository_executor",
            "user_orchestrator",
            "resource_release",
            "static_site",
            "code_repository_image",
        ]
        | None = None,
        target_uid: str | UUID | None = None,
        step_uid: str | UUID | None = None,
        source: Literal[
            "orchestrator",
            "code_repository_image_build",
            "static_site_build",
        ]
        | None = None,
        cursor: str | None = None,
        limit: int | None = None,
        level: PublicLogLevel | None = None,
        event: str | None = None,
        timeout: int | float | tuple[float, float] | None = None,
    ) -> EnvironmentLogSearchPage:
        return cls._search_environment_logs(
            organization_environment_uid=organization_environment_uid,
            start_time=start_time,
            end_time=end_time,
            deployment_run_uid=deployment_run_uid,
            target_type=target_type,
            target_uid=target_uid,
            step_uid=step_uid,
            source=source,
            cursor=cursor,
            limit=limit,
            level=level,
            event=event,
            timeout=timeout,
        )

    uid: str
    target_type: str
    target: DeploymentRunTarget
    code_repository_branch_uid: str | None = None
    operation: str
    source: str
    commit_sha: str = ""
    configuration_revision: int | None = None
    state: str
    outcome: str = ""
    pipeline: DeploymentRunPipeline
    created_at: datetime.datetime
    started_at: datetime.datetime | None = None
    finished_at: datetime.datetime | None = None
    revision_context: dict[str, Any] = Field(default_factory=dict)
    trigger_context: dict[str, Any] = Field(default_factory=dict)
    artifact_context: dict[str, Any] = Field(default_factory=dict)
    cleanup_context: dict[str, Any] = Field(default_factory=dict)
    result: dict[str, Any] = Field(default_factory=dict)
    builder_image: str = ""
    builder_runtime: str = ""
    logs: DeploymentRunLogReference
    error: DeploymentRunError | None = None
    billing: DeploymentRunBilling
    runtime_billing: DeploymentRunRuntimeBilling
    cost_summary: DeploymentRunCostSummary

    def get_logs(
        self,
        *,
        organization_environment_uid: str | UUID | None = None,
        start_time: LogTime | None = None,
        end_time: LogTime | None = None,
        cursor: str | None = None,
        limit: int | None = None,
        step_uid: str | UUID | None = None,
        source: Literal[
            "orchestrator",
            "code_repository_image_build",
            "static_site_build",
        ]
        | None = None,
        level: PublicLogLevel | None = None,
        event: str | None = None,
        timeout: int | float | tuple[float, float] | None = None,
    ) -> DeploymentRunLogPage:
        params = {
            key: value
            for key, value in {
                "cursor": cursor,
                "limit": limit,
                "start_time": (
                    start_time.isoformat()
                    if isinstance(start_time, datetime.datetime)
                    else start_time
                ),
                "end_time": (
                    end_time.isoformat() if isinstance(end_time, datetime.datetime) else end_time
                ),
                "step_uid": str(step_uid) if step_uid is not None else None,
                "source": source,
                "level": level,
                "event": event,
                "organization_environment_uid": (
                    str(organization_environment_uid)
                    if organization_environment_uid is not None
                    else None
                ),
            }.items()
            if value is not None
        }
        response = make_request(
            s=self.build_session(),
            loaders=self.LOADERS,
            r_type="GET",
            url=f"{self.get_object_url()}/{self._public_detail_reference()}/logs/",
            payload={"params": params},
            time_out=timeout,
        )
        raise_for_response(response, payload={"params": params})
        return DeploymentRunLogPage(**response.json())
