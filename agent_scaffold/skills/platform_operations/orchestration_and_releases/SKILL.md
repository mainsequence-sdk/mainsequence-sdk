---
name: mainsequence-orchestration-and-releases
description: Use this skill for Main Sequence jobs, schedules, backend-managed code-repository workflow files, code repository images, run inspection, owner-scoped runtime logs and traces, resources, releases, and operational Artifacts. It does not own TimeIndexTableUpdater behavior, MetaTable schemas, API contracts, application UI design, or RBAC policy.
---

# Main Sequence Orchestration And Releases

## Overview

Use this skill when the task is about getting CodeRepository code to run on the platform in a controlled and verifiable way.

This skill is for:

- jobs
- schedules
- images
- code repository resources
- releases
- operational logs and run inspection
- Artifacts as job inputs or outputs

## This Skill Can Do

- author and validate Job, FastAPI, and Static Site workflow declarations
- inspect exact CodeRepository images, Jobs, ResourceReleases, and deployment runs
- run an existing Job manually and inspect logs
- update supported properties on an existing Job or release
- reason about automatic deployment and repository-event image promotion
- review Artifact-based workflows in operational pipelines

## This Skill Must Not Claim

This skill must not claim ownership of:

- domain-package data production and schema semantics
- Command Center FastAPI wire contracts
- RBAC or access policies
- application UI implementation details

## Route Adjacent Work

- MetaTables, table updates, and table schemas: use the installed `metatables`
  package skills and documentation
- Command Center FastAPI provider implementation and contract validation:
  `.agents/skills/mainsequence/application_surfaces/api_surfaces/SKILL.md`
- RBAC and access policies:
  `.agents/skills/mainsequence/platform_operations/access_control_and_sharing/SKILL.md`
- HTTP calls from one release to another, their timeouts and cold starts, and
  a client library's own calls to a release and their traces:
  `.agents/skills/mainsequence/application_surfaces/release_calls/SKILL.md`

## Read First

1. Repository instructions, including `AGENTS.md` when present.
2. <https://mainsequence-sdk.github.io/mainsequence-sdk/knowledge/infrastructure/scheduling_jobs/>
3. <https://mainsequence-sdk.github.io/mainsequence-sdk/knowledge/infrastructure/artifacts/>
4. <https://mainsequence-sdk.github.io/mainsequence-sdk/knowledge/infrastructure/owner_observability/> when inspecting logs or resource usage

If the task touches deployed FastAPI APIs, also use
`.agents/skills/mainsequence/application_surfaces/api_surfaces/SKILL.md` before
changing the operational workflow.

## Inputs This Skill Needs

Identify the repository source path or Job execution path, the product kind,
schedule and compute intent, and whether future qualifying repository events
should promote the target. For an existing target, obtain its public UID before
running or updating it. The repository workflow is the creation input; callers
do not select image, resource, Job, or release UIDs for creation.

## Required Decisions

1. Which repository workflow declaration owns the target?
2. Is the Job manual, interval, crontab, or one-off?
3. Should future exact repository events promote its image automatically?
4. Are Artifacts inputs or outputs of the run?
5. Which existing Job or release needs observation or an explicit operation?

## Build Rules

### 1. Shared recurring jobs should be treated as code

For shared recurring workflows, use direct `.yaml` or `.yml` children of
`.mainsequence/workflows/`. Do not create `scheduled_jobs.yaml`; it is not a
supported input.

The backend owns workflow parsing, validation, defaults, permissions, and
application. Retrieve the current template from
`GET /api/v1/code-repository-branches/{uid}/workflow-template/`, validate the proposed
`path` and `content` with
`POST /api/v1/code-repository-branches/{uid}/validate-workflow/`, then commit the file.
Do not reproduce the parser or construct an interpreted deployment payload in
the SDK or CodeRepository code.

Every file requires the backend-advertised `api_version`, a name, and resource
declarations. Use the current template for accepted fields and resource kinds.
A declaration owns its target. On the next push of the branch head, these
delete the target:

- removing the declaration or its file;
- a `scope` that excludes the branch's Environment.

Renaming a file or key deletes the old target and creates a new one, with new
UIDs and URLs. An invalid file deletes nothing. The branch's Harness Agent
stays while any workflow file declares a `harness_agent`, so moving its
declaration keeps the same Agent.

Do not hide important recurring schedules in ad hoc shell history or one-off manual commands.

### 2. Every Job requires one exact image

Django derives the initial image from the exact repository event when it
applies a `kind: job` workflow declaration. A later qualifying event may
promote another exact image under the Job's automatic deployment policy.
There is no dynamic, blank-image, branch-tip, or `latest` execution mode.
A caller does not create an image or Job by selecting a stored image UID.

### 3. Jobs must be verifiable after creation

Do not stop at creation.

Use the standard CLI execution loop when execution success matters:

- `mainsequence code-repository jobs list`
- `mainsequence code-repository jobs run <JOB_UID>`
- `mainsequence code-repository jobs run <JOB_UID> --arg=<ARG>` for repeatable
  manual per-run arguments, including values that start with `-`
- `mainsequence code-repository jobs run <JOB_UID> -- <ARG>...` for manual
  passthrough arguments
- `mainsequence code-repository jobs run <JOB_UID> --cpu-request <VCPU> --memory-request <GIB>`
  to size one manual run without changing the Job
- `mainsequence code-repository jobs runs list <JOB_UID>`
- `mainsequence code-repository jobs runs logs <JOB_RUN_UID> --max-wait-seconds 900`

The Python equivalent for one manual run is:

```python
job.run_job(
    command_args=[
        "--start-date",
        "2026-09-08T16:43:00Z",
        "--family",
        "jobs",
    ]
)
```

Treat each argument as one opaque argv string. Do not join arguments into a
shell command, and do not treat `command_args` as a replacement for the saved
Job entrypoint.

A manual run can name its own compute. It sizes that run only: the Job is not
changed, and its other runs keep the Job's values.

```python
run_payload = job.run_job(
    command_args=["--family", "jobs"],
    cpu_request="8",
    memory_request="52",
)
run = JobRun.get_by_uid(run_payload["job_run_uid"])
```

- The fields are `cpu_request`, `memory_request`, `gpu_request` and `gpu_type`;
  on the CLI, `--cpu-request`, `--memory-request`, `--gpu-request` and
  `--gpu-type`. One left out takes the Job's value.
- `cpu_request` is a decimal number of vCPU with at most two places, from 0.25
  to 30. `memory_request` is a decimal number of GiB, from 0.5 to 110, and from
  1 to 6.5 times the CPU. CPU and memory go together. `gpu_request` is 1 to 8
  and needs a `gpu_type` the Job's cluster offers.
- Write plain decimal numbers, not Kubernetes quantities such as `500m` or
  `1Gi`. The platform checks the values; the SDK does not. A refused set raises
  `BadRequestError` with the errors by field and starts no run.
- Naming any of the four needs the Job's `run_sized` action, which the policies
  `sized_runner`, `editor` and `owner` hold and `runner` does not. Without it
  the call raises `PermissionDeniedError` with code `missing_action`. Do not
  work around it by changing the Job; ask for `sized_runner`.
- The answer stays `message` and `job_run_uid`. Read the compute the run got
  from the `JobRun`: `cpu_request`, `memory_request`, `gpu_request`,
  `gpu_type`.
- `timeout` on `run_job()` and `--timeout` on the CLI are the HTTP request
  timeout, not a limit on the run.

Spot capacity is not offered: `spot` on a Job and on a release is always
false, and the platform refuses `spot: true`. Do not set it.

Stop a run with `JobRun.abort()`, or `JobRun.abort_by_uid(uid)` when only the
`job_run_uid` from `run_job()` is at hand:

```python
answer = JobRun.abort_by_uid(run_payload["job_run_uid"], timeout=5)
```

- The process gets `SIGTERM` and 30 seconds; the call does not wait for it to
  exit. The answer's `status` is `"ABORTED"` when the call stopped the run, or
  the run's own status when it had already finished. A finished run does not
  raise.
- `JobRunAbortFailedError` (a `ServerError`, `503` `job_run_abort_failed`)
  means the platform could not stop the run and recorded nothing. Call abort
  again; it is safe to repeat, and the SDK does not retry it.
- It needs `jobs.abort` on the run's Job (`runner`, `sized_runner`, `editor`,
  `owner`). Without it: `PermissionDeniedError` with `missing_action`.
- A run that starts runs of another Job, with `runner` on that Job from the
  workflow file, should stop them when it gets `SIGTERM`, within its own 30
  seconds.

Current support matrix:

| Invocation | Argument support |
| --- | --- |
| `Job.run_job(command_args=[...])` | Supported for that manual run |
| `mainsequence code-repository jobs run ... --arg/-- ...` | Supported for that manual run |
| `Job.scheduled_command_args` | Persisted list copied into future scheduler-created runs |
| `mainsequence code-repository jobs update --scheduled-arg ...` | Replaces the persisted list on an existing Job |
| `.mainsequence/workflows/*.yaml` Job declaration | Supports `scheduled_command_args` as an ordered `list[str]` |

Keep `scheduled_command_args` separate from manual `command_args`. Retrieve the
backend workflow template and use only its advertised contract. Preserve every
list entry exactly; never collapse argv into a shell string. Updating the Job
changes only future scheduler-created runs, while existing `JobRun.command_args`
snapshots stay immutable.

Verify:

- the job exists
- the run was triggered manually when immediate validation matters, or has already been triggered by the scheduler
- manual per-run arguments are preserved as separate argv entries when used
- scheduled arguments are persisted on the Job or validated workflow declaration
- a scheduler-created run snapshots the configured list without merging manual arguments
- the logs and run status match expectations

Use owner-scoped observability rather than infrastructure discovery:

- `JobRun.get_logs()` and `JobRun.get_resource_usage()`
- `ResourceRelease.get_logs()` and `ResourceRelease.get_resource_usage()`
- `Agent.get_logs()` and `Agent.get_resource_usage()`
- `AgentSession.get_logs()` for one fixed session
- `mainsequence code-repository jobs runs logs <JOB_RUN_UID>`
- `mainsequence code-repository jobs runs resource-usage <JOB_RUN_UID>`
- `mainsequence code-repository resources logs <RESOURCE_RELEASE_UID>`
- `mainsequence code-repository resources resource-usage <RESOURCE_RELEASE_UID>`
- `mainsequence agent logs <AGENT_UID>`
- `mainsequence agent resource-usage <AGENT_UID>`
- `mainsequence agent session logs <AGENT_SESSION_UID>`

Do not ask the user for an Environment UID for these owner operations. The SDK
preserves the backend-owned capability scope. Do not discover Knative services,
revisions, pods, namespaces, or provider resources to retrieve telemetry.

For a platform trace, follow an exact W3C `trace_id` through the authorized
runtime logs. Pass the 32-character lowercase hexadecimal id to the runtime
owner's `get_logs()` or the class-level `search_logs()` on `JobRun`,
`ResourceRelease`, `Agent`, or `AgentSession`. A collection search needs the
exact Organization Environment UID and a bounded, timezone-aware
`[start_time, end_time)` window. For the next page, pass `next_cursor` as
`cursor` with the same query. Connect a hop's `parent_span_id` to the matching
`span_id`.
SDK `dependency.call.completed` and `dependency.call.failed` events identify
their target with `dependency_type` and `dependency_name`. If a hop is missing,
check the producing revision, time range, owner access, and the platform's
support for the filter. See
[Reading a trace](https://mainsequence-sdk.github.io/mainsequence-sdk/knowledge/infrastructure/owner_observability/#reading-a-trace).

DeploymentRun build and orchestration logs remain a separate product surface;
do not parse them as application-runtime `OwnerLogPage` rows.

### 4. Workflow application is backend-owned

Repository events apply valid workflow files independently. An invalid file is
not applied and does not block another valid file. After pushing, inspect the
repository-event action result and resulting deployment runs; a successful Git
push alone does not prove deployment success.

### 5. Artifacts are operational file primitives

Use `Artifact` when the operational unit is a file.

Artifact and Bucket operations derive their Organization Environment from the
process-frozen current Git branch and registered `CodeRepositoryBranch`. Do not ask the
user to select an Environment UID or branch UID.

Uploading an Artifact into an existing Bucket needs the Bucket's `contributor`
policy or more; give it to the workload that uploads, for example a Job's
workload User. A refused upload raises `PermissionDeniedError` with
`required_action` `buckets.add_artifact`. An upload that names a new Bucket
creates it, and the uploader holds `owner`. An upload under the name of an
Artifact you can see in the Bucket replaces that Artifact's file, which needs
its `editor` or `owner` policy; with `viewer` alone it raises
`PermissionDeniedError` with `required_action` `artifacts.overwrite`. A name
taken by an Artifact you cannot see raises `ConflictError`. See
`.agents/skills/mainsequence/platform_operations/access_control_and_sharing/SKILL.md`.

Examples:

- vendor drops
- generated reports
- model files
- input spreadsheets

Do not force a file workflow into a table workflow too early.

### 6. Resources and releases are part of deployment, not just code

For deployed APIs, agents, or other supported resources:

- the local file is not enough
- the code repository resource must exist
- the release must exist
- the release must point at the intended image or resource version

### 6.1 Automatic ResourceRelease deployment

`automatic_deployment` is the automated deployment opt-in flag on a `ResourceRelease`. It means a Git push can rotate an existing release to the pushed CodeRepository commit for the same resource path.

Automatic deployment and its `tag_regex` are set in the repository's `.mainsequence/workflows/*.yaml` only. A `ResourceRelease` or `Job` update does not accept `automatic_deployment` or `automatic_redeployment_policy`; the SDK models expose both as read-only fields. Change the workflow file, commit it, and push it.

The declaration's `tag_regex` decides which pushes deploy:

- omitted or `null`: every push to the branch deploys
- a regular expression: a matching tag deploys the commit it points at, whether that is the branch's latest commit or an older commit on the branch

The platform does not create or name tags. Release tags come from the repository's own CI, for example a GitHub Actions workflow that tags the version declared in `pyproject.toml` after the tests pass. The maintenance skill `.agents/skills/mainsequence/maintenance/code_repository_maintenance/SKILL.md` has an example. `mainsequence code-repository sync` only refreshes `uv.lock`, the local environment, and `requirements.txt`; it does not commit, tag, or push.

When `automatic_deployment=True`, a qualifying push may create a unified `DeploymentRun` with `target_type="resource_release"` and source `repository_event`. That run:

- reads the pushed commit
- resolves the current code repository resource at the release's existing resource path
- resolves supporting resources required by the release kind
- creates or resolves the code repository image for that commit
- redeploys the existing release to the current resource, README, and code repository image
- records state, phase, outcome, revision context, artifact context, steps, logs, result, and errors on the deployment run

This is not a local development shortcut. It does not deploy unpushed local files. The commit must be pushed, carry a matching tag when the workflow sets a `tag_regex`, and code repository resource discovery must find the resource at the same path for that commit.

Enable `automatic_deployment` only when:

- the release should track the branch's pushed commits, or its tagged releases when a `tag_regex` is set
- the resource path is stable across commits
- the pushed branch, and its tags when a `tag_regex` is set, are an acceptable deployment source for that release
- required supporting resources are available for the current commit
- the team accepts CI/CD-style rotation for this release

Keep `automatic_deployment` disabled when:

- the release should not promote on future repository events
- each release rotation needs human approval
- the resource path or entrypoint is still moving
- API or widget contracts are not stable enough for automatic rotation
- the pushed branch is not the intended deployment source

Declare opted-in releases in the repository workflow and validate the file
against the backend template. Repository events create deployment runs.
`DeploymentRun.filter(target_type="resource_release", target_uid=release.uid)`
inspects runs for an existing release.

Every release also exposes its immutable revision lifecycle:

- `desired_revision` is the public UID of the accepted revision being materialized
- `active_revision` is the public UID of the ready revision currently serving behind the stable release URL
- the two UIDs may differ while a deployment is running or after a deployment fails
- `revision_retention_count` is the positive release-owned retention setting; omission in the workflow uses the backend default
- configure retention in the workflow or update an existing release with `release.patch(revision_retention_count=5)`

Treat `active_revision` and `desired_revision` as read-only public identities. Do not substitute provider revision names, deployment names, or internal database IDs.

Inspect the unified run's `state`, `phase`, `outcome`, `steps`, `logs`, and `error` fields. Do not use legacy resource-release deployment status fields or filters.
Detail responses also expose `builder_image` and `builder_runtime`; these are empty strings when the run has no static-site builder metadata.

## Review Rules

When reviewing an orchestration task, look for:

- schedules that should have been version-controlled
- a missing repository workflow declaration for a new Job
- a workflow with a caller-selected image or generated platform UID
- jobs tied to moving repository state instead of an exact image
- client code that interprets automatic deployment as a branch-tip or `latest` selector
- no run/log verification after creation
- unsafe use of `--strict`
- workflows depending on laptop-specific file paths instead of Artifacts
- `automatic_deployment` enabled without an explicit decision about push-driven CI/CD rotation and `tag_regex`
- client code that tries to set `automatic_deployment` or `automatic_redeployment_policy` through a release or Job update instead of the workflow file
- assumptions that automatic deployment will deploy local unpushed changes
- automatic release rotation where the resource path or required supporting resources are not stable
- tasks that are really resource/release problems rather than simple job problems

## Validation Checklist

Do not claim success until you have checked:

- the execution target is correct
- the job mode is correct:
  - manual
  - interval
  - crontab
  - one-off
- the exact repository event and backend-owned image preparation are intentional
- standalone Job automatic deployment and tag policy are intentionally enabled or disabled
- the Job exists after repository workflow application
- runs and logs were inspected when execution success matters
- resources and releases were verified when deployment success matters
- `automatic_deployment` is intentionally enabled or disabled on each release
- the workflow's `tag_regex` is intentional, and the repository's CI creates matching tags when one is set
- automatic deployment runs were inspected when push-driven rotation matters
- automatic deployment results match the intended commit, resource, README, image, and terminal status

If the workflow uses `.mainsequence/workflows/`, also check:

- the current backend template and supported `api_version` were used
- backend validation succeeded before commit
- the file is a direct `.yaml` or `.yml` child of the workflow directory
- repository-event and deployment results were inspected after push

If the workflow uses Artifacts, also check:

- the bucket and artifact identity are intentional
- the workflow no longer depends on a fragile local path

## This Skill Must Stop And Escalate When

- the execution target is unclear
- the image strategy is unclear but reproducibility matters
- the backend rejects the workflow version, resource kind, or requested field
- a Job workflow cannot resolve an exact source image
- an automatically deployed Job has no persisted synchronized CodeRepositoryBranch commit
- the workflow depends on local file paths that should be platform Artifacts
- automatic deployment is requested but the deployment source branch or its `tag_regex` is unclear
- automatic deployment is requested but the resource path or required README is not stable
- the task is actually about RBAC policy rather than orchestration
- the task is actually about producer semantics rather than platform execution

Do not guess through operational state.
