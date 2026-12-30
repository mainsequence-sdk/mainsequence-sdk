from __future__ import annotations

import datetime
from threading import RLock
from typing import TYPE_CHECKING, Any, ClassVar, Literal
from uuid import UUID

import requests
import yaml
from cachetools import TTLCache
from pydantic import ConfigDict, Field, SecretStr

from .base import (
    BaseObjectOrm,
    BasePydanticModel,
    CurrentCodeRepositoryBranchCollectionMixin,
    CurrentCodeRepositoryEnvironmentResourceMixin,
    LabelableObjectMixin,
)
from .exceptions import ArtifactStorageUploadError, raise_for_response
from .object_access import AccessManagedObjectMixin
from .utils import (
    DEFAULT_TIMEOUT,
    make_request,
)
from .value_sets import OpenValueSet

if TYPE_CHECKING:
    from .github_issues import GitHubIssueMutationResult, GitHubIssuePage, GitHubIssueState

JSON_COMPRESSED_PREFIX = ["json_compressed", "jcomp_"]


class GitHubOrganization(BasePydanticModel, BaseObjectOrm):
    uid: str
    login: str
    display_name: str | None = None

    def __str__(self):
        return yaml.safe_dump(self.model_dump(), sort_keys=False, default_flow_style=False)


class CodeRepositoryBaseImage(BasePydanticModel, BaseObjectOrm):
    """A base image Main Sequence publishes for code repositories to build on.

    `filter()` lists the published images of one repository type:
    `code_repository_type` names it, and Python repositories are meant when it
    is left out. `code_repository_type="all"` lists the images of every type.
    The update fields say how the copy in the
    Organization's cloud account compares with the newest published version;
    `CloudTenancy.update_images()` copies the newest versions there. A base
    image nested in another object, such as a branch's `default_base_image`,
    carries fewer fields, so every field but the UID is optional.
    """

    uid: str
    latest_digest: str | None = None
    digest: str | None = None
    catalog_ref: str | None = None
    catalog_role: str | None = None
    code_repository_type: str | None = None
    runtime: str | None = None
    is_default: bool | None = None
    pinned_image_uri: str | None = None
    description: str = ""
    title: str = ""
    tags: list[str] | None = None
    version: str | None = Field(
        None,
        description="Newest published version of the image, for example `v3.3.28`.",
    )
    tenancy_version: str | None = Field(
        None,
        description="Version the caller's cloud account holds, `None` when it holds none.",
    )
    tenancy_image_uri: str | None = Field(
        None,
        description=(
            "Address of the cloud account's own copy of the image, in its registry. The "
            "`mainsequence` command line signs Docker in to that registry before it pulls "
            "from it. `None` when it holds none."
        ),
    )
    update_available: bool | None = Field(
        None,
        description="Whether a newer published version can be copied to the cloud account.",
    )
    update_status: OpenValueSet[Literal["", "pending", "running", "succeeded", "failed"]] | None = (
        Field(
            None,
            description=(
                "State of the last copy to the cloud account: `pending`, `running`, "
                "`succeeded` or `failed`; empty when none was asked for."
            ),
        )
    )
    update_error: str | None = Field(
        None,
        description="Why the last copy failed; empty when it did not fail.",
    )

    def __str__(self):
        return yaml.safe_dump(self.model_dump(), sort_keys=False, default_flow_style=False)


class OrganizationBaseImage(BasePydanticModel, BaseObjectOrm):
    """A base image of the Organization's own, registered for its Python repositories to build on.

    The image lives in the registry of the Organization's cloud account. It
    needs Linux for amd64 processors, a shell, and Python 3.13 or newer with
    pip. Registering runs nothing: the platform reads the image's address and
    records its digest, and the first build made on the image checks it. Until
    then `check_status` is `pending`; afterwards it is `ready`, or `failed`
    with the reason in `check_detail`.

    `code_repository_type` says which repositories the image is for. Only
    `python` can be registered. A branch can select the image only when its
    repository is of that type: a `python` image is for `python` and
    `python_vite` repositories.

    A registered image is one digest. A new build of the image is registered as
    a new `OrganizationBaseImage`, and the branches that should build on it are
    moved to it one by one. A branch selects an image by sending
    `organization_base_image_uid` in `CodeRepositoryBranch.patch()`, and reads
    the selected image in `organization_base_image`. A repository built on an
    Organization's own image runs whatever that image holds, and needs a
    `requirements.txt` or `pyproject.toml` at its root.

    `create()` registers an image and needs the `cloud-tenancies.manage_base_images`
    action, which Organization administrators hold. `delete()` removes the image
    from the platform only: it stays in the registry, and what was built on it
    keeps running. The platform refuses to remove an image while branches build
    on it, with `BadRequestError`.
    """

    ENDPOINT: ClassVar[str] = "organization-base-images"
    FILTERSET_FIELDS: ClassVar[dict[str, list[str]]] = {
        "search": ["exact"],
    }
    FILTER_VALUE_NORMALIZERS: ClassVar[dict[str, str]] = {
        "search": "str",
    }

    uid: str = Field(..., description="Public UID of the registered base image.")
    title: str = Field("", description="Name the Organization gave the image.")
    description: str = Field("", description="What the image is for.")
    image: str = Field(
        "",
        description="Address of the image in the registry of the Organization's cloud account.",
    )
    digest: str | None = Field(None, description="Digest the registration recorded.")
    code_repository_type: str | None = Field(
        None,
        description=(
            "Type of repositories the image is for, such as `python`; `None` when the "
            "platform does not send it."
        ),
    )
    runtime: str | None = Field(None, description="Runtime the image provides.")
    tags: list[str] | None = Field(None, description="Registry tags recorded for the image.")
    check_status: OpenValueSet[Literal["pending", "ready", "failed"]] | None = Field(
        None,
        description=(
            "`pending` until a build is made on the image, then `ready`, or `failed` "
            "with the reason in `check_detail`."
        ),
    )
    check_detail: str | None = Field(None, description="Why the check failed.")
    checked_at: datetime.datetime | None = Field(
        None, description="When the image was last checked."
    )
    creation_date: datetime.datetime | None = Field(
        None, description="When the image was registered."
    )

    @classmethod
    def create(
        cls,
        *,
        image: str,
        title: str,
        description: str = "",
        code_repository_type: str = "python",
        timeout: int | None = None,
    ) -> OrganizationBaseImage:
        """
        Register one image of the Organization's own as a base image.

        Parameters
        ----------
        image:
            Address of the image in the registry of the Organization's cloud
            account, with a tag or a digest.
        title:
            Name to show for the image.
        description:
            What the image is for.
        code_repository_type:
            Type of repositories the image is for. Only `python` can be
            registered; the platform refuses any other type with
            `BadRequestError`.
        timeout:
            Optional request timeout in seconds. The platform reads the
            registry before it answers, which can take several seconds.

        Raises
        ------
        BadRequestError
            The platform refused the image; `payload["detail"]` lists the
            reasons in plain words.
        PermissionDeniedError
            The caller lacks `cloud-tenancies.manage_base_images`.
        ServerError
            With status `503`, the registry could not be read in time: try again.
        """
        return super().create(
            title=title,
            description=description,
            image=image,
            code_repository_type=code_repository_type,
            timeout=timeout,
        )

    def __str__(self):
        return yaml.safe_dump(self.model_dump(), sort_keys=False, default_flow_style=False)


class CloudTenancy(BasePydanticModel, BaseObjectOrm):
    """A cloud account connected to the Organization, where its workloads and images live.

    The model carries what choosing an account needs. `update_images()` is only
    possible while `status` is `active`; the platform refuses it otherwise.
    """

    ENDPOINT: ClassVar[str] = "cloud-tenancies"

    uid: str = Field(..., description="Public UID of the cloud account.")
    name: str | None = Field(None, description="Name of the cloud account.")
    display_name: str | None = Field(None, description="Name to show for the cloud account.")
    provider: str | None = Field(None, description="Cloud provider of the account.")
    provider_tenancy_id: str | None = Field(
        None, description="The provider's own identifier of the account."
    )
    status: str | None = Field(None, description="State of the account, `active` when usable.")

    def update_images(
        self,
        *,
        branch_uids: list[str] | None = None,
        timeout: int | None = None,
    ) -> CloudTenancyImageUpdate:
        """
        Copy the newest published versions of the platform's base images into this cloud account.

        Nothing is rebuilt or redeployed. The branches named in `branch_uids`
        build on the new version from their next build; every other branch
        keeps the version it builds on.

        Parameters
        ----------
        branch_uids:
            UIDs of the branches that move to the new version. May be empty.
        timeout:
            Optional request timeout in seconds.

        Returns
        -------
        CloudTenancyImageUpdate
            `started` is `True` when a copy started and `False` when there was
            nothing to copy; `cloud_tenancy` is the account as the platform
            answered it.

        Raises
        ------
        PermissionDeniedError
            The caller lacks `cloud-tenancies.operate`.
        """
        payload = {"branch_uids": [str(uid) for uid in (branch_uids or [])]}
        url = f"{type(self).get_object_url()}/{self._public_detail_reference()}/update-images/"
        r = make_request(
            s=type(self).build_session(),
            loaders=type(self).LOADERS,
            r_type="POST",
            url=url,
            payload={"json": payload},
            time_out=timeout,
        )
        if r.status_code not in (200, 202):
            raise_for_response(r, payload=payload)
        return CloudTenancyImageUpdate(
            started=r.status_code == 202,
            cloud_tenancy=type(self)(**r.json()),
        )

    def __str__(self):
        return yaml.safe_dump(self.model_dump(), sort_keys=False, default_flow_style=False)


class CloudTenancyImageUpdate(BasePydanticModel):
    """The platform's answer to `CloudTenancy.update_images()`."""

    started: bool = Field(
        ..., description="`True` when a copy started, `False` when there was nothing to copy."
    )
    cloud_tenancy: CloudTenancy = Field(..., description="The cloud account, as answered.")


class CodeRepositoryNameValidationNormalized(BasePydanticModel):
    slugified_code_repository_name: str = Field(
        ...,
        title="Slugified CodeRepository Name",
        description="Slug-safe code repository name generated by the platform for URLs and repository naming.",
        examples=["rates-platform"],
        json_schema_extra={"label": "Slugified CodeRepository Name"},
    )
    repository_library_name: str = Field(
        ...,
        title="CodeRepository Library Name",
        description="Python-safe library/module name derived from the proposed code repository name.",
        examples=["rates_platform"],
        json_schema_extra={"label": "CodeRepository Library Name"},
    )


class CodeRepositoryNameValidationResult(BasePydanticModel):
    code_repository_name: str = Field(
        ...,
        title="CodeRepository Name",
        description="Original code repository name submitted for validation.",
        examples=["Rates Platform"],
        json_schema_extra={"label": "CodeRepository Name"},
    )
    available: bool = Field(
        ...,
        title="Available",
        description="Whether the code repository name is currently available for creation in the caller's organization.",
        examples=[False],
        json_schema_extra={"label": "Available"},
    )
    reason: str | None = Field(
        None,
        title="Reason",
        description="Human-readable explanation when the requested code repository name is unavailable or adjusted.",
        examples=["A code repository with this name already exists in your organization."],
        json_schema_extra={"label": "Reason"},
    )
    normalized: CodeRepositoryNameValidationNormalized = Field(
        ...,
        title="Normalized Names",
        description="Platform-generated normalized forms derived from the submitted code repository name.",
        json_schema_extra={"label": "Normalized Names"},
    )
    suggestions: list[str] = Field(
        default_factory=list,
        title="Suggestions",
        description="Alternative code repository names suggested by the platform when the submitted name is unavailable.",
        examples=[["Rates Platform 2", "Rates Platform 3", "Rates Platform 4"]],
        json_schema_extra={"label": "Suggestions"},
    )


class CodeRepositoryQuickSearchResult(BasePydanticModel):
    uid: str = Field(
        ...,
        title="UID",
        description="Public UID of the matching CodeRepository.",
        json_schema_extra={"label": "UID"},
    )
    code_repository_name: str = Field(
        ...,
        title="CodeRepository Name",
        description="Display name of the matching CodeRepository.",
        json_schema_extra={"label": "CodeRepository Name"},
    )
    code_repository_type: str = Field(
        ...,
        title="CodeRepository Type",
        description="Immutable type of the matching logical CodeRepository.",
        json_schema_extra={"label": "CodeRepository Type"},
    )


class CodeRepositoryBranchLight(BasePydanticModel):
    uid: str
    repository_branch: str


class CodeRepositoryBulkDeleteResponse(BasePydanticModel):
    detail: str
    matched_count: int
    deleted_count: int


class CodeRepository(
    LabelableObjectMixin, AccessManagedObjectMixin, BasePydanticModel, BaseObjectOrm
):
    """A code repository linked to GitHub, with all its branches.

    Who may use a repository is decided by its policies: `reader` sees it, its
    GitHub link and issues, and every branch in it; `editor` also renames or
    archives it, adds deploy keys, creates branches, edits every branch and sees
    who has access; `owner` also decides who has access. The repository's
    creator holds `owner`. Deleting a repository is in no policy: only
    Organization admins, who hold every action, delete one.

    The policies pass down to every branch of the repository: `reader` gives
    `reader` on each branch, and `editor` and `owner` give `editor`. They go
    only to people with the platform's `builder` product role, to workload
    identities and to Teams. A person without that role gets
    `PermissionDeniedError` with `code` `missing_product_role` from every
    repository route, the access routes included, also when a Team they belong
    to holds a policy.

    The access methods (`get_access()`, `attach_policy()`, `detach_policy()` and
    the others) read and change the policies. They address the repository by
    its UID alone, and the platform refuses them to runtime credentials.
    """

    FILTERSET_FIELDS: ClassVar[dict[str, list[str]]] = {
        "code_repository_name": ["in", "exact", "contains"],
        "code_repository_type": ["exact"],
        "uid": ["in", "exact"],
        "archived": ["exact"],
        "labels": ["exact", "in", "contains"],
    }
    FILTER_VALUE_NORMALIZERS: ClassVar[dict[str, str]] = {
        "uid": "str",
        "uid__in": "str",
        "code_repository_name": "str",
        "code_repository_type": "str",
        "archived": "bool",
        "labels": "str",
        "labels__in": "str",
        "labels__contains": "str",
    }
    uid: str = Field(
        ...,
        title="CodeRepository UID",
        description="Public UID of the CodeRepository.",
        examples=["code-repository-uid-142"],
        json_schema_extra={"label": "CodeRepository UID"},
    )
    code_repository_name: str = Field(
        ...,
        title="CodeRepository Name",
        description="Human-readable name of the CodeRepository.",
        examples=["Data Research Pipeline"],
        json_schema_extra={"label": "CodeRepository Name"},
    )
    code_repository_type: str = Field(
        ...,
        title="CodeRepository Type",
        description="Immutable type shared by every branch of this logical CodeRepository.",
        json_schema_extra={"label": "CodeRepository Type"},
    )
    primary_language: str = Field(
        ...,
        title="Primary Language",
        description="Read-only language projection derived from code_repository_type.",
        json_schema_extra={"label": "Primary Language"},
    )
    framework: str = Field(
        ...,
        title="Framework",
        description="Read-only framework projection derived from code_repository_type.",
        json_schema_extra={"label": "Framework"},
    )
    github_repository_binding_uid: str | None = None
    archived: bool = False
    created_by: str | int | dict[str, Any] | None = Field(
        None,
        title="Created By",
        description="Backend-provided creator metadata for the CodeRepository.",
        json_schema_extra={"label": "Created By"},
    )

    labels: list[str] = Field(
        default_factory=list,
        title="Labels",
        description=(
            "Organizational labels attached to the CodeRepository. "
            "These are helpers for grouping and discovery only and do not change runtime behavior or functionality."
        ),
        json_schema_extra={"label": "Labels"},
    )

    branches: list[CodeRepositoryBranchLight] = Field(default_factory=list)

    @staticmethod
    def _coerce_uid(obj: Any, *, field_name: str) -> str | None:
        """
        Accept:
          - None
          - uid string
          - any object with attribute `.uid`
          - dict-like with key "uid"
        """
        if obj is None:
            return None
        if isinstance(obj, UUID):
            return str(obj)
        if isinstance(obj, str):
            normalized = obj.strip()
            if normalized:
                return normalized
        if hasattr(obj, "uid") and obj.uid not in (None, ""):
            return str(obj.uid).strip()
        if isinstance(obj, dict) and obj.get("uid") not in (None, ""):
            return str(obj["uid"]).strip()
        raise TypeError(
            f"{field_name} must be a uid string, an object with .uid, a dict with 'uid', or None. "
            f"Got: {type(obj)!r}"
        )

    @classmethod
    def create(
        cls,
        *,
        code_repository_name: str,
        code_repository_type: str = "python",
        default_base_image_uid: str | CodeRepositoryBaseImage | dict[str, Any] | None = None,
        github_org_uid: str | GitHubOrganization | dict[str, Any] | None = None,
        bootstrap_organization_environment_uid: str | UUID | dict[str, Any] | BasePydanticModel | None = None,
        labels: list[str] | None = None,
        timeout: int | None = None,
    ) -> CodeRepository:
        """
        POST /code-repositories/

        Sends:
          - code_repository_name
          - code_repository_type
          - default_base_image_uid (optional)
          - github_org_uid (optional)
          - bootstrap_organization_environment_uid (optional active Environment UID)
        """
        url = cls.get_object_url() + "/"

        payload: dict[str, Any] = {"code_repository_name": code_repository_name, "code_repository_type": code_repository_type}

        img_uid = cls._coerce_uid(default_base_image_uid, field_name="default_base_image_uid")
        if img_uid is not None:
            payload["default_base_image_uid"] = img_uid

        org_uid = cls._coerce_uid(github_org_uid, field_name="github_org_uid")
        if org_uid is not None:
            payload["github_org_uid"] = org_uid

        bootstrap_environment_uid = cls._coerce_uid(
            bootstrap_organization_environment_uid,
            field_name="bootstrap_organization_environment_uid",
        )
        if bootstrap_environment_uid is not None:
            payload["bootstrap_organization_environment_uid"] = bootstrap_environment_uid
        if labels is not None:
            payload["labels"] = list(labels)

        s = cls.build_session()
        r = make_request(
            s=s,
            loaders=cls.LOADERS,
            r_type="POST",
            url=url,
            payload={"json": payload},
            time_out=timeout,
        )

        # your helpers already exist; use them consistently
        raise_for_response(r)

        # DRF should return 201 with your detail serializer shape
        return cls(**r.json())

    @classmethod
    def quick_search(
        cls,
        q: str,
        *,
        limit: int = 20,
        timeout: int | None = None,
    ) -> list[CodeRepositoryQuickSearchResult]:
        """
        Return CodeRepository quick-search matches visible to the authenticated user.

        This hits:
            GET /api/v1/code-repositories/quick-search/?q=...

        Parameters
        ----------
        q:
            Search query. Must contain at least 3 non-whitespace characters.
        limit:
            Maximum number of matches to return. Defaults to 20 and is capped at 100.
        timeout:
            Optional request timeout in seconds.
        """
        normalized_query = (q or "").strip()
        if len(normalized_query) < 3:
            raise ValueError("Query must contain at least 3 characters.")

        limit = int(limit)
        if limit < 1 or limit > 100:
            raise ValueError("limit must be between 1 and 100")

        url = cls.get_object_url() + "/quick-search/"
        r = make_request(
            s=cls.build_session(),
            loaders=cls.LOADERS,
            r_type="GET",
            url=url,
            payload={"params": {"q": normalized_query, "limit": limit}},
            time_out=timeout,
        )
        raise_for_response(r)

        if not r.content:
            return []

        payload = r.json()
        if not isinstance(payload, list):
            raise ValueError(
                f"Unexpected response type for CodeRepository.quick_search(): {type(payload)!r}"
            )

        return [CodeRepositoryQuickSearchResult.model_validate(item) for item in payload]

    @classmethod
    def validate_name(
        cls,
        *,
        code_repository_name: str,
        timeout: int | None = None,
    ) -> CodeRepositoryNameValidationResult:
        """
        Validate whether a code repository name is available for creation on the platform.

        This hits:
            GET /api/v1/code-repositories/validate-name/?code_repository_name=...

        Parameters
        ----------
        code_repository_name:
            Candidate code repository name to validate.
        timeout:
            Optional request timeout in seconds.

        Returns
        -------
        CodeRepositoryNameValidationResult
            Validation payload including availability, normalized names, and suggested alternatives.
        """
        normalized_code_repository_name = (code_repository_name or "").strip()
        if not normalized_code_repository_name:
            raise ValueError("code_repository_name is required.")

        url = cls.get_object_url() + "/validate-name/"
        r = make_request(
            s=cls.build_session(),
            loaders=cls.LOADERS,
            r_type="GET",
            url=url,
            payload={"params": {"code_repository_name": normalized_code_repository_name}},
            time_out=timeout,
        )
        raise_for_response(r)

        if not r.content:
            raise ValueError("CodeRepository.validate_name() returned an empty response.")

        payload = r.json()
        if not isinstance(payload, dict):
            raise ValueError(
                f"Unexpected response type for CodeRepository.validate_name(): {type(payload)!r}"
            )

        return CodeRepositoryNameValidationResult.model_validate(payload)

    @classmethod
    def bulk_delete(
        cls,
        *,
        uids: list[str] | None = None,
        selection: dict[str, Any] | None = None,
        timeout: int | None = None,
    ) -> CodeRepositoryBulkDeleteResponse:
        if (uids is None) == (selection is None):
            raise ValueError("Pass exactly one of uids or selection.")
        resolved_selection = selection or {"mode": "explicit", "uids": list(uids or [])}
        r = make_request(
            s=cls.build_session(),
            loaders=cls.LOADERS,
            r_type="POST",
            url=cls.get_object_url() + "/bulk-delete/",
            payload={
                "json": {
                    "selection": resolved_selection,
                    "options": {},
                }
            },
            time_out=timeout,
        )
        raise_for_response(r)
        return CodeRepositoryBulkDeleteResponse.model_validate(r.json())

    def add_deploy_key(self, *, key_title: str, public_key: str, timeout=None) -> None:
        """Register a repository deploy key through the owning CodeRepository."""
        r = make_request(
            s=type(self).build_session(),
            loaders=type(self).LOADERS,
            r_type="POST",
            url=(
                f"{type(self).get_object_url()}/{self._public_detail_reference()}/add-deploy-key/"
            ),
            payload={"json": {"key_title": key_title, "public_key": public_key}},
            time_out=timeout,
        )
        raise_for_response(r)

    def __str__(self):
        return yaml.safe_dump(
            self.model_dump(),
            sort_keys=False,
            default_flow_style=False,
        )


class CodeRepositoryBranch(AccessManagedObjectMixin, BasePydanticModel, BaseObjectOrm):
    """One branch of a code repository in one Organization Environment, with what runs from it.

    Who may use a branch is decided by its policies: `reader` sees the branch,
    its files and issues, and its Jobs, runs, logs and releases, and calls its
    releases; `editor` also changes and deletes the branch, creates issues and
    static sites, edits its Jobs and releases, manages what its workloads can
    reach and sees who has access; `owner` also decides who has access.
    Creating a branch gives its creator nothing on it, and Organization admins
    hold every action.

    A branch also takes the policies held above it: `reader` on its repository,
    or on a Project the branch belongs to, gives `reader` on the branch, and
    `editor` or `owner` there gives `editor`. Deleting a repository's last
    branch deletes the repository, so it also needs the repository's `delete`
    action, which only Organization admins hold.

    The policies go to people, workload identities and Teams. A person without
    the platform's `builder` product role gets `PermissionDeniedError` with `code`
    `missing_product_role` from every branch route, the access routes included,
    also when a Team they belong to holds a policy.

    The access methods (`get_access()`, `attach_policy()`, `detach_policy()` and
    the others) read and change the policies. They address the branch by its
    UID alone and take no Environment, and the platform refuses them to runtime
    credentials.
    """

    FILTERSET_FIELDS: ClassVar[dict[str, list[str]]] = {
        "uid": ["in", "exact"],
        "code_repository_uid": ["exact"],
        "code_repository_name": ["in", "exact", "contains"],
        "repository_branch": ["in", "exact", "contains"],
    }
    FILTER_VALUE_NORMALIZERS: ClassVar[dict[str, str]] = {
        "uid": "uid",
        "uid__in": "uid",
        "code_repository_uid": "uid",
        "code_repository_name": "str",
        "repository_branch": "str",
    }

    uid: str
    code_repository_uid: str
    code_repository_name: str
    code_repository_type: str = Field(
        ...,
        description=(
            "Read-only projection of the immutable type owned by the parent "
            "CodeRepository."
        ),
    )
    repository_branch: str
    organization_environment_uid: str | None = None
    organization_environment_name: str | None = None
    default_base_image: CodeRepositoryBaseImage
    organization_base_image: OrganizationBaseImage | None = Field(
        None,
        description=(
            "The Organization's own base image the branch builds on, `None` when it "
            "builds on a base image the platform publishes. Select one by sending "
            "`organization_base_image_uid` in `patch()`."
        ),
    )
    github_repository_binding_uid: str | None = None
    latest_git_version: str = ""
    is_initialized: bool
    provisioning_status: OpenValueSet[Literal["CREATING", "READY", "FAILED"]]
    provisioning_job_run_uid: str | None
    provisioning_error_code: str
    provisioning_error_detail: str
    provisioning_updated_at: datetime.datetime
    can_retry_provisioning: bool
    created_by: str | int | dict[str, Any] | None = None

    @classmethod
    def resolve_git_context(
        cls,
        *,
        repository_identity: str,
        repository_branch: str,
        commit_sha: str,
        timeout=None,
    ) -> CodeRepositoryBranchGitContextResolution:
        """Resolve the authenticated caller's exact Git source context."""

        payload = {
            "repository_identity": repository_identity,
            "repository_branch": repository_branch,
            "commit_sha": commit_sha,
        }
        response = make_request(
            s=cls.build_session(),
            loaders=cls.LOADERS,
            r_type="POST",
            url=f"{cls.get_object_url()}/resolve-git-context/",
            payload={"json": payload},
            time_out=timeout,
        )
        raise_for_response(response, payload=payload)
        return CodeRepositoryBranchGitContextResolution.model_validate(response.json())

    def _action_url(self, action: str) -> str:
        return (
            f"{type(self).get_object_url()}/{self._public_detail_reference()}/{action.strip('/')}/"
        )

    def _get_action(self, action: str, *, params=None, timeout=None) -> Any:
        r = make_request(
            s=type(self).build_session(),
            loaders=type(self).LOADERS,
            r_type="GET",
            url=self._action_url(action),
            payload={"params": params} if params else {},
            time_out=timeout,
        )
        raise_for_response(r)
        return r.json() if r.content else None

    def summary(self, *, timeout=None) -> dict[str, Any]:
        return self._get_action("summary", timeout=timeout)

    def browse_repository(self, path: str = "", *, timeout=None) -> dict[str, Any]:
        return self._get_action("browse-repository", params={"path": path}, timeout=timeout)

    def resource_code(self, path: str = "", *, timeout=None) -> dict[str, Any]:
        return self._get_action("resource-code", params={"path": path}, timeout=timeout)

    def infra_graph(self, *, commit_sha: str | None = None, timeout=None) -> dict[str, Any]:
        params = {"commit_sha": commit_sha} if commit_sha else None
        return self._get_action("infra-graph", params=params, timeout=timeout)

    def list_github_issues(
        self,
        *,
        state: GitHubIssueState | None = None,
        updated_since: datetime.datetime | None = None,
        cursor: str | None = None,
        limit: int = 50,
        timeout: int | float | tuple[float, float] | None = None,
    ) -> GitHubIssuePage:
        """List issues for this branch, subject to backend authorization."""

        from .github_issues import _list_github_issues_for_branch

        return _list_github_issues_for_branch(
            branch_uid=self.uid,
            state=state,
            updated_since=updated_since,
            cursor=cursor,
            limit=limit,
            timeout=timeout,
        )

    def create_github_issue(
        self,
        *,
        title: str,
        body: str = "",
        idempotency_key: str,
        timeout: int | float | tuple[float, float] | None = None,
    ) -> GitHubIssueMutationResult:
        """Create an issue for this branch, subject to backend authorization."""

        from .github_issues import _create_github_issue_for_branch

        return _create_github_issue_for_branch(
            branch_uid=self.uid,
            title=title,
            body=body,
            idempotency_key=idempotency_key,
            timeout=timeout,
        )

    def __str__(self):
        return yaml.safe_dump(self.model_dump(), sort_keys=False, default_flow_style=False)


class OrganizationProject(AccessManagedObjectMixin, BasePydanticModel, BaseObjectOrm):
    """A Project: a named group of code repository branches in one Organization Environment.

    A Project groups branches; it is not a repository. The model carries only
    the Project's UID, which is all its access methods use: build it as
    `OrganizationProject(uid=project_uid)`.

    Who may use a Project is decided by its policies: `reader` sees the Project
    and every branch in it; `editor` also renames it, adds and removes
    branches, deletes it and sees who has access; `owner` also decides who has
    access. The Project's creator holds `owner`, and Organization admins hold
    every action. Adding a branch also needs `editor` or `owner` on that
    branch, and deleting a Project keeps its branches.

    The policies pass down to the Project's branches: `reader` gives `reader` on
    each of them, and `editor` and `owner` give `editor`. They go to people,
    workload identities and Teams.

    The access methods (`get_access()`, `attach_policy()`, `detach_policy()` and
    the others) read and change the policies. They address the Project by its
    UID alone and take no Environment, and the platform refuses them to runtime
    credentials.
    """

    uid: str = Field(..., description="Public UID of the Project.")


class CodeRepositoryBranchGitContextResolution(BasePydanticModel):
    canonical_repository_identity: str
    repository_branch: str
    repository_ref: str
    commit_sha: str
    code_repository_branch: CodeRepositoryBranch


class GitHubRepositoryBranch(BasePydanticModel):
    repository_branch: str
    head_sha: str
    is_linked: bool
    code_repository_branch_uid: str | None = None


class GitHubRepositoryBranchList(BasePydanticModel):
    repository_uid: str
    results: list[GitHubRepositoryBranch]


class GitHubRepositoryBinding(BasePydanticModel, BaseObjectOrm):
    FILTERSET_FIELDS: ClassVar[dict[str, list[str]]] = {
        "uid": ["in", "exact"],
        "code_repository_name": ["in", "exact", "contains"],
        "labels": ["exact", "in", "contains"],
    }
    uid: str
    code_repository_uid: str
    code_repository_name: str
    repo_name: str
    github_full_name: str
    git_ssh_url: str | None = None
    git_repo_url: str | None = None
    created_by: str | int | dict[str, Any] | None = None

    def branches(self, *, timeout=None) -> GitHubRepositoryBranchList:
        url = f"{type(self).get_object_url()}/{self._public_detail_reference()}/branches/"
        r = make_request(
            s=type(self).build_session(),
            loaders=type(self).LOADERS,
            r_type="GET",
            url=url,
            time_out=timeout,
        )
        raise_for_response(r)
        return GitHubRepositoryBranchList.model_validate(r.json())


class CodeRepositoryImageSourceProvenance(BasePydanticModel):
    verification_state: OpenValueSet[Literal["verified", "unverified", "building", "failed"]]
    code_repository_uid: str | None = None
    code_repository_branch_uid: str | None = None
    github_repository_binding_uid: str | None = None
    repository_branch: str | None = None
    repository_ref: str | None = None
    commit_sha: str | None = None
    source_archive_sha256: str | None = None
    build_context_checksum: str | None = None
    base_image_uid: str | None = None
    output_image_digest: str | None = None


class CodeRepositoryImage(CurrentCodeRepositoryBranchCollectionMixin, BasePydanticModel, BaseObjectOrm):
    """Image build from a code repository."""

    COLLECTION_CREATE_SUPPORTED: ClassVar[bool] = False

    FILTERSET_FIELDS: ClassVar[dict[str, list[str]]] = {
        "search": ["exact"],
        "related_code_repository_branch_uid": ["in", "exact"],
        "code_repository_commit_hash": ["exact", "in"],
    }
    FILTER_VALUE_NORMALIZERS: ClassVar[dict[str, str]] = {
        "related_code_repository_branch_uid": "uid",
        "related_code_repository_branch_uid__in": "uid",
    }
    CODE_REPOSITORY_BRANCH_FILTER_FIELD: ClassVar[str] = "related_code_repository_branch_uid"

    uid: str = Field(..., description="Public UID of the code repository image")
    title: str | None = Field(None, description="Human-readable image title")
    key: str | None = Field(None, description="Stable image key")
    description: str | None = Field(None, description="Image description")
    code_repository_commit_hash: str = Field(..., description="Canonical full commit SHA for the built image")
    related_code_repository_branch_uid: str | None = Field(
        None,
        description="Public UID of the owning CodeRepositoryBranch",
    )
    source_provenance: CodeRepositoryImageSourceProvenance = Field(
        ...,
        description=(
            "Backend-attested branch, commit, source archive, recipe, and build "
            "identity evidence. Unverified images must be rebuilt before use."
        ),
    )
    base_image: CodeRepositoryBaseImage | None = Field(None, description="Persisted parent base image")
    image_uri: str | None = Field(
        None,
        description=(
            "Address of the image in the registry of the Organization's cloud account. The "
            "`mainsequence` command line signs Docker in to that registry before it pulls "
            "from it. Empty while it is not built."
        ),
    )
    dependency_image_uri: str | None = Field(
        None,
        description=(
            "Address of the dependency image this image was assembled on: the base image "
            "with the repository's requirements installed and none of its code. `None` "
            "when there is none."
        ),
    )
    tags: list[str] | None = Field(
        default=[], description="Observed registry tags for the code repository image"
    )
    build_error: bool = Field(..., description="Whether the backend image build failed")
    is_ready: bool = Field(..., description="Whether the image is ready in Artifact Registry")
    creation_date: datetime.datetime | None = Field(None, description="Creation timestamp")


class DynamicResource(BasePydanticModel, BaseObjectOrm):
    id: int | None = None
    name: str
    type: str
    object_signature: dict
    attributes: dict | None

    created_at: datetime.datetime
    updated_at: datetime.datetime
    is_production: bool
    pod: int

    @classmethod
    def create(self, *args, **kwargs):
        return super().create(*args, **kwargs)


class Bucket(
    CurrentCodeRepositoryEnvironmentResourceMixin,
    AccessManagedObjectMixin,
    BasePydanticModel,
    BaseObjectOrm,
):
    """A named container of Artifacts, owned by one Organization Environment.

    Who may use a Bucket is decided by its policies: `reader` browses its
    folders and the Artifacts in it that the person can see;
    `contributor` also uploads Artifacts and creates folders; `editor` also
    renames the Bucket, renames and deletes folders, deletes the Bucket with
    every Artifact in it, and sees who has access; `owner` also decides who has
    access. The person or workload that creates a Bucket holds `owner`, also
    when an Artifact upload creates it by name, and Organization admins hold
    every action. The policies go to people, workload identities and Teams.

    Uploading an Artifact into an existing Bucket, with `Artifact.upload_file()`
    or `Artifact.get_or_create()`, needs the Bucket's `add_artifact` action,
    which `contributor`, `editor` and `owner` hold. A refused upload raises
    `PermissionDeniedError`, whose `payload` names the `required_action` and the
    `granting_policies`, even when the caller cannot see the Bucket.

    The access methods (`get_access()`, `attach_policy()`, `detach_policy()` and
    the others) read and change the policies. They address the Bucket by its
    UID alone and need no Environment; reading, creating, changing and deleting
    Buckets use the current branch's Environment.
    """

    FILTERSET_FIELDS: ClassVar[dict[str, list[str]]] = {
        "uid": ["in", "exact"],
        "name": ["in", "exact"],
    }
    FILTER_VALUE_NORMALIZERS: ClassVar[dict[str, str]] = {
        "uid": "uid",
        "name": "str",
        "name__in": "str",
    }

    uid: str | None = Field(
        None,
        title="Bucket UID",
        description="Public UID of the bucket.",
        examples=["47b8eac1-7630-44f4-bb42-7b4055ec4afe"],
        json_schema_extra={"label": "Bucket UID"},
    )
    name: str = Field(
        ...,
        title="Bucket Name",
        description="Human-readable Bucket name ",
        examples=["daily_positions_report.pdf"],
        json_schema_extra={"label": "Bucket Name"},
    )
    organization_environment_uid: str | None = Field(
        None,
        description="Read-only UID of the owning Organization Environment.",
    )
    organization_environment_name: str | None = Field(
        None,
        description="Read-only name of the owning Organization Environment.",
    )
    physical_bucket_uid: str | None = Field(
        None,
        description="Read-only UID of the provider-backed physical bucket.",
    )
    backing_ready: bool | None = Field(
        None,
        description="Whether the physical bucket backing is ready for use.",
    )
    backing_last_discovered_at: datetime.datetime | None = Field(
        None,
        description="Last successful physical backing discovery timestamp.",
    )


class Artifact(
    CurrentCodeRepositoryEnvironmentResourceMixin,
    AccessManagedObjectMixin,
    BasePydanticModel,
    BaseObjectOrm,
):
    """A file stored in a Bucket, owned by one Organization Environment.

    Who may use an Artifact is decided by its policies: `viewer` sees it and
    downloads its file; `editor` also replaces its file, deletes it and sees who
    has access; `owner` also decides who has access. Every policy that sees an
    Artifact also downloads it, so its signed `content` URL comes with each of
    them. The person or workload that creates an Artifact holds `owner`, except
    the Organization's automation identity, and Organization admins hold every
    action. The Jobs whose runs published an Artifact give `viewer` on it to
    everyone who holds a policy on the Job.

    Uploading into an existing Bucket needs the Bucket's `add_artifact` action.
    Uploading a file under the name of an Artifact you can see replaces that
    Artifact's file, which needs its `overwrite` action: `editor` and `owner`
    hold it, and with `viewer` alone the upload raises `PermissionDeniedError`
    whose `payload` names `required_action` `artifacts.overwrite`.

    The access methods (`get_access()`, `attach_policy()`, `detach_policy()` and
    the others) read and change the policies. They address the Artifact by its
    UID alone and need no Environment; with a workload's runtime credentials
    they reach only the Artifacts of that workload's Environment. Reading,
    uploading and deleting Artifacts use the current branch's Environment.
    """

    uid: str | None = Field(
        None,
        title="Artifact UID",
        description="Public UID of the artifact record.",
        examples=["d28c87b6-a784-4f9f-bc2c-f47b43a04274"],
        json_schema_extra={"label": "Artifact UID"},
    )
    name: str = Field(
        ...,
        title="Artifact Name",
        description="Human-readable artifact name used to identify the stored file or payload.",
        examples=["daily_positions_report.pdf"],
        json_schema_extra={"label": "Artifact Name"},
    )

    bucket_name: str = Field(
        ...,
        title="Bucket Name",
        description="Storage bucket where the artifact content is persisted.",
        examples=["default_bucket"],
        json_schema_extra={"label": "Bucket Name"},
    )
    bucket_uid: str | None = Field(
        None,
        title="Bucket UID",
        description="Public UID of the storage bucket where the artifact content is persisted.",
        examples=["47b8eac1-7630-44f4-bb42-7b4055ec4afe"],
        json_schema_extra={"label": "Bucket UID"},
    )
    content: Any = Field(
        ...,
        title="Artifact Content",
        description="signed url pointed to the download link of the content",
        examples=["<binary-or-serialized-artifact-content>"],
        json_schema_extra={"label": "Artifact Content"},
    )
    creation_date: datetime.datetime = Field(
        ...,
        title="Creation Date",
        description="Timestamp when the artifact was created and stored.",
        examples=["2026-03-15T10:30:00Z"],
        json_schema_extra={"label": "Creation Date"},
    )
    organization_environment_uid: str | None = Field(
        None,
        description="Read-only UID of the owning Organization Environment.",
    )
    organization_environment_name: str | None = Field(
        None,
        description="Read-only name of the owning Organization Environment.",
    )

    @classmethod
    def upload_file(cls, filepath, name, bucket_name=None):
        """Upload a file as an Artifact of `bucket_name`, or replace the file of one already there.

        It calls `get_or_create()`, with `default_bucket` when no bucket is
        named, so it makes the same three requests and raises what it raises.
        """
        bucket_name = bucket_name if bucket_name else "default_bucket"
        return cls.get_or_create(
            filepath=filepath,
            name=name,
            bucket_name=bucket_name,
        )

    @classmethod
    def get_or_create(cls, filepath, name, bucket_name):
        """Upload a file as the Artifact `name` of `bucket_name`, or replace that Artifact's file.

        Creating the Artifact in an existing Bucket needs the Bucket's
        `add_artifact` action. When an Artifact of that name that you can see
        is already there, its file is replaced, which needs that Artifact's
        `overwrite` action, held by `editor` and `owner`.

        The file does not go through the platform. The upload is three
        requests:

        1. `upload-address/` gives a short-lived signed address in the
           Organization's storage, with the method and headers to send the
           file with, and an `upload_uid`.
        2. The file is streamed to that address with that method and exactly
           those headers, without the platform's credentials. The SDK adds no
           `Content-Type`: the storage keeps the one the headers set, or its
           own default, and the platform records the one the storage holds.
        3. `get-or-create/` records the Artifact with the `upload_uid`.

        A failed platform answer raises the SDK's typed error, with the
        platform's message and its answer as `payload`: a refused address or
        upload raises `PermissionDeniedError`, whose `payload` names the
        `required_action` and the `granting_policies`; another failure raises
        the matching `ApiError` subclass, such as `BadRequestError` or
        `ServerError`. A file that does not reach the storage raises
        `ArtifactStorageUploadError`, and the Artifact is not recorded.
        """
        s = cls.build_session()
        data = cls._with_sdk_owned_create_context(
            "Artifact.get_or_create",
            {
                "name": name,
                "bucket_name": bucket_name if bucket_name else "default_bucket",
            },
        )

        r = make_request(
            s=s,
            loaders=cls.LOADERS,
            r_type="POST",
            url=cls.get_object_url() + "/upload-address/",
            payload={"json": data},
        )
        raise_for_response(r)
        address = r.json()

        _send_to_storage(filepath, address)

        r = make_request(
            s=s,
            loaders=cls.LOADERS,
            r_type="POST",
            url=cls.get_object_url() + "/get-or-create/",
            payload={"json": {**data, "upload_uid": address["upload_uid"]}},
        )
        raise_for_response(r)

        return cls(**r.json())


def _send_to_storage(filepath, address: dict[str, Any]) -> None:
    """Stream the file at `filepath` to the signed address the platform gave.

    It is a plain request, not one of the SDK's authenticated session: it goes
    to the storage provider, with the `method` and exactly the `headers` of
    the address, and the file as the body, read as it is sent.
    """
    method = address["method"].upper()
    try:
        with open(filepath, "rb") as f:
            r = requests.request(
                method,
                address["url"],
                data=f,
                headers=dict(address.get("headers") or {}),
                timeout=DEFAULT_TIMEOUT,
                allow_redirects=False,
            )
    except requests.RequestException as e:
        raise ArtifactStorageUploadError(
            f"The file {filepath} did not reach storage: {type(e).__name__}",
        ) from e
    if not 200 <= r.status_code < 300:
        raise ArtifactStorageUploadError(
            f"The file {filepath} did not reach storage: {method} answered {r.status_code}",
            status_code=r.status_code,
            detail=r.text,
        )


def _norm_value(v: Any) -> Any:
    """Normalize values into hashable, deterministic forms for the cache key."""
    # CodeRepository objects → their integer IDs (repository scoped vs global)
    if CodeRepository and isinstance(v, CodeRepository):
        return getattr(v, "id", v)

    # Common iterables → sorted tuples to ignore order in queries like name__in
    if isinstance(v, (set | list | tuple)):
        # Convert nested items too, just in case
        return tuple(sorted(_norm_value(x) for x in v))

    # Dicts → sorted (k,v) tuples
    if isinstance(v, dict):
        return tuple(sorted((k, _norm_value(val)) for k, val in v.items()))

    return v  # primitives pass through


def _norm_kwargs(kwargs: dict[str, Any]) -> tuple[tuple[str, Any], ...]:
    """Stable, hashable key from kwargs (order-insensitive)."""
    items = []
    for k, v in kwargs.items():
        # Special-case a big `name__in` so you don’t produce huge keys.
        if k == "name__in" and isinstance(v, (list | tuple | set)):
            items.append((k, tuple(sorted(str(x) for x in v))))
        else:
            items.append((k, _norm_value(v)))
    return tuple(sorted(items))


def _cached_call(cache: TTLCache, lock: RLock, kwargs: dict[str, Any], load):
    """``load()``'s answer for ``kwargs``, taken from ``cache`` while it holds one.

    This is what ``cachetools.cachedmethod`` did for the class methods below.
    cachetools 8 refuses that decorator under ``@classmethod`` (7 deprecates it),
    so the lookup is written out: the lock guards only the cache, ``load`` runs
    outside it, and an answer too large for the cache is returned without being
    kept.
    """
    key = _norm_kwargs(kwargs)
    with lock:
        try:
            return cache[key]
        except KeyError:
            pass
    value = load()
    try:
        with lock:
            return cache.setdefault(key, value)
    except ValueError:
        return value


class Secret(
    CurrentCodeRepositoryEnvironmentResourceMixin,
    AccessManagedObjectMixin,
    BasePydanticModel,
    BaseObjectOrm,
):
    """A sensitive value, such as a password or an API key, owned by one Organization Environment.

    Who may use a Secret is decided by its policies: `reader` sees it, its name
    and its versions' dates, never its value; `value_reader` also reads its
    current value; `editor` also reads earlier values, sets a new value,
    deletes it and sees who has access; `owner` also decides who has access.
    The person or workload that creates a Secret holds `owner`, and
    Organization admins hold every action. The policies go to people, workload
    identities and Teams. A Secret the platform manages cannot get a new value
    or be deleted, by anyone.

    `get()` and `get_by_uid()` read the current value. Without the Secret's
    `read_value` action they raise `PermissionDeniedError`, whose `payload`
    names the `required_action` and the `granting_policies`; `filter()` lists
    Secrets without their values.

    The access methods (`get_access()`, `attach_policy()`, `detach_policy()` and
    the others) read and change the policies. They address the Secret by its
    UID alone and need no Environment; reading, creating, changing and deleting
    Secrets use the current branch's Environment.
    """

    # `value` is a SecretStr once read, but a validation error would echo the
    # plaintext it was given.
    model_config = ConfigDict(hide_input_in_errors=True)

    HYDRATE_FILTER_GET_FROM_DETAIL: ClassVar[bool] = True
    FILTERSET_FIELDS: ClassVar[dict[str, list[str]]] = {
        "uid": ["in", "exact"],
        "name": ["in", "exact"],
    }
    FILTER_VALUE_NORMALIZERS: ClassVar[dict[str, str]] = {
        "uid": "uid",
        "name": "str",
        "name__in": "str",
    }

    uid: str | None = Field(None, description="Public uid of the secret.")
    name: str = Field(..., description="Secret name")
    value: SecretStr | None = Field(
        None,
        description="Secret value. The create endpoint may omit it in the response.",
        exclude=True,
    )
    organization_environment_uid: str | None = Field(
        None,
        description="Read-only UID of the owning Organization Environment.",
    )
    organization_environment_name: str | None = Field(
        None,
        description="Read-only name of the owning Organization Environment.",
    )

    @classmethod
    def create(
        cls,
        *,
        name: str,
        value: str,
        timeout: int | None = None,
    ) -> Secret:
        """
        Create a secret.

        Parameters
        ----------
        name:
            Secret name.
        value:
            Secret value. Stored as a string by the backend. The backend create
            response may omit the secret uid and value, so the returned model can
            have `uid=None` and `value=None`.
        timeout:
            Optional request timeout in seconds.
        """
        return super().create(name=name, value=value, timeout=timeout)


class Constant(
    CurrentCodeRepositoryEnvironmentResourceMixin,
    AccessManagedObjectMixin,
    BasePydanticModel,
    BaseObjectOrm,
):
    """A small, non-sensitive configuration value owned by one Organization Environment.

    Who may use a Constant is decided by its policies: `reader` sees it and its
    value; `editor` also changes its name and value, deletes it and sees who has
    access; `owner` also decides who has access. The person or workload that
    creates a Constant holds `owner`, and Organization admins hold every action.
    The policies go to people, workload identities and Teams.

    The access methods (`get_access()`, `attach_policy()`, `detach_policy()` and
    the others) read and change the policies. They address the Constant by its
    UID alone and need no Environment; reading, creating, changing and deleting
    Constants use the current branch's Environment.
    """

    FILTERSET_FIELDS: ClassVar[dict[str, list[str]]] = {
        "uid": ["in", "exact"],
        "name": ["in", "exact"],
    }
    FILTER_VALUE_NORMALIZERS: ClassVar[dict[str, str]] = {
        "uid": "uid",
        "name": "str",
        "name__in": "str",
    }

    uid: str | None = Field(None, description="Public UID of the constant.")

    name: str = Field(
        ...,
        max_length=255,
        description="UPPER_SNAKE_CASE; optional category via double-underscore, e.g. 'CURVE__US_TREASURIES'.",
    )
    value: Any = Field(
        ...,
        description="Small JSON value (string/number/bool/object/array). Keep it small (e.g., <=10KB).",
    )
    category: str | None = None
    organization_environment_uid: str | None = Field(
        None,
        description="Read-only UID of the owning Organization Environment.",
    )
    organization_environment_name: str | None = Field(
        None,
        description="Read-only name of the owning Organization Environment.",
    )

    # Class-level cache & lock (Pydantic ignores ClassVar)
    _filter_cache: ClassVar[TTLCache] = TTLCache(maxsize=512, ttl=600)
    _get_cache: ClassVar[TTLCache] = TTLCache(maxsize=1024, ttl=600)

    _cache_lock: ClassVar[RLock] = RLock()

    model_config = dict(from_attributes=True)  # allows .model_validate(from_orm_obj)

    @classmethod
    def filter(cls, **kwargs):
        # Delegate to your real filter (API/DB) only on cache miss
        return _cached_call(
            cls._filter_cache,
            cls._cache_lock,
            kwargs,
            lambda: super(Constant, cls).filter(**kwargs),
        )

    @classmethod
    def get(cls, **kwargs):
        # Delegate to the API only on a cache miss.
        return _cached_call(
            cls._get_cache,
            cls._cache_lock,
            kwargs,
            lambda: super(Constant, cls).get(**kwargs),
        )

    @classmethod
    def get_value(cls, name: str):
        return cls.get(name=name).value

    @classmethod
    def create(
        cls,
        *,
        name: str,
        value: Any,
        timeout: int | None = None,
    ) -> Constant:
        """
        Create a constant.

        Parameters
        ----------
        name:
            Constant name in UPPER_SNAKE_CASE. When the name contains `__`,
            the prefix before the first double underscore is used as the
            display category, for example `ASSETS__MASTER`.
        value:
            Small JSON-serializable value.
        timeout:
            Optional request timeout in seconds.
        """
        return super().create(name=name, value=value, timeout=timeout)

    @classmethod
    def invalidate_filter_cache(cls) -> None:
        cls._filter_cache.clear()

    @classmethod
    def create_constants_if_not_exist(cls, constants_to_create: dict):
        existing_constants = cls.filter(name__in=list(constants_to_create.keys()))
        existing_constants_names = [constant.name for constant in existing_constants]
        constants_to_register = {
            key: value
            for key, value in constants_to_create.items()
            if key not in existing_constants_names
        }
        return [
            cls.create(name=key, value=value)
            for key, value in constants_to_register.items()
        ]
