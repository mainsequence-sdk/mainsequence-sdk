"""Base images: the ones Main Sequence publishes, an Organization's own, and the cloud account.

`CodeRepositoryBaseImage` reads `/code-repository-base-images/`,
`OrganizationBaseImage` reads and writes `/organization-base-images/`, and
`CloudTenancy.update_images()` posts to `/cloud-tenancies/{uid}/update-images/`.
"""

from __future__ import annotations

import datetime
import json

import pytest

import mainsequence.client.base as base_mod
import mainsequence.client.models_foundry as models_foundry_mod
from mainsequence.client import value_sets
from mainsequence.client.exceptions import BadRequestError, PermissionDeniedError
from mainsequence.client.models_foundry import (
    CloudTenancy,
    CloudTenancyImageUpdate,
    CodeRepositoryBaseImage,
    OrganizationBaseImage,
)

PLATFORM_IMAGE_UID = "61111111-1111-4111-8111-111111111111"
ORGANIZATION_IMAGE_UID = "c2a4f6e8-1b3d-4f5a-8c7e-9d0b1a2c3e4f"
CLOUD_TENANCY_UID = "0f9e8d7c-6b5a-4c3d-9e2f-1a0b9c8d7e6f"
BRANCH_UID = "81111111-1111-4111-8111-111111111111"
OTHER_BRANCH_UID = "82222222-2222-4222-8222-222222222222"
IMAGE_ADDRESS = "registry.example.test/research/python:3.13"
IMAGE_DIGEST = "sha256:" + "a" * 64
ROOT = base_mod.BaseObjectOrm.ROOT_URL.rstrip("/")


def platform_base_image_payload(**overrides) -> dict:
    payload = {
        "uid": PLATFORM_IMAGE_UID,
        "title": "Python 3.13",
        "description": "Python runtime",
        "code_repository_type": "python",
        "runtime": "python3.13",
        "is_default": True,
        "version": "v3.3.28",
        "tenancy_version": "v3.3.27",
        "update_available": True,
        "update_status": "",
        "update_error": "",
    }
    payload.update(overrides)
    return payload


def organization_base_image_payload(**overrides) -> dict:
    payload = {
        "uid": ORGANIZATION_IMAGE_UID,
        "title": "Research Python 3.13",
        "description": "With the vendor's drivers",
        "image": IMAGE_ADDRESS,
        "digest": IMAGE_DIGEST,
        "code_repository_type": "python",
        "runtime": "python",
        "tags": ["3.13"],
        "check_status": "pending",
        "check_detail": "",
        "checked_at": None,
        "creation_date": "2026-12-28T10:00:00Z",
    }
    payload.update(overrides)
    return payload


def cloud_tenancy_payload(**overrides) -> dict:
    payload = {
        "uid": CLOUD_TENANCY_UID,
        "provider": "azure",
        "provider_tenancy_id": "11111111-2222-4333-8444-555555555555",
        "name": "research",
        "display_name": "Research",
        "status": "active",
    }
    payload.update(overrides)
    return payload


class FakeResponse:
    def __init__(self, status_code, body=None):
        self.status_code = status_code
        self._body = body
        self.content = b"" if body is None else json.dumps(body).encode()
        self.text = self.content.decode()
        self.headers = {}

    def json(self):
        return self._body


@pytest.fixture
def backend(monkeypatch):
    """Answer the client's requests in order, and record what it sent."""

    def serve(*responses):
        queue = list(responses)
        sent = []

        def fake_make_request(*, s, loaders, r_type, url, payload, time_out=None):
            sent.append((r_type, url, payload, time_out))
            return queue.pop(0)

        for module in (base_mod, models_foundry_mod):
            monkeypatch.setattr(module, "make_request", fake_make_request)
        for model in (CodeRepositoryBaseImage, OrganizationBaseImage, CloudTenancy):
            monkeypatch.setattr(model, "build_session", classmethod(lambda cls: object()))
        return sent

    return serve


@pytest.fixture(autouse=True)
def _forget_reported_values():
    value_sets._reset_reported_unknown_values()
    yield
    value_sets._reset_reported_unknown_values()


# --- Base images Main Sequence publishes ------------------------------------------


def test_platform_base_image_reads_its_version_and_update_state():
    image = CodeRepositoryBaseImage.model_validate(platform_base_image_payload())

    assert image.version == "v3.3.28"
    assert image.tenancy_version == "v3.3.27"
    assert image.update_available is True
    assert image.update_status == ""
    assert image.update_error == ""


@pytest.mark.parametrize("update_status", ["pending", "running", "succeeded", "failed", ""])
def test_platform_base_image_reads_every_update_status(update_status):
    image = CodeRepositoryBaseImage.model_validate(
        platform_base_image_payload(
            update_status=update_status,
            update_error="The copy timed out." if update_status == "failed" else "",
        )
    )

    assert image.update_status == update_status


def test_a_status_this_release_does_not_declare_is_kept_as_sent():
    platform_image = CodeRepositoryBaseImage.model_validate(
        platform_base_image_payload(update_status="queued")
    )
    organization_image = OrganizationBaseImage.model_validate(
        organization_base_image_payload(check_status="checking")
    )

    assert platform_image.update_status == "queued"
    assert organization_image.check_status == "checking"


def test_platform_base_image_without_update_fields_still_parses():
    # A cloud account that holds no version yet, and a base image nested in
    # another object, which carries its UID, title and description alone.
    without_version = CodeRepositoryBaseImage.model_validate(
        platform_base_image_payload(version=None, tenancy_version=None, update_available=False)
    )
    nested = CodeRepositoryBaseImage.model_validate(
        {"uid": PLATFORM_IMAGE_UID, "title": "Python", "description": "Python runtime"}
    )

    assert without_version.version is None
    assert without_version.tenancy_version is None
    assert without_version.update_available is False
    assert nested.version is None
    assert nested.tenancy_version is None
    assert nested.update_available is None
    assert nested.update_status is None
    assert nested.update_error is None


def test_platform_base_images_are_listed_for_every_repository_type(backend):
    sent = backend(
        FakeResponse(
            200,
            [
                platform_base_image_payload(),
                platform_base_image_payload(
                    uid="62222222-2222-4222-8222-222222222222",
                    title="Node 22",
                    code_repository_type="node",
                ),
            ],
        )
    )

    images = CodeRepositoryBaseImage.filter(timeout=7)

    assert sent == [("GET", f"{ROOT}/code-repository-base-images/", {}, 7)]
    assert [image.code_repository_type for image in images] == ["python", "node"]


# --- An Organization's own base images --------------------------------------------


def test_organization_base_image_reads_the_registered_image():
    image = OrganizationBaseImage.model_validate(organization_base_image_payload())

    assert image.uid == ORGANIZATION_IMAGE_UID
    assert image.title == "Research Python 3.13"
    assert image.description == "With the vendor's drivers"
    assert image.image == IMAGE_ADDRESS
    assert image.digest == IMAGE_DIGEST
    assert image.code_repository_type == "python"
    assert image.runtime == "python"
    assert image.tags == ["3.13"]
    assert image.check_status == "pending"
    assert image.check_detail == ""
    assert image.checked_at is None
    assert image.creation_date == datetime.datetime(2026, 12, 28, 10, tzinfo=datetime.UTC)


@pytest.mark.parametrize(
    ("check_status", "check_detail"),
    [
        ("pending", ""),
        ("ready", ""),
        ("failed", "The image has no pip."),
    ],
)
def test_organization_base_image_reads_every_check_status(check_status, check_detail):
    image = OrganizationBaseImage.model_validate(
        organization_base_image_payload(
            check_status=check_status,
            check_detail=check_detail,
            checked_at=None if check_status == "pending" else "2026-12-28T11:30:00Z",
        )
    )

    assert image.check_status == check_status
    assert image.check_detail == check_detail
    assert (image.checked_at is None) is (check_status == "pending")


def test_organization_base_image_without_a_type_still_parses():
    # A platform that does not send the type yet, and an image nested in a
    # branch, which can carry fewer fields.
    payload = organization_base_image_payload()
    payload.pop("code_repository_type")
    without_type = OrganizationBaseImage.model_validate(payload)
    nested = OrganizationBaseImage.model_validate(
        {"uid": ORGANIZATION_IMAGE_UID, "title": "Research Python 3.13"}
    )

    assert without_type.code_repository_type is None
    assert without_type.image == IMAGE_ADDRESS
    assert nested.code_repository_type is None


def test_a_type_this_release_does_not_name_is_kept_as_sent():
    image = OrganizationBaseImage.model_validate(
        organization_base_image_payload(code_repository_type="vite_react")
    )

    assert image.code_repository_type == "vite_react"


def test_organization_base_images_are_listed_across_pages(backend):
    second_page = f"{ROOT}/organization-base-images/?page=2&search=python"
    sent = backend(
        FakeResponse(
            200,
            {
                "count": 2,
                "next": second_page,
                "previous": None,
                "results": [organization_base_image_payload()],
            },
        ),
        FakeResponse(
            200,
            {
                "count": 2,
                "next": None,
                "previous": f"{ROOT}/organization-base-images/?search=python",
                "results": [
                    organization_base_image_payload(
                        uid="d3b5a7c9-2c4e-4a6b-9d8f-0e1c2b3d4f5a",
                        check_status="ready",
                    )
                ],
            },
        ),
    )

    images = OrganizationBaseImage.filter(search="python")

    assert sent == [
        ("GET", f"{ROOT}/organization-base-images/", {"params": {"search": "python"}}, None),
        ("GET", second_page, {}, None),
    ]
    assert [image.check_status for image in images] == ["pending", "ready"]


def test_organization_base_images_take_no_other_filter():
    with pytest.raises(ValueError, match="Unsupported OrganizationBaseImage filter"):
        OrganizationBaseImage.filter(title="Research Python 3.13")


def test_registering_posts_the_title_the_description_the_address_and_the_type(backend):
    sent = backend(FakeResponse(201, organization_base_image_payload()))

    image = OrganizationBaseImage.create(
        image=IMAGE_ADDRESS,
        title="Research Python 3.13",
        description="With the vendor's drivers",
        code_repository_type="python",
        timeout=30,
    )

    assert sent == [
        (
            "POST",
            f"{ROOT}/organization-base-images/",
            {
                "json": {
                    "title": "Research Python 3.13",
                    "description": "With the vendor's drivers",
                    "image": IMAGE_ADDRESS,
                    "code_repository_type": "python",
                }
            },
            30,
        )
    ]
    assert image.uid == ORGANIZATION_IMAGE_UID
    assert image.digest == IMAGE_DIGEST
    assert image.code_repository_type == "python"


def test_registering_without_a_type_sends_python(backend):
    sent = backend(FakeResponse(201, organization_base_image_payload()))

    OrganizationBaseImage.create(image=IMAGE_ADDRESS, title="Research Python 3.13")

    assert sent[0][2] == {
        "json": {
            "title": "Research Python 3.13",
            "description": "",
            "image": IMAGE_ADDRESS,
            "code_repository_type": "python",
        }
    }


def test_registering_for_another_type_sends_it_and_keeps_the_platform_reason(backend):
    reason = "An image of your own can be registered for Python repositories only."
    sent = backend(FakeResponse(400, {"detail": [reason]}))

    with pytest.raises(BadRequestError) as raised:
        OrganizationBaseImage.create(
            image=IMAGE_ADDRESS,
            title="Research Vite",
            code_repository_type="vite_react",
        )

    assert sent[0][2]["json"]["code_repository_type"] == "vite_react"
    assert raised.value.payload == {"detail": [reason]}


def test_a_refused_registration_keeps_the_platform_reasons(backend):
    reason = "The image runs Python 3.11. A base image needs Python 3.13 or newer."
    backend(FakeResponse(400, {"detail": [reason]}))

    with pytest.raises(BadRequestError) as raised:
        OrganizationBaseImage.create(image=IMAGE_ADDRESS, title="Research Python 3.11")

    assert raised.value.payload == {"detail": [reason]}


def test_removing_deletes_the_image_by_its_uid(backend):
    sent = backend(FakeResponse(204))
    image = OrganizationBaseImage.model_validate(organization_base_image_payload())

    assert image.delete(timeout=9) is None

    assert sent == [("DELETE", f"{ROOT}/organization-base-images/{ORGANIZATION_IMAGE_UID}/", {}, 9)]


def test_removing_an_image_branches_build_on_is_refused_with_the_reason(backend):
    reason = "This base image cannot be removed while branches build on it: analytics (main)."
    backend(FakeResponse(400, {"detail": [reason]}))
    image = OrganizationBaseImage.model_validate(organization_base_image_payload())

    with pytest.raises(BadRequestError) as raised:
        image.delete()

    assert raised.value.payload == {"detail": [reason]}


# --- The cloud account ------------------------------------------------------------


def test_cloud_tenancy_reads_what_choosing_an_account_needs():
    tenancy = CloudTenancy.model_validate(
        {**cloud_tenancy_payload(), "region": "westeurope", "created_at": "2026-12-01T08:00:00Z"}
    )

    assert tenancy.uid == CLOUD_TENANCY_UID
    assert tenancy.provider == "azure"
    assert tenancy.provider_tenancy_id == "11111111-2222-4333-8444-555555555555"
    assert tenancy.name == "research"
    assert tenancy.display_name == "Research"
    assert tenancy.status == "active"
    assert "title" not in CloudTenancy.model_fields
    assert "region" not in tenancy.__dict__


def test_cloud_tenancies_are_listed_across_pages(backend):
    second_page = f"{ROOT}/cloud-tenancies/?page=2"
    sent = backend(
        FakeResponse(
            200,
            {
                "count": 2,
                "next": second_page,
                "previous": None,
                "results": [cloud_tenancy_payload()],
            },
        ),
        FakeResponse(
            200,
            {
                "count": 2,
                "next": None,
                "previous": f"{ROOT}/cloud-tenancies/",
                "results": [
                    cloud_tenancy_payload(
                        uid="1a2b3c4d-5e6f-4a7b-8c9d-0e1f2a3b4c5d",
                        provider="gcp",
                        display_name="",
                        name="production",
                    )
                ],
            },
        ),
    )

    tenancies = CloudTenancy.filter()

    assert sent == [
        ("GET", f"{ROOT}/cloud-tenancies/", {}, None),
        ("GET", second_page, {}, None),
    ]
    assert [tenancy.provider for tenancy in tenancies] == ["azure", "gcp"]


@pytest.mark.parametrize(
    ("status_code", "started"),
    [(202, True), (200, False)],
    ids=["a-copy-started", "nothing-to-copy"],
)
def test_update_images_posts_the_branches_and_says_whether_a_copy_started(
    backend, status_code, started
):
    sent = backend(FakeResponse(status_code, cloud_tenancy_payload()))
    tenancy = CloudTenancy.model_construct(uid=CLOUD_TENANCY_UID)

    update = tenancy.update_images(branch_uids=[BRANCH_UID, OTHER_BRANCH_UID], timeout=12)

    assert sent == [
        (
            "POST",
            f"{ROOT}/cloud-tenancies/{CLOUD_TENANCY_UID}/update-images/",
            {"json": {"branch_uids": [BRANCH_UID, OTHER_BRANCH_UID]}},
            12,
        )
    ]
    assert isinstance(update, CloudTenancyImageUpdate)
    assert update.started is started
    assert update.cloud_tenancy.uid == CLOUD_TENANCY_UID
    assert update.cloud_tenancy.display_name == "Research"


def test_update_images_sends_an_empty_list_when_no_branch_is_named(backend):
    sent = backend(FakeResponse(202, cloud_tenancy_payload()))

    CloudTenancy.model_construct(uid=CLOUD_TENANCY_UID).update_images()

    assert sent[0][2] == {"json": {"branch_uids": []}}


def test_update_images_without_the_action_is_refused(backend):
    refusal = {
        "detail": "This needs the cloud-tenancies.operate action.",
        "code": "missing_action",
        "required_action": "cloud-tenancies.operate",
    }
    backend(FakeResponse(403, refusal))

    with pytest.raises(PermissionDeniedError) as raised:
        CloudTenancy.model_construct(uid=CLOUD_TENANCY_UID).update_images()

    assert raised.value.payload == refusal
    assert "This needs the cloud-tenancies.operate action." in str(raised.value)
