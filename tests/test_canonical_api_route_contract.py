import ast
import pathlib

REPO_ROOT = pathlib.Path(__file__).resolve().parents[1]
ROUTE_SOURCE_FILES = [
    *sorted((REPO_ROOT / "mainsequence" / "client").rglob("*.py")),
    REPO_ROOT / "mainsequence" / "cli" / "api.py",
    REPO_ROOT / "mainsequence" / "logconf.py",
]
REMOVED_API_ROOTS = (
    "/orm/api/",
    "/user/api/",
    "/customer-success/api/",
    "/api/v1/command_center/",
)


def test_maintained_clients_do_not_reference_removed_api_roots():
    violations = []
    for source_file in ROUTE_SOURCE_FILES:
        source = source_file.read_text(encoding="utf-8")
        for removed_root in REMOVED_API_ROOTS:
            if removed_root in source:
                violations.append(f"{source_file.relative_to(REPO_ROOT)}: {removed_root}")

    assert violations == []


def test_literal_action_path_segments_are_kebab_case():
    violations = []
    for source_file in ROUTE_SOURCE_FILES:
        tree = ast.parse(source_file.read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if not isinstance(node, ast.Constant) or not isinstance(node.value, str):
                continue
            value = node.value.strip()
            if not value.startswith("/"):
                continue
            path = value.split("?", 1)[0]
            if not (path.endswith("/") or "?" in value):
                continue
            invalid_segments = [segment for segment in path.split("/") if "_" in segment]
            if invalid_segments:
                violations.append(f"{source_file.relative_to(REPO_ROOT)}:{node.lineno}: {value}")

    assert violations == []


def test_cli_auth_and_resource_roots_match_backend_contract():
    from mainsequence.cli.api import AUTH_PATHS
    from mainsequence.client.agent_runtime_models import Agent, AgentSession
    from mainsequence.client.base import BaseObjectOrm
    from mainsequence.client.github_issues import GitHubIssue, GitHubIssueOperation
    from mainsequence.client.models_foundry import CloudTenancy, OrganizationBaseImage
    from mainsequence.client.models_user import Notification, Organization, Team

    assert AUTH_PATHS == {
        "authorize": "/auth/cli/authorize/",
        "cli_token": "/auth/cli/token/",
        "cli_revoke": "/auth/cli/revoke/",
        "refresh": "/auth/jwt-token/token/refresh/",
        "logout": "/auth/jwt-token/logout/",
        "mcp_cli_handoff_start": "/auth/mcp/cli-handoff/start/",
    }
    resource_endpoints = set(BaseObjectOrm.END_POINTS.values()) | {
        Agent.ENDPOINT,
        AgentSession.ENDPOINT,
        CloudTenancy.ENDPOINT,
        GitHubIssue.ENDPOINT,
        GitHubIssueOperation.ENDPOINT,
        Notification.ENDPOINT,
        Organization.ENDPOINT,
        OrganizationBaseImage.ENDPOINT,
        Team.ENDPOINT,
    }
    assert resource_endpoints == {
        "agent-sessions",
        "agents",
        "artifacts",
        "buckets",
        "cloud-tenancies",
        "constants",
        "deployment-runs",
        "github-organizations",
        "github-issue-operations",
        "github-issues",
        "job-runs",
        "jobs",
        "notifications",
        "organization-base-images",
        "organization-projects",
        "organizations",
        "code-repository-base-images",
        "code-repository-branches",
        "code-repository-images",
        "github-repository-bindings",
        "code-repository-resources",
        "code-repositories",
        "resource-releases",
        "secrets",
        "teams",
        "users",
    }


def test_client_auth_provider_routes_match_backend_contract(monkeypatch):
    from mainsequence.client import utils

    monkeypatch.setattr(utils, "API_ENDPOINT", "https://backend.example/api/v1")
    monkeypatch.setattr(utils, "AUTH_ENDPOINT", "https://backend.example")

    jwt_provider = utils.JWTAuthProvider(
        access_token="access",
        refresh_token="refresh",
    )
    runtime_provider = utils.RuntimeCredentialAuthProvider(credential_id="credential-id")

    assert jwt_provider.obtain_url == "https://backend.example/auth/jwt-token/token/"
    assert jwt_provider.refresh_url == "https://backend.example/auth/jwt-token/token/refresh/"
    assert runtime_provider.token_url == "https://backend.example/api/v1/runtime-credentials/token/"


def test_removed_backend_actions_are_not_exposed_by_client_models():
    from mainsequence.client import models_user
    from mainsequence.client.agent_runtime_models import Agent
    from mainsequence.client.models_foundry import (
        Artifact,
        Bucket,
        CodeRepository,
        CodeRepositoryBranch,
        Constant,
        GitHubRepositoryBinding,
        OrganizationProject,
        Secret,
    )
    from mainsequence.client.models_helpers import Job, ResourceRelease
    from mainsequence.client.models_user import Team

    view_and_edit_sharing = (
        "can_view",
        "can_edit",
        "users_can_view",
        "users_can_edit",
        "list_users_can_view",
        "list_users_can_edit",
        "add_to_view",
        "add_to_edit",
        "remove_from_view",
        "remove_from_edit",
        "add_team_to_view",
        "add_team_to_edit",
        "remove_team_from_view",
        "remove_team_from_edit",
    )

    removed_actions = {
        GitHubRepositoryBinding: ("import_branch",),
        # Jobs serve policies too; they never had the view and edit sharing methods.
        Job: (
            "bulk_get_or_create",
            "create_from_configuration",
            "sync_jobs",
            *view_and_edit_sharing,
        ),
        # Teams serve policies: candidate-members, manage-members and the view and
        # edit sharing routes are gone.
        Team: (
            "list_candidate_members",
            "manage_members",
            "add_members",
            "remove_members",
            *view_and_edit_sharing,
        ),
        # Constants, Secrets and Buckets serve policies: the view and edit sharing routes are gone.
        Constant: view_and_edit_sharing,
        Secret: view_and_edit_sharing,
        Bucket: view_and_edit_sharing,
        # So do code repositories, their branches and Projects.
        CodeRepository: view_and_edit_sharing,
        CodeRepositoryBranch: view_and_edit_sharing,
        OrganizationProject: view_and_edit_sharing,
        # And Agents, resource releases and Artifacts.
        Agent: view_and_edit_sharing,
        ResourceRelease: view_and_edit_sharing,
        Artifact: view_and_edit_sharing,
    }
    violations = [
        f"{model.__name__}.{method_name}"
        for model, method_names in removed_actions.items()
        for method_name in method_names
        if hasattr(model, method_name)
    ]

    assert violations == []
    assert not hasattr(models_user, "TeamMembershipUpdateResult")


def test_the_view_and_edit_sharing_types_are_gone():
    from mainsequence import client
    from mainsequence.client import base, models_user

    sharing_types = (
        "PermissionManagedObjectMixin",
        "ShareableObjectMixin",
        "ShareableAccessState",
        "ShareableTeamSummary",
    )
    exposed = [
        f"{module.__name__}.{name}"
        for module in (base, models_user, client)
        for name in sharing_types
        if hasattr(module, name)
    ]

    assert exposed == []


def test_repositories_branches_and_projects_serve_the_access_routes_by_uid():
    from mainsequence.client.base import BaseObjectOrm
    from mainsequence.client.models_foundry import (
        CodeRepository,
        CodeRepositoryBranch,
        OrganizationProject,
    )
    from mainsequence.client.object_access import AccessManagedObjectMixin

    uid = "11111111-1111-4111-8111-111111111111"
    root = BaseObjectOrm.ROOT_URL.rstrip("/")
    routes = {
        CodeRepository: "code-repositories",
        CodeRepositoryBranch: "code-repository-branches",
        OrganizationProject: "organization-projects",
    }
    for model, endpoint in routes.items():
        assert issubclass(model, AccessManagedObjectMixin)
        instance = model.model_construct(uid=uid)
        assert instance.get_action_url("access") == f"{root}/{endpoint}/{uid}/access/"
        assert instance.get_action_url("access/bindings") == (
            f"{root}/{endpoint}/{uid}/access/bindings/"
        )


def test_agents_releases_jobs_and_artifacts_serve_the_access_routes_by_uid():
    from mainsequence.client.agent_runtime_models import Agent
    from mainsequence.client.base import BaseObjectOrm
    from mainsequence.client.models_foundry import Artifact
    from mainsequence.client.models_helpers import Job, ResourceRelease
    from mainsequence.client.object_access import AccessManagedObjectMixin

    uid = "11111111-1111-4111-8111-111111111111"
    root = BaseObjectOrm.ROOT_URL.rstrip("/")
    routes = {
        Agent: "agents",
        ResourceRelease: "resource-releases",
        Job: "jobs",
        Artifact: "artifacts",
    }
    for model, endpoint in routes.items():
        assert issubclass(model, AccessManagedObjectMixin)
        instance = model.model_construct(uid=uid)
        assert instance.get_action_url("access") == f"{root}/{endpoint}/{uid}/access/"
        assert instance.get_action_url("access/bindings") == (
            f"{root}/{endpoint}/{uid}/access/bindings/"
        )
        assert instance.get_action_url("access/explain") == (
            f"{root}/{endpoint}/{uid}/access/explain/"
        )


def test_cli_does_not_reintroduce_legacy_numeric_detail_routes_or_agent_runs():
    from mainsequence.cli import api
    from mainsequence.client import agent_runtime_models

    cli_sources = "\n".join(
        (REPO_ROOT / "mainsequence" / "cli" / name).read_text(encoding="utf-8")
        for name in ("api.py", "cli.py")
    )
    assert "pk=int(" not in cli_sources
    assert '"job__id"' not in cli_sources
    assert '"data_source__id"' not in cli_sources
    assert "--data-source-id" not in cli_sources
    assert "AgentRun" not in cli_sources
    assert "/auth/rest-auth/user/" not in cli_sources
    assert not hasattr(api, "list_agent_runs")
    assert not hasattr(api, "get_agent_run")
    for retired_sharing in (
        "list_team_users_can_view",
        "list_team_users_can_edit",
        "add_team_user_to_view",
        "add_team_user_to_edit",
        "remove_team_user_from_view",
        "remove_team_user_from_edit",
        "list_constant_users_can_view",
        "list_constant_users_can_edit",
        "add_constant_user_to_view",
        "add_constant_user_to_edit",
        "remove_constant_user_from_view",
        "remove_constant_user_from_edit",
        "add_constant_team_to_view",
        "add_constant_team_to_edit",
        "remove_constant_team_from_view",
        "remove_constant_team_from_edit",
        "list_secret_users_can_view",
        "list_secret_users_can_edit",
        "add_secret_user_to_view",
        "add_secret_user_to_edit",
        "remove_secret_user_from_view",
        "remove_secret_user_from_edit",
        "add_secret_team_to_view",
        "add_secret_team_to_edit",
        "remove_secret_team_from_view",
        "remove_secret_team_from_edit",
        "list_code_repository_users_can_view",
        "list_code_repository_users_can_edit",
        "add_code_repository_user_to_view",
        "add_code_repository_user_to_edit",
        "remove_code_repository_user_from_view",
        "remove_code_repository_user_from_edit",
        "add_code_repository_team_to_view",
        "add_code_repository_team_to_edit",
        "remove_code_repository_team_from_view",
        "remove_code_repository_team_from_edit",
        "list_agent_users_can_view",
        "list_agent_users_can_edit",
        "add_agent_user_to_view",
        "add_agent_user_to_edit",
        "remove_agent_user_from_view",
        "remove_agent_user_from_edit",
        "add_agent_team_to_view",
        "add_agent_team_to_edit",
        "remove_agent_team_from_view",
        "remove_agent_team_from_edit",
        "_get_shareable_object_access_state",
        "_mutate_shareable_object_access",
        "_mutate_shareable_object_team_access",
    ):
        assert not hasattr(api, retired_sharing)
    assert not hasattr(agent_runtime_models, "AgentRun")
