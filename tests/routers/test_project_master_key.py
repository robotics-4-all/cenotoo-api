"""Project endpoints called with organization-scoped master keys.

The fake key store from test_key_authorization mirrors migration 0002, so the
real resolve_api_key_principal / validate_api_key code runs against it.
The deployment organization is ORG_A. POST /projects keeps its existing
200 status for every caller.
"""
# pylint: disable=redefined-outer-name,import-outside-toplevel

import asyncio
import uuid
from collections import namedtuple
from datetime import datetime
from unittest.mock import AsyncMock, patch

import pytest
from fastapi.testclient import TestClient

from tests.test_key_authorization import (
    LEGACY_SECRET,
    ORG_A,
    ORG_B,
    PROJECT_A1,
    PROJECT_A2,
    PROJECT_ORG,
    SCOPED_READ_SECRET,
    SCOPED_WRITE_SECRET,
    FakeKeyStore,
    sha256,
)

ORG_C = uuid.uuid4()
MASTER_A_SECRET = "1" * 64
MASTER_B_SECRET = "2" * 64
MASTER_AB_SECRET = "3" * 64
MASTER_NONE_SECRET = "4" * 64

UserRow = namedtuple("UserRow", ["id", "username", "password", "role", "organization_id"])
ProjectRow = namedtuple(
    "ProjectRow",
    ["id", "organization_id", "project_name", "description", "tags", "creation_date"],
)

NEW_PROJECT = {"project_name": "new_proj", "description": "d", "tags": []}


def project_row(project_id):
    """Project row as returned by PostgreSQL."""
    return ProjectRow(project_id, PROJECT_ORG[project_id], "proj", "d", [], datetime(2026, 1, 1))


def fake_get_project_by_id(project_id, organization_id):
    """Mirror utilities.project_utils.get_project_by_id over PROJECT_ORG."""
    if PROJECT_ORG.get(project_id) != organization_id:
        return None
    return project_row(project_id)


@pytest.fixture
def store():
    """Key store with legacy, scoped read/write and scoped master keys."""
    fake = FakeKeyStore()
    fake.add(LEGACY_SECRET, "master", project_id=PROJECT_A1)
    fake.add(SCOPED_READ_SECRET, "read", organization_id=ORG_A, projects=[PROJECT_A1])
    fake.add(SCOPED_WRITE_SECRET, "write", organization_id=ORG_A, projects=[PROJECT_A2])
    fake.add(MASTER_A_SECRET, "master", orgs=[ORG_A])
    fake.add(MASTER_B_SECRET, "master", orgs=[ORG_B])
    fake.add(MASTER_AB_SECRET, "master", orgs=[ORG_A, ORG_B])
    fake.add(MASTER_NONE_SECRET, "master", orgs=[])
    with (
        patch("dependencies.pg_fetchone", side_effect=fake.fetchone),
        patch("dependencies.pg_execute", side_effect=fake.execute),
        patch("dependencies.get_project_by_id", side_effect=fake_get_project_by_id),
    ):
        yield fake


@pytest.fixture
def api(store):
    """Real app with the real auth dependencies; project->org lookup uses PROJECT_ORG."""
    del store
    from dependencies import get_organization_id
    from main import app

    def fake_org_id(project_id=None):
        """Resolve the organization of a project from PROJECT_ORG."""
        return PROJECT_ORG.get(project_id, ORG_A)

    app.dependency_overrides[get_organization_id] = fake_org_id
    with (
        patch("dependencies.get_organization_id", side_effect=fake_org_id),
        TestClient(app, raise_server_exceptions=False) as tc,
    ):
        yield tc
    app.dependency_overrides.clear()


@pytest.fixture
def create_svc():
    """Mocked create_project_service."""
    with patch("routers.project.create_project_service", new_callable=AsyncMock) as mock_svc:
        mock_svc.return_value = {"message": "Project new_proj created succesfully", "id": "x"}
        yield mock_svc


def key(secret):
    """X-API-Key header."""
    return {"X-API-Key": secret}


# ===================================================================
# POST /projects
# ===================================================================


class TestCreateProject:
    """Scoped master keys create projects in one of their granted organizations."""

    def test_single_org_master_defaults_to_its_org(self, api, create_svc):
        """Single org master defaults to its org."""
        response = api.post("/api/v1/projects", json=NEW_PROJECT, headers=key(MASTER_B_SECRET))
        assert response.status_code == 200
        assert create_svc.call_args[0][0] == ORG_B

    def test_single_org_master_accepts_its_org(self, api, create_svc):
        """Single org master accepts its org."""
        response = api.post(
            f"/api/v1/projects?organization_id={ORG_B}",
            json=NEW_PROJECT,
            headers=key(MASTER_B_SECRET),
        )
        assert response.status_code == 200
        assert create_svc.call_args[0][0] == ORG_B

    def test_single_org_master_rejects_other_org(self, api, create_svc):
        """Single org master rejects other org."""
        response = api.post(
            f"/api/v1/projects?organization_id={ORG_A}",
            json=NEW_PROJECT,
            headers=key(MASTER_B_SECRET),
        )
        assert response.status_code == 403
        create_svc.assert_not_called()

    def test_multi_org_master_requires_organization_id(self, api, create_svc):
        """Multi org master requires organization id."""
        response = api.post("/api/v1/projects", json=NEW_PROJECT, headers=key(MASTER_AB_SECRET))
        assert response.status_code == 422
        create_svc.assert_not_called()

    def test_multi_org_master_creates_in_granted_org(self, api, create_svc):
        """Multi org master creates in granted org."""
        response = api.post(
            f"/api/v1/projects?organization_id={ORG_B}",
            json=NEW_PROJECT,
            headers=key(MASTER_AB_SECRET),
        )
        assert response.status_code == 200
        assert create_svc.call_args[0][0] == ORG_B

    def test_multi_org_master_rejects_ungranted_org(self, api, create_svc):
        """Multi org master rejects ungranted org."""
        response = api.post(
            f"/api/v1/projects?organization_id={ORG_C}",
            json=NEW_PROJECT,
            headers=key(MASTER_AB_SECRET),
        )
        assert response.status_code == 403
        create_svc.assert_not_called()

    def test_master_without_grants_is_forbidden(self, api, create_svc):
        """Master without grants is forbidden."""
        response = api.post("/api/v1/projects", json=NEW_PROJECT, headers=key(MASTER_NONE_SECRET))
        assert response.status_code == 403
        create_svc.assert_not_called()

    @pytest.mark.parametrize("secret", [LEGACY_SECRET, SCOPED_READ_SECRET, SCOPED_WRITE_SECRET])
    def test_legacy_and_read_write_keys_are_forbidden(self, api, create_svc, secret):
        """Legacy and read write keys are forbidden."""
        response = api.post("/api/v1/projects", json=NEW_PROJECT, headers=key(secret))
        assert response.status_code == 403
        create_svc.assert_not_called()

    def test_unknown_key_is_unauthorized(self, api, create_svc):
        """Unknown key is unauthorized."""
        response = api.post("/api/v1/projects", json=NEW_PROJECT, headers=key("f" * 64))
        assert response.status_code == 401
        create_svc.assert_not_called()

    def test_no_credentials_is_unauthorized(self, api, create_svc):
        """No credentials is unauthorized."""
        response = api.post("/api/v1/projects", json=NEW_PROJECT)
        assert response.status_code == 401
        create_svc.assert_not_called()


# ===================================================================
# GET /projects
# ===================================================================


def summary(project_id):
    """ProjectResponse-shaped dict."""
    return {
        "project_id": str(project_id),
        "organization_id": str(PROJECT_ORG[project_id]),
        "organization_name": "org",
        "project_name": "proj",
        "description": "d",
        "tags": [],
        "creation_date": "2026-01-01",
    }


class TestListProjects:
    """Keys list the projects they reach."""

    def test_master_lists_projects_of_granted_orgs_only(self, api):
        """Master lists projects of granted orgs only."""
        by_org = {ORG_A: [summary(PROJECT_A1), summary(PROJECT_A2)]}
        with patch(
            "routers.project.get_all_projects_service",
            new_callable=AsyncMock,
            side_effect=lambda org_id: by_org.get(org_id, []),
        ) as mock_svc:
            response = api.get("/api/v1/projects", headers=key(MASTER_A_SECRET))
        assert response.status_code == 200
        assert response.json()["total"] == 2
        mock_svc.assert_awaited_once_with(ORG_A)

    @pytest.mark.parametrize("secret", [SCOPED_READ_SECRET, LEGACY_SECRET])
    def test_read_and_legacy_keys_list_their_projects(self, api, store, secret):
        """Read and legacy keys list their projects."""
        with (
            patch(
                "routers.project.get_api_key_projects_from_db",
                new_callable=AsyncMock,
                return_value=[project_row(PROJECT_A1)],
            ) as mock_db,
            patch("services.project_service.get_organization_by_id") as mock_org,
        ):
            mock_org.return_value.organization_name = "org_a"
            response = api.get("/api/v1/projects", headers=key(secret))
        assert response.status_code == 200
        items = response.json()["items"]
        assert [item["project_id"] for item in items] == [str(PROJECT_A1)]
        mock_db.assert_awaited_once_with(store.keys[sha256(secret)]["id"])

    def test_api_key_projects_query_covers_grants_and_legacy_binding(self):
        """Api key projects query covers grants and legacy binding."""
        from utilities import project_utils

        key_id = uuid.uuid4()
        with patch.object(project_utils, "pg_fetchall", return_value=[]) as mock_fetch:
            asyncio.run(project_utils.get_api_key_projects_from_db(key_id))
        query, params = mock_fetch.call_args[0]
        assert "api_key_projects" in query
        assert "api_keys" in query
        assert params == (key_id, key_id)


# ===================================================================
# GET / PUT / DELETE /projects/{project_id}
# ===================================================================


class TestProjectById:
    """Scoped master keys manage projects of their granted organizations."""

    def test_master_gets_project_in_granted_org(self, api):
        """Master gets project in granted org."""
        with patch("services.project_service.get_organization_by_id") as mock_org:
            mock_org.return_value.organization_name = "org_a"
            response = api.get(f"/api/v1/projects/{PROJECT_A1}", headers=key(MASTER_A_SECRET))
        assert response.status_code == 200
        assert response.json()["project_id"] == str(PROJECT_A1)

    def test_master_updates_project_in_granted_org(self, api):
        """Master updates project in granted org."""
        with patch("routers.project.update_project_service", new_callable=AsyncMock) as mock_svc:
            response = api.put(
                f"/api/v1/projects/{PROJECT_A1}",
                json={"description": "new", "tags": None},
                headers=key(MASTER_AB_SECRET),
            )
        assert response.status_code == 200
        mock_svc.assert_awaited_once()

    def test_master_deletes_project_in_granted_org(self, api):
        """Master deletes project in granted org."""
        with patch("routers.project.delete_project_service", new_callable=AsyncMock) as mock_svc:
            response = api.delete(f"/api/v1/projects/{PROJECT_A2}", headers=key(MASTER_A_SECRET))
        assert response.status_code == 200
        mock_svc.assert_awaited_once_with(PROJECT_A2)

    @pytest.mark.parametrize("method", ["get", "put", "delete"])
    def test_master_of_other_org_is_forbidden(self, api, method):
        """Master of other org is forbidden."""
        with (
            patch("routers.project.update_project_service", new_callable=AsyncMock) as upd,
            patch("routers.project.delete_project_service", new_callable=AsyncMock) as dele,
        ):
            kwargs = {"json": {"description": "x", "tags": None}} if method == "put" else {}
            response = getattr(api, method)(
                f"/api/v1/projects/{PROJECT_A1}", headers=key(MASTER_B_SECRET), **kwargs
            )
        assert response.status_code == 403
        upd.assert_not_called()
        dele.assert_not_called()

    @pytest.mark.parametrize("secret", [LEGACY_SECRET, SCOPED_READ_SECRET, SCOPED_WRITE_SECRET])
    def test_non_master_keys_cannot_update_or_delete(self, api, secret):
        """Non master keys cannot update or delete."""
        with (
            patch("routers.project.update_project_service", new_callable=AsyncMock) as upd,
            patch("routers.project.delete_project_service", new_callable=AsyncMock) as dele,
        ):
            put = api.put(
                f"/api/v1/projects/{PROJECT_A1}",
                json={"description": "x", "tags": None},
                headers=key(secret),
            )
            delete = api.delete(f"/api/v1/projects/{PROJECT_A1}", headers=key(secret))
        assert put.status_code == 403
        assert delete.status_code == 403
        upd.assert_not_called()
        dele.assert_not_called()

    def test_read_key_still_gets_its_granted_project(self, api):
        """Read key still gets its granted project."""
        with patch("services.project_service.get_organization_by_id") as mock_org:
            mock_org.return_value.organization_name = "org_a"
            granted = api.get(f"/api/v1/projects/{PROJECT_A1}", headers=key(SCOPED_READ_SECRET))
            other = api.get(f"/api/v1/projects/{PROJECT_A2}", headers=key(SCOPED_READ_SECRET))
        assert granted.status_code == 200
        assert other.status_code == 401


# ===================================================================
# JWT behaviour is unchanged
# ===================================================================


@pytest.fixture
def jwt_user():
    """Patch JWT verification; yields a setter for the logged-in user."""
    holder = {}
    with (
        patch("dependencies.verify_jwt_token", return_value="someone"),
        patch("dependencies.get_user_by_username", side_effect=lambda _: holder["user"]),
        patch(
            "dependencies.get_organization_by_id",
            side_effect=lambda oid: type("Org", (), {"id": oid})(),
        ),
        patch("dependencies.verify_project_access", side_effect=lambda _pid, user: user),
    ):
        yield holder


BEARER = {"Authorization": "Bearer token"}


class TestJwtUnchanged:
    """JWT callers act on their selected organization under multi-org rules."""

    def test_jwt_superadmin_creates_in_requested_org(self, api, create_svc, jwt_user):
        """Jwt superadmin creates in requested org."""
        jwt_user["user"] = UserRow(uuid.uuid4(), "u", "p", "superadmin", ORG_C)
        response = api.post(
            f"/api/v1/projects?organization_id={ORG_B}", json=NEW_PROJECT, headers=BEARER
        )
        assert response.status_code == 200
        assert create_svc.call_args[0][0] == ORG_B

    def test_jwt_admin_creates_in_own_org(self, api, create_svc, jwt_user):
        """Jwt admin creates in own org."""
        jwt_user["user"] = UserRow(uuid.uuid4(), "u", "p", "admin", ORG_A)
        response = api.post("/api/v1/projects", json=NEW_PROJECT, headers=BEARER)
        assert response.status_code == 200
        assert create_svc.call_args[0][0] == ORG_A

    def test_jwt_admin_of_other_org_is_forbidden(self, api, create_svc, jwt_user):
        """Jwt admin of other org is forbidden."""
        jwt_user["user"] = UserRow(uuid.uuid4(), "u", "p", "admin", ORG_C)
        response = api.post(
            f"/api/v1/projects?organization_id={ORG_A}", json=NEW_PROJECT, headers=BEARER
        )
        assert response.status_code == 403
        create_svc.assert_not_called()

    def test_jwt_lists_own_org(self, api, jwt_user):
        """Jwt lists own org."""
        jwt_user["user"] = UserRow(uuid.uuid4(), "u", "p", "admin", ORG_A)
        with patch(
            "routers.project.get_all_projects_service",
            new_callable=AsyncMock,
            return_value=[summary(PROJECT_A1)],
        ) as mock_svc:
            response = api.get("/api/v1/projects", headers=BEARER)
        assert response.status_code == 200
        mock_svc.assert_awaited_once_with(ORG_A, None)

    def test_jwt_deletes_project(self, api, jwt_user):
        """Jwt deletes project."""
        jwt_user["user"] = UserRow(uuid.uuid4(), "u", "p", "admin", ORG_A)
        with patch("routers.project.delete_project_service", new_callable=AsyncMock) as mock_svc:
            response = api.delete(f"/api/v1/projects/{PROJECT_A1}", headers=BEARER)
        assert response.status_code == 200
        mock_svc.assert_awaited_once_with(PROJECT_A1)
