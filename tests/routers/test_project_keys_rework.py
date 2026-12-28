"""Tests for the reworked /projects/{id}/keys endpoints (scoped keys).

Superadmin JWTs and organization-scoped master keys may manage project keys.
"""
# pylint: disable=redefined-outer-name,import-outside-toplevel

import uuid
from collections import namedtuple
from datetime import UTC, datetime
from unittest.mock import patch

import pytest
from fastapi import HTTPException

from tests.routers.test_project_master_key import (
    MASTER_A_SECRET,
    MASTER_NONE_SECRET,
    fake_get_project_by_id,
)
from tests.test_key_authorization import (
    LEGACY_SECRET,
    ORG_A,
    ORG_B,
    PROJECT_A1,
    PROJECT_B1,
    PROJECT_ORG,
    SCOPED_READ_SECRET,
    SCOPED_WRITE_SECRET,
    FakeKeyStore,
)

SECRET = "raw-secret-shown-once"
HASH = "f" * 64

KeyRow = namedtuple(
    "KeyRow",
    ["id", "api_key", "key_type", "name", "scope", "status", "created_at"],
)
User = namedtuple("User", ["id", "username", "role", "organization_id"])


def key_row(**overrides):
    """Return a row as produced by fetch_keys_reaching_project."""
    values = {
        "id": uuid.uuid4(),
        "api_key": HASH,
        "key_type": "read",
        "name": "test_project-read",
        "scope": "scoped",
        "status": "active",
        "created_at": datetime(2026, 1, 1, tzinfo=UTC),
    }
    values.update(overrides)
    return KeyRow(**values)


def created_key(project_id, **overrides):
    """Return a key dict as produced by utilities.api_keys_utils."""
    key = {
        "id": uuid.uuid4(),
        "name": "test_project-write",
        "key_type": "write",
        "scope": "scoped",
        "organization_id": uuid.uuid4(),
        "organization_ids": [],
        "project_ids": [project_id],
        "legacy_project_id": None,
        "created_by": uuid.uuid4(),
        "created_at": datetime(2026, 1, 1, tzinfo=UTC),
        "last_used_at": None,
        "expires_at": None,
        "revoked_at": None,
        "status": "active",
    }
    key.update(overrides)
    return key


@pytest.fixture
def project(client):
    """The project returned by the overridden check_project_exists dependency."""
    from dependencies import check_project_exists
    from main import app

    del client
    return app.dependency_overrides[check_project_exists]()


@pytest.fixture
def real_superadmin_check(client):
    """Drop the conftest superadmin bypasses so the real dependencies run."""
    from dependencies import verify_superadmin, verify_superadmin_or_scoped_master
    from main import app

    app.dependency_overrides.pop(verify_superadmin, None)
    app.dependency_overrides.pop(verify_superadmin_or_scoped_master, None)
    return client


@pytest.fixture
def key_store():
    """Key store with legacy, scoped read/write and scoped master keys."""
    fake = FakeKeyStore()
    fake.add(LEGACY_SECRET, "master", project_id=PROJECT_A1)
    fake.add(SCOPED_READ_SECRET, "read", organization_id=ORG_A, projects=[PROJECT_A1])
    fake.add(SCOPED_WRITE_SECRET, "write", organization_id=ORG_A, projects=[PROJECT_A1])
    fake.add(MASTER_A_SECRET, "master", orgs=[ORG_A])
    fake.add(MASTER_NONE_SECRET, "master", orgs=[])
    return fake


@pytest.fixture
def real_key_manager_check(client, key_store):
    """Run the real key manager and project dependencies against the fake key store.

    The conftest overrides are removed for the test and restored afterwards.
    Projects resolve to their organization through PROJECT_ORG.
    """
    from dependencies import (
        check_project_exists,
        get_organization_id,
        verify_superadmin,
        verify_superadmin_or_scoped_master,
    )
    from main import app

    def fake_org_id(project_id=None):
        """Resolve the organization of a project from PROJECT_ORG."""
        return PROJECT_ORG.get(project_id, ORG_A)

    saved = {
        dependency: app.dependency_overrides.pop(dependency, None)
        for dependency in (
            verify_superadmin,
            verify_superadmin_or_scoped_master,
            check_project_exists,
            get_organization_id,
        )
    }
    app.dependency_overrides[get_organization_id] = fake_org_id
    with (
        patch("dependencies.pg_fetchone", side_effect=key_store.fetchone),
        patch("dependencies.pg_execute", side_effect=key_store.execute),
        patch("dependencies.get_project_by_id", side_effect=fake_get_project_by_id),
        patch("services.project_keys_service.get_project_organization_id", PROJECT_ORG.get),
    ):
        yield client
    app.dependency_overrides.pop(get_organization_id, None)
    for dependency, override in saved.items():
        if override is not None:
            app.dependency_overrides[dependency] = override


class TestAccessControl:
    """Only superadmin JWTs and organization-scoped master keys may manage project keys."""

    @pytest.mark.parametrize(
        ("method", "path", "body"),
        [
            ("POST", "", {"key_type": "read"}),
            ("GET", "", None),
            ("PUT", "/regenerate", {"key_value": "a" * 64}),
            ("DELETE", "/delete_keys?key_category=all", None),
            ("DELETE", "/delete_key", {"key_value": "a" * 64}),
            ("PUT", f"/{uuid.uuid4()}/regenerate", None),
            ("DELETE", f"/{uuid.uuid4()}", None),
        ],
    )
    def test_admin_jwt_gets_403(self, real_superadmin_check, sample_project_id, method, path, body):
        """An organization admin JWT is refused on every project key route."""
        admin = User(uuid.uuid4(), "orgadmin", "admin", uuid.uuid4())
        with (
            patch("dependencies.verify_jwt_token", return_value="orgadmin"),
            patch("dependencies.get_user_by_username", return_value=admin),
            patch("services.project_keys_service.create_api_key") as mock_create,
            patch("services.project_keys_service.fetch_keys_reaching_project") as mock_fetch,
        ):
            resp = real_superadmin_check.request(
                method,
                f"/api/v1/projects/{sample_project_id}/keys{path}",
                json=body,
                headers={"Authorization": "Bearer token"},
            )
        assert resp.status_code == 403
        mock_create.assert_not_called()
        mock_fetch.assert_not_called()

    @pytest.mark.parametrize(
        "secret",
        [LEGACY_SECRET, SCOPED_READ_SECRET, SCOPED_WRITE_SECRET, MASTER_NONE_SECRET],
        ids=["legacy-master", "scoped-read", "scoped-write", "master-without-grants"],
    )
    def test_non_manager_api_key_is_refused(self, real_key_manager_check, secret):
        """Legacy master, read/write and ungranted master keys never manage project keys."""
        with (
            patch("services.project_keys_service.create_api_key") as mock_create,
            patch("services.project_keys_service.create_managed_project_key") as mock_managed,
        ):
            resp = real_key_manager_check.post(
                f"/api/v1/projects/{PROJECT_A1}/keys",
                json={"key_type": "write"},
                headers={"X-API-Key": secret},
            )
        assert resp.status_code == 403
        mock_create.assert_not_called()
        mock_managed.assert_not_called()

    def test_no_credentials_is_401(self, real_key_manager_check):
        """Without a JWT or API key the request is unauthenticated."""
        with patch("services.project_keys_service.create_api_key") as mock_create:
            resp = real_key_manager_check.post(
                f"/api/v1/projects/{PROJECT_A1}/keys", json={"key_type": "write"}
            )
        assert resp.status_code == 401
        mock_create.assert_not_called()


class TestScopedMasterKey:
    """A master key granted ORG_A manages the keys of ORG_A projects only."""

    @pytest.fixture
    def master(self, real_key_manager_check):
        """Client and headers of the ORG_A master key."""
        return real_key_manager_check, {"X-API-Key": MASTER_A_SECRET}

    def test_list(self, master):
        """Listing returns the read/write keys of an ORG_A project."""
        api, headers = master
        rows = [key_row(), key_row(key_type="master", api_key="e" * 64)]
        with patch(
            "services.project_keys_service.fetch_keys_reaching_project", return_value=rows
        ) as mock_fetch:
            resp = api.get(f"/api/v1/projects/{PROJECT_A1}/keys", headers=headers)

        assert resp.status_code == 200
        assert [item["id"] for item in resp.json()] == [str(rows[0].id)]
        mock_fetch.assert_called_once_with(PROJECT_A1, "all")

    @pytest.mark.parametrize("key_type", ["read", "write"])
    def test_create(self, master, key_type):
        """Creating a read/write key goes through the managed helper, audited by key id."""
        api, headers = master
        key = created_key(PROJECT_A1, key_type=key_type, name=f"proj-{key_type}")
        with patch(
            "services.project_keys_service.create_managed_project_key",
            return_value=(SECRET, key),
        ) as mock_create:
            resp = api.post(
                f"/api/v1/projects/{PROJECT_A1}/keys",
                json={"key_type": key_type, "name": f"proj-{key_type}"},
                headers=headers,
            )

        assert resp.status_code == 200
        assert resp.json()["api_key"] == SECRET
        assert resp.json()["key_type"] == key_type
        name, created_type, org_id, project_id, (actor_user, actor_key) = mock_create.call_args[0]
        assert (name, created_type, org_id, project_id) == (
            f"proj-{key_type}",
            key_type,
            ORG_A,
            PROJECT_A1,
        )
        assert actor_user is None
        assert actor_key is not None

    def test_regenerate(self, master):
        """Regenerating a read/write key by id succeeds."""
        api, headers = master
        row = key_row()
        key = created_key(PROJECT_A1, key_type="read", name=row.name)
        with (
            patch("services.project_keys_service.fetch_keys_reaching_project", return_value=[row]),
            patch(
                "services.project_keys_service.regenerate_managed_key",
                return_value=(SECRET, key),
            ) as mock_regen,
        ):
            resp = api.put(
                f"/api/v1/projects/{PROJECT_A1}/keys/{row.id}/regenerate", headers=headers
            )

        assert resp.status_code == 200
        assert resp.json()["api_key"] == SECRET
        assert mock_regen.call_args[0][0] == row.id

    def test_delete(self, master):
        """Deleting a read/write key by id succeeds."""
        api, headers = master
        row = key_row()
        with (
            patch("services.project_keys_service.fetch_keys_reaching_project", return_value=[row]),
            patch("services.project_keys_service.delete_managed_key") as mock_delete,
        ):
            resp = api.delete(f"/api/v1/projects/{PROJECT_A1}/keys/{row.id}", headers=headers)

        assert resp.status_code == 200
        assert mock_delete.call_args[0][0] == row.id

    @pytest.mark.parametrize(
        ("method", "suffix", "body"),
        [
            ("POST", "", {"key_type": "write"}),
            ("GET", "", None),
            ("PUT", f"/{uuid.uuid4()}/regenerate", None),
            ("DELETE", f"/{uuid.uuid4()}", None),
        ],
    )
    def test_project_of_another_org_is_404(self, master, method, suffix, body):
        """A project in ORG_B looks missing to an ORG_A master key."""
        api, headers = master
        assert PROJECT_ORG[PROJECT_B1] == ORG_B
        with (
            patch("services.project_keys_service.fetch_keys_reaching_project") as mock_fetch,
            patch("services.project_keys_service.create_managed_project_key") as mock_create,
        ):
            resp = api.request(
                method, f"/api/v1/projects/{PROJECT_B1}/keys{suffix}", json=body, headers=headers
            )

        assert resp.status_code == 404
        assert resp.json()["detail"] == "Project not found."
        mock_fetch.assert_not_called()
        mock_create.assert_not_called()


class TestCreateKey:
    """POST /projects/{id}/keys creates scoped read/write keys."""

    @pytest.mark.parametrize("key_type", ["read", "write"])
    def test_creates_scoped_key_with_default_name(self, client, project, test_user, key_type):
        """The key belongs to the project org, is granted only this project, and is named."""
        key = created_key(project.id, key_type=key_type, name=f"test_project-{key_type}")
        with patch(
            "services.project_keys_service.create_api_key", return_value=(SECRET, key)
        ) as mock_create:
            resp = client.post(f"/api/v1/projects/{project.id}/keys", json={"key_type": key_type})

        assert resp.status_code == 200
        body = resp.json()
        assert body["api_key"] == SECRET
        assert body["project_id"] == str(project.id)
        assert body["key_type"] == key_type
        assert body["created_at"] == key["created_at"].isoformat()
        assert body["id"] == str(key["id"])
        assert body["name"] == f"test_project-{key_type}"
        assert body["scope"] == "scoped"
        assert body["status"] == "active"

        request, actor_id = mock_create.call_args[0]
        assert request.key_type == key_type
        assert request.name == f"{project.project_name}-{key_type}"
        assert request.organization_id == project.organization_id
        assert request.project_ids == [project.id]
        assert actor_id == test_user.id

    def test_uses_name_from_body(self, client, project):
        """An explicit name overrides the default."""
        key = created_key(project.id, name="gateway")
        with patch(
            "services.project_keys_service.create_api_key", return_value=(SECRET, key)
        ) as mock_create:
            resp = client.post(
                f"/api/v1/projects/{project.id}/keys",
                json={"key_type": "write", "name": "gateway"},
            )

        assert resp.status_code == 200
        assert mock_create.call_args[0][0].name == "gateway"
        assert resp.json()["name"] == "gateway"

    def test_master_key_is_rejected(self, client, project):
        """Master keys are organization scoped and created via /api-keys."""
        with patch("services.project_keys_service.create_api_key") as mock_create:
            resp = client.post(f"/api/v1/projects/{project.id}/keys", json={"key_type": "master"})

        assert resp.status_code == 400
        assert "/api-keys" in resp.json()["detail"]
        mock_create.assert_not_called()


class TestListKeys:
    """GET /projects/{id}/keys lists legacy and scoped keys reaching the project."""

    def test_lists_legacy_and_scoped_keys(self, client, project):
        """Both kinds are returned with the old fields plus name, scope and status."""
        legacy = key_row(key_type="write", name="legacy-write-1234", scope="legacy")
        master = key_row(key_type="master", name="fleet", api_key="e" * 64)
        revoked = key_row(name="old-reader", api_key="d" * 64, status="revoked")
        with patch(
            "services.project_keys_service.fetch_keys_reaching_project",
            return_value=[legacy, master, revoked],
        ) as mock_fetch:
            resp = client.get(f"/api/v1/projects/{project.id}/keys")

        assert resp.status_code == 200
        mock_fetch.assert_called_once_with(project.id, "all")
        body = resp.json()
        assert [k["name"] for k in body] == ["legacy-write-1234", "fleet", "old-reader"]
        assert [k["scope"] for k in body] == ["legacy", "scoped", "scoped"]
        assert [k["status"] for k in body] == ["active", "active", "revoked"]
        for entry, row in zip(body, [legacy, master, revoked], strict=True):
            assert entry["id"] == str(row.id)
            assert entry["api_key"] == row.api_key
            assert entry["project_id"] == str(project.id)
            assert entry["key_type"] == row.key_type
            assert entry["created_at"] == row.created_at.isoformat()

    def test_passes_category(self, client, project):
        """The key_category filter reaches the query."""
        with patch(
            "services.project_keys_service.fetch_keys_reaching_project", return_value=[]
        ) as mock_fetch:
            resp = client.get(f"/api/v1/projects/{project.id}/keys?key_category=master")

        assert resp.status_code == 200
        assert resp.json() == []
        mock_fetch.assert_called_once_with(project.id, "master")


class TestKeyById:
    """Regenerate and delete by key id work for any key reaching the project."""

    def test_regenerate_scoped_key(self, client, project, test_user):
        """A reaching key gets a new secret through the audited utility."""
        row = key_row()
        key = created_key(project.id, id=row.id, key_type="read")
        with (
            patch("services.project_keys_service.fetch_keys_reaching_project", return_value=[row]),
            patch(
                "services.project_keys_service.regenerate_api_key", return_value=(SECRET, key)
            ) as mock_regen,
        ):
            resp = client.put(f"/api/v1/projects/{project.id}/keys/{row.id}/regenerate")

        assert resp.status_code == 200
        body = resp.json()
        assert body["api_key"] == SECRET
        assert body["id"] == str(row.id)
        assert body["key_type"] == "read"
        assert body["project_id"] == str(project.id)
        mock_regen.assert_called_once_with(row.id, test_user.id)

    def test_regenerate_revoked_key_conflicts(self, client, project):
        """The utility's 409 for revoked keys is passed through."""
        row = key_row(status="revoked")
        with (
            patch("services.project_keys_service.fetch_keys_reaching_project", return_value=[row]),
            patch(
                "services.project_keys_service.regenerate_api_key",
                side_effect=HTTPException(status_code=409, detail="API key is revoked"),
            ),
        ):
            resp = client.put(f"/api/v1/projects/{project.id}/keys/{row.id}/regenerate")

        assert resp.status_code == 409

    def test_delete_legacy_key(self, client, project, test_user):
        """A legacy key of the project is deleted with an audit row."""
        row = key_row(scope="legacy")
        with (
            patch("services.project_keys_service.fetch_keys_reaching_project", return_value=[row]),
            patch("services.project_keys_service.delete_api_key") as mock_delete,
        ):
            resp = client.delete(f"/api/v1/projects/{project.id}/keys/{row.id}")

        assert resp.status_code == 200
        assert resp.json() == {"message": "Key deleted successfully."}
        mock_delete.assert_called_once_with(row.id, test_user.id)

    @pytest.mark.parametrize(("method", "suffix"), [("PUT", "/regenerate"), ("DELETE", "")])
    def test_key_not_reaching_project_is_404(self, client, project, method, suffix):
        """Keys of other projects cannot be touched through this project."""
        with (
            patch(
                "services.project_keys_service.fetch_keys_reaching_project",
                return_value=[key_row()],
            ),
            patch("services.project_keys_service.regenerate_api_key") as mock_regen,
            patch("services.project_keys_service.delete_api_key") as mock_delete,
        ):
            resp = client.request(
                method, f"/api/v1/projects/{project.id}/keys/{uuid.uuid4()}{suffix}"
            )

        assert resp.status_code == 404
        mock_regen.assert_not_called()
        mock_delete.assert_not_called()


class TestLegacyBulkRoutes:
    """Delete-by-type and delete-by-value only touch legacy project-bound keys."""

    def test_delete_by_type_uses_legacy_query(self, client, project, test_user):
        """Bulk delete only resolves project_id-bound legacy keys, each deleted with audit."""
        LegacyRow = namedtuple(
            "LegacyRow", ["id", "api_key", "key_type", "project_id", "created_at"]
        )
        legacy = [
            LegacyRow(uuid.uuid4(), HASH, "read", project.id, datetime(2026, 1, 1)),
            LegacyRow(uuid.uuid4(), "e" * 64, "write", project.id, datetime(2026, 1, 1)),
        ]
        with (
            patch(
                "services.project_keys_service.fetch_project_keys_by_category",
                return_value=legacy,
            ) as mock_legacy,
            patch("services.project_keys_service.fetch_keys_reaching_project") as mock_reaching,
            patch("services.project_keys_service.delete_api_key") as mock_delete,
        ):
            resp = client.delete(f"/api/v1/projects/{project.id}/keys/delete_keys?key_category=all")

        assert resp.status_code == 200
        assert resp.json() == {"message": "Keys deleted successfully."}
        mock_legacy.assert_called_once_with(project.id, "all")
        mock_reaching.assert_not_called()
        assert [c.args for c in mock_delete.call_args_list] == [
            (legacy[0].id, test_user.id),
            (legacy[1].id, test_user.id),
        ]

    def test_delete_by_value_uses_legacy_lookup(self, client, project, test_user):
        """Delete by value resolves only legacy keys bound to the project."""
        LegacyRow = namedtuple(
            "LegacyRow", ["id", "api_key", "key_type", "project_id", "created_at"]
        )
        legacy = LegacyRow(uuid.uuid4(), HASH, "read", project.id, datetime(2026, 1, 1))
        with (
            patch(
                "services.project_keys_service.get_project_key_by_value", return_value=legacy
            ) as mock_get,
            patch("services.project_keys_service.delete_api_key") as mock_delete,
        ):
            resp = client.request(
                "DELETE",
                f"/api/v1/projects/{project.id}/keys/delete_key",
                json={"key_value": HASH},
            )

        assert resp.status_code == 200
        mock_get.assert_called_once_with(HASH, project.id)
        mock_delete.assert_called_once_with(legacy.id, test_user.id)

    def test_regenerate_by_value_uses_legacy_lookup(self, client, project, test_user):
        """Regenerate by value resolves a legacy key and regenerates it with audit."""
        LegacyRow = namedtuple(
            "LegacyRow", ["id", "api_key", "key_type", "project_id", "created_at"]
        )
        legacy = LegacyRow(uuid.uuid4(), HASH, "write", project.id, datetime(2026, 1, 1))
        key = created_key(
            None, id=legacy.id, scope="legacy", project_ids=[], legacy_project_id=project.id
        )
        with (
            patch(
                "services.project_keys_service.get_project_key_by_value", return_value=legacy
            ) as mock_get,
            patch(
                "services.project_keys_service.regenerate_api_key", return_value=(SECRET, key)
            ) as mock_regen,
        ):
            resp = client.put(
                f"/api/v1/projects/{project.id}/keys/regenerate", json={"key_value": HASH}
            )

        assert resp.status_code == 200
        body = resp.json()
        assert body["api_key"] == SECRET
        assert body["key_type"] == "write"
        assert body["scope"] == "legacy"
        mock_get.assert_called_once_with(HASH, project.id)
        mock_regen.assert_called_once_with(legacy.id, test_user.id)


class TestFetchKeysReachingProjectQuery:
    """The SQL mirrors cenotoo_key_authorize's reach rules."""

    def test_query_covers_legacy_master_and_project_grants(self):
        """Legacy binding, master org grant and read/write project grant are all matched."""
        from utilities.project_keys_utils import fetch_keys_reaching_project

        project_id = uuid.uuid4()
        with patch("utilities.project_keys_utils.pg_fetchall", return_value=[]) as mock_fetch:
            assert fetch_keys_reaching_project(project_id, "all") == []

        query, params = mock_fetch.call_args[0]
        assert "k.project_id = p.id" in query
        assert "api_key_organizations" in query
        assert "api_key_projects" in query
        assert "k.organization_id = p.organization_id" in query
        assert "AS status" in query and "AS scope" in query
        assert params == (project_id,)

    def test_category_filter(self):
        """A specific category adds a key_type condition."""
        from utilities.project_keys_utils import fetch_keys_reaching_project

        project_id = uuid.uuid4()
        with patch("utilities.project_keys_utils.pg_fetchall", return_value=[]) as mock_fetch:
            fetch_keys_reaching_project(project_id, "write")

        query, params = mock_fetch.call_args[0]
        assert "k.key_type = %s" in query
        assert params == (project_id, "write")

    def test_db_error_is_500(self):
        """Database errors become HTTP 500."""
        from utilities.project_keys_utils import fetch_keys_reaching_project

        with (
            patch("utilities.project_keys_utils.pg_fetchall", side_effect=Exception("boom")),
            pytest.raises(HTTPException) as exc_info,
        ):
            fetch_keys_reaching_project(uuid.uuid4(), "all")
        assert exc_info.value.status_code == 500
