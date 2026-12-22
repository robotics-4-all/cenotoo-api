"""Tests for routers/api_keys.py — superadmin API key management endpoints."""
# pylint: disable=redefined-outer-name,import-outside-toplevel

import uuid
from collections import namedtuple
from datetime import UTC, datetime
from unittest.mock import patch

import pytest
from fastapi import HTTPException

ORG_A = uuid.uuid4()
ORG_B = uuid.uuid4()
PROJECT_A1 = uuid.uuid4()
SECRET = "raw-secret-shown-once"
HASH = "f" * 64


def key_row(**overrides):
    """Return an api key dict as produced by utilities.api_keys_utils."""
    row = {
        "id": uuid.uuid4(),
        "name": "fleet-master",
        "key_type": "master",
        "scope": "scoped",
        "organization_id": None,
        "organization_ids": [ORG_A],
        "project_ids": [],
        "legacy_project_id": None,
        "created_by": uuid.uuid4(),
        "created_at": datetime.now(UTC),
        "last_used_at": None,
        "expires_at": None,
        "revoked_at": None,
        "status": "active",
    }
    row.update(overrides)
    return row


@pytest.fixture
def no_superadmin_override(client):
    """Drop the conftest superadmin bypass so the real dependency runs."""
    from dependencies import verify_superadmin
    from main import app

    app.dependency_overrides.pop(verify_superadmin, None)
    return client


class TestAccessControl:
    """Only superadmin JWTs may manage API keys."""

    def test_non_superadmin_jwt_gets_403(self, no_superadmin_override):
        """An admin JWT is rejected before any key work happens."""
        from dependencies import get_current_user_from_jwt
        from main import app

        User = namedtuple("User", ["id", "username", "role", "organization_id"])
        admin = User(uuid.uuid4(), "orgadmin", "admin", ORG_A)
        app.dependency_overrides[get_current_user_from_jwt] = lambda: admin
        with patch("routers.api_keys.list_api_keys") as mock_list:
            resp = no_superadmin_override.get("/api/v1/api-keys")
        assert resp.status_code == 403
        mock_list.assert_not_called()

    def test_api_key_auth_is_rejected(self, no_superadmin_override):
        """An X-API-Key without a JWT never reaches key management."""
        from dependencies import get_current_user_from_jwt
        from main import app

        app.dependency_overrides.pop(get_current_user_from_jwt, None)
        with patch("routers.api_keys.create_api_key") as mock_create:
            resp = no_superadmin_override.post(
                "/api/v1/api-keys",
                json={"name": "x", "key_type": "master", "organization_ids": [str(ORG_A)]},
                headers={"X-API-Key": "b" * 64},
            )
        assert resp.status_code in (401, 403)
        mock_create.assert_not_called()

    def test_every_route_requires_superadmin(self):
        """Each /api-keys route carries the verify_superadmin dependency."""
        from dependencies import verify_superadmin
        from routers.api_keys import router

        for route in router.routes:
            calls = [dep.call for dep in route.dependant.dependencies]
            assert verify_superadmin in calls, route.path

    def test_openapi_lists_api_keys_paths(self, client):
        """The new router is mounted under /api/v1/api-keys."""
        paths = client.get("/openapi.json").json()["paths"]
        assert "/api/v1/api-keys" in paths
        assert "/api/v1/api-keys/{key_id}/convert" in paths


class TestCreate:
    """POST /api-keys."""

    def test_create_master_returns_secret_once(self, client, test_user):
        """201 with the raw secret; the actor is recorded as creator."""
        created = key_row()
        with patch("routers.api_keys.create_api_key", return_value=(SECRET, created)) as mock:
            resp = client.post(
                "/api/v1/api-keys",
                json={
                    "name": "fleet-master",
                    "key_type": "master",
                    "organization_ids": [str(ORG_A)],
                },
            )
        assert resp.status_code == 201
        body = resp.json()
        assert body["api_key"] == SECRET
        assert body["organization_ids"] == [str(ORG_A)]
        request, actor_id = mock.call_args.args
        assert request.organization_ids == [ORG_A]
        assert actor_id == test_user.id

    def test_create_read_key_defaults_to_no_projects(self, client):
        """read/write keys get project_ids [] when omitted."""
        created = key_row(key_type="read", organization_id=ORG_A, organization_ids=[ORG_A])
        with patch("routers.api_keys.create_api_key", return_value=(SECRET, created)) as mock:
            resp = client.post(
                "/api/v1/api-keys",
                json={"name": "reader", "key_type": "read", "organization_id": str(ORG_A)},
            )
        assert resp.status_code == 201
        assert mock.call_args.args[0].project_ids == []

    @pytest.mark.parametrize(
        "payload",
        [
            {"name": "m", "key_type": "master", "organization_ids": []},
            {"name": "m", "key_type": "master"},
            {
                "name": "m",
                "key_type": "master",
                "organization_ids": [str(ORG_A)],
                "organization_id": str(ORG_A),
            },
            {
                "name": "m",
                "key_type": "master",
                "organization_ids": [str(ORG_A)],
                "project_ids": [str(PROJECT_A1)],
            },
            {"name": "r", "key_type": "read", "project_ids": [str(PROJECT_A1)]},
            {
                "name": "w",
                "key_type": "write",
                "organization_id": str(ORG_A),
                "organization_ids": [str(ORG_A)],
            },
            {"name": "", "key_type": "master", "organization_ids": [str(ORG_A)]},
            {"name": "x", "key_type": "superadmin", "organization_ids": [str(ORG_A)]},
        ],
    )
    def test_shape_mismatch_is_422(self, client, payload):
        """Discriminated validation rejects every wrong body shape."""
        with patch("routers.api_keys.create_api_key") as mock:
            resp = client.post("/api/v1/api-keys", json=payload)
        assert resp.status_code == 422
        mock.assert_not_called()

    def test_project_from_other_org_is_400(self, client):
        """Same-org violation surfaces as 400."""
        error = HTTPException(status_code=400, detail="Project not in key organization")
        with patch("routers.api_keys.create_api_key", side_effect=error):
            resp = client.post(
                "/api/v1/api-keys",
                json={
                    "name": "r",
                    "key_type": "read",
                    "organization_id": str(ORG_A),
                    "project_ids": [str(PROJECT_A1)],
                },
            )
        assert resp.status_code == 400

    def test_unknown_org_is_404(self, client):
        """Unknown organizations surface as 404."""
        error = HTTPException(status_code=404, detail="Organization not found")
        with patch("routers.api_keys.create_api_key", side_effect=error):
            resp = client.post(
                "/api/v1/api-keys",
                json={"name": "m", "key_type": "master", "organization_ids": [str(ORG_B)]},
            )
        assert resp.status_code == 404


class TestRead:
    """GET /api-keys and /api-keys/{id}."""

    def test_get_never_returns_secret_or_hash(self, client):
        """Even if a row carries the hash, the response model drops it."""
        row = key_row(api_key=HASH)
        with patch("routers.api_keys.get_api_key", return_value=row):
            resp = client.get(f"/api/v1/api-keys/{row['id']}")
        assert resp.status_code == 200
        body = resp.json()
        assert "api_key" not in body
        assert HASH not in resp.text
        assert body["status"] == "active"

    def test_get_unknown_is_404(self, client):
        """Unknown key ids are 404."""
        error = HTTPException(status_code=404, detail="API key not found")
        with patch("routers.api_keys.get_api_key", side_effect=error):
            resp = client.get(f"/api/v1/api-keys/{uuid.uuid4()}")
        assert resp.status_code == 404

    def test_list_passes_filters(self, client):
        """organization_id, key_type, status and include_legacy reach the query."""
        with patch("routers.api_keys.list_api_keys", return_value=[key_row(api_key=HASH)]) as mock:
            resp = client.get(
                "/api/v1/api-keys",
                params={
                    "organization_id": str(ORG_A),
                    "key_type": "write",
                    "status": "revoked",
                    "include_legacy": "false",
                },
            )
        assert resp.status_code == 200
        assert "api_key" not in resp.json()[0]
        mock.assert_called_once_with(
            organization_id=ORG_A, key_type="write", key_status="revoked", include_legacy=False
        )

    def test_list_defaults(self, client):
        """Without filters every key, legacy included, is listed."""
        with patch("routers.api_keys.list_api_keys", return_value=[]) as mock:
            resp = client.get("/api/v1/api-keys")
        assert resp.status_code == 200
        mock.assert_called_once_with(
            organization_id=None, key_type=None, key_status="all", include_legacy=True
        )

    def test_list_rejects_unknown_status(self, client):
        """status is an enum."""
        resp = client.get("/api/v1/api-keys", params={"status": "deleted"})
        assert resp.status_code == 422


class TestUpdate:
    """PATCH /api-keys/{id}."""

    def test_patch_name_and_expiry(self, client, test_user):
        """Only the fields sent are passed on, including a null expiry."""
        row = key_row(name="renamed")
        with patch("routers.api_keys.update_api_key", return_value=row) as mock:
            resp = client.patch(
                f"/api/v1/api-keys/{row['id']}", json={"name": "renamed", "expires_at": None}
            )
        assert resp.status_code == 200
        assert resp.json()["name"] == "renamed"
        key_id, changes, actor_id = mock.call_args.args
        assert key_id == row["id"]
        assert changes == {"name": "renamed", "expires_at": None}
        assert actor_id == test_user.id

    @pytest.mark.parametrize(
        "payload", [{"key_type": "write"}, {"organization_id": str(ORG_B)}, {"name": ""}]
    )
    def test_patch_immutable_fields_rejected(self, client, payload):
        """key_type and organization_id cannot be changed."""
        with patch("routers.api_keys.update_api_key") as mock:
            resp = client.patch(f"/api/v1/api-keys/{uuid.uuid4()}", json=payload)
        assert resp.status_code == 422
        mock.assert_not_called()


class TestGrants:
    """Organization and project grant endpoints."""

    def test_put_organizations_replaces_set(self, client):
        """The full organization set is passed through."""
        row = key_row(organization_ids=[ORG_B])
        with patch("routers.api_keys.set_key_organizations", return_value=row) as mock:
            resp = client.put(
                f"/api/v1/api-keys/{row['id']}/organizations",
                json={"organization_ids": [str(ORG_B)]},
            )
        assert resp.status_code == 200
        assert resp.json()["organization_ids"] == [str(ORG_B)]
        assert mock.call_args.args[1] == [ORG_B]

    def test_put_organizations_may_be_empty(self, client):
        """An empty set is allowed (key then reaches nothing)."""
        row = key_row(organization_ids=[])
        with patch("routers.api_keys.set_key_organizations", return_value=row):
            resp = client.put(
                f"/api/v1/api-keys/{row['id']}/organizations", json={"organization_ids": []}
            )
        assert resp.status_code == 200

    def test_add_and_remove_single_organization(self, client):
        """POST/DELETE on /organizations/{org_id} map to add/remove."""
        row = key_row()
        with (
            patch("routers.api_keys.add_key_organization", return_value=row) as add,
            patch("routers.api_keys.remove_key_organization", return_value=row) as remove,
        ):
            url = f"/api/v1/api-keys/{row['id']}/organizations/{ORG_B}"
            assert client.post(url).status_code == 200
            assert client.post(url).status_code == 200
            assert client.delete(url).status_code == 200
        assert add.call_count == 2
        assert remove.call_args.args[:2] == (row["id"], ORG_B)

    def test_put_projects_on_master_is_400(self, client):
        """Project grants on a master key are refused by the utility."""
        error = HTTPException(status_code=400, detail="Project grants require a read/write key")
        with patch("routers.api_keys.set_key_projects", side_effect=error):
            resp = client.put(
                f"/api/v1/api-keys/{uuid.uuid4()}/projects",
                json={"project_ids": [str(PROJECT_A1)]},
            )
        assert resp.status_code == 400

    def test_add_and_remove_single_project(self, client):
        """POST/DELETE on /projects/{project_id} map to add/remove."""
        row = key_row(key_type="write", organization_id=ORG_A, project_ids=[PROJECT_A1])
        with (
            patch("routers.api_keys.add_key_project", return_value=row) as add,
            patch("routers.api_keys.remove_key_project", return_value=row) as remove,
        ):
            url = f"/api/v1/api-keys/{row['id']}/projects/{PROJECT_A1}"
            assert client.post(url).status_code == 200
            assert client.delete(url).status_code == 200
        assert add.call_args.args[:2] == (row["id"], PROJECT_A1)
        assert remove.call_args.args[:2] == (row["id"], PROJECT_A1)


class TestLifecycle:
    """regenerate / revoke / delete / convert / audit."""

    def test_regenerate_returns_new_secret(self, client):
        """ApiKeyCreated with a fresh secret."""
        row = key_row()
        with patch("routers.api_keys.regenerate_api_key", return_value=("new-secret", row)):
            resp = client.post(f"/api/v1/api-keys/{row['id']}/regenerate")
        assert resp.status_code == 200
        assert resp.json()["api_key"] == "new-secret"
        assert resp.json()["id"] == str(row["id"])

    def test_regenerate_revoked_is_409(self, client):
        """Revoked keys cannot be regenerated."""
        error = HTTPException(status_code=409, detail="API key is revoked")
        with patch("routers.api_keys.regenerate_api_key", side_effect=error):
            resp = client.post(f"/api/v1/api-keys/{uuid.uuid4()}/regenerate")
        assert resp.status_code == 409

    def test_revoke_sets_status(self, client):
        """Revoke returns the key with status revoked."""
        row = key_row(revoked_at=datetime.now(UTC), status="revoked")
        with patch("routers.api_keys.revoke_api_key", return_value=row):
            resp = client.post(f"/api/v1/api-keys/{row['id']}/revoke")
        assert resp.status_code == 200
        assert resp.json()["status"] == "revoked"

    def test_delete_is_204(self, client, test_user):
        """Hard delete returns no body."""
        key_id = uuid.uuid4()
        with patch("routers.api_keys.delete_api_key") as mock:
            resp = client.delete(f"/api/v1/api-keys/{key_id}")
        assert resp.status_code == 204
        assert resp.content == b""
        mock.assert_called_once_with(key_id, test_user.id)

    def test_convert_legacy_key(self, client):
        """Convert passes the optional new name."""
        row = key_row(key_type="write", organization_id=ORG_A, project_ids=[PROJECT_A1])
        with patch("routers.api_keys.convert_api_key", return_value=row) as mock:
            resp = client.post(f"/api/v1/api-keys/{row['id']}/convert", json={"name": "ingest"})
        assert resp.status_code == 200
        assert resp.json()["scope"] == "scoped"
        assert mock.call_args.args[1] == "ingest"

    def test_convert_without_body(self, client):
        """The convert body is optional."""
        row = key_row(key_type="read", organization_id=ORG_A, project_ids=[PROJECT_A1])
        with patch("routers.api_keys.convert_api_key", return_value=row) as mock:
            resp = client.post(f"/api/v1/api-keys/{row['id']}/convert")
        assert resp.status_code == 200
        assert mock.call_args.args[1] is None

    def test_convert_legacy_master_is_400(self, client):
        """Legacy master keys are not convertible."""
        error = HTTPException(status_code=400, detail="Legacy master keys cannot be converted")
        with patch("routers.api_keys.convert_api_key", side_effect=error):
            resp = client.post(f"/api/v1/api-keys/{uuid.uuid4()}/convert", json={})
        assert resp.status_code == 400

    def test_audit_lists_entries(self, client):
        """Audit entries are returned as the utility ordered them."""
        key_id = uuid.uuid4()
        entries = [
            {
                "id": 2,
                "api_key_id": key_id,
                "action": "revoke",
                "actor_user_id": None,
                "details": {},
                "created_at": datetime.now(UTC),
            },
            {
                "id": 1,
                "api_key_id": key_id,
                "action": "create",
                "actor_user_id": None,
                "details": {"key_type": "master"},
                "created_at": datetime.now(UTC),
            },
        ]
        with patch("routers.api_keys.list_key_audit", return_value=entries):
            resp = client.get(f"/api/v1/api-keys/{key_id}/audit")
        assert resp.status_code == 200
        assert [entry["action"] for entry in resp.json()] == ["revoke", "create"]
