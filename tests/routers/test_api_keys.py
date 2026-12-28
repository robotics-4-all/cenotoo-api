"""Tests for routers/api_keys.py — superadmin and scoped master key management endpoints."""
# pylint: disable=redefined-outer-name,import-outside-toplevel

import uuid
from collections import namedtuple
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest
from fastapi import HTTPException

from tests.routers.test_project_master_key import (
    MASTER_A_SECRET,
    MASTER_AB_SECRET,
    MASTER_NONE_SECRET,
)
from tests.test_key_authorization import (
    LEGACY_SECRET,
    ORG_A,
    ORG_B,
    PROJECT_A1,
    PROJECT_A2,
    SCOPED_READ_SECRET,
    SCOPED_WRITE_SECRET,
    FakeKeyStore,
)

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


JWT_USERS = {
    "root": SimpleNamespace(id=uuid.uuid4(), username="root", role="superadmin"),
    "alice": SimpleNamespace(id=uuid.uuid4(), username="alice", role="admin"),
}


@pytest.fixture
def key_store():
    """Fake key store plus JWT users so the real auth dependencies run."""
    fake = FakeKeyStore()
    fake.add(LEGACY_SECRET, "master", project_id=PROJECT_A1)
    fake.add(SCOPED_READ_SECRET, "read", organization_id=ORG_A, projects=[PROJECT_A1])
    fake.add(SCOPED_WRITE_SECRET, "write", organization_id=ORG_A, projects=[PROJECT_A2])
    fake.add(MASTER_A_SECRET, "master", orgs=[ORG_A])
    fake.add(MASTER_AB_SECRET, "master", orgs=[ORG_A, ORG_B])
    fake.add(MASTER_NONE_SECRET, "master", orgs=[])
    with (
        patch("dependencies.pg_fetchone", side_effect=fake.fetchone),
        patch("dependencies.pg_execute", side_effect=fake.execute),
        patch("dependencies.verify_jwt_token", side_effect=lambda token: token),
        patch("dependencies.get_user_by_username", side_effect=JWT_USERS.get),
    ):
        yield fake


@pytest.fixture
def real_auth(key_store):
    """TestClient with the conftest auth overrides removed; restored afterwards."""
    from fastapi.testclient import TestClient

    from main import app

    del key_store
    saved = dict(app.dependency_overrides)
    app.dependency_overrides.clear()
    try:
        with TestClient(app, raise_server_exceptions=False) as test_client:
            yield test_client
    finally:
        app.dependency_overrides.clear()
        app.dependency_overrides.update(saved)


def _key_view():
    return key_row()


# (route id, method, path template, json body, patched utility, return value factory)
MANAGER_ROUTES = [
    ("list", "GET", "/api-keys", None, "list_api_keys", lambda: []),
    (
        "create",
        "POST",
        "/api-keys",
        {"name": "x", "key_type": "read", "organization_id": str(ORG_A)},
        "create_api_key",
        lambda: (SECRET, key_row()),
    ),
    ("get", "GET", "/api-keys/{kid}", None, "get_api_key", _key_view),
    ("update", "PATCH", "/api-keys/{kid}", {"name": "n"}, "update_api_key", _key_view),
    ("delete", "DELETE", "/api-keys/{kid}", None, "delete_api_key", lambda: None),
    (
        "set-projects",
        "PUT",
        "/api-keys/{kid}/projects",
        {"project_ids": [str(PROJECT_A1)]},
        "set_key_projects",
        _key_view,
    ),
    (
        "add-project",
        "POST",
        f"/api-keys/{{kid}}/projects/{PROJECT_A1}",
        None,
        "add_key_project",
        _key_view,
    ),
    (
        "remove-project",
        "DELETE",
        f"/api-keys/{{kid}}/projects/{PROJECT_A1}",
        None,
        "remove_key_project",
        _key_view,
    ),
    (
        "regenerate",
        "POST",
        "/api-keys/{kid}/regenerate",
        None,
        "regenerate_api_key",
        lambda: (SECRET, key_row()),
    ),
    ("revoke", "POST", "/api-keys/{kid}/revoke", None, "revoke_api_key", _key_view),
]

SUPERADMIN_ONLY_ROUTES = [
    (
        "set-organizations",
        "PUT",
        "/api-keys/{kid}/organizations",
        {"organization_ids": [str(ORG_A)]},
        "set_key_organizations",
        _key_view,
    ),
    (
        "add-organization",
        "POST",
        f"/api-keys/{{kid}}/organizations/{ORG_A}",
        None,
        "add_key_organization",
        _key_view,
    ),
    (
        "remove-organization",
        "DELETE",
        f"/api-keys/{{kid}}/organizations/{ORG_A}",
        None,
        "remove_key_organization",
        _key_view,
    ),
    ("convert", "POST", "/api-keys/{kid}/convert", None, "convert_api_key", _key_view),
    ("audit", "GET", "/api-keys/{kid}/audit", None, "list_key_audit", lambda: []),
]

ALL_ROUTES = MANAGER_ROUTES + SUPERADMIN_ONLY_ROUTES

# caller id -> request headers
BEARER_ROOT = {"Authorization": "Bearer root"}
MASTER_CALLERS = {
    "master-a": {"X-API-Key": MASTER_A_SECRET},
    "master-ab": {"X-API-Key": MASTER_AB_SECRET},
}
DENIED_CALLERS = {
    "legacy-master": {"X-API-Key": LEGACY_SECRET},
    "read": {"X-API-Key": SCOPED_READ_SECRET},
    "write": {"X-API-Key": SCOPED_WRITE_SECRET},
    "master-no-grants": {"X-API-Key": MASTER_NONE_SECRET},
    "non-superadmin-jwt": {"Authorization": "Bearer alice"},
}


def call_route(client, route, headers):
    """Call one route with the router utility patched; return (response, mock)."""
    _, method, path, body, util, make_result = route
    with patch(f"routers.api_keys.{util}", return_value=make_result()) as mock:
        resp = client.request(
            method, f"/api/v1{path.format(kid=uuid.uuid4())}", json=body, headers=headers
        )
    return resp, mock


def route_ids(routes):
    """Parametrize ids for a route table."""
    return [route[0] for route in routes]


class TestAccessControl:
    """Route x caller matrix over the real auth dependencies."""

    @pytest.mark.parametrize("route", ALL_ROUTES, ids=route_ids(ALL_ROUTES))
    def test_superadmin_jwt_reaches_every_route(self, real_auth, route):
        """A superadmin JWT is never refused."""
        resp, mock = call_route(real_auth, route, BEARER_ROOT)
        assert resp.status_code not in (401, 403), resp.text
        mock.assert_called_once()

    @pytest.mark.parametrize("caller", MASTER_CALLERS)
    @pytest.mark.parametrize("route", MANAGER_ROUTES, ids=route_ids(MANAGER_ROUTES))
    def test_scoped_master_with_grant_manages_keys(self, real_auth, route, caller):
        """Scoped master keys with an organization grant pass the manager routes."""
        resp, mock = call_route(real_auth, route, MASTER_CALLERS[caller])
        assert resp.status_code not in (401, 403), resp.text
        mock.assert_called_once()

    @pytest.mark.parametrize("route", MANAGER_ROUTES, ids=route_ids(MANAGER_ROUTES))
    def test_scoped_master_passes_key_manager_to_utility(self, real_auth, route):
        """The utility receives the caller as a KeyManager scoped to its grants."""
        from dependencies import KeyManager

        _, mock = call_route(real_auth, route, MASTER_CALLERS["master-a"])
        manager = next(
            value
            for value in [*mock.call_args.args, *mock.call_args.kwargs.values()]
            if isinstance(value, KeyManager)
        )
        assert not manager.is_superadmin
        assert manager.allowed_org_ids == frozenset({ORG_A})
        assert manager.actor_key_id is not None

    @pytest.mark.parametrize("caller", MASTER_CALLERS)
    @pytest.mark.parametrize("route", SUPERADMIN_ONLY_ROUTES, ids=route_ids(SUPERADMIN_ONLY_ROUTES))
    def test_scoped_master_cannot_use_superadmin_routes(self, real_auth, route, caller):
        """Organization grants, convert and audit stay superadmin-only."""
        resp, mock = call_route(real_auth, route, MASTER_CALLERS[caller])
        assert resp.status_code == 403
        mock.assert_not_called()

    @pytest.mark.parametrize("caller", DENIED_CALLERS)
    @pytest.mark.parametrize("route", ALL_ROUTES, ids=route_ids(ALL_ROUTES))
    def test_other_callers_get_403(self, real_auth, route, caller):
        """Legacy, read, write, grantless master keys and non-superadmin users are refused."""
        resp, mock = call_route(real_auth, route, DENIED_CALLERS[caller])
        assert resp.status_code == 403
        mock.assert_not_called()

    @pytest.mark.parametrize("route", ALL_ROUTES, ids=route_ids(ALL_ROUTES))
    def test_no_credentials_get_401(self, real_auth, route):
        """Requests without a token or key are unauthenticated."""
        resp, mock = call_route(real_auth, route, None)
        assert resp.status_code == 401
        mock.assert_not_called()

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
        request, manager = mock.call_args.args
        assert request.organization_ids == [ORG_A]
        assert manager.is_superadmin
        assert manager.actor_user_id == test_user.id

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
        kwargs = mock.call_args.kwargs
        assert {key: value for key, value in kwargs.items() if key != "manager"} == {
            "organization_id": ORG_A,
            "key_type": "write",
            "key_status": "revoked",
            "include_legacy": False,
        }
        assert kwargs["manager"].is_superadmin

    def test_list_defaults(self, client):
        """Without filters every key, legacy included, is listed."""
        with patch("routers.api_keys.list_api_keys", return_value=[]) as mock:
            resp = client.get("/api/v1/api-keys")
        assert resp.status_code == 200
        kwargs = mock.call_args.kwargs
        assert {key: value for key, value in kwargs.items() if key != "manager"} == {
            "organization_id": None,
            "key_type": None,
            "key_status": "all",
            "include_legacy": True,
        }
        assert kwargs["manager"].is_superadmin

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
        key_id, changes, manager = mock.call_args.args
        assert key_id == row["id"]
        assert changes == {"name": "renamed", "expires_at": None}
        assert manager.actor_user_id == test_user.id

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
        called_id, manager = mock.call_args.args
        assert called_id == key_id
        assert manager.actor_user_id == test_user.id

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


# ===================================================================
# Scope enforcement in utilities.api_keys_utils for scoped master callers
# ===================================================================

MASTER_A_ID = uuid.uuid4()
MASTER_AB_ID = uuid.uuid4()
PROJECT_B1 = uuid.uuid4()
LockedKey = namedtuple(
    "LockedKey", ["id", "name", "key_type", "project_id", "organization_id", "revoked_at"]
)
ProjectRow = namedtuple("ProjectRow", ["organization_id"])
IdRow = namedtuple("IdRow", ["id"])


def view_row(**overrides):
    """Return a KEY_VIEW_QUERY row as the NamedTupleCursor yields it."""
    row = key_row(**overrides)
    row["organization_ids"] = [str(org_id) for org_id in row["organization_ids"]]
    row["project_ids"] = [str(project_id) for project_id in row["project_ids"]]
    return namedtuple("ViewRow", row.keys())(**row)


def master_manager(*organization_ids, key_id=MASTER_A_ID):
    """Return a KeyManager for a scoped master key granted these organizations."""
    from dependencies import KeyManager, KeyPrincipal

    principal = KeyPrincipal(
        key_id=key_id,
        key_type="master",
        scope="scoped",
        organization_ids=list(organization_ids),
    )
    return KeyManager(principal=principal)


def superadmin_manager():
    """Return a KeyManager for a superadmin JWT caller."""
    from dependencies import KeyManager

    return KeyManager(user=SimpleNamespace(id=uuid.uuid4(), role="superadmin"))


@pytest.fixture
def fake_conn():
    """Patch the pool so utilities.api_keys_utils runs against a scripted cursor."""
    conn = MagicMock()
    cursor = conn.cursor.return_value.__enter__.return_value
    with (
        patch("utilities.api_keys_utils.get_pg_conn", return_value=conn),
        patch("utilities.api_keys_utils.release_pg_conn"),
    ):
        yield conn, cursor


def executed_sql(cursor):
    """Return every SQL statement the cursor executed."""
    return [call.args[0] for call in cursor.execute.call_args_list]


def audit_params(cursor):
    """Return the bind parameters of the api_key_audit insert."""
    for call in cursor.execute.call_args_list:
        if "INSERT INTO api_key_audit" in call.args[0]:
            assert "actor_key_id" in call.args[0]
            return call.args[1]
    raise AssertionError("no audit row written")


def mutations():
    """Every key mutation a scoped master key may attempt, as (name, call)."""
    from utilities import api_keys_utils as utils

    return [
        ("update", lambda key_id, m: utils.update_api_key(key_id, {"name": "x"}, m)),
        ("set_projects", lambda key_id, m: utils.set_key_projects(key_id, [PROJECT_A1], m)),
        ("add_project", lambda key_id, m: utils.add_key_project(key_id, PROJECT_A1, m)),
        ("remove_project", lambda key_id, m: utils.remove_key_project(key_id, PROJECT_A1, m)),
        ("regenerate", utils.regenerate_api_key),
        ("revoke", utils.revoke_api_key),
        ("delete", utils.delete_api_key),
    ]


MUTATION_NAMES = [
    "update",
    "set_projects",
    "add_project",
    "remove_project",
    "regenerate",
    "revoke",
    "delete",
]


def mutation(name):
    """Return the mutation callable registered under ``name``."""
    return dict(mutations())[name]


class TestMasterScopedList:
    """list_api_keys for a scoped master key sees only read/write keys of its orgs."""

    def test_master_filter_is_bound_to_allowed_orgs(self, fake_conn):
        """The read/write + organization filter is a bind parameter, not interpolated."""
        from utilities.api_keys_utils import list_api_keys

        _, cursor = fake_conn
        cursor.fetchall.return_value = [
            view_row(key_type="read", organization_id=ORG_A, organization_ids=[ORG_A])
        ]

        keys = list_api_keys(manager=master_manager(ORG_A))

        query, params = cursor.execute.call_args.args
        assert "v.key_type IN ('read', 'write')" in query
        assert "v.organization_ids && %s::text[]" in query
        assert str(ORG_A) not in query
        assert [str(ORG_A)] in params
        assert [key["organization_ids"] for key in keys] == [[ORG_A]]

    def test_superadmin_list_is_unfiltered(self, fake_conn):
        """Superadmins (and callers without a manager) bind no organization filter."""
        from utilities.api_keys_utils import list_api_keys

        _, cursor = fake_conn
        cursor.fetchall.return_value = []

        list_api_keys(manager=superadmin_manager())
        list_api_keys()

        for call in cursor.execute.call_args_list:
            assert all(not isinstance(param, list) for param in call.args[1])

    def test_requested_org_outside_grants_is_empty(self, fake_conn):
        """Asking for another organization returns nothing without querying."""
        from utilities.api_keys_utils import list_api_keys

        _, cursor = fake_conn

        assert list_api_keys(organization_id=ORG_B, manager=master_manager(ORG_A)) == []
        cursor.execute.assert_not_called()


class TestMasterScopedGet:
    """get_api_key hides keys a scoped master key may not manage."""

    @pytest.mark.parametrize(
        "row",
        [
            view_row(key_type="read", organization_id=ORG_B, organization_ids=[ORG_B]),
            view_row(key_type="master", organization_ids=[ORG_A]),
            view_row(id=MASTER_A_ID, key_type="master", organization_ids=[ORG_A]),
        ],
        ids=["other-org", "org-master", "itself"],
    )
    def test_unmanageable_key_is_404(self, fake_conn, row):
        """Other organizations, master keys and the caller itself look missing."""
        from utilities.api_keys_utils import get_api_key

        _, cursor = fake_conn
        cursor.fetchone.return_value = row

        with pytest.raises(HTTPException) as exc:
            get_api_key(row.id, master_manager(ORG_A))
        assert exc.value.status_code == 404
        assert exc.value.detail == "API key not found"

    def test_legacy_write_key_of_granted_org_is_visible(self, fake_conn):
        """Legacy keys are matched on their project's organization."""
        from utilities.api_keys_utils import get_api_key

        _, cursor = fake_conn
        row = view_row(
            key_type="write",
            scope="legacy",
            organization_ids=[ORG_A],
            legacy_project_id=PROJECT_A1,
        )
        cursor.fetchone.return_value = row

        assert get_api_key(row.id, master_manager(ORG_A))["id"] == row.id


class TestMasterScopedMutations:
    """Every mutation re-checks, under the row lock, that the key is manageable."""

    @pytest.mark.parametrize("name", MUTATION_NAMES)
    @pytest.mark.parametrize(
        "locked",
        [
            LockedKey(uuid.uuid4(), "k", "read", None, ORG_B, None),
            LockedKey(uuid.uuid4(), "k", "master", None, None, None),
            LockedKey(MASTER_A_ID, "k", "master", None, None, None),
        ],
        ids=["other-org", "org-master", "itself"],
    )
    def test_unmanageable_key_is_404(self, fake_conn, name, locked):
        """The same 404 as an unknown key; nothing is written or committed."""
        conn, cursor = fake_conn
        cursor.fetchone.return_value = locked

        with pytest.raises(HTTPException) as exc:
            mutation(name)(locked.id, master_manager(ORG_A))

        assert exc.value.status_code == 404
        assert exc.value.detail == "API key not found"
        assert not any(
            sql.lstrip().startswith(("UPDATE", "DELETE", "INSERT")) for sql in executed_sql(cursor)
        )
        conn.commit.assert_not_called()

    @pytest.mark.parametrize("name", ["update", "regenerate", "revoke", "delete"])
    def test_legacy_key_of_other_org_is_404(self, fake_conn, name):
        """A legacy key is judged by its bound project's organization."""
        conn, cursor = fake_conn
        locked = LockedKey(uuid.uuid4(), "k", "write", PROJECT_B1, None, None)
        cursor.fetchone.side_effect = [locked, ProjectRow(ORG_B)]

        with pytest.raises(HTTPException) as exc:
            mutation(name)(locked.id, master_manager(ORG_A))

        assert exc.value.status_code == 404
        conn.commit.assert_not_called()

    def test_legacy_write_key_of_granted_org_is_revoked(self, fake_conn):
        """ORG_A legacy write keys are manageable; the audit row names the acting key."""
        from utilities.api_keys_utils import revoke_api_key

        conn, cursor = fake_conn
        locked = LockedKey(uuid.uuid4(), "k", "write", PROJECT_A1, None, None)
        cursor.fetchone.side_effect = [
            locked,
            ProjectRow(ORG_A),
            view_row(id=locked.id, key_type="write", scope="legacy", organization_ids=[ORG_A]),
        ]

        revoke_api_key(locked.id, master_manager(ORG_A))

        assert any(sql.startswith("UPDATE api_keys SET revoked_at") for sql in executed_sql(cursor))
        assert audit_params(cursor)[:4] == (locked.id, "revoke", None, MASTER_A_ID)
        conn.commit.assert_called_once()

    def test_scoped_read_key_of_granted_org_is_renamed(self, fake_conn):
        """Scoped keys are matched on api_keys.organization_id."""
        from utilities.api_keys_utils import update_api_key

        conn, cursor = fake_conn
        locked = LockedKey(uuid.uuid4(), "k", "read", None, ORG_A, None)
        cursor.fetchone.side_effect = [
            locked,
            view_row(id=locked.id, key_type="read", organization_id=ORG_A),
        ]

        update_api_key(locked.id, {"name": "renamed"}, master_manager(ORG_A, ORG_B))

        assert audit_params(cursor)[:4] == (locked.id, "rename", None, MASTER_A_ID)
        conn.commit.assert_called_once()

    def test_superadmin_actor_id_is_still_accepted(self, fake_conn):
        """A bare actor UUID keeps the superadmin behavior and audits the user."""
        from utilities.api_keys_utils import revoke_api_key

        _, cursor = fake_conn
        actor_id = uuid.uuid4()
        locked = LockedKey(uuid.uuid4(), "k", "master", None, None, None)
        cursor.fetchone.side_effect = [locked, view_row(id=locked.id)]

        revoke_api_key(locked.id, actor_id)

        assert audit_params(cursor)[:4] == (locked.id, "revoke", actor_id, None)


class TestMasterScopedCreate:
    """create_api_key for scoped master callers."""

    @staticmethod
    def _request(**fields):
        from pydantic import TypeAdapter

        from models.api_keys_models import ApiKeyCreateRequest

        return TypeAdapter(ApiKeyCreateRequest).validate_python(fields)

    def test_master_cannot_create_master(self, fake_conn):
        """Scoped master keys only mint read/write keys."""
        from utilities.api_keys_utils import create_api_key

        conn, _ = fake_conn
        request = self._request(name="m", key_type="master", organization_ids=[ORG_A])

        with pytest.raises(HTTPException) as exc:
            create_api_key(request, master_manager(ORG_A))

        assert exc.value.status_code == 403
        assert exc.value.detail == "Master keys can only create read/write keys"
        conn.commit.assert_not_called()

    def test_ungranted_org_is_403(self, fake_conn):
        """An explicit organization must be one of the caller's grants."""
        from utilities.api_keys_utils import create_api_key

        conn, _ = fake_conn
        request = self._request(name="r", key_type="read", organization_id=ORG_B)

        with pytest.raises(HTTPException) as exc:
            create_api_key(request, master_manager(ORG_A))

        assert exc.value.status_code == 403
        conn.commit.assert_not_called()

    def test_omitted_org_uses_sole_grant(self, fake_conn):
        """With one grant the key lands in that organization, created_by NULL."""
        from utilities.api_keys_utils import create_api_key

        conn, cursor = fake_conn
        key_id = uuid.uuid4()
        cursor.fetchall.side_effect = [[IdRow(str(ORG_A))], []]
        cursor.fetchone.side_effect = [
            IdRow(key_id),
            view_row(id=key_id, key_type="write", organization_id=ORG_A),
        ]
        request = self._request(name="w", key_type="write")

        create_api_key(request, master_manager(ORG_A))

        insert = next(
            call for call in cursor.execute.call_args_list if "INSERT INTO api_keys" in call.args[0]
        )
        assert insert.args[1][1:5] == ("write", "w", ORG_A, None)
        assert audit_params(cursor)[:4] == (key_id, "create", None, MASTER_A_ID)
        conn.commit.assert_called_once()

    def test_omitted_org_with_several_grants_is_422(self, fake_conn):
        """Several grants make the organization ambiguous."""
        from utilities.api_keys_utils import create_api_key

        conn, _ = fake_conn
        request = self._request(name="w", key_type="write")

        with pytest.raises(HTTPException) as exc:
            create_api_key(request, master_manager(ORG_A, ORG_B, key_id=MASTER_AB_ID))

        assert exc.value.status_code == 422
        conn.commit.assert_not_called()

    def test_superadmin_omitted_org_is_422(self, fake_conn):
        """Superadmins must name the organization of a read/write key."""
        from utilities.api_keys_utils import create_api_key

        conn, _ = fake_conn
        request = self._request(name="r", key_type="read")

        with pytest.raises(HTTPException) as exc:
            create_api_key(request, superadmin_manager())

        assert exc.value.status_code == 422
        conn.commit.assert_not_called()

    def test_superadmin_omitted_org_via_router_is_422(self, client):
        """The router surfaces the missing organization as 422."""
        with patch("utilities.api_keys_utils.get_pg_conn") as get_conn:
            resp = client.post("/api/v1/api-keys", json={"name": "r", "key_type": "read"})
        assert resp.status_code == 422
        get_conn.assert_not_called()


class TestAuditActorKey:
    """Audit listings expose the acting key."""

    def test_list_key_audit_selects_actor_key_id(self, fake_conn):
        """actor_key_id is read back alongside actor_user_id."""
        from utilities.api_keys_utils import list_key_audit

        _, cursor = fake_conn
        cursor.fetchall.return_value = []

        list_key_audit(uuid.uuid4())

        assert "actor_key_id" in cursor.execute.call_args.args[0]
