"""Tests for API key authorization through the shared grant functions.

Unit tests stub the Postgres helpers with a small in-memory grant table that
mimics ``cenotoo_key_authorize`` / ``cenotoo_key_principal``. The integration
class runs the same scenarios against a real PostgreSQL with migrations 0001
and 0002 applied; it is skipped unless ``INTEGRATION_PG_HOST`` is set.
"""
# pylint: disable=redefined-outer-name,too-few-public-methods,too-many-arguments,too-many-locals

import hashlib
import os
import uuid
from collections import namedtuple
from pathlib import Path
from unittest.mock import patch

import pytest
from fastapi import Depends, FastAPI, HTTPException
from fastapi.testclient import TestClient

from dependencies import (
    KeyPrincipal,
    resolve_api_key_principal,
    validate_api_key,
    verify_endpoint_access,
    verify_master_access,
    verify_write_access,
)

AuthorizeRow = namedtuple("AuthorizeRow", ["key_id", "key_type", "scope", "organization_id"])
PrincipalRow = namedtuple("PrincipalRow", ["key_id", "key_type", "scope", "org_ids", "project_id"])

ORG_A = uuid.uuid4()
ORG_B = uuid.uuid4()
PROJECT_A1 = uuid.uuid4()
PROJECT_A2 = uuid.uuid4()
PROJECT_B1 = uuid.uuid4()
PROJECT_ORG = {PROJECT_A1: ORG_A, PROJECT_A2: ORG_A, PROJECT_B1: ORG_B}

LEGACY_SECRET = "a" * 64
NON_HEX_LEGACY_SECRET = "legacy-key_ABC.123"
SCOPED_MASTER_SECRET = "b" * 64
SCOPED_READ_SECRET = "c" * 64
SCOPED_WRITE_SECRET = "d" * 64
REVOKED_SECRET = "e" * 64


def sha256(secret):
    """Return the stored fingerprint of a raw key."""
    return hashlib.sha256(secret.encode()).hexdigest()


class FakeKeyStore:
    """In-memory stand-in for api_keys + grants, mirroring migration 0002."""

    def __init__(self):
        self.keys = {}
        self.touched = []

    def add(self, secret, key_type, project_id=None, organization_id=None, **grants):
        """Store a key; grants takes orgs=[...], projects=[...], revoked=bool."""
        key_id = uuid.uuid4()
        self.keys[sha256(secret)] = {
            "id": key_id,
            "key_type": key_type,
            "project_id": project_id,
            "organization_id": organization_id,
            "granted_orgs": grants.get("orgs", []),
            "granted_projects": grants.get("projects", []),
            "revoked": grants.get("revoked", False),
        }
        return key_id

    def _reaches(self, key, project_id):
        """Mirror the reach rules of cenotoo_key_authorize."""
        if key["project_id"] is not None:
            return key["project_id"] == project_id
        if key["key_type"] == "master":
            return PROJECT_ORG.get(project_id) in key["granted_orgs"]
        return (
            PROJECT_ORG.get(project_id) == key["organization_id"]
            and project_id in key["granted_projects"]
        )

    def fetchone(self, query, params):
        """Answer cenotoo_key_authorize / cenotoo_key_principal queries."""
        key = self.keys.get(params[0])
        if key is None or key["revoked"]:
            return None
        scope = "legacy" if key["project_id"] is not None else "scoped"
        if "cenotoo_key_authorize" in query:
            if not self._reaches(key, params[1]):
                return None
            return AuthorizeRow(key["id"], key["key_type"], scope, PROJECT_ORG[params[1]])
        if key["project_id"] is not None:
            org_ids = [str(PROJECT_ORG[key["project_id"]])]
        elif key["key_type"] == "master":
            org_ids = sorted(str(org) for org in key["granted_orgs"])
        else:
            org_ids = [str(key["organization_id"])]
        return PrincipalRow(key["id"], key["key_type"], scope, org_ids, key["project_id"])

    def execute(self, query, params):
        """Record last_used_at updates."""
        del query
        self.touched.append(params[0])
        return []


@pytest.fixture
def store():
    """Grant table with one key of every shape and patched Postgres helpers."""
    fake = FakeKeyStore()
    fake.add(LEGACY_SECRET, "master", project_id=PROJECT_A1)
    fake.add(NON_HEX_LEGACY_SECRET, "read", project_id=PROJECT_A1)
    fake.add(SCOPED_MASTER_SECRET, "master", orgs=[ORG_A])
    fake.add(SCOPED_READ_SECRET, "read", organization_id=ORG_A, projects=[PROJECT_A1])
    fake.add(SCOPED_WRITE_SECRET, "write", organization_id=ORG_A, projects=[PROJECT_A2])
    fake.add(REVOKED_SECRET, "master", orgs=[ORG_A], revoked=True)
    with (
        patch("dependencies.pg_fetchone", side_effect=fake.fetchone),
        patch("dependencies.pg_execute", side_effect=fake.execute),
    ):
        yield fake


def assert_denied(call, status_code=401):
    """Assert that call raises an HTTPException with status_code."""
    with pytest.raises(HTTPException) as exc_info:
        call()
    assert exc_info.value.status_code == status_code


# ===================================================================
# validate_api_key
# ===================================================================


class TestValidateApiKey:
    """validate_api_key resolves a key for one project via cenotoo_key_authorize."""

    def test_legacy_key_authorizes_its_project(self, store):
        """A legacy key reaches the project it is bound to."""
        principal = validate_api_key(LEGACY_SECRET, PROJECT_A1)
        assert principal.key_type == "master"
        assert principal.scope == "legacy"
        assert principal.project_id == PROJECT_A1
        assert principal.organization_ids == [ORG_A]
        assert store.touched == [principal.key_id]

    def test_legacy_key_rejected_on_other_project(self, store):
        """A legacy key is denied on any other project."""
        del store
        assert_denied(lambda: validate_api_key(LEGACY_SECRET, PROJECT_A2))

    def test_scoped_master_authorizes_project_in_granted_org(self, store):
        """A scoped master key reaches every project of a granted organization."""
        del store
        principal = validate_api_key(SCOPED_MASTER_SECRET, PROJECT_A2)
        assert principal.key_type == "master"
        assert principal.scope == "scoped"
        assert principal.project_id is None
        assert principal.organization_ids == [ORG_A]

    def test_scoped_master_rejected_on_ungranted_org(self, store):
        """A scoped master key is denied on projects of other organizations."""
        del store
        assert_denied(lambda: validate_api_key(SCOPED_MASTER_SECRET, PROJECT_B1))

    def test_scoped_read_authorizes_granted_project(self, store):
        """A scoped read key reaches a granted project."""
        del store
        principal = validate_api_key(SCOPED_READ_SECRET, PROJECT_A1)
        assert (principal.key_type, principal.scope) == ("read", "scoped")

    def test_scoped_read_rejected_on_ungranted_project(self, store):
        """A scoped read key is denied on a project of its org that is not granted."""
        del store
        assert_denied(lambda: validate_api_key(SCOPED_READ_SECRET, PROJECT_A2))

    def test_scoped_write_authorizes_granted_project(self, store):
        """A scoped write key reaches a granted project."""
        del store
        principal = validate_api_key(SCOPED_WRITE_SECRET, PROJECT_A2)
        assert (principal.key_type, principal.scope) == ("write", "scoped")

    def test_scoped_write_rejected_on_ungranted_project(self, store):
        """A scoped write key is denied outside its granted projects."""
        del store
        assert_denied(lambda: validate_api_key(SCOPED_WRITE_SECRET, PROJECT_B1))

    def test_revoked_key_rejected(self, store):
        """A revoked (or expired) key gets no row from the function: 401."""
        del store
        assert_denied(lambda: validate_api_key(REVOKED_SECRET, PROJECT_A1))

    def test_unknown_key_rejected(self, store):
        """An unknown key is 401."""
        del store
        assert_denied(lambda: validate_api_key("f" * 64, PROJECT_A1))

    def test_non_hex_legacy_key_is_hashed_and_authorized(self, store):
        """No format check on runtime keys: any string is SHA-256 hashed and looked up."""
        del store
        principal = validate_api_key(NON_HEX_LEGACY_SECRET, PROJECT_A1)
        assert (principal.key_type, principal.scope) == ("read", "legacy")

    @pytest.mark.parametrize("api_key", [None, "", "   ", "\t\n"])
    def test_empty_key_rejected_without_query(self, store, api_key):
        """Empty or whitespace-only keys are 401 and never hit the database."""
        with patch("dependencies.pg_fetchone") as mock_fetch:
            assert_denied(lambda: validate_api_key(api_key, PROJECT_A1))
        mock_fetch.assert_not_called()
        assert not store.touched

    def test_query_uses_shared_function_with_sha256(self):
        """The lookup goes through cenotoo_key_authorize with the SHA-256 fingerprint."""
        row = AuthorizeRow(uuid.uuid4(), "read", "legacy", ORG_A)
        with (
            patch("dependencies.pg_fetchone", return_value=row) as mock_fetch,
            patch("dependencies.pg_execute", return_value=[]),
        ):
            validate_api_key(NON_HEX_LEGACY_SECRET, PROJECT_A1)
        query, params = mock_fetch.call_args[0]
        assert "FROM cenotoo_key_authorize(%s, %s)" in query
        assert params == (sha256(NON_HEX_LEGACY_SECRET), PROJECT_A1)

    def test_last_used_at_update_is_throttled_single_statement(self):
        """last_used_at is touched with one throttled UPDATE keyed by the key id."""
        key_id = uuid.uuid4()
        row = AuthorizeRow(key_id, "read", "legacy", ORG_A)
        with (
            patch("dependencies.pg_fetchone", return_value=row),
            patch("dependencies.pg_execute", return_value=[]) as mock_execute,
        ):
            validate_api_key(LEGACY_SECRET, PROJECT_A1)
        query, params = mock_execute.call_args[0]
        assert query.startswith("UPDATE api_keys SET last_used_at = now() WHERE id = %s")
        assert "last_used_at < now() - interval '60 seconds'" in query
        assert params == (key_id,)

    def test_last_used_at_failure_does_not_deny_access(self):
        """Usage tracking is best effort; a failed UPDATE keeps the key authorized."""
        row = AuthorizeRow(uuid.uuid4(), "read", "legacy", ORG_A)
        with (
            patch("dependencies.pg_fetchone", return_value=row),
            patch("dependencies.pg_execute", side_effect=Exception("read-only")),
        ):
            principal = validate_api_key(LEGACY_SECRET, PROJECT_A1)
        assert principal.key_type == "read"

    def test_database_error_is_denied(self):
        """A failing lookup never grants access."""
        with patch("dependencies.pg_fetchone", side_effect=Exception("connection lost")):
            assert_denied(lambda: validate_api_key(LEGACY_SECRET, PROJECT_A1), 403)


# ===================================================================
# resolve_api_key_principal
# ===================================================================


class TestResolveApiKeyPrincipal:
    """resolve_api_key_principal describes a key for project-less endpoints."""

    def test_scoped_master_lists_granted_orgs(self, store):
        """A scoped master principal carries its granted organizations."""
        del store
        principal = resolve_api_key_principal(SCOPED_MASTER_SECRET)
        assert principal == KeyPrincipal(
            key_id=principal.key_id,
            key_type="master",
            scope="scoped",
            organization_ids=[ORG_A],
            project_id=None,
        )

    def test_scoped_read_is_its_org(self, store):
        """A scoped read principal carries the key organization."""
        del store
        principal = resolve_api_key_principal(SCOPED_READ_SECRET)
        assert (principal.key_type, principal.scope) == ("read", "scoped")
        assert principal.organization_ids == [ORG_A]
        assert principal.project_id is None

    def test_scoped_write_is_its_org(self, store):
        """A scoped write principal carries the key organization."""
        del store
        principal = resolve_api_key_principal(SCOPED_WRITE_SECRET)
        assert (principal.key_type, principal.organization_ids) == ("write", [ORG_A])

    def test_legacy_key_is_its_project_and_org(self, store):
        """A legacy principal keeps its bound project and that project's org."""
        principal = resolve_api_key_principal(LEGACY_SECRET)
        assert principal.scope == "legacy"
        assert principal.project_id == PROJECT_A1
        assert principal.organization_ids == [ORG_A]
        assert store.touched == [principal.key_id]

    def test_organization_ids_are_uuids(self, store):
        """org_ids arrive as text[] and are converted to UUID objects."""
        del store
        principal = resolve_api_key_principal(SCOPED_MASTER_SECRET)
        assert all(isinstance(org_id, uuid.UUID) for org_id in principal.organization_ids)

    @pytest.mark.parametrize("secret", [REVOKED_SECRET, "f" * 64])
    def test_revoked_or_missing_key_rejected(self, store, secret):
        """Revoked, expired and unknown keys are 401."""
        del store
        assert_denied(lambda: resolve_api_key_principal(secret))

    @pytest.mark.parametrize("api_key", [None, "", "  "])
    def test_empty_key_rejected(self, store, api_key):
        """Empty keys are 401."""
        del store
        assert_denied(lambda: resolve_api_key_principal(api_key))

    def test_query_casts_org_ids_to_text_array(self):
        """psycopg2 only returns a list for UUID[] when it is cast to text[]."""
        row = PrincipalRow(uuid.uuid4(), "master", "scoped", [str(ORG_A)], None)
        with (
            patch("dependencies.pg_fetchone", return_value=row) as mock_fetch,
            patch("dependencies.pg_execute", return_value=[]),
        ):
            resolve_api_key_principal(SCOPED_MASTER_SECRET)
        query, params = mock_fetch.call_args[0]
        assert "org_ids::text[]" in query
        assert "cenotoo_key_principal(%s)" in query
        assert params == (sha256(SCOPED_MASTER_SECRET),)


# ===================================================================
# Role checks through the FastAPI dependencies
# ===================================================================


def make_client():
    """App with one read, write and master endpoint per project."""
    app = FastAPI()

    @app.get("/projects/{project_id}/read", dependencies=[Depends(verify_endpoint_access)])
    def read_endpoint(project_id: uuid.UUID):
        return {"project_id": str(project_id)}

    @app.post("/projects/{project_id}/write", dependencies=[Depends(verify_write_access)])
    def write_endpoint(project_id: uuid.UUID):
        return {"project_id": str(project_id)}

    @app.post("/projects/{project_id}/admin", dependencies=[Depends(verify_master_access)])
    def master_endpoint(project_id: uuid.UUID):
        return {"project_id": str(project_id)}

    return TestClient(app)


class TestEndpointRoles:
    """Key types keep their role rules for scoped keys."""

    @pytest.mark.parametrize(
        ("secret", "method", "path", "project_id", "expected"),
        [
            (SCOPED_READ_SECRET, "get", "read", PROJECT_A1, 200),
            (SCOPED_READ_SECRET, "get", "read", PROJECT_A2, 401),
            (SCOPED_READ_SECRET, "post", "write", PROJECT_A1, 403),
            (SCOPED_WRITE_SECRET, "post", "write", PROJECT_A2, 200),
            (SCOPED_WRITE_SECRET, "post", "admin", PROJECT_A2, 403),
            (SCOPED_MASTER_SECRET, "post", "admin", PROJECT_A1, 200),
            (SCOPED_MASTER_SECRET, "post", "admin", PROJECT_B1, 401),
            (LEGACY_SECRET, "post", "admin", PROJECT_A1, 200),
            (LEGACY_SECRET, "post", "admin", PROJECT_A2, 401),
            (NON_HEX_LEGACY_SECRET, "get", "read", PROJECT_A1, 200),
            (REVOKED_SECRET, "get", "read", PROJECT_A1, 401),
        ],
    )
    def test_role_and_grant_matrix(self, store, secret, method, path, project_id, expected):
        """Grant decides reach, key_type decides role."""
        del store
        response = getattr(make_client(), method)(
            f"/projects/{project_id}/{path}", headers={"X-API-Key": secret}
        )
        assert response.status_code == expected

    def test_empty_header_is_401(self, store):
        """An empty X-API-Key header is treated as missing credentials."""
        del store
        response = make_client().get(f"/projects/{PROJECT_A1}/read", headers={"X-API-Key": ""})
        assert response.status_code == 401


# ===================================================================
# Integration: real PostgreSQL with migrations 0001 + 0002
# ===================================================================

MIGRATIONS_DIR = Path(
    os.environ.get(
        "CENOTOO_MIGRATIONS_DIR",
        Path(__file__).resolve().parents[2] / "cenotoo" / "postgres" / "migrations",
    )
)


@pytest.fixture(scope="module")
def migrated_db():
    """Create a throwaway database on INTEGRATION_PG_HOST and apply 0001 + 0002."""
    if not os.environ.get("INTEGRATION_PG_HOST"):
        pytest.skip("INTEGRATION_PG_HOST not set")
    if not (MIGRATIONS_DIR / "0002_scoped_api_keys.sql").exists():
        pytest.skip(f"migrations not found in {MIGRATIONS_DIR}")
    import psycopg2  # pylint: disable=import-outside-toplevel
    import psycopg2.pool  # pylint: disable=import-outside-toplevel

    server = {
        "host": os.environ["INTEGRATION_PG_HOST"],
        "port": int(os.environ.get("INTEGRATION_PG_PORT", "5432")),
        "user": os.environ.get("INTEGRATION_PG_USER", "postgres"),
        "password": os.environ.get("INTEGRATION_PG_PASSWORD", ""),
    }
    dbname = f"t_keys_{uuid.uuid4().hex[:12]}"
    admin = psycopg2.connect(dbname="postgres", **server)
    admin.autocommit = True
    with admin.cursor() as cur:
        cur.execute(f'CREATE DATABASE "{dbname}"')
    conn = psycopg2.connect(dbname=dbname, **server)
    with conn, conn.cursor() as cur:
        cur.execute((MIGRATIONS_DIR / "0001_baseline.sql").read_text())
        cur.execute((MIGRATIONS_DIR / "0002_scoped_api_keys.sql").read_text())
    pool = psycopg2.pool.ThreadedConnectionPool(1, 4, dbname=dbname, **server)
    try:
        yield conn, pool
    finally:
        pool.closeall()
        conn.close()
        with admin.cursor() as cur:
            cur.execute(f'DROP DATABASE IF EXISTS "{dbname}" WITH (FORCE)')
        admin.close()


@pytest.mark.integration
class TestAuthorizationAgainstPostgres:
    """The same rules, decided by the real cenotoo_key_authorize/principal functions."""

    def test_grants_decide_access(self, migrated_db):
        """Legacy, scoped and revoked keys behave as the grant model says."""
        conn, pool = migrated_db

        def one(query, params=()):
            with conn, conn.cursor() as cur:
                cur.execute(query, params)
                return cur.fetchone()[0]

        org_a = one("INSERT INTO organization (organization_name) VALUES ('acme') RETURNING id")
        org_b = one("INSERT INTO organization (organization_name) VALUES ('globex') RETURNING id")
        a1, a2, b1 = (
            one(
                "INSERT INTO project (organization_id, project_name) VALUES (%s, %s) RETURNING id",
                (org, name),
            )
            for org, name in ((org_a, "a1"), (org_a, "a2"), (org_b, "b1"))
        )

        def add_key(secret, key_type, project_id=None, organization_id=None):
            return one(
                "INSERT INTO api_keys (api_key, key_type, project_id, organization_id) "
                "VALUES (%s, %s, %s, %s) RETURNING id",
                (sha256(secret), key_type, project_id, organization_id),
            )

        add_key(NON_HEX_LEGACY_SECRET, "write", project_id=a1)
        master_id = add_key(SCOPED_MASTER_SECRET, "master")
        one(
            "INSERT INTO api_key_organizations (api_key_id, organization_id) "
            "VALUES (%s, %s) RETURNING api_key_id",
            (master_id, org_a),
        )
        read_id = add_key(SCOPED_READ_SECRET, "read", organization_id=org_a)
        one(
            "INSERT INTO api_key_projects (api_key_id, project_id) VALUES (%s, %s) "
            "RETURNING api_key_id",
            (read_id, a1),
        )
        revoked_id = add_key(REVOKED_SECRET, "master")
        one("UPDATE api_keys SET revoked_at = now() WHERE id = %s RETURNING id", (revoked_id,))
        expired_id = add_key("g" * 64, "master", project_id=a1)
        one(
            "UPDATE api_keys SET expires_at = now() - interval '1 minute' WHERE id = %s "
            "RETURNING id",
            (expired_id,),
        )

        with patch("utilities.postgres_connector.get_postgres_pool", return_value=pool):
            assert validate_api_key(NON_HEX_LEGACY_SECRET, a1).scope == "legacy"
            assert_denied(lambda: validate_api_key(NON_HEX_LEGACY_SECRET, a2))
            assert validate_api_key(SCOPED_MASTER_SECRET, a2).key_type == "master"
            assert_denied(lambda: validate_api_key(SCOPED_MASTER_SECRET, b1))
            assert validate_api_key(SCOPED_READ_SECRET, a1).key_type == "read"
            assert_denied(lambda: validate_api_key(SCOPED_READ_SECRET, a2))
            assert_denied(lambda: validate_api_key(REVOKED_SECRET, a1))
            assert_denied(lambda: validate_api_key("g" * 64, a1))

            master = resolve_api_key_principal(SCOPED_MASTER_SECRET)
            assert master.organization_ids == [org_a]
            assert master.project_id is None
            legacy = resolve_api_key_principal(NON_HEX_LEGACY_SECRET)
            assert (legacy.scope, legacy.project_id, legacy.organization_ids) == (
                "legacy",
                a1,
                [org_a],
            )
            assert_denied(lambda: resolve_api_key_principal(REVOKED_SECRET))

        touched = one(
            "SELECT count(*) FROM api_keys WHERE last_used_at IS NOT NULL AND id = ANY(%s)",
            ([master_id, read_id],),
        )
        assert touched == 2
