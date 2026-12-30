"""Tests for utilities/api_keys_utils.py and models/api_keys_models.py.

Unit tests cover validation, secret handling and transaction behaviour with a
scripted cursor. The integration class runs every mutation against a real
PostgreSQL with migrations 0001 + 0002 applied and checks the results through
``cenotoo_key_authorize``; it is skipped unless ``INTEGRATION_PG_HOST`` is set.
"""
# pylint: disable=redefined-outer-name,unused-import,too-few-public-methods,import-outside-toplevel

import uuid
from collections import namedtuple
from datetime import UTC, datetime, timedelta
from unittest.mock import MagicMock, patch

import pytest
from fastapi import HTTPException
from pydantic import TypeAdapter, ValidationError

from models.api_keys_models import ApiKeyCreateRequest, ApiKeyUpdateRequest
from tests.test_key_authorization import migrated_db  # noqa: F401  (module-scoped fixture)
from utilities import api_keys_utils
from utilities.project_keys_utils import hash_api_key

ORG = uuid.uuid4()
PROJECT = uuid.uuid4()

create_adapter = TypeAdapter(ApiKeyCreateRequest)


class TestCreateRequestModel:
    """Discriminated create body."""

    def test_master_requires_at_least_one_org(self):
        """organization_ids must be non-empty for master keys."""
        with pytest.raises(ValidationError):
            create_adapter.validate_python(
                {"name": "m", "key_type": "master", "organization_ids": []}
            )

    def test_master_rejects_scoped_fields(self):
        """organization_id / project_ids are not part of a master key."""
        for extra in ({"organization_id": str(ORG)}, {"project_ids": [str(PROJECT)]}):
            with pytest.raises(ValidationError):
                create_adapter.validate_python(
                    {"name": "m", "key_type": "master", "organization_ids": [str(ORG)], **extra}
                )

    def test_master_accepts_explicit_nulls(self):
        """Clients sending null for the unused fields are accepted."""
        request = create_adapter.validate_python(
            {
                "name": "m",
                "key_type": "master",
                "organization_ids": [str(ORG)],
                "organization_id": None,
                "project_ids": None,
            }
        )
        assert request.organization_ids == [ORG]

    def test_read_organization_id_is_optional(self):
        """Scoped master callers may omit the organization; the utility resolves it."""
        request = create_adapter.validate_python({"name": "r", "key_type": "read"})
        assert request.organization_id is None

    def test_write_defaults_project_ids(self):
        """project_ids defaults to an empty list."""
        request = create_adapter.validate_python(
            {"name": "w", "key_type": "write", "organization_id": str(ORG)}
        )
        assert request.project_ids == []
        assert request.key_type == "write"

    def test_update_rejects_null_name(self):
        """name is NOT NULL in the table, so null is refused."""
        with pytest.raises(ValidationError):
            ApiKeyUpdateRequest.model_validate({"name": None})

    def test_update_keeps_explicit_null_expiry(self):
        """A null expires_at means 'clear the expiry'."""
        update = ApiKeyUpdateRequest.model_validate({"expires_at": None})
        assert update.model_dump(exclude_unset=True) == {"expires_at": None}


class TestSecrets:
    """Secret generation."""

    def test_secret_is_urlsafe_and_unique(self):
        """token_urlsafe(32) yields 43 url-safe characters."""
        first = api_keys_utils.generate_api_key_secret()
        second = api_keys_utils.generate_api_key_secret()
        assert len(first) >= 43
        assert first != second
        assert set(first) <= set("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_")


LockedKey = namedtuple(
    "LockedKey", ["id", "name", "key_type", "project_id", "organization_id", "revoked_at"]
)


@pytest.fixture
def fake_conn():
    """A connection whose cursor returns scripted fetchone results."""
    conn = MagicMock()
    cursor = MagicMock()
    conn.cursor.return_value.__enter__.return_value = cursor
    with (
        patch("utilities.api_keys_utils.get_pg_conn", return_value=conn),
        patch("utilities.api_keys_utils.release_pg_conn") as release,
    ):
        yield conn, cursor, release


class TestTransactions:
    """Every call runs in one transaction that is rolled back on failure."""

    def test_unknown_key_is_404_and_rolled_back(self, fake_conn):
        """A missing row rolls back and releases the connection."""
        conn, cursor, release = fake_conn
        cursor.fetchone.return_value = None
        with pytest.raises(HTTPException) as exc:
            api_keys_utils.revoke_api_key(uuid.uuid4(), uuid.uuid4())
        assert exc.value.status_code == 404
        conn.rollback.assert_called_once()
        conn.commit.assert_not_called()
        release.assert_called_once_with(conn)

    def test_regenerate_revoked_is_409(self, fake_conn):
        """Revoked keys cannot get a new secret."""
        conn, cursor, _ = fake_conn
        cursor.fetchone.return_value = LockedKey(
            uuid.uuid4(), "k", "master", None, None, datetime.now(UTC)
        )
        with pytest.raises(HTTPException) as exc:
            api_keys_utils.regenerate_api_key(uuid.uuid4(), uuid.uuid4())
        assert exc.value.status_code == 409
        conn.commit.assert_not_called()

    def test_project_grant_on_master_is_400(self, fake_conn):
        """Project grants are only for scoped read/write keys."""
        _, cursor, _ = fake_conn
        cursor.fetchone.return_value = LockedKey(uuid.uuid4(), "k", "master", None, None, None)
        with pytest.raises(HTTPException) as exc:
            api_keys_utils.set_key_projects(uuid.uuid4(), [PROJECT], uuid.uuid4())
        assert exc.value.status_code == 400

    def test_org_grant_on_read_key_is_400(self, fake_conn):
        """Organization grants are only for scoped master keys."""
        _, cursor, _ = fake_conn
        cursor.fetchone.return_value = LockedKey(uuid.uuid4(), "k", "read", None, ORG, None)
        with pytest.raises(HTTPException) as exc:
            api_keys_utils.add_key_organization(uuid.uuid4(), ORG, uuid.uuid4())
        assert exc.value.status_code == 400

    def test_convert_legacy_master_is_400(self, fake_conn):
        """Legacy master keys must be revoked and recreated instead."""
        _, cursor, _ = fake_conn
        cursor.fetchone.return_value = LockedKey(uuid.uuid4(), "k", "master", PROJECT, None, None)
        with pytest.raises(HTTPException) as exc:
            api_keys_utils.convert_api_key(uuid.uuid4(), None, uuid.uuid4())
        assert exc.value.status_code == 400

    def test_convert_scoped_key_is_400(self, fake_conn):
        """Only legacy keys can be converted."""
        _, cursor, _ = fake_conn
        cursor.fetchone.return_value = LockedKey(uuid.uuid4(), "k", "read", None, ORG, None)
        with pytest.raises(HTTPException) as exc:
            api_keys_utils.convert_api_key(uuid.uuid4(), None, uuid.uuid4())
        assert exc.value.status_code == 400

    def test_database_error_becomes_500(self, fake_conn):
        """Unexpected driver errors are logged and mapped to 500."""
        conn, cursor, _ = fake_conn
        cursor.execute.side_effect = RuntimeError("connection lost")
        with pytest.raises(HTTPException) as exc:
            api_keys_utils.list_api_keys()
        assert exc.value.status_code == 500
        conn.rollback.assert_called_once()

    def test_list_filters_use_bind_parameters(self, fake_conn):
        """Filter values are passed as parameters, never interpolated."""
        _, cursor, _ = fake_conn
        cursor.fetchall.return_value = []
        api_keys_utils.list_api_keys(
            organization_id=ORG, key_type="read", key_status="expired", include_legacy=False
        )
        query, params = cursor.execute.call_args.args
        assert str(ORG) not in query
        assert "read" in params
        assert str(ORG) in params


# ===================================================================
# Integration: real PostgreSQL with migrations 0001 + 0002
# ===================================================================


@pytest.fixture(scope="module")
def world(migrated_db):  # noqa: F811
    """Two orgs, three projects, a superadmin and the patched connection pool."""
    conn, pool = migrated_db

    def one(query, params=()):
        with conn, conn.cursor() as cur:
            cur.execute(query, params)
            return cur.fetchone()[0]

    org_a = one("INSERT INTO organization (organization_name) VALUES ('keys-a') RETURNING id")
    org_b = one("INSERT INTO organization (organization_name) VALUES ('keys-b') RETURNING id")
    projects = {
        name: one(
            "INSERT INTO project (organization_id, project_name) VALUES (%s, %s) RETURNING id",
            (org, name),
        )
        for org, name in ((org_a, "a1"), (org_a, "a2"), (org_b, "b1"))
    }
    actor = one(
        "INSERT INTO users (organization_id, username, password, role) "
        "VALUES (%s, 'root', 'x', 'superadmin') RETURNING id",
        (org_a,),
    )
    return {
        "one": one,
        "pool": pool,
        "org_a": uuid.UUID(str(org_a)),
        "org_b": uuid.UUID(str(org_b)),
        "a1": uuid.UUID(str(projects["a1"])),
        "a2": uuid.UUID(str(projects["a2"])),
        "b1": uuid.UUID(str(projects["b1"])),
        "actor": uuid.UUID(str(actor)),
    }


@pytest.fixture
def db(world):
    """Route the connector at the integration database for one test."""
    with patch("utilities.postgres_connector.get_postgres_pool", return_value=world["pool"]):
        yield world


def authorizes(secret, project_id):
    """True if the shared SQL function lets the secret reach the project."""
    from dependencies import validate_api_key

    try:
        validate_api_key(secret, project_id)
    except HTTPException:
        return False
    return True


def create(db, **body):
    """Create a key through the utility from a raw request body."""
    request = create_adapter.validate_python(body)
    return api_keys_utils.create_api_key(request, db["actor"])


@pytest.mark.integration
class TestApiKeysAgainstPostgres:
    """Every endpoint behaviour, decided by the real schema and triggers."""

    def test_create_master_and_read_back(self, db):
        """Secret is returned once and stored only as its SHA-256."""
        secret, key = create(db, name="m1", key_type="master", organization_ids=[str(db["org_a"])])
        assert key["scope"] == "scoped"
        assert key["organization_ids"] == [db["org_a"]]
        assert key["created_by"] == db["actor"]
        assert "api_key" not in key
        stored = db["one"]("SELECT api_key FROM api_keys WHERE id = %s", (key["id"],))
        assert stored == hash_api_key(secret)
        assert authorizes(secret, db["a2"])
        assert not authorizes(secret, db["b1"])
        assert api_keys_utils.get_api_key(key["id"])["name"] == "m1"

    def test_create_read_with_foreign_project_is_400(self, db):
        """A project of another org cannot be granted; nothing is written."""
        before = db["one"]("SELECT count(*) FROM api_keys")
        with pytest.raises(HTTPException) as exc:
            create(
                db,
                name="r",
                key_type="read",
                organization_id=str(db["org_a"]),
                project_ids=[str(db["b1"])],
            )
        assert exc.value.status_code == 400
        assert db["one"]("SELECT count(*) FROM api_keys") == before

    def test_create_with_unknown_org_is_404(self, db):
        """Unknown organizations and projects are 404."""
        with pytest.raises(HTTPException) as exc:
            create(db, name="m", key_type="master", organization_ids=[str(uuid.uuid4())])
        assert exc.value.status_code == 404
        with pytest.raises(HTTPException) as exc:
            create(db, name="r", key_type="read", organization_id=str(uuid.uuid4()))
        assert exc.value.status_code == 404
        with pytest.raises(HTTPException) as exc:
            create(
                db,
                name="r",
                key_type="read",
                organization_id=str(db["org_a"]),
                project_ids=[str(uuid.uuid4())],
            )
        assert exc.value.status_code == 404

    def test_organization_grants(self, db):
        """Replace, add (idempotent) and remove (idempotent) master grants."""
        secret, key = create(db, name="m2", key_type="master", organization_ids=[str(db["org_a"])])
        actor = db["actor"]
        key = api_keys_utils.set_key_organizations(key["id"], [db["org_b"]], actor)
        assert key["organization_ids"] == [db["org_b"]]
        assert authorizes(secret, db["b1"]) and not authorizes(secret, db["a1"])
        api_keys_utils.add_key_organization(key["id"], db["org_a"], actor)
        key = api_keys_utils.add_key_organization(key["id"], db["org_a"], actor)
        assert sorted(key["organization_ids"]) == sorted([db["org_a"], db["org_b"]])
        api_keys_utils.remove_key_organization(key["id"], db["org_b"], actor)
        key = api_keys_utils.remove_key_organization(key["id"], db["org_b"], actor)
        assert key["organization_ids"] == [db["org_a"]]
        key = api_keys_utils.set_key_organizations(key["id"], [], actor)
        assert key["organization_ids"] == []
        assert not authorizes(secret, db["a1"])
        actions = [e["action"] for e in api_keys_utils.list_key_audit(key["id"])]
        assert actions == ["grants_set", "grant_remove", "grant_add", "grants_set", "create"]

    def test_project_grants(self, db):
        """Project grants follow the same-org rule and take effect immediately."""
        secret, key = create(
            db,
            name="w1",
            key_type="write",
            organization_id=str(db["org_a"]),
            project_ids=[str(db["a1"])],
        )
        actor = db["actor"]
        assert authorizes(secret, db["a1"]) and not authorizes(secret, db["a2"])
        key = api_keys_utils.set_key_projects(key["id"], [db["a2"]], actor)
        assert key["project_ids"] == [db["a2"]]
        assert not authorizes(secret, db["a1"]) and authorizes(secret, db["a2"])
        api_keys_utils.add_key_project(key["id"], db["a1"], actor)
        key = api_keys_utils.add_key_project(key["id"], db["a1"], actor)
        assert sorted(key["project_ids"]) == sorted([db["a1"], db["a2"]])
        key = api_keys_utils.remove_key_project(key["id"], db["a2"], actor)
        assert key["project_ids"] == [db["a1"]]
        with pytest.raises(HTTPException) as exc:
            api_keys_utils.add_key_project(key["id"], db["b1"], actor)
        assert exc.value.status_code == 400
        master_secret, master = create(
            db, name="m3", key_type="master", organization_ids=[str(db["org_a"])]
        )
        del master_secret
        with pytest.raises(HTTPException) as exc:
            api_keys_utils.set_key_projects(master["id"], [db["a1"]], actor)
        assert exc.value.status_code == 400

    def test_update_name_and_expiry(self, db):
        """PATCH renames and sets/clears expiry; expired keys stop authorizing."""
        secret, key = create(
            db,
            name="r1",
            key_type="read",
            organization_id=str(db["org_a"]),
            project_ids=[str(db["a1"])],
        )
        past = datetime.now(UTC) - timedelta(minutes=5)
        key = api_keys_utils.update_api_key(
            key["id"], {"name": "r1-renamed", "expires_at": past}, db["actor"]
        )
        assert key["name"] == "r1-renamed"
        assert key["status"] == "expired"
        assert not authorizes(secret, db["a1"])
        key = api_keys_utils.update_api_key(key["id"], {"expires_at": None}, db["actor"])
        assert key["expires_at"] is None and key["status"] == "active"
        assert authorizes(secret, db["a1"])
        actions = [e["action"] for e in api_keys_utils.list_key_audit(key["id"])]
        assert actions == ["expiry_set", "expiry_set", "rename", "create"]

    def test_regenerate_and_revoke(self, db):
        """Regenerate swaps the secret but keeps grants; revoke blocks it."""
        old_secret, key = create(
            db, name="m4", key_type="master", organization_ids=[str(db["org_a"])]
        )
        new_secret, regenerated = api_keys_utils.regenerate_api_key(key["id"], db["actor"])
        assert new_secret != old_secret
        assert regenerated["id"] == key["id"]
        assert regenerated["organization_ids"] == [db["org_a"]]
        assert not authorizes(old_secret, db["a1"])
        assert authorizes(new_secret, db["a1"])
        revoked = api_keys_utils.revoke_api_key(key["id"], db["actor"])
        again = api_keys_utils.revoke_api_key(key["id"], db["actor"])
        assert revoked["status"] == "revoked"
        assert again["revoked_at"] == revoked["revoked_at"]
        assert not authorizes(new_secret, db["a1"])
        with pytest.raises(HTTPException) as exc:
            api_keys_utils.regenerate_api_key(key["id"], db["actor"])
        assert exc.value.status_code == 409
        actions = [e["action"] for e in api_keys_utils.list_key_audit(key["id"])]
        assert actions == ["revoke", "regenerate", "create"]

    def test_delete_writes_audit(self, db):
        """Hard delete removes the row and leaves a delete audit entry."""
        secret, key = create(db, name="m5", key_type="master", organization_ids=[str(db["org_a"])])
        api_keys_utils.delete_api_key(key["id"], db["actor"])
        assert db["one"]("SELECT count(*) FROM api_keys WHERE id = %s", (key["id"],)) == 0
        assert not authorizes(secret, db["a1"])
        audit = api_keys_utils.list_key_audit(key["id"])
        assert audit[0]["action"] == "delete"
        assert audit[0]["actor_user_id"] == db["actor"]
        with pytest.raises(HTTPException) as exc:
            api_keys_utils.get_api_key(key["id"])
        assert exc.value.status_code == 404

    def test_convert_legacy_keys(self, db):
        """Legacy write becomes scoped with the same secret; legacy master is refused."""
        secret = "legacy-write-secret"
        legacy_id = db["one"](
            "INSERT INTO api_keys (api_key, key_type, project_id) VALUES (%s, 'write', %s) "
            "RETURNING id",
            (hash_api_key(secret), db["a1"]),
        )
        legacy_id = uuid.UUID(str(legacy_id))
        legacy = api_keys_utils.get_api_key(legacy_id)
        assert legacy["scope"] == "legacy" and legacy["legacy_project_id"] == db["a1"]
        converted = api_keys_utils.convert_api_key(legacy_id, "ingest", db["actor"])
        assert converted["scope"] == "scoped"
        assert converted["name"] == "ingest"
        assert converted["organization_id"] == db["org_a"]
        assert converted["project_ids"] == [db["a1"]]
        assert converted["legacy_project_id"] is None
        assert authorizes(secret, db["a1"]) and not authorizes(secret, db["a2"])
        master_id = db["one"](
            "INSERT INTO api_keys (api_key, key_type, project_id) VALUES (%s, 'master', %s) "
            "RETURNING id",
            (hash_api_key("legacy-master-secret"), db["a1"]),
        )
        with pytest.raises(HTTPException) as exc:
            api_keys_utils.convert_api_key(uuid.UUID(str(master_id)), None, db["actor"])
        assert exc.value.status_code == 400

    def test_list_filters(self, db):
        """organization_id, key_type, status and include_legacy narrow the list."""
        _, master_b = create(
            db, name="list-mb", key_type="master", organization_ids=[str(db["org_b"])]
        )
        _, read_b = create(
            db,
            name="list-rb",
            key_type="read",
            organization_id=str(db["org_b"]),
            project_ids=[str(db["b1"])],
        )
        legacy_id = uuid.UUID(
            str(
                db["one"](
                    "INSERT INTO api_keys (api_key, key_type, project_id) VALUES (%s, 'read', %s) "
                    "RETURNING id",
                    (hash_api_key("legacy-read-b"), db["b1"]),
                )
            )
        )
        api_keys_utils.revoke_api_key(read_b["id"], db["actor"])

        def ids(**filters):
            return {key["id"] for key in api_keys_utils.list_api_keys(**filters)}

        in_b = ids(organization_id=db["org_b"])
        assert {master_b["id"], read_b["id"], legacy_id} <= in_b
        assert legacy_id not in ids(organization_id=db["org_b"], include_legacy=False)
        assert read_b["id"] in ids(organization_id=db["org_b"], key_status="revoked")
        assert read_b["id"] not in ids(organization_id=db["org_b"], key_status="active")
        assert ids(organization_id=db["org_b"], key_type="master") & in_b == {master_b["id"]}
        assert all(
            key["status"] == "expired" for key in api_keys_utils.list_api_keys(key_status="expired")
        )
        assert all("api_key" not in key for key in api_keys_utils.list_api_keys())
