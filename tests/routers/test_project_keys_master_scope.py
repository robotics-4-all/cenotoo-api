"""Scope enforcement for scoped master keys managing project keys.

A scoped master key may manage only the read/write keys of projects in the
organizations it is granted. It must never see or touch master keys, and a
project of another organization looks missing (404).
"""
# pylint: disable=redefined-outer-name,import-outside-toplevel

import uuid
from collections import namedtuple
from datetime import UTC, datetime
from unittest.mock import MagicMock, patch

import pytest
from fastapi import HTTPException

from dependencies import KeyManager, KeyPrincipal

ORG_A = uuid.uuid4()
ORG_B = uuid.uuid4()
PROJECT_A1 = uuid.uuid4()
PROJECT_B1 = uuid.uuid4()
MASTER_A_KEY_ID = uuid.uuid4()
HASH = "f" * 64

KeyRow = namedtuple(
    "KeyRow",
    ["id", "api_key", "key_type", "name", "scope", "status", "created_at"],
)
LegacyRow = namedtuple("LegacyRow", ["id", "api_key", "key_type", "project_id", "created_at"])
Project = namedtuple("Project", ["id", "project_name", "organization_id"])
User = namedtuple("User", ["id", "username", "role", "organization_id"])

MASTER_A = KeyManager(
    principal=KeyPrincipal(
        key_id=MASTER_A_KEY_ID, key_type="master", scope="scoped", organization_ids=[ORG_A]
    )
)
SUPERADMIN = KeyManager(user=User(uuid.uuid4(), "root", "superadmin", ORG_A))

PROJECT_ORG = {PROJECT_A1: ORG_A, PROJECT_B1: ORG_B}


def key_row(**overrides):
    """Return a row as produced by fetch_keys_reaching_project."""
    values = {
        "id": uuid.uuid4(),
        "api_key": HASH,
        "key_type": "write",
        "name": "proj-write",
        "scope": "scoped",
        "status": "active",
        "created_at": datetime(2026, 1, 1, tzinfo=UTC),
    }
    values.update(overrides)
    return KeyRow(**values)


def legacy_row(key_type):
    """Return a row as produced by fetch_project_keys_by_category."""
    return LegacyRow(uuid.uuid4(), HASH, key_type, PROJECT_A1, datetime(2026, 1, 1, tzinfo=UTC))


def response_key(key_id, key_type="write"):
    """Return a key dict as produced by the key write helpers."""
    return {
        "id": key_id,
        "name": f"proj-{key_type}",
        "key_type": key_type,
        "scope": "scoped",
        "status": "active",
        "created_at": datetime(2026, 1, 1, tzinfo=UTC),
    }


@pytest.fixture
def project_orgs():
    """Resolve project organizations without a database."""
    with patch(
        "services.project_keys_service.get_project_organization_id",
        side_effect=PROJECT_ORG.get,
    ) as mock_org:
        yield mock_org


@pytest.fixture
def superadmin_writes():
    """The superadmin write helpers of utilities.api_keys_utils."""
    with (
        patch("services.project_keys_service.create_api_key") as create,
        patch("services.project_keys_service.regenerate_api_key") as regenerate,
        patch("services.project_keys_service.delete_api_key") as delete,
    ):
        yield MagicMock(create=create, regenerate=regenerate, delete=delete)


@pytest.fixture
def managed_writes():
    """The scoped write helpers that audit the acting key."""
    with (
        patch("services.project_keys_service.create_managed_project_key") as create,
        patch("services.project_keys_service.regenerate_managed_key") as regenerate,
        patch("services.project_keys_service.delete_managed_key") as delete,
    ):
        yield MagicMock(create=create, regenerate=regenerate, delete=delete)


class TestProjectOutsideGrants:
    """A project of an organization the master key is not granted is a 404."""

    async def test_list_is_404(self, project_orgs):
        """Listing keys of an ORG_B project looks like a missing project."""
        from services.project_keys_service import fetch_project_keys_by_category_service

        with (
            patch("services.project_keys_service.fetch_keys_reaching_project") as mock_fetch,
            pytest.raises(HTTPException) as exc,
        ):
            await fetch_project_keys_by_category_service(PROJECT_B1, "all", MASTER_A)
        assert exc.value.status_code == 404
        assert exc.value.detail == "Project not found"
        mock_fetch.assert_not_called()

    async def test_create_is_404(self, superadmin_writes, managed_writes):
        """Creating a key in an ORG_B project looks like a missing project."""
        from models.project_keys_models import ProjectKeyCreateRequest
        from services.project_keys_service import create_project_key_service

        project = Project(PROJECT_B1, "proj", ORG_B)
        with pytest.raises(HTTPException) as exc:
            await create_project_key_service(
                project, ProjectKeyCreateRequest(key_type="write"), MASTER_A
            )
        assert exc.value.status_code == 404
        managed_writes.create.assert_not_called()
        superadmin_writes.create.assert_not_called()

    @pytest.mark.parametrize("operation", ["regenerate_by_id", "delete_by_id"])
    async def test_by_id_is_404(self, project_orgs, managed_writes, operation):
        """By-id operations on an ORG_B project look like a missing project."""
        from services import project_keys_service

        row = key_row()
        with (
            patch("services.project_keys_service.fetch_keys_reaching_project", return_value=[row]),
            pytest.raises(HTTPException) as exc,
        ):
            if operation == "regenerate_by_id":
                await project_keys_service.regenerate_key_by_id_service(
                    PROJECT_B1, row.id, MASTER_A
                )
            else:
                await project_keys_service.delete_key_by_id_service(PROJECT_B1, row.id, MASTER_A)
        assert exc.value.status_code == 404
        managed_writes.regenerate.assert_not_called()
        managed_writes.delete.assert_not_called()

    async def test_delete_keys_is_404(self, project_orgs, managed_writes):
        """Bulk delete on an ORG_B project looks like a missing project."""
        from services.project_keys_service import delete_keys_by_category_service

        with pytest.raises(HTTPException) as exc:
            await delete_keys_by_category_service(PROJECT_B1, "write", MASTER_A)
        assert exc.value.status_code == 404
        managed_writes.delete.assert_not_called()


class TestEscalationPathsBlocked:
    """The four paths that reach master keys are closed for master callers."""

    async def test_list_excludes_master_keys(self, project_orgs):
        """Path 1: the key list never shows master keys."""
        from services.project_keys_service import fetch_project_keys_by_category_service

        read, write, master = key_row(key_type="read"), key_row(), key_row(key_type="master")
        with patch(
            "services.project_keys_service.fetch_keys_reaching_project",
            return_value=[read, write, master],
        ):
            result = await fetch_project_keys_by_category_service(PROJECT_A1, "all", MASTER_A)

        assert [key.id for key in result] == [read.id, write.id]

    async def test_list_master_category_is_empty(self, project_orgs):
        """Path 1: asking for master keys returns nothing."""
        from services.project_keys_service import fetch_project_keys_by_category_service

        with patch(
            "services.project_keys_service.fetch_keys_reaching_project",
            return_value=[key_row(key_type="master")],
        ):
            result = await fetch_project_keys_by_category_service(PROJECT_A1, "master", MASTER_A)

        assert result == []

    @pytest.mark.parametrize("operation", ["regenerate_by_id", "delete_by_id"])
    async def test_by_id_master_key_is_404(self, project_orgs, managed_writes, operation):
        """Path 2: a master key reaching the project is not found by id."""
        from services import project_keys_service

        master = key_row(key_type="master")
        with (
            patch(
                "services.project_keys_service.fetch_keys_reaching_project", return_value=[master]
            ),
            pytest.raises(HTTPException) as exc,
        ):
            if operation == "regenerate_by_id":
                await project_keys_service.regenerate_key_by_id_service(
                    PROJECT_A1, master.id, MASTER_A
                )
            else:
                await project_keys_service.delete_key_by_id_service(PROJECT_A1, master.id, MASTER_A)
        assert exc.value.status_code == 404
        managed_writes.regenerate.assert_not_called()
        managed_writes.delete.assert_not_called()

    @pytest.mark.parametrize("operation", ["regenerate", "delete"])
    async def test_by_value_master_key_is_404(self, project_orgs, managed_writes, operation):
        """Path 3: a master key found by value is not found."""
        from models.project_keys_models import DeleteKeyRequest, RegenerateKeyRequest
        from services import project_keys_service

        master = key_row(key_type="master")
        with (
            patch("services.project_keys_service.get_project_key_by_value", return_value=master),
            pytest.raises(HTTPException) as exc,
        ):
            if operation == "regenerate":
                await project_keys_service.regenerate_key_service(
                    PROJECT_A1, RegenerateKeyRequest(key_value=HASH), MASTER_A
                )
            else:
                await project_keys_service.delete_key_by_value_service(
                    PROJECT_A1, DeleteKeyRequest(key_value=HASH), MASTER_A
                )
        assert exc.value.status_code == 404
        managed_writes.regenerate.assert_not_called()
        managed_writes.delete.assert_not_called()

    async def test_delete_master_category_is_403(self, project_orgs, managed_writes):
        """Path 4: bulk-deleting master keys is refused."""
        from services.project_keys_service import delete_keys_by_category_service

        with (
            patch("services.project_keys_service.fetch_project_keys_by_category") as mock_fetch,
            pytest.raises(HTTPException) as exc,
        ):
            await delete_keys_by_category_service(PROJECT_A1, "master", MASTER_A)
        assert exc.value.status_code == 403
        mock_fetch.assert_not_called()
        managed_writes.delete.assert_not_called()

    async def test_delete_all_spares_master_keys(self, project_orgs, managed_writes):
        """Path 4: bulk-deleting all keys deletes only read/write keys."""
        from services.project_keys_service import delete_keys_by_category_service

        read, write, master = legacy_row("read"), legacy_row("write"), legacy_row("master")
        with patch(
            "services.project_keys_service.fetch_project_keys_by_category",
            return_value=[read, write, master],
        ):
            await delete_keys_by_category_service(PROJECT_A1, "all", MASTER_A)

        deleted = [call.args[0] for call in managed_writes.delete.call_args_list]
        assert deleted == [read.id, write.id]

    async def test_create_master_key_is_refused(self, managed_writes):
        """Master callers create read/write keys only."""
        from models.project_keys_models import ProjectKeyCreateRequest
        from services.project_keys_service import create_project_key_service

        project = Project(PROJECT_A1, "proj", ORG_A)
        with pytest.raises(HTTPException) as exc:
            await create_project_key_service(
                project, ProjectKeyCreateRequest(key_type="master"), MASTER_A
            )
        assert exc.value.status_code in (400, 403)
        managed_writes.create.assert_not_called()


class TestGrantedProjectHappyPath:
    """MASTER_A manages read/write keys of an ORG_A project, audited by key id."""

    async def test_create_write_key(self, superadmin_writes, managed_writes):
        """A write key is created for the project and audited by the acting key."""
        from models.project_keys_models import ProjectKeyCreateRequest
        from services.project_keys_service import create_project_key_service

        key_id = uuid.uuid4()
        managed_writes.create.return_value = ("secret", response_key(key_id))
        project = Project(PROJECT_A1, "proj", ORG_A)

        result = await create_project_key_service(
            project, ProjectKeyCreateRequest(key_type="write"), MASTER_A
        )

        assert result.id == key_id
        assert result.api_key == "secret"
        managed_writes.create.assert_called_once_with(
            "proj-write", "write", ORG_A, PROJECT_A1, None, MASTER_A_KEY_ID
        )
        superadmin_writes.create.assert_not_called()

    async def test_regenerate_write_key_by_id(self, project_orgs, managed_writes):
        """A write key reaching the project is regenerated, audited by the acting key."""
        from services.project_keys_service import regenerate_key_by_id_service

        row = key_row()
        managed_writes.regenerate.return_value = ("new-secret", response_key(row.id))
        with patch("services.project_keys_service.fetch_keys_reaching_project", return_value=[row]):
            result = await regenerate_key_by_id_service(PROJECT_A1, row.id, MASTER_A)

        assert result.api_key == "new-secret"
        managed_writes.regenerate.assert_called_once_with(row.id, None, MASTER_A_KEY_ID)

    async def test_delete_write_key_by_id(self, project_orgs, managed_writes):
        """A write key reaching the project is deleted, audited by the acting key."""
        from services.project_keys_service import delete_key_by_id_service

        row = key_row()
        with patch("services.project_keys_service.fetch_keys_reaching_project", return_value=[row]):
            result = await delete_key_by_id_service(PROJECT_A1, row.id, MASTER_A)

        assert result == {"message": "Key deleted successfully."}
        managed_writes.delete.assert_called_once_with(row.id, None, MASTER_A_KEY_ID)

    async def test_regenerate_read_key_by_value(self, project_orgs, managed_writes):
        """A read key found by value is regenerated."""
        from models.project_keys_models import RegenerateKeyRequest
        from services.project_keys_service import regenerate_key_service

        row = key_row(key_type="read")
        managed_writes.regenerate.return_value = ("new-secret", response_key(row.id, "read"))
        with patch("services.project_keys_service.get_project_key_by_value", return_value=row):
            result = await regenerate_key_service(
                PROJECT_A1, RegenerateKeyRequest(key_value=HASH), MASTER_A
            )

        assert result.key_type == "read"
        managed_writes.regenerate.assert_called_once_with(row.id, None, MASTER_A_KEY_ID)


class TestSuperadminUnchanged:
    """Superadmins keep reaching master keys and every project."""

    async def test_list_includes_master_keys(self, project_orgs):
        """The superadmin sees master keys and no organization lookup happens."""
        from services.project_keys_service import fetch_project_keys_by_category_service

        master = key_row(key_type="master")
        with patch(
            "services.project_keys_service.fetch_keys_reaching_project", return_value=[master]
        ):
            result = await fetch_project_keys_by_category_service(PROJECT_B1, "all", SUPERADMIN)

        assert [key.id for key in result] == [master.id]
        project_orgs.assert_not_called()

    async def test_delete_master_category(self, superadmin_writes, managed_writes):
        """The superadmin may bulk-delete legacy master keys."""
        from services.project_keys_service import delete_keys_by_category_service

        master = legacy_row("master")
        with patch(
            "services.project_keys_service.fetch_project_keys_by_category",
            return_value=[master],
        ):
            await delete_keys_by_category_service(PROJECT_B1, "master", SUPERADMIN)

        superadmin_writes.delete.assert_called_once_with(master.id, SUPERADMIN.actor_user_id)
        managed_writes.delete.assert_not_called()

    async def test_regenerate_master_key_by_id(self, superadmin_writes, managed_writes):
        """The superadmin regenerates master keys through api_keys_utils."""
        from services.project_keys_service import regenerate_key_by_id_service

        master = key_row(key_type="master")
        superadmin_writes.regenerate.return_value = ("s", response_key(master.id, "master"))
        with patch(
            "services.project_keys_service.fetch_keys_reaching_project", return_value=[master]
        ):
            await regenerate_key_by_id_service(PROJECT_B1, master.id, SUPERADMIN)

        superadmin_writes.regenerate.assert_called_once_with(master.id, SUPERADMIN.actor_user_id)
        managed_writes.regenerate.assert_not_called()


LockedKey = namedtuple("LockedKey", ["id", "key_type", "revoked_at"])


@pytest.fixture
def fake_conn():
    """A connection whose cursor returns scripted rows."""
    conn = MagicMock()
    cursor = MagicMock()
    conn.cursor.return_value.__enter__.return_value = cursor
    with (
        patch("utilities.project_keys_utils.get_pg_conn", return_value=conn),
        patch("utilities.project_keys_utils.release_pg_conn") as release,
    ):
        yield conn, cursor, release


def audit_params(cursor):
    """Return the bind parameters of the api_key_audit insert."""
    for call in cursor.execute.call_args_list:
        if "INSERT INTO api_key_audit" in call.args[0]:
            assert "actor_key_id" in call.args[0]
            return call.args[1]
    raise AssertionError("no audit row written")


class TestManagedKeyWrites:
    """The scoped write helpers re-check the key and audit the acting key."""

    def test_create_audits_actor_key(self, fake_conn):
        """A created key has no created_by and its audit row names the acting key."""
        from utilities.project_keys_utils import create_managed_project_key

        conn, cursor, _ = fake_conn
        key_id = uuid.uuid4()
        cursor.fetchone.side_effect = [
            namedtuple("Row", ["id"])(key_id),
            namedtuple("Row", response_key(key_id).keys())(**response_key(key_id)),
        ]

        secret, key = create_managed_project_key(
            "proj-write", "write", ORG_A, PROJECT_A1, None, MASTER_A_KEY_ID
        )

        insert = cursor.execute.call_args_list[0]
        assert "INSERT INTO api_keys" in insert.args[0]
        assert insert.args[1][1:] == ("write", "proj-write", ORG_A, None)
        assert insert.args[1][0] != secret
        params = audit_params(cursor)
        assert params[:4] == (key_id, "create", None, MASTER_A_KEY_ID)
        assert key["id"] == key_id
        conn.commit.assert_called_once()

    def test_regenerate_audits_actor_key(self, fake_conn):
        """Regeneration is audited with the acting key."""
        from utilities.project_keys_utils import regenerate_managed_key

        conn, cursor, release = fake_conn
        key_id = uuid.uuid4()
        cursor.fetchone.side_effect = [
            LockedKey(key_id, "write", None),
            namedtuple("Row", response_key(key_id).keys())(**response_key(key_id)),
        ]

        secret, key = regenerate_managed_key(key_id, None, MASTER_A_KEY_ID)

        assert secret
        assert key["id"] == key_id
        assert audit_params(cursor)[:4] == (key_id, "regenerate", None, MASTER_A_KEY_ID)
        conn.commit.assert_called_once()
        release.assert_called_once_with(conn)

    def test_delete_audits_actor_key(self, fake_conn):
        """Deletion is audited with the acting key."""
        from utilities.project_keys_utils import delete_managed_key

        conn, cursor, _ = fake_conn
        key_id = uuid.uuid4()
        cursor.fetchone.return_value = LockedKey(key_id, "read", None)

        delete_managed_key(key_id, None, MASTER_A_KEY_ID)

        assert audit_params(cursor)[:4] == (key_id, "delete", None, MASTER_A_KEY_ID)
        conn.commit.assert_called_once()

    @pytest.mark.parametrize("helper", ["regenerate_managed_key", "delete_managed_key"])
    def test_master_key_is_404_under_lock(self, fake_conn, helper):
        """A master key is never written, even if it got past the service checks."""
        from utilities import project_keys_utils

        conn, cursor, _ = fake_conn
        cursor.fetchone.return_value = LockedKey(uuid.uuid4(), "master", None)

        with pytest.raises(HTTPException) as exc:
            getattr(project_keys_utils, helper)(uuid.uuid4(), None, MASTER_A_KEY_ID)
        assert exc.value.status_code == 404
        conn.rollback.assert_called_once()
        conn.commit.assert_not_called()

    def test_regenerate_revoked_is_409(self, fake_conn):
        """Revoked keys cannot get a new secret."""
        from utilities.project_keys_utils import regenerate_managed_key

        _, cursor, _ = fake_conn
        cursor.fetchone.return_value = LockedKey(uuid.uuid4(), "write", datetime.now(UTC))

        with pytest.raises(HTTPException) as exc:
            regenerate_managed_key(uuid.uuid4(), None, MASTER_A_KEY_ID)
        assert exc.value.status_code == 409
