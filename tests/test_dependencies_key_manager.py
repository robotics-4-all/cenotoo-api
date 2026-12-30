"""verify_superadmin_or_scoped_master and the KeyManager it returns.

API keys resolve through the real resolve_api_key_principal against the fake
key store from test_key_authorization; JWT users come from a patched lookup.
"""
# pylint: disable=redefined-outer-name

import uuid
from collections import namedtuple
from unittest.mock import patch

import pytest
from fastapi import HTTPException

from dependencies import KeyManager, KeyPrincipal, verify_superadmin_or_scoped_master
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
    sha256,
)

UserRow = namedtuple("UserRow", ["id", "username", "role", "organization_id"])

SUPERADMIN = UserRow(uuid.uuid4(), "root", "superadmin", ORG_A)
ADMIN = UserRow(uuid.uuid4(), "alice", "admin", ORG_A)
USERS = {"root": SUPERADMIN, "alice": ADMIN}

DENIED_DETAIL = "Only superadmins or organization-scoped master keys can manage API keys"


@pytest.fixture
def store():
    """Key store with legacy, scoped read/write and scoped master keys."""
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
        patch("dependencies.get_user_by_username", side_effect=USERS.get),
    ):
        yield fake


def deny_status(**credentials):
    """Call the dependency expecting a refusal; return (status_code, detail)."""
    with pytest.raises(HTTPException) as exc:
        verify_superadmin_or_scoped_master(**credentials)
    return exc.value.status_code, exc.value.detail


class TestKeyManagerProperties:
    """KeyManager derives scope and audit actor from its caller."""

    def test_superadmin_is_unrestricted(self):
        """Superadmin is unrestricted and audited by user id."""
        manager = KeyManager(user=SUPERADMIN)
        assert manager.is_superadmin
        assert manager.allowed_org_ids is None
        assert manager.actor_user_id == SUPERADMIN.id
        assert manager.actor_key_id is None

    def test_master_key_is_limited_to_its_grants(self):
        """Master key is limited to its grants and audited by key id."""
        key_id = uuid.uuid4()
        principal = KeyPrincipal(
            key_id=key_id, key_type="master", scope="scoped", organization_ids=[ORG_A, ORG_B]
        )
        manager = KeyManager(principal=principal)
        assert not manager.is_superadmin
        assert manager.allowed_org_ids == frozenset({ORG_A, ORG_B})
        assert manager.actor_user_id is None
        assert manager.actor_key_id == key_id

    def test_is_frozen(self):
        """KeyManager cannot be mutated."""
        manager = KeyManager(user=SUPERADMIN)
        with pytest.raises(AttributeError):
            setattr(manager, "user", ADMIN)  # noqa: B010 - frozen check


class TestJwtCallers:
    """JWT callers must be superadmins."""

    def test_superadmin_jwt_is_unrestricted(self, store):
        """Superadmin JWT is unrestricted."""
        del store
        manager = verify_superadmin_or_scoped_master(jwt_token="root", api_key=None)
        assert manager.user == SUPERADMIN
        assert manager.principal is None
        assert manager.allowed_org_ids is None

    def test_admin_jwt_is_forbidden(self, store):
        """Admin JWT is forbidden."""
        del store
        status_code, _ = deny_status(jwt_token="alice", api_key=None)
        assert status_code == 403

    def test_jwt_takes_precedence_over_api_key(self, store):
        """A JWT is checked even when a master key is also sent."""
        del store
        status_code, _ = deny_status(jwt_token="alice", api_key=MASTER_A_SECRET)
        assert status_code == 403


class TestApiKeyCallers:
    """Only scoped master keys with organization grants may manage keys."""

    def test_single_org_master(self, store):
        """MASTER_A manages ORG_A only."""
        manager = verify_superadmin_or_scoped_master(jwt_token=None, api_key=MASTER_A_SECRET)
        assert manager.user is None
        assert manager.allowed_org_ids == frozenset({ORG_A})
        assert manager.actor_key_id == store.keys[sha256(MASTER_A_SECRET)]["id"]
        assert manager.actor_user_id is None

    def test_multi_org_master(self, store):
        """MASTER_AB manages both organizations."""
        del store
        manager = verify_superadmin_or_scoped_master(jwt_token=None, api_key=MASTER_AB_SECRET)
        assert manager.allowed_org_ids == frozenset({ORG_A, ORG_B})

    def test_master_without_grants_is_forbidden(self, store):
        """Scoped master key without organization grants is forbidden."""
        del store
        assert deny_status(jwt_token=None, api_key=MASTER_NONE_SECRET) == (403, DENIED_DETAIL)

    @pytest.mark.parametrize("secret", [LEGACY_SECRET, SCOPED_READ_SECRET, SCOPED_WRITE_SECRET])
    def test_other_keys_are_forbidden(self, store, secret):
        """Legacy master and read/write keys are forbidden."""
        del store
        assert deny_status(jwt_token=None, api_key=secret) == (403, DENIED_DETAIL)

    def test_unknown_key_is_unauthorized(self, store):
        """Unknown key is unauthorized."""
        del store
        status_code, _ = deny_status(jwt_token=None, api_key="f" * 64)
        assert status_code == 401


def test_no_credentials_is_unauthorized():
    """No credentials is unauthorized."""
    assert deny_status(jwt_token=None, api_key=None) == (401, "No credentials provided")
