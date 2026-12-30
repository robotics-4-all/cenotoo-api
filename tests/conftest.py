# pylint: disable=too-many-locals,import-outside-toplevel
"""
Shared test fixtures for the Cenotoo API test suite.

Provides:
- Mocked Cassandra session (no real DB needed)
- Mocked Kafka producer/admin client
- FastAPI TestClient with auth override
- Common test data factories
"""
# pylint: disable=redefined-outer-name

import uuid
from collections import namedtuple
from datetime import datetime
from unittest.mock import MagicMock, patch

import pytest
from fastapi.testclient import TestClient

from config import Settings

# ---------------------------------------------------------------------------
# Settings override: use test defaults so we never hit real infra
# ---------------------------------------------------------------------------

_TEST_ORG_ID = str(uuid.uuid4())


@pytest.fixture(autouse=True)
def _override_settings(monkeypatch):
    """Force safe settings for every test."""
    monkeypatch.setattr(
        "config.settings",
        Settings(
            environment="development",
            jwt_secret_key="test-secret-key-for-tests",
            jwt_algorithm="HS256",
            jwt_expiration_minutes=30,
            api_key_secret="test-api-key-secret",
            kafka_brokers="localhost:9092",
            cassandra_contact_points="localhost",
            cassandra_port=9042,
            cassandra_keyspace="test_metadata",
            cors_origins="*",
        ),
    )


# ---------------------------------------------------------------------------
# Cassandra mock
# ---------------------------------------------------------------------------


@pytest.fixture()
def mock_cassandra_session():
    """Return the same MagicMock that module-level session variables hold.

    The root conftest patches get_cassandra_session() at pytest_configure time
    (before imports), so every module-level ``session = get_cassandra_session()``
    already references ``conftest._mock_session``. We must reuse that exact
    object so test-side ``mock_cassandra_session.execute.side_effect`` reaches
    the routers.
    """
    from conftest import _mock_session

    _mock_session.execute.reset_mock()
    _mock_session.execute.return_value = []
    _mock_session.execute.side_effect = None
    return _mock_session


@pytest.fixture(autouse=True)
def _patch_cassandra(mock_cassandra_session):
    """Patch get_cassandra_session globally so no test hits a real cluster."""
    with (
        patch(
            "utilities.cassandra_connector.get_cassandra_session",
            return_value=mock_cassandra_session,
        ),
        patch(
            "dependencies.get_cassandra_session",
            return_value=mock_cassandra_session,
            create=True,  # dependencies no longer uses Cassandra since metadata moved to Postgres
        ),
    ):
        yield mock_cassandra_session


# ---------------------------------------------------------------------------
# PostgreSQL mock
# ---------------------------------------------------------------------------


@pytest.fixture()
def mock_pg_conn():
    """Return the mock PostgreSQL connection used by postgres_connector helpers."""
    from conftest import _mock_pg_conn

    _mock_pg_conn.reset_mock()
    return _mock_pg_conn


@pytest.fixture(autouse=True)
def _patch_postgres(mock_pg_conn):
    """Patch postgres_connector helpers so no test hits a real PostgreSQL."""
    from conftest import _mock_pg_pool

    _mock_pg_pool.getconn.return_value = mock_pg_conn

    mock_cursor = MagicMock()
    mock_cursor.__enter__ = MagicMock(return_value=mock_cursor)
    mock_cursor.__exit__ = MagicMock(return_value=False)
    mock_cursor.fetchone.return_value = None
    mock_cursor.fetchall.return_value = []
    mock_pg_conn.cursor.return_value = mock_cursor

    with (
        patch(
            "utilities.postgres_connector.get_postgres_pool",
            return_value=_mock_pg_pool,
        ),
        patch("utilities.postgres_connector.pg_execute", return_value=[]),
        patch("utilities.postgres_connector.pg_fetchone", return_value=None),
        patch("utilities.postgres_connector.pg_fetchall", return_value=[]),
    ):
        yield {
            "pool": _mock_pg_pool,
            "conn": mock_pg_conn,
            "cursor": mock_cursor,
        }


# ---------------------------------------------------------------------------
# Kafka mock
# ---------------------------------------------------------------------------


@pytest.fixture(autouse=True)
def _patch_kafka():
    """Patch Kafka so no test connects to a real broker."""
    mock_admin = MagicMock()
    mock_producer = MagicMock()
    mock_producer.flush.return_value = 0

    with (
        patch("utilities.kafka_connector.get_kafka_admin_client", return_value=mock_admin),
        patch("utilities.kafka_connector.get_kafka_producer", return_value=mock_producer),
        patch("utilities.kafka_topics.get_kafka_admin_client", return_value=mock_admin),
        patch("confluent_kafka.Producer", return_value=mock_producer),
    ):
        yield {"admin": mock_admin, "producer": mock_producer}


# ---------------------------------------------------------------------------
# Auth helpers
# ---------------------------------------------------------------------------

UserRow = namedtuple("UserRow", ["id", "username", "password", "role", "organization_id"])

_test_user = UserRow(
    id=uuid.uuid4(),
    username="testuser",
    password="$2b$12$hashed_password_placeholder",
    role="superadmin",
    organization_id=uuid.UUID(_TEST_ORG_ID),
)


@pytest.fixture()
def test_user():
    """A fake user row as returned by Cassandra."""
    return _test_user


@pytest.fixture()
def auth_token():
    """Generate a valid JWT token for test_user."""
    from services.auth_service import create_access_token

    return create_access_token(data={"sub": _test_user.username})


@pytest.fixture()
def auth_headers(auth_token):
    """Authorization header dict ready for TestClient requests."""
    return {"Authorization": f"Bearer {auth_token}"}


# ---------------------------------------------------------------------------
# FastAPI TestClient
# ---------------------------------------------------------------------------


@pytest.fixture()
def client(mock_cassandra_session, test_user):
    """Provide a FastAPI TestClient with mocked dependencies."""
    del mock_cassandra_session
    from dependencies import (
        KeyManager,
        ProjectCaller,
        check_organization_exists,
        check_project_exists,
        get_current_user_from_jwt,
        get_organization_id,
        get_project_caller,
        get_project_for_caller,
        get_selected_organization_id,
        verify_admin,
        verify_admin_or_master_key,
        verify_endpoint_access,
        verify_jwt_or_master_key,
        verify_master_access,
        verify_project_access,
        verify_superadmin,
        verify_superadmin_or_scoped_master,
        verify_write_access,
    )
    from main import app
    from utilities.collection_utils import check_collection_exists

    org_uuid = uuid.UUID(_TEST_ORG_ID)

    app.dependency_overrides[get_current_user_from_jwt] = lambda: test_user
    app.dependency_overrides[get_organization_id] = lambda: org_uuid
    app.dependency_overrides[get_selected_organization_id] = lambda: org_uuid
    app.dependency_overrides[verify_project_access] = lambda: test_user
    app.dependency_overrides[verify_admin] = lambda: test_user
    app.dependency_overrides[verify_superadmin] = lambda: test_user
    app.dependency_overrides[verify_superadmin_or_scoped_master] = lambda: KeyManager(
        user=test_user
    )
    app.dependency_overrides[verify_endpoint_access] = lambda: True
    app.dependency_overrides[verify_master_access] = lambda: True
    app.dependency_overrides[verify_write_access] = lambda: True
    app.dependency_overrides[get_project_caller] = lambda: ProjectCaller(user=test_user)
    app.dependency_overrides[verify_admin_or_master_key] = lambda: ProjectCaller(user=test_user)
    app.dependency_overrides[verify_jwt_or_master_key] = lambda: ProjectCaller(user=test_user)

    OrgRow = namedtuple(
        "OrgRow", ["id", "organization_name", "description", "tags", "creation_date"]
    )
    mock_org = OrgRow(
        id=org_uuid,
        organization_name="test_org",
        description="Test organization",
        tags=["test"],
        creation_date=datetime.utcnow(),
    )
    app.dependency_overrides[check_organization_exists] = lambda: mock_org

    ProjectRow = namedtuple(
        "ProjectRow",
        [
            "id",
            "organization_id",
            "project_name",
            "description",
            "tags",
            "creation_date",
        ],
    )
    mock_project = ProjectRow(
        id=uuid.uuid4(),
        organization_id=org_uuid,
        project_name="test_project",
        description="Test project",
        tags=["test"],
        creation_date=datetime.utcnow(),
    )
    app.dependency_overrides[check_project_exists] = lambda: mock_project
    app.dependency_overrides[get_project_for_caller] = lambda: mock_project

    CollectionRow = namedtuple(
        "CollectionRow",
        [
            "id",
            "organization_id",
            "project_id",
            "collection_name",
            "description",
            "tags",
            "creation_date",
        ],
    )
    mock_collection = CollectionRow(
        id=uuid.uuid4(),
        organization_id=org_uuid,
        project_id=mock_project.id,
        collection_name="test_collection",
        description="Test collection",
        tags=["test"],
        creation_date=datetime.utcnow(),
    )
    app.dependency_overrides[check_collection_exists] = lambda: mock_collection

    with TestClient(app, raise_server_exceptions=False) as tc:
        yield tc

    app.dependency_overrides.clear()


# ---------------------------------------------------------------------------
# Common test data factories
# ---------------------------------------------------------------------------


@pytest.fixture()
def sample_org_id():
    """Return a sample organization UUID for testing."""
    return uuid.UUID(_TEST_ORG_ID)


@pytest.fixture()
def sample_project_id():
    """Return a sample project UUID for testing."""
    return uuid.uuid4()


@pytest.fixture()
def sample_collection_id():
    """Return a sample collection UUID for testing."""
    return uuid.uuid4()
