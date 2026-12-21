# pylint: disable=import-outside-toplevel
"""Nobody reaches a project or organization that is not theirs.

TestEveryProjectRoute needs no database. TestWithPostgres runs the real SQL and is skipped unless
CENOTOO_TEST_POSTGRES holds the DSN of an empty throwaway database. It loads the schema from
CENOTOO_INIT_SQL (default: ../cenotoo/postgres/init.sql).
"""

import os
import uuid
from collections import namedtuple
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock, patch

import psycopg2
import pytest
from fastapi import HTTPException
from fastapi.routing import APIRoute
from fastapi.testclient import TestClient

from api.v1 import router
from models.collection_models import CollectionCreateRequest
from services.auth_service import create_access_token
from services.collection_service import create_collection_service
from utilities.project_keys_utils import insert_project_key

API = "/api/v1"
PROJECT_ROUTES = [
    (method, route.path)
    for route in router.routes
    if isinstance(route, APIRoute) and route.path.startswith("/projects/{project_id}")
    for method in sorted(route.methods)
]
User = namedtuple("User", ["id", "username", "role", "organization_id"])
ProjectRow = namedtuple("ProjectRow", ["organization_id"])
ALICE_AS_ADMIN = {"username": "alice", "role": "admin"}
ADA_PASSWORD = {"username": "ada", "password": "Str0ng-password!"}


@pytest.fixture(name="raw_client")
def fixture_raw_client():
    """A client with the real authentication dependencies."""
    from main import app

    assert not app.dependency_overrides
    return TestClient(app)


def _login(username):
    return {"Authorization": f"Bearer {create_access_token({'sub': username})}"}


def _fill(path):
    """Replace every path parameter with a random UUID."""
    while "{" in path:
        path = path[: path.index("{")] + str(uuid.uuid4()) + path[path.index("}") + 1 :]
    return API + path


class TestEveryProjectRoute:
    """The project exists, but is not assigned to the caller."""

    @pytest.fixture(autouse=True)
    def _database(self):
        user = User(uuid.uuid4(), "member", "member", uuid.uuid4())

        def fetchone(query, params=None):
            del params
            owner_lookup = query.startswith("SELECT organization_id FROM project")
            return ProjectRow(user.organization_id) if owner_lookup else None

        with (
            patch("dependencies.get_user_by_username", return_value=user),
            patch("dependencies.pg_fetchone", side_effect=fetchone),
            patch("dependencies.get_project_by_id"),
            patch("utilities.collection_utils.get_collection_by_id"),
        ):
            yield

    def test_routes_were_found(self):
        """Guard against an empty parameter list."""
        assert len(PROJECT_ROUTES) > 40

    @pytest.mark.parametrize(("method", "path"), PROJECT_ROUTES)
    def test_login_without_the_project_gets_403(self, raw_client, method, path):
        """A member of the same organization needs an assignment."""
        response = raw_client.request(method, _fill(path), headers=_login("member"))
        assert response.status_code == 403, response.text

    @pytest.mark.parametrize(("method", "path"), PROJECT_ROUTES)
    def test_key_of_another_project_is_rejected(self, raw_client, method, path):
        """Routes for logins only answer 401 to any API key."""
        response = raw_client.request(method, _fill(path), headers={"X-API-Key": "other"})
        assert response.status_code in (401, 403), response.text


@pytest.mark.skipif(
    "CENOTOO_TEST_POSTGRES" not in os.environ, reason="CENOTOO_TEST_POSTGRES is not set"
)
class TestWithPostgres:
    """Two organizations with equally named projects.

    root is superadmin in b. In a, ada is admin and alice is member.
    """

    conn: Any
    org_a: uuid.UUID
    org_b: uuid.UUID
    mine: uuid.UUID
    other: uuid.UUID
    foreign: uuid.UUID

    @pytest.fixture(autouse=True)
    def _database(self, _patch_postgres):
        default_schema = Path(__file__).parents[2] / "cenotoo/postgres/init.sql"
        schema = Path(os.environ.get("CENOTOO_INIT_SQL", default_schema)).read_text(
            encoding="utf-8"
        )
        self.conn = psycopg2.connect(os.environ["CENOTOO_TEST_POSTGRES"])
        with self.conn.cursor() as cur:
            cur.execute(schema)
            cur.execute("TRUNCATE organization CASCADE")
            self.org_a, self.org_b = uuid.uuid4(), uuid.uuid4()
            self.mine, self.other, self.foreign = uuid.uuid4(), uuid.uuid4(), uuid.uuid4()
            cur.execute(
                "INSERT INTO organization (id, organization_name, description) "
                "VALUES (%s,'a',''), (%s,'b','')",
                (self.org_a, self.org_b),
            )
            cur.execute(
                "INSERT INTO project (id, organization_id, project_name, description) "
                "VALUES (%s,%s,'iot',''), (%s,%s,'iot_x',''), (%s,%s,'iot','')",
                (self.mine, self.org_a, self.other, self.org_a, self.foreign, self.org_b),
            )
            cur.execute(
                "INSERT INTO users (organization_id, username, password, role) "
                "VALUES (%s,'root','x','superadmin'), (%s,'ada','x','admin'), "
                "(%s,'alice','x','member')",
                (self.org_b, self.org_a, self.org_a),
            )
        self.conn.commit()
        _patch_postgres["pool"].getconn.return_value = self.conn
        yield
        self.conn.close()

    @pytest.fixture()
    def call(self, raw_client):
        """Send a request as the given user."""

        def _call(user, method, path, **kwargs):
            return raw_client.request(method, API + path, headers=_login(user), **kwargs)

        return _call

    def _assignment(self, project_id, organization_id=None):
        return f"/organizations/{organization_id or self.org_a}/users/alice/projects/{project_id}"

    def _names(self, response):
        assert response.status_code == 200, response.text
        return sorted(p["project_id"] for p in response.json()["items"])

    def test_assigning_and_removing_a_project(self, call):
        """Access starts and ends with the assignment, with the same token."""
        assert self._names(call("alice", "GET", "/projects")) == []
        assert call("alice", "GET", f"/projects/{self.mine}").status_code == 403

        for _ in range(2):  # assigning twice is harmless
            assert call("root", "PUT", self._assignment(self.mine)).status_code == 200
        assert self._names(call("alice", "GET", "/projects")) == [str(self.mine)]
        assert call("alice", "GET", f"/projects/{self.mine}").status_code == 200
        body = {"description": "new", "tags": []}
        assert call("alice", "PUT", f"/projects/{self.mine}", json=body).status_code == 200
        for project in (self.other, self.foreign):
            assert call("alice", "GET", f"/projects/{project}").status_code == 403
        users = call("root", "GET", f"/organizations/{self.org_a}/users").json()["items"]
        assert {"username": "alice", "role": "member", "projects": [str(self.mine)]} in users

        assert call("root", "DELETE", self._assignment(self.mine)).status_code == 200
        assert call("alice", "GET", f"/projects/{self.mine}").status_code == 403

    def test_project_of_another_organization_cannot_be_assigned(self, call):
        """Neither through the user's organization nor through the project's."""
        assert call("root", "PUT", self._assignment(self.foreign)).status_code == 404
        assert call("root", "PUT", self._assignment(self.foreign, self.org_b)).status_code == 404

    def test_members_manage_nothing(self, call):
        """A member may only use assigned projects."""
        call("root", "PUT", self._assignment(self.mine))
        project = {"project_name": "new", "description": "", "tags": []}
        user = {"username": "bob", "password": "Str0ng-password!"}
        for method, path, body in (
            ("POST", "/projects", project),
            ("DELETE", f"/projects/{self.mine}", None),
            ("GET", f"/organizations/{self.org_a}/users", None),
            ("POST", f"/organizations/{self.org_a}/users", user),
            ("PUT", f"/organizations/{self.org_a}/users/update_role", ALICE_AS_ADMIN),
            ("PUT", f"/organizations/{self.org_a}/users/update_password", ADA_PASSWORD),
            ("DELETE", f"/organizations/{self.org_a}/users", {"username": "ada"}),
            ("PUT", self._assignment(self.other), None),
            ("DELETE", self._assignment(self.mine), None),
            ("PUT", "/organization", {"description": "x"}),
            ("DELETE", "/organization", None),
        ):
            response = call("alice", method, path, json=body)
            assert response.status_code == 403, (method, path, response.text)

    def test_admin_manages_the_own_organization(self, call):
        """An admin needs no assignment to use, create, or delete projects."""
        users = f"/organizations/{self.org_a}/users"
        assert len(self._names(call("ada", "GET", "/projects"))) == 2
        assert call("ada", "GET", f"/projects/{self.mine}").status_code == 200
        project = {"project_name": "new", "description": "", "tags": []}
        bob = {"username": "bob", "password": "Str0ng-password!"}
        for method, path, body in (
            ("POST", "/projects", project),
            ("DELETE", f"/projects/{self.other}", None),
            ("GET", users, None),
            ("POST", users, bob),
            ("PUT", f"{users}/update_password", bob),
            ("PUT", self._assignment(self.mine), None),
            ("DELETE", self._assignment(self.mine), None),
            ("PUT", f"{users}/update_role", ALICE_AS_ADMIN),
            ("DELETE", users, {"username": "bob"}),
        ):
            response = call("ada", method, path, json=body)
            assert response.status_code == 200, (method, path, response.text)
        assert len(self._names(call("alice", "GET", "/projects"))) == 2

    def test_admin_cannot_reach_another_organization(self, call):
        """The role counts only in the admin's own organization."""
        users = f"/organizations/{self.org_b}/users"
        other = {"organization_id": self.org_b}
        bob = {"username": "bob", "password": "Str0ng-password!"}
        for method, path, body, params in (
            ("GET", "/projects", None, other),
            ("POST", "/projects", {"project_name": "n", "description": "", "tags": []}, other),
            ("GET", f"/projects/{self.foreign}", None, None),
            ("DELETE", f"/projects/{self.foreign}", None, None),
            # The path must win over a query parameter with the same name
            ("GET", users, None, {"organization_id": self.org_a}),
            ("POST", users, bob, None),
            ("PUT", f"{users}/update_role", {"username": "root", "role": "member"}, None),
            ("PUT", f"{users}/update_password", {**bob, "username": "root"}, None),
            ("DELETE", users, {"username": "root"}, None),
            ("PUT", self._assignment(self.foreign, self.org_b), None, None),
        ):
            response = call("ada", method, path, json=body, params=params)
            assert response.status_code == 403, (method, path, response.text)
        assert call("ada", "PUT", self._assignment(self.foreign)).status_code == 404

    def test_admin_cannot_gain_or_change_superadmin_rights(self, call):
        """Not by granting the role, and not through a superadmin of the same organization."""
        with self.conn.cursor() as cur:
            cur.execute(
                "INSERT INTO users (organization_id, username, password, role) "
                "VALUES (%s,'boss','x','superadmin')",
                (self.org_a,),
            )
        users = f"/organizations/{self.org_a}/users"
        password = "Str0ng-password!"
        for method, path, body in (
            ("POST", users, {"username": "eve", "password": password, "role": "superadmin"}),
            ("PUT", f"{users}/update_role", {"username": "ada", "role": "superadmin"}),
            ("PUT", f"{users}/update_role", {"username": "alice", "role": "superadmin"}),
            ("PUT", f"{users}/update_role", {"username": "boss", "role": "member"}),
            ("PUT", f"{users}/update_password", {"username": "boss", "password": password}),
            ("DELETE", users, {"username": "boss"}),
            ("PUT", "/organization", {"description": "x"}),
            ("DELETE", "/organization", None),
            ("GET", "/organizations", None),
            ("POST", "/organizations", {"organization_name": "c", "description": ""}),
        ):
            response = call("ada", method, path, json=body)
            assert response.status_code == 403, (method, path, response.text)

    def test_losing_the_admin_role_takes_effect_at_once(self, call):
        """The role comes from the database, not from the token."""
        role = {"username": "ada", "role": "member"}
        path = f"/organizations/{self.org_a}/users/update_role"
        assert call("root", "PUT", path, json=role).status_code == 200
        assert self._names(call("ada", "GET", "/projects")) == []
        assert call("ada", "GET", f"/organizations/{self.org_a}/users").status_code == 403

    def test_selecting_an_organization(self, call):
        """Superadmins may select any organization, other users only their own."""
        a, b = {"organization_id": self.org_a}, {"organization_id": self.org_b}
        assert self._names(call("root", "GET", "/projects")) == [str(self.foreign)]
        assert len(self._names(call("root", "GET", "/projects", params=a))) == 2
        project = {"project_name": "new", "description": "", "tags": []}
        assert call("root", "POST", "/projects", params=a, json=project).status_code == 200
        assert len(self._names(call("root", "GET", "/projects", params=a))) == 3
        missing = {"organization_id": uuid.uuid4()}
        assert call("root", "POST", "/projects", params=missing, json=project).status_code == 404

        assert call("root", "GET", "/organization", params=a).json()["organization_name"] == "a"
        assert call("alice", "GET", "/organization").json()["organization_name"] == "a"
        assert call("alice", "GET", "/projects", params=a).status_code == 200
        for path in ("/projects", "/organization"):
            assert call("alice", "GET", path, params=b).status_code == 403

    def test_api_key_works_for_its_project_only(self, raw_client):
        """The key needs no login and no configured organization."""
        _, key = insert_project_key(self.foreign, "read")
        headers = {"X-API-Key": key}
        response = raw_client.get(f"{API}/projects/{self.foreign}", headers=headers)
        assert response.json()["organization_name"] == "b"
        for project in (self.mine, self.other):
            response = raw_client.get(f"{API}/projects/{project}", headers=headers)
            assert response.status_code == 403

    def test_deleting_a_user_or_project_removes_the_assignment(self, call):
        """No assignment outlives its user or its project."""
        for project in (self.mine, self.other):
            call("root", "PUT", self._assignment(project))
        assert call("root", "DELETE", f"/projects/{self.mine}").status_code == 200
        with self.conn.cursor() as cur:
            cur.execute("SELECT project_id FROM user_projects")
            assert cur.fetchall() == [(self.other,)]
            cur.execute("DELETE FROM users WHERE username='alice'")
            cur.execute("SELECT count(*) FROM user_projects")
            assert cur.fetchone()[0] == 0

    async def test_collection_cannot_take_over_the_table_of_another_project(self):
        """Projects "iot_x" and "iot" could otherwise both own the table "iot_x_temp"."""
        with self.conn.cursor() as cur:
            cur.execute(
                "INSERT INTO collection (organization_id, project_id, collection_name) "
                "VALUES (%s,%s,'temp')",
                (self.org_a, self.other),
            )
        data = CollectionCreateRequest(name="x_temp", description="", collection_schema={"t": 1.0})
        with (
            patch("services.collection_service.create_cassandra_table") as create,
            patch("services.collection_service.create_kafka_topic", MagicMock()),
            pytest.raises(HTTPException) as exc_info,
        ):
            await create_collection_service(self.org_a, self.mine, data)
        assert exc_info.value.status_code == 409
        create.assert_not_called()


class TestJobSqlStaysInItsProject:
    """Job SQL must not be able to name another Kafka topic."""

    @pytest.mark.parametrize("model", ["CustomJobRequest", "CrossCollectionJobRequest"])
    def test_hints_are_rejected(self, model):
        """A hint could override the topic of the source table."""
        from models import flink_job_models

        sql = "SELECT * FROM KafkaSource /*+ OPTIONS('topic'='other.project.data') */"
        with pytest.raises(ValueError, match="hints"):
            getattr(flink_job_models, model)(
                name="j", sql=sql, collection_ids=[uuid.uuid4(), uuid.uuid4()]
            )

    def test_attribute_cannot_contain_sql(self):
        """The attribute is placed inside a CREATE TABLE statement."""
        from models.flink_job_models import GuidedJobRequest

        assert GuidedJobRequest(attribute="readings$temp", metric="avg", window_size=1)
        with pytest.raises(ValueError, match="attribute"):
            GuidedJobRequest(
                attribute="t` DOUBLE) WITH ('topic'='other') --", metric="avg", window_size=1
            )
