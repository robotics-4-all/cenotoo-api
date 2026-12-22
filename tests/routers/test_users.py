# pylint: disable=import-outside-toplevel
"""Tests for the user endpoints."""

import uuid
from unittest.mock import AsyncMock, patch

import pytest
from fastapi import HTTPException
from fastapi.testclient import TestClient


class TestUserEndpoints:
    """Tests for the user endpoints."""

    def test_create_user(self, client, sample_org_id):
        """Verify creating a user returns 200."""
        with patch("routers.users.create_user_service", new_callable=AsyncMock) as mock_svc:
            user_id = uuid.uuid4()
            mock_svc.return_value = {
                "message": "User created successfully",
                "user_id": str(user_id),
            }
            response = client.post(
                f"/api/v1/organizations/{sample_org_id}/users",
                json={"username": "newuser", "password": "securepass123"},
            )
        assert response.status_code == 200
        data = response.json()
        assert data["message"] == "User created successfully"
        assert "user_id" in data

    def test_create_user_duplicate(self, client, sample_org_id):
        """Verify creating a duplicate user returns 409."""
        with patch("routers.users.create_user_service", new_callable=AsyncMock) as mock_svc:
            mock_svc.side_effect = HTTPException(status_code=409, detail="Username already exists")
            response = client.post(
                f"/api/v1/organizations/{sample_org_id}/users",
                json={"username": "existing_user", "password": "pass123"},
            )
        assert response.status_code == 409

    def test_create_user_missing_password(self, client, sample_org_id):
        """Verify creating a user without password returns 422."""
        response = client.post(
            f"/api/v1/organizations/{sample_org_id}/users",
            json={"username": "newuser"},
        )
        assert response.status_code == 422

    def test_unknown_role_returns_422(self, client, sample_org_id):
        """Verify a role outside member/admin/superadmin is rejected on create and update."""
        users = f"/api/v1/organizations/{sample_org_id}/users"
        response = client.post(
            users, json={"username": "u", "password": "Aa1!aaaa", "role": "Admin"}
        )
        assert response.status_code == 422
        response = client.put(f"{users}/update_role", json={"username": "u", "role": "root"})
        assert response.status_code == 422

    def test_list_users(self, client, sample_org_id):
        """Verify listing users returns 200."""
        with patch("routers.users.get_all_users_service", new_callable=AsyncMock) as mock_svc:
            mock_svc.return_value = {
                "users": [
                    {"username": "user1", "role": "user"},
                    {"username": "admin1", "role": "superadmin"},
                ]
            }
            response = client.get(
                f"/api/v1/organizations/{sample_org_id}/users",
            )
        assert response.status_code == 200
        data = response.json()
        assert "items" in data
        assert len(data["items"]) == 2
        assert data["total"] == 2

    def test_list_users_empty(self, client, sample_org_id):
        """Verify listing users when empty returns 200."""
        with patch("routers.users.get_all_users_service", new_callable=AsyncMock) as mock_svc:
            mock_svc.return_value = {"users": []}
            response = client.get(
                f"/api/v1/organizations/{sample_org_id}/users",
            )
        assert response.status_code == 200
        data = response.json()
        assert data["items"] == []
        assert data["total"] == 0

    def test_update_password(self, client, sample_org_id):
        """Verify updating a user password returns 200."""
        with patch(
            "routers.users.update_user_password_service", new_callable=AsyncMock
        ) as mock_svc:
            mock_svc.return_value = {"message": "User password updated successfully"}
            response = client.put(
                f"/api/v1/organizations/{sample_org_id}/users/update_password",
                json={"username": "testuser", "password": "newpass123"},
            )
        assert response.status_code == 200
        assert response.json()["message"] == "User password updated successfully"

    def test_update_password_user_not_found(self, client, sample_org_id):
        """Verify updating password for non-existent user returns 404."""
        with patch(
            "routers.users.update_user_password_service", new_callable=AsyncMock
        ) as mock_svc:
            mock_svc.side_effect = HTTPException(status_code=404, detail="User not found")
            response = client.put(
                f"/api/v1/organizations/{sample_org_id}/users/update_password",
                json={"username": "nonexistent", "password": "newpass123"},
            )
        assert response.status_code == 404

    def test_delete_user(self, client, sample_org_id):
        """Verify deleting a user returns 200."""
        with patch("routers.users.delete_user_service", new_callable=AsyncMock) as mock_svc:
            mock_svc.return_value = {"message": "User deleted successfully"}
            response = client.request(
                "DELETE",
                f"/api/v1/organizations/{sample_org_id}/users",
                json={"username": "user_to_delete"},
            )
        assert response.status_code == 200
        assert response.json()["message"] == "User deleted successfully"

    def test_delete_user_not_found(self, client, sample_org_id):
        """Verify deleting a non-existent user returns 404."""
        with patch("routers.users.delete_user_service", new_callable=AsyncMock) as mock_svc:
            mock_svc.side_effect = HTTPException(status_code=404, detail="User not found")
            response = client.request(
                "DELETE",
                f"/api/v1/organizations/{sample_org_id}/users",
                json={"username": "nonexistent"},
            )
        assert response.status_code == 404

    def test_delete_user_missing_username(self, client, sample_org_id):
        """Verify deleting a user without username returns 422."""
        response = client.request(
            "DELETE",
            f"/api/v1/organizations/{sample_org_id}/users",
            json={},
        )
        assert response.status_code == 422


class TestGetCurrentUser:
    """GET /users/me returns the identity and role of the logged-in user."""

    @pytest.fixture()
    def raw_client(self):
        """A client with the real authentication dependencies."""
        from main import app

        assert not app.dependency_overrides
        return TestClient(app)

    @pytest.mark.parametrize(
        ("db_role", "expected_role"),
        [
            ("member", "member"),
            ("admin", "admin"),
            ("superadmin", "superadmin"),
            (None, "member"),
        ],
    )
    def test_returns_username_role_and_organization(
        self, raw_client, auth_headers, test_user, db_role, expected_role
    ):
        """Verify the role is returned, and a NULL role counts as member."""
        with patch(
            "dependencies.get_user_by_username", return_value=test_user._replace(role=db_role)
        ):
            response = raw_client.get("/api/v1/users/me", headers=auth_headers)
        assert response.status_code == 200
        assert response.json() == {
            "username": test_user.username,
            "role": expected_role,
            "organization_id": str(test_user.organization_id),
        }

    def test_superadmin_without_organization(self, raw_client, auth_headers, test_user):
        """Verify a superadmin not bound to an organization is still returned."""
        with patch(
            "dependencies.get_user_by_username",
            return_value=test_user._replace(role="superadmin", organization_id=None),
        ):
            response = raw_client.get("/api/v1/users/me", headers=auth_headers)
        assert response.status_code == 200
        assert response.json() == {
            "username": test_user.username,
            "role": "superadmin",
            "organization_id": None,
        }

    def test_without_token_returns_401(self, raw_client):
        """Verify an anonymous caller is rejected."""
        response = raw_client.get("/api/v1/users/me")
        assert response.status_code == 401
