# pylint: disable=import-outside-toplevel
"""Tests for the organization endpoints."""

import uuid
from collections import namedtuple
from datetime import datetime
from unittest.mock import AsyncMock, patch

import pytest
from fastapi.testclient import TestClient


class TestOrganizationEndpoints:
    """Tests for the organization endpoints."""

    def test_get_organization(self, client, sample_org_id):
        """Verify getting organization details returns 200."""
        OrgRow = namedtuple(
            "OrgRow",
            ["id", "organization_name", "description", "tags", "creation_date"],
        )
        mock_org = OrgRow(
            id=sample_org_id,
            organization_name="test_org",
            description="A test org",
            tags=["test"],
            creation_date=datetime.utcnow(),
        )
        with (
            patch("routers.organization.check_organization_exists", return_value=mock_org),
            patch(
                "routers.organization.get_organization_info_service",
                new_callable=AsyncMock,
            ) as mock_svc,
        ):
            mock_svc.return_value = {
                "organization_id": str(mock_org.id),
                "organization_name": "test_org",
                "description": "A test org",
                "tags": ["test"],
                "creation_date": str(mock_org.creation_date),
            }
            response = client.get("/api/v1/organization")
        assert response.status_code == 200

    def test_update_organization(self, client):
        """Verify updating an organization returns 200."""
        with (
            patch(
                "routers.organization.update_organization_service",
                new_callable=AsyncMock,
            ) as mock_svc,
        ):
            mock_svc.return_value = {"message": "Organization updated successfully."}
            response = client.put(
                "/api/v1/organization",
                json={"description": "Updated desc", "tags": ["updated"]},
            )
        assert response.status_code == 200


class TestUpdateOrganizationAccess:
    """PUT /organization is limited to superadmins."""

    @pytest.fixture()
    def raw_client(self):
        """A client with the real authentication dependencies."""
        from main import app

        assert not app.dependency_overrides
        return TestClient(app)

    def _put(self, client, headers=None):
        with patch(
            "routers.organization.update_organization_service", new_callable=AsyncMock
        ) as mock_svc:
            mock_svc.return_value = {"message": "Organization updated successfully"}
            response = client.put(
                "/api/v1/organization", json={"description": "changed"}, headers=headers
            )
        return response, mock_svc

    def test_without_credentials_returns_401(self, raw_client):
        """Verify an anonymous caller cannot update the organization."""
        response, mock_svc = self._put(raw_client)
        assert response.status_code == 401
        mock_svc.assert_not_called()

    @pytest.mark.parametrize(
        ("role", "expected"), [("member", 403), ("admin", 403), ("superadmin", 200)]
    )
    def test_only_superadmin_is_allowed(self, raw_client, auth_headers, test_user, role, expected):
        """Verify a login of the same organization still needs the superadmin role."""
        with (
            patch("dependencies.get_user_by_username", return_value=test_user._replace(role=role)),
        ):
            response, mock_svc = self._put(raw_client, auth_headers)
        assert response.status_code == expected
        assert mock_svc.called is (expected == 200)


class TestDeleteOrganization:
    """DELETE /organization must not let a superadmin delete their own organization."""

    @pytest.fixture()
    def raw_client(self):
        """A client with the real authentication dependencies."""
        from main import app

        assert not app.dependency_overrides
        return TestClient(app)

    def _delete(self, client, headers, params=None):
        with patch(
            "routers.organization.delete_organization_service", new_callable=AsyncMock
        ) as mock_svc:
            mock_svc.return_value = {"message": "deleted"}
            response = client.delete("/api/v1/organization", headers=headers, params=params)
        return response, mock_svc

    def test_own_organization_returns_409(self, raw_client, auth_headers, test_user):
        """Verify deleting the caller's own organization is refused."""
        with patch("dependencies.get_user_by_username", return_value=test_user):
            response, mock_svc = self._delete(raw_client, auth_headers)
        assert response.status_code == 409
        assert "own organization" in response.json()["detail"]
        mock_svc.assert_not_called()

    def test_own_organization_named_explicitly_returns_409(
        self, raw_client, auth_headers, test_user
    ):
        """Verify naming the caller's own organization in the query is refused too."""
        with patch("dependencies.get_user_by_username", return_value=test_user):
            response, mock_svc = self._delete(
                raw_client, auth_headers, {"organization_id": str(test_user.organization_id)}
            )
        assert response.status_code == 409
        mock_svc.assert_not_called()

    def test_other_organization_is_deleted(self, raw_client, auth_headers, test_user):
        """Verify a superadmin can still delete another organization."""
        OrgRow = namedtuple("OrgRow", ["id", "organization_name"])
        other = OrgRow(id=uuid.uuid4(), organization_name="other_org")
        with (
            patch("dependencies.get_user_by_username", return_value=test_user),
            patch("dependencies.get_organization_by_id", return_value=other),
            patch("routers.organization.check_organization_exists", return_value=other),
        ):
            response, mock_svc = self._delete(
                raw_client, auth_headers, {"organization_id": str(other.id)}
            )
        assert response.status_code == 200
        mock_svc.assert_awaited_once_with(other)
