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
            patch("routers.organization.get_organization_id", return_value=sample_org_id),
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

    def test_update_organization(self, client, sample_org_id):
        """Verify updating an organization returns 200."""
        with (
            patch("routers.organization.get_organization_id", return_value=sample_org_id),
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


class TestDeleteOrganization:
    """DELETE /organization must not let a superadmin delete their own organization."""

    @pytest.fixture()
    def raw_client(self):
        """A client with the real authentication dependencies."""
        from main import app

        assert not app.dependency_overrides
        return TestClient(app)

    def _delete(self, client, headers):
        with patch(
            "routers.organization.delete_organization_service", new_callable=AsyncMock
        ) as mock_svc:
            mock_svc.return_value = {"message": "deleted"}
            response = client.delete("/api/v1/organization", headers=headers)
        return response, mock_svc

    def test_own_organization_returns_409(self, raw_client, auth_headers, test_user):
        """Verify deleting the caller's own organization is refused."""
        with (
            patch("dependencies.get_user_by_username", return_value=test_user),
            patch(
                "routers.organization.get_organization_id",
                return_value=test_user.organization_id,
            ),
        ):
            response, mock_svc = self._delete(raw_client, auth_headers)
        assert response.status_code == 409
        assert "own organization" in response.json()["detail"]
        mock_svc.assert_not_called()

    def test_other_organization_is_deleted(self, raw_client, auth_headers, test_user):
        """Verify a superadmin can still delete another organization."""
        OrgRow = namedtuple("OrgRow", ["id", "organization_name"])
        other = OrgRow(id=uuid.uuid4(), organization_name="other_org")
        with (
            patch("dependencies.get_user_by_username", return_value=test_user),
            patch("routers.organization.get_organization_id", return_value=other.id),
            patch("routers.organization.check_organization_exists", return_value=other),
        ):
            response, mock_svc = self._delete(raw_client, auth_headers)
        assert response.status_code == 200
        mock_svc.assert_awaited_once_with(other)
