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
    def test_only_superadmin_is_allowed(
        self, raw_client, auth_headers, test_user, sample_org_id, role, expected
    ):
        """Verify a login of the same organization still needs the superadmin role."""
        with (
            patch("dependencies.get_user_by_username", return_value=test_user._replace(role=role)),
            patch("routers.organization.get_organization_id", return_value=sample_org_id),
        ):
            response, mock_svc = self._put(raw_client, auth_headers)
        assert response.status_code == expected
        assert mock_svc.called is (expected == 200)
