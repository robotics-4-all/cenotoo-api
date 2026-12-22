# pylint: disable=import-outside-toplevel
"""Tests for dependencies.py — covers uncovered dependency functions.

Targets lines 44-50, 141-143, 164-169, 190-194, 215-219, 240-243,
258-272, 287-290, 306-309, 323-357, 375-418, 439-488.
"""

import uuid
from collections import namedtuple
from unittest.mock import MagicMock, patch

import pytest
from fastapi import HTTPException

from dependencies import KeyPrincipal

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

UserRow = namedtuple("UserRow", ["username", "role", "organization_id"])
OrgRow = namedtuple("OrgRow", ["id", "organization_name"])
ProjectRow = namedtuple("ProjectRow", ["id", "organization_id", "project_name"])

_org_id = uuid.uuid4()
_superadmin = UserRow(username="admin", role="superadmin", organization_id=_org_id)
_regular_user = UserRow(username="bob", role="user", organization_id=_org_id)
_other_org_user = UserRow(username="eve", role="user", organization_id=uuid.uuid4())


# ===================================================================
# get_current_user_from_jwt  (lines 44-50)
# ===================================================================


class TestGetCurrentUserFromJwt:
    """Test JWT-based user extraction."""

    @patch("dependencies.get_user_by_username")
    @patch("dependencies.verify_jwt_token")
    def test_valid_token_user_found(self, mock_verify, mock_get_user):
        """Test that a valid JWT token returns the corresponding user."""
        mock_verify.return_value = "testuser"
        mock_get_user.return_value = _superadmin
        from dependencies import get_current_user_from_jwt

        result = get_current_user_from_jwt(token="valid-token")
        assert result.username == "admin"
        mock_verify.assert_called_once_with("valid-token")
        mock_get_user.assert_called_once_with("testuser")

    @patch("dependencies.get_user_by_username")
    @patch("dependencies.verify_jwt_token")
    def test_valid_token_user_not_found(self, mock_verify, mock_get_user):
        """Test that a valid JWT token for a non-existent user raises a 401 error."""
        mock_verify.return_value = "ghost"
        mock_get_user.return_value = None
        from dependencies import get_current_user_from_jwt

        with pytest.raises(HTTPException) as exc_info:
            get_current_user_from_jwt(token="valid-token")
        assert exc_info.value.status_code == 401
        assert "User not found" in exc_info.value.detail

    def test_no_token_raises(self):
        """Test that missing JWT token raises a 401 error."""
        from dependencies import get_current_user_from_jwt

        with pytest.raises(HTTPException) as exc_info:
            get_current_user_from_jwt(token=None)
        assert exc_info.value.status_code == 401
        assert "No credentials provided" in exc_info.value.detail


# ===================================================================
# verify_endpoint_access  (lines 164-169)
# ===================================================================


class TestVerifyEndpointAccess:
    """Test dual-auth endpoint access."""

    @patch("dependencies.verify_project_access")
    @patch("dependencies.get_current_user_from_jwt")
    def test_with_jwt(self, mock_jwt, mock_org):
        """Test that endpoint access is granted with a valid JWT token."""
        mock_jwt.return_value = _superadmin
        mock_org.return_value = _superadmin
        from dependencies import verify_endpoint_access

        result = verify_endpoint_access(
            project_id=uuid.uuid4(), jwt_token="valid-jwt", api_key=None
        )
        assert result == _superadmin

    @patch("dependencies.verify_api_key_access")
    def test_with_api_key(self, mock_api_access):
        """Test that endpoint access is granted with a valid API key."""
        mock_api_access.return_value = True
        from dependencies import verify_endpoint_access

        api_key_mock = MagicMock()
        api_key_mock.credentials = "test-key"
        result = verify_endpoint_access(
            project_id=uuid.uuid4(), jwt_token=None, api_key=api_key_mock
        )
        assert result is True

    def test_no_credentials_raises(self):
        """Test that missing credentials raises a 401 error for endpoint access."""
        from dependencies import verify_endpoint_access

        with pytest.raises(HTTPException) as exc_info:
            verify_endpoint_access(project_id=uuid.uuid4(), jwt_token=None, api_key=None)
        assert exc_info.value.status_code == 401


# ===================================================================
# verify_master_access  (lines 190-194)
# ===================================================================


class TestVerifyMasterAccess:
    """Test master-level access verification."""

    @patch("dependencies.verify_project_access")
    @patch("dependencies.get_current_user_from_jwt")
    def test_with_jwt(self, mock_jwt, mock_org):
        """Test that master access is granted with a valid JWT token."""
        mock_jwt.return_value = _superadmin
        mock_org.return_value = _superadmin
        from dependencies import verify_master_access

        result = verify_master_access(project_id=uuid.uuid4(), jwt_token="valid-jwt", api_key=None)
        assert result == _superadmin

    @patch("dependencies.verify_api_key_access")
    def test_with_api_key(self, mock_api_access):
        """Test that master access is granted with a valid API key."""
        mock_api_access.return_value = True
        from dependencies import verify_master_access

        api_key_mock = MagicMock()
        api_key_mock.credentials = "master-key"
        result = verify_master_access(project_id=uuid.uuid4(), jwt_token=None, api_key=api_key_mock)
        assert result is True
        mock_api_access.assert_called_once()
        call_args = mock_api_access.call_args
        assert call_args[0][1] == ["master"]

    def test_no_credentials_raises(self):
        """Test that missing credentials raises a 401 error for master access."""
        from dependencies import verify_master_access

        with pytest.raises(HTTPException) as exc_info:
            verify_master_access(project_id=uuid.uuid4(), jwt_token=None, api_key=None)
        assert exc_info.value.status_code == 401


# ===================================================================
# verify_write_access  (lines 215-219)
# ===================================================================


class TestVerifyWriteAccess:
    """Test write-level access verification."""

    @patch("dependencies.verify_project_access")
    @patch("dependencies.get_current_user_from_jwt")
    def test_with_jwt(self, mock_jwt, mock_org):
        """Test that write access is granted with a valid JWT token."""
        mock_jwt.return_value = _superadmin
        mock_org.return_value = _superadmin
        from dependencies import verify_write_access

        result = verify_write_access(project_id=uuid.uuid4(), jwt_token="valid-jwt", api_key=None)
        assert result == _superadmin

    @patch("dependencies.verify_api_key_access")
    def test_with_api_key(self, mock_api_access):
        """Test that write access is granted with a valid API key."""
        mock_api_access.return_value = True
        from dependencies import verify_write_access

        api_key_mock = MagicMock()
        api_key_mock.credentials = "write-key"
        result = verify_write_access(project_id=uuid.uuid4(), jwt_token=None, api_key=api_key_mock)
        assert result is True
        call_args = mock_api_access.call_args
        assert call_args[0][1] == ["write", "master"]

    def test_no_credentials_raises(self):
        """Test that missing credentials raises a 401 error for write access."""
        from dependencies import verify_write_access

        with pytest.raises(HTTPException) as exc_info:
            verify_write_access(project_id=uuid.uuid4(), jwt_token=None, api_key=None)
        assert exc_info.value.status_code == 401


# ===================================================================
# verify_api_key_access  (lines 240-243)
# ===================================================================


class TestVerifyApiKeyAccess:
    """Test API key access with role validation."""

    @patch("dependencies.check_api_key")
    @patch("dependencies.validate_api_key")
    def test_valid_key_with_roles(self, mock_validate, mock_check):
        """Test that a valid API key with specific roles is accepted."""
        pid = uuid.uuid4()
        mock_validate.return_value = KeyPrincipal(uuid.uuid4(), "master", "legacy", [], pid)
        mock_check.return_value = True
        from dependencies import verify_api_key_access

        result = verify_api_key_access(pid, ["master"], "test-key")
        assert result is True
        mock_validate.assert_called_once_with("test-key", pid)
        mock_check.assert_called_once_with("master", pid, pid, ["master"])

    @patch("dependencies.check_api_key")
    @patch("dependencies.validate_api_key")
    def test_roles_default_to_all(self, mock_validate, mock_check):
        """Test that API key roles default to all roles when not specified."""
        pid = uuid.uuid4()
        mock_validate.return_value = KeyPrincipal(uuid.uuid4(), "read", "legacy", [], pid)
        mock_check.return_value = True
        from dependencies import verify_api_key_access

        result = verify_api_key_access(pid, None, "test-key")
        assert result is True
        mock_check.assert_called_once_with("read", pid, pid, ["master", "read", "write"])

    @patch("dependencies.check_api_key")
    @patch("dependencies.validate_api_key")
    def test_no_api_key_uses_empty_string(self, mock_validate, mock_check):
        """Test that missing API key uses an empty string for validation."""
        pid = uuid.uuid4()
        mock_validate.return_value = KeyPrincipal(uuid.uuid4(), "read", "legacy", [], pid)
        mock_check.return_value = True
        from dependencies import verify_api_key_access

        result = verify_api_key_access(pid, ["read"], None)
        assert result is True
        mock_validate.assert_called_once_with("", pid)


# ===================================================================
# check_organization_exists  (lines 287-290)
# ===================================================================


class TestCheckOrganizationExists:
    """Test organization existence check."""

    @patch("dependencies.get_organization_by_id")
    def test_found(self, mock_get_org):
        """Test that an existing organization is returned successfully."""
        org = OrgRow(id=_org_id, organization_name="test_org")
        mock_get_org.return_value = org
        from dependencies import check_organization_exists

        result = check_organization_exists(_org_id)
        assert result == org

    @patch("dependencies.get_organization_by_id")
    def test_not_found(self, mock_get_org):
        """Test that a non-existent organization raises a 404 error."""
        mock_get_org.return_value = None
        from dependencies import check_organization_exists

        with pytest.raises(HTTPException) as exc_info:
            check_organization_exists(_org_id)
        assert exc_info.value.status_code == 404
        assert "Organization not found" in exc_info.value.detail


# ===================================================================
# check_project_exists  (lines 306-309)
# ===================================================================


class TestCheckProjectExists:
    """Test project existence check."""

    @patch("dependencies.get_project_by_id")
    def test_found(self, mock_get_proj):
        """Test that an existing project is returned successfully."""
        proj = ProjectRow(id=uuid.uuid4(), organization_id=_org_id, project_name="proj")
        mock_get_proj.return_value = proj
        from dependencies import check_project_exists

        result = check_project_exists(proj.id, _org_id)
        assert result == proj

    @patch("dependencies.get_project_by_id")
    def test_not_found(self, mock_get_proj):
        """Test that a non-existent project raises a 404 error."""
        mock_get_proj.return_value = None
        from dependencies import check_project_exists

        with pytest.raises(HTTPException) as exc_info:
            check_project_exists(uuid.uuid4(), _org_id)
        assert exc_info.value.status_code == 404
        assert "Project not found" in exc_info.value.detail
