"""FastAPI dependency injection functions.

This module provides dependency functions for authentication, authorization,
and validation of organizations, projects, and collections across the API.
"""

import uuid
from typing import Any

from fastapi import Depends, HTTPException, status
from fastapi.security import APIKeyHeader, HTTPAuthorizationCredentials, OAuth2PasswordBearer

from services.auth_service import verify_jwt_token
from utilities.organization_utils import get_organization_by_id
from utilities.postgres_connector import pg_fetchone
from utilities.project_keys_utils import hash_api_key
from utilities.project_utils import get_project_by_id
from utilities.user_utils import get_user_by_username

oauth2_scheme = OAuth2PasswordBearer(tokenUrl="/api/v1/token", auto_error=False)
header_scheme = APIKeyHeader(name="X-API-Key", auto_error=False)

# Admins manage their own organization, superadmins manage every organization.
ADMIN_ROLES = ("admin", "superadmin")


def get_organization_id(project_id: uuid.UUID) -> uuid.UUID:
    """Return the ID of the organization that owns the project.

    Raises:
        HTTPException: If the project does not exist.
    """
    project = pg_fetchone("SELECT organization_id FROM project WHERE id=%s", (project_id,))
    if not project:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Project not found.")
    return project.organization_id


def get_current_user_from_jwt(token: str = Depends(oauth2_scheme)):
    """Extract and verify user from JWT token.

    Args:
        token: JWT token from OAuth2 scheme.

    Returns:
        User object from database.

    Raises:
        HTTPException: If token is invalid or user not found.
    """
    if token is not None:
        username = verify_jwt_token(token)
        user = get_user_by_username(username)
        if user is None:
            raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="User not found")
        return user
    raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="No credentials provided")


def validate_api_key(api_key: str, project_id: uuid.UUID):
    """Validate API key against the database.

    Args:
        api_key: The API key to validate.
        project_id: The project UUID to validate against.

    Returns:
        Tuple of (key_type, project_id) if valid.

    Raises:
        HTTPException: If API key is invalid.
    """
    if not api_key:
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="API key is required")
    try:
        key_data = pg_fetchone(
            "SELECT key_type, project_id FROM api_keys WHERE api_key=%s AND project_id=%s",
            (hash_api_key(api_key), project_id),
        )
        if key_data:
            return key_data.key_type, key_data.project_id
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail="Invalid API key")
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail="Invalid API key") from e


def check_api_key(
    key_type: str, key_project_id: uuid.UUID, project_id: uuid.UUID, accepted_roles: list[str]
):
    """Check if API key has appropriate permissions for project access.

    Args:
        key_type: The type of the API key (read/write/master).
        key_project_id: The project ID associated with the key.
        project_id: The project ID being accessed.
        accepted_roles: List of acceptable key types.

    Returns:
        True if access is granted.

    Raises:
        HTTPException: If access is denied.
    """
    if project_id != key_project_id:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN, detail="You cannot access this project"
        )
    if key_type not in accepted_roles:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Insufficient privileges to access this resource",
        )
    return True


def verify_superadmin(current_user: Any = Depends(get_current_user_from_jwt)):
    """Verify that the current user has superadmin privileges.

    Args:
        current_user: The current authenticated user.

    Returns:
        The current user if they are a superadmin.

    Raises:
        HTTPException: If user lacks superadmin privileges.
    """
    if current_user.role != "superadmin":
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="You do not have superadmin privileges",
        )
    return current_user


def verify_admin(current_user: Any = Depends(get_current_user_from_jwt)):
    """Verify that the current user is an admin or a superadmin.

    This checks the role only. Combine it with get_selected_organization_id or
    verify_project_access, which limit an admin to their own organization.

    Raises:
        HTTPException: If the user has neither role.
    """
    if current_user.role not in ADMIN_ROLES:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN, detail="You do not have admin privileges"
        )
    return current_user


def get_selected_organization_id(
    organization_id: uuid.UUID | None = None,
    current_user: Any = Depends(get_current_user_from_jwt),
) -> uuid.UUID:
    """Return the organization that a route without a project acts on.

    Args:
        organization_id: Path parameter, or an optional query parameter on routes without one.
            Only superadmins may name another organization.
        current_user: The current authenticated user.

    Returns:
        The named organization, or the user's own.

    Raises:
        HTTPException: If the user may not select this organization, or it does not exist.
    """
    if organization_id is None or organization_id == current_user.organization_id:
        return current_user.organization_id
    if current_user.role != "superadmin":
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="You don't have access to this organization.",
        )
    return check_organization_exists(organization_id).id


def verify_project_access(
    project_id: uuid.UUID, current_user: Any = Depends(get_current_user_from_jwt)
):
    """Verify that a login may use a project. Every project route relies on this check.

    Args:
        project_id: The project UUID being accessed.
        current_user: The current authenticated user.

    Returns:
        The current user if they are a superadmin, an admin of the project's organization, or
        a member with the project assigned to them.

    Raises:
        HTTPException: If the user may not use the project.
    """
    if current_user.role != "superadmin" and not pg_fetchone(
        "SELECT p.id FROM project p WHERE p.id=%s AND p.organization_id=%s AND (%s OR EXISTS "
        "(SELECT 1 FROM user_projects up WHERE up.project_id=p.id AND up.user_id=%s))",
        (
            project_id,
            current_user.organization_id,
            current_user.role in ADMIN_ROLES,
            current_user.id,
        ),
    ):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN, detail="You cannot access this project"
        )
    return current_user


def verify_endpoint_access(
    project_id: uuid.UUID,
    jwt_token: str | None = Depends(oauth2_scheme),
    api_key: HTTPAuthorizationCredentials | None = Depends(header_scheme),
):
    """Verify access to an endpoint using either JWT or API key.

    Args:
        project_id: The project UUID being accessed.
        jwt_token: Optional JWT token.
        api_key: Optional API key.

    Returns:
        Authentication result.

    Raises:
        HTTPException: If no valid credentials provided.
    """
    roles = ["master", "read", "write"]
    if jwt_token:
        return verify_project_access(project_id, get_current_user_from_jwt(jwt_token))
    if api_key:
        return verify_api_key_access(project_id, roles, api_key)
    raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="No credentials provided")


def verify_master_access(
    project_id: uuid.UUID,
    jwt_token: str | None = Depends(oauth2_scheme),
    api_key: HTTPAuthorizationCredentials | None = Depends(header_scheme),
):
    """Verify master-level access to a project.

    Args:
        project_id: The project UUID being accessed.
        jwt_token: Optional JWT token.
        api_key: Optional API key.

    Returns:
        Authentication result.

    Raises:
        HTTPException: If no valid master credentials provided.
    """
    if jwt_token:
        return verify_project_access(project_id, get_current_user_from_jwt(jwt_token))
    if api_key:
        return verify_api_key_access(project_id, ["master"], api_key)
    raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="No credentials provided")


def verify_write_access(
    project_id: uuid.UUID,
    jwt_token: str | None = Depends(oauth2_scheme),
    api_key: HTTPAuthorizationCredentials | None = Depends(header_scheme),
):
    """Verify write-level access to a project.

    Args:
        project_id: The project UUID being accessed.
        jwt_token: Optional JWT token.
        api_key: Optional API key.

    Returns:
        Authentication result.

    Raises:
        HTTPException: If no valid write credentials provided.
    """
    if jwt_token:
        return verify_project_access(project_id, get_current_user_from_jwt(jwt_token))
    if api_key:
        return verify_api_key_access(project_id, ["write", "master"], api_key)
    raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="No credentials provided")


def verify_api_key_access(
    project_id: uuid.UUID,
    roles: list[str] | None = None,
    api_key: str | None = Depends(header_scheme),
):
    """Verify API key access with specific role requirements.

    Args:
        project_id: The project UUID being accessed.
        roles: List of acceptable API key roles (defaults to all).
        api_key: The API key from request header (raw string from X-API-Key header).

    Returns:
        True if API key is valid and has required permissions.

    Raises:
        HTTPException: If API key is invalid or lacks permissions.
    """
    if roles is None:
        roles = ["master", "read", "write"]
    key_type, key_project_id = validate_api_key(api_key if api_key else "", project_id)
    return check_api_key(key_type, key_project_id, project_id, roles)


def check_organization_exists(organization_id: uuid.UUID):
    """Verify that an organization exists in the database.

    Args:
        organization_id: The organization UUID to check.

    Returns:
        The organization object if found.

    Raises:
        HTTPException: If organization not found.
    """
    organization = get_organization_by_id(organization_id)
    if not organization:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Organization not found.")
    return organization


def check_project_exists(
    project_id: uuid.UUID, organization_id: uuid.UUID = Depends(get_organization_id)
):
    """Verify that a project exists in the database.

    Args:
        project_id: The project UUID to check.
        organization_id: The organization UUID that owns the project.

    Returns:
        The project object if found.

    Raises:
        HTTPException: If project not found.
    """
    project = get_project_by_id(project_id, organization_id)
    if not project:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Project not found.")
    return project
