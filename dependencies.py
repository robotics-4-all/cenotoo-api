"""FastAPI dependency injection functions.

This module provides dependency functions for authentication, authorization,
and validation of organizations, projects, and collections across the API.
"""

import logging
import uuid
from dataclasses import dataclass, field
from typing import Any, Literal

from fastapi import Depends, HTTPException, status
from fastapi.security import APIKeyHeader, OAuth2PasswordBearer

from services.auth_service import verify_jwt_token
from utilities.organization_utils import get_organization_by_id
from utilities.postgres_connector import pg_execute, pg_fetchone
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


@dataclass(frozen=True)
class KeyPrincipal:
    """An authorized API key as seen by the shared grant functions.

    Attributes:
        key_id: UUID of the api_keys row.
        key_type: read, write or master.
        scope: 'legacy' for project-bound keys, 'scoped' for grant-based keys.
        organization_ids: Organizations the key reaches.
        project_id: Bound project of a legacy key, None for scoped keys.
    """

    key_id: uuid.UUID
    key_type: str
    scope: Literal["legacy", "scoped"]
    organization_ids: list[uuid.UUID] = field(default_factory=list)
    project_id: uuid.UUID | None = None


AUTHORIZE_KEY_QUERY = (
    "SELECT key_id, key_type, scope, organization_id FROM cenotoo_key_authorize(%s, %s)"
)
# org_ids is cast to text[] because psycopg2 returns UUID[] as an unparsed '{...}' string.
RESOLVE_KEY_QUERY = (
    "SELECT k.key_id, k.key_type, k.scope, k.org_ids::text[] AS org_ids, a.project_id "
    "FROM cenotoo_key_principal(%s) k JOIN api_keys a ON a.id = k.key_id"
)
TOUCH_KEY_QUERY = (
    "UPDATE api_keys SET last_used_at = now() WHERE id = %s "
    "AND (last_used_at IS NULL OR last_used_at < now() - interval '60 seconds')"
)


def _hash_runtime_key(api_key: str | None) -> str:
    """Hash a runtime X-API-Key; any non-blank string is accepted, no format check.

    Raises:
        HTTPException: 401 if the key is missing or blank.
    """
    if not api_key or not api_key.strip():
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="API key is required")
    return hash_api_key(api_key)


def _touch_key(key_id: uuid.UUID) -> None:
    """Record key usage at most once a minute; failures never block the request."""
    try:
        pg_execute(TOUCH_KEY_QUERY, (key_id,))
    except Exception as e:
        logging.warning("Could not update last_used_at for key %s: %s", key_id, e)


def validate_api_key(api_key: str | None, project_id: uuid.UUID) -> KeyPrincipal:
    """Authorize an API key for one project via cenotoo_key_authorize.

    Args:
        api_key: The raw API key from the X-API-Key header.
        project_id: The project UUID being accessed.

    Returns:
        KeyPrincipal of the key if it reaches the project.

    Raises:
        HTTPException: 401 if the key is missing, unknown, revoked, expired or
            does not reach the project; 403 if the lookup fails.
    """
    key_hash = _hash_runtime_key(api_key)
    try:
        row = pg_fetchone(AUTHORIZE_KEY_QUERY, (key_hash, project_id))
    except Exception as e:
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail="Invalid API key") from e
    if not row:
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Invalid API key")
    _touch_key(row.key_id)
    return KeyPrincipal(
        key_id=row.key_id,
        key_type=row.key_type,
        scope=row.scope,
        organization_ids=[row.organization_id],
        project_id=project_id if row.scope == "legacy" else None,
    )


def resolve_api_key_principal(api_key: str | None) -> KeyPrincipal:
    """Describe an API key for project-less endpoints via cenotoo_key_principal.

    Args:
        api_key: The raw API key from the X-API-Key header.

    Returns:
        KeyPrincipal with the organizations the key reaches.

    Raises:
        HTTPException: 401 if the key is missing, unknown, revoked or expired;
            403 if the lookup fails.
    """
    key_hash = _hash_runtime_key(api_key)
    try:
        row = pg_fetchone(RESOLVE_KEY_QUERY, (key_hash,))
    except Exception as e:
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail="Invalid API key") from e
    if not row:
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Invalid API key")
    _touch_key(row.key_id)
    return KeyPrincipal(
        key_id=row.key_id,
        key_type=row.key_type,
        scope=row.scope,
        organization_ids=[uuid.UUID(str(org_id)) for org_id in row.org_ids],
        project_id=row.project_id,
    )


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
    api_key: str | None = Depends(header_scheme),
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
    api_key: str | None = Depends(header_scheme),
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
    api_key: str | None = Depends(header_scheme),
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
    principal = validate_api_key(api_key if api_key else "", project_id)
    return check_api_key(principal.key_type, project_id, project_id, roles)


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


@dataclass(frozen=True)
class ProjectCaller:
    """The caller of a project endpoint: a JWT user or an API key.

    Attributes:
        user: The authenticated user for JWT callers, None for API keys.
        principal: The resolved API key, None for JWT callers.
    """

    user: Any = None
    principal: KeyPrincipal | None = None


def is_scoped_master(principal: KeyPrincipal | None) -> bool:
    """Return True for a grant-based master key (legacy master keys are excluded)."""
    return principal is not None and principal.scope == "scoped" and principal.key_type == "master"


def get_project_caller(
    jwt_token: str | None = Depends(oauth2_scheme),
    api_key: str | None = Depends(header_scheme),
) -> ProjectCaller:
    """Authenticate a project endpoint caller by JWT or by any valid API key.

    Args:
        jwt_token: Optional JWT token.
        api_key: Optional API key.

    Returns:
        ProjectCaller with either the user or the key principal set.

    Raises:
        HTTPException: 401 if no valid credentials are provided.
    """
    if jwt_token:
        return ProjectCaller(user=get_current_user_from_jwt(jwt_token))
    if api_key:
        return ProjectCaller(principal=resolve_api_key_principal(api_key))
    raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="No credentials provided")


def verify_jwt_or_master_key(
    caller: ProjectCaller = Depends(get_project_caller),
) -> ProjectCaller:
    """Allow JWT callers and scoped master keys to update projects.

    Raises:
        HTTPException: 403 for legacy keys and read/write keys.
    """
    if caller.principal is not None and not is_scoped_master(caller.principal):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Only organization-scoped master keys can manage projects",
        )
    return caller


def verify_admin_or_master_key(
    caller: ProjectCaller = Depends(get_project_caller),
) -> ProjectCaller:
    """Allow admin/superadmin JWT callers and scoped master keys to manage projects.

    Args:
        caller: The authenticated caller.

    Returns:
        The caller if it may create or delete projects.

    Raises:
        HTTPException: 403 for non-admin JWT users, legacy keys, and read/write keys.
    """
    if caller.principal is not None and not is_scoped_master(caller.principal):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Only organization-scoped master keys can manage projects",
        )
    if caller.user is not None:
        verify_admin(caller.user)
    return caller


def select_master_key_organization(
    principal: KeyPrincipal, organization_id: uuid.UUID | None
) -> uuid.UUID:
    """Return the organization a scoped master key creates a project in.

    Args:
        principal: A scoped master key.
        organization_id: The requested organization, optional with one grant.

    Returns:
        The requested organization, or the only granted one.

    Raises:
        HTTPException: 403 if the key has no grants or the organization is not
            granted; 422 if the key has several grants and none was requested.
    """
    granted = principal.organization_ids
    if not granted:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="This API key has no organization grants",
        )
    if organization_id is None:
        if len(granted) > 1:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                detail="organization_id is required for keys granted several organizations",
            )
        return granted[0]
    if organization_id not in granted:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="You don't have access to this organization.",
        )
    return organization_id


@dataclass(frozen=True)
class KeyManager:
    """A caller allowed to manage API keys: a superadmin or a scoped master key.

    Attributes:
        user: The superadmin for JWT callers, None for API keys.
        principal: The scoped master key, None for JWT callers.
    """

    user: Any = None
    principal: KeyPrincipal | None = None

    @property
    def is_superadmin(self) -> bool:
        """Return True for a superadmin JWT caller."""
        return self.user is not None and self.user.role == "superadmin"

    @property
    def allowed_org_ids(self) -> frozenset[uuid.UUID] | None:
        """Organizations whose keys may be managed; None means every organization."""
        if self.is_superadmin:
            return None
        if self.principal is None:
            return frozenset()
        return frozenset(self.principal.organization_ids)

    @property
    def actor_user_id(self) -> uuid.UUID | None:
        """User recorded as the actor in audit rows, None for API keys."""
        return self.user.id if self.user is not None else None

    @property
    def actor_key_id(self) -> uuid.UUID | None:
        """API key recorded as the actor in audit rows, None for JWT callers."""
        return self.principal.key_id if self.principal is not None else None


def verify_superadmin_or_scoped_master(
    jwt_token: str | None = Depends(oauth2_scheme),
    api_key: str | None = Depends(header_scheme),
) -> KeyManager:
    """Allow superadmins and scoped master keys with organization grants to manage API keys.

    A JWT takes precedence over an API key, as in get_project_caller.

    Args:
        jwt_token: Optional JWT token.
        api_key: Optional API key.

    Returns:
        KeyManager for the caller.

    Raises:
        HTTPException: 401 without valid credentials; 403 for non-superadmin users,
            legacy keys, read/write keys and master keys without organization grants.
    """
    if jwt_token:
        return KeyManager(user=verify_superadmin(get_current_user_from_jwt(jwt_token)))
    if not api_key:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED, detail="No credentials provided"
        )
    principal = resolve_api_key_principal(api_key)
    if not is_scoped_master(principal) or not principal.organization_ids:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Only superadmins or organization-scoped master keys can manage API keys",
        )
    return KeyManager(principal=principal)


def get_project_for_caller(
    project_id: uuid.UUID,
    jwt_token: str | None = Depends(oauth2_scheme),
    api_key: str | None = Depends(header_scheme),
):
    """Load a project the caller may access, by JWT or API key.

    JWT callers are checked via verify_project_access. Scoped master
    keys reach projects in their granted organizations; other keys must be
    authorized for the project itself.

    Args:
        project_id: The project UUID being accessed.
        jwt_token: Optional JWT token.
        api_key: Optional API key.

    Returns:
        The project row.

    Raises:
        HTTPException: 401 without valid credentials or for a non-master key that
            does not reach the project; 403 for unauthorized callers;
            404 if the project does not exist.
    """
    if jwt_token:
        verify_project_access(project_id, get_current_user_from_jwt(jwt_token))
        return check_project_exists(project_id, get_organization_id(project_id))
    if not api_key:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED, detail="No credentials provided"
        )
    principal = resolve_api_key_principal(api_key)
    if is_scoped_master(principal):
        for organization_id in principal.organization_ids:
            project = get_project_by_id(project_id, organization_id)
            if project:
                return project
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN, detail="You cannot access this project"
        )
    authorized = validate_api_key(api_key, project_id)
    return check_project_exists(project_id, authorized.organization_ids[0])
