"""FastAPI dependency injection functions.

This module provides dependency functions for authentication, authorization,
and validation of organizations, projects, and collections across the API.
"""

import logging
import re
import uuid
from dataclasses import dataclass, field
from datetime import timedelta
from typing import Any, Literal

import numpy as np
import pandas as pd
from fastapi import Depends, HTTPException, status
from fastapi.security import APIKeyHeader, HTTPAuthorizationCredentials, OAuth2PasswordBearer

from config import settings
from services.auth_service import verify_jwt_token
from utilities.organization_utils import get_organization_by_id
from utilities.postgres_connector import pg_execute, pg_fetchone
from utilities.project_keys_utils import hash_api_key
from utilities.project_utils import get_project_by_id
from utilities.user_utils import get_user_by_username

oauth2_scheme = OAuth2PasswordBearer(tokenUrl="/api/v1/token", auto_error=False)
header_scheme = APIKeyHeader(name="X-API-Key", auto_error=False)


def get_organization_id() -> uuid.UUID:
    """Return the configured organization ID."""
    return uuid.UUID(settings.organization_id)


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


def verify_user_belongs_to_organization(
    current_user=Depends(get_current_user_from_jwt),
    organization_id: uuid.UUID | None = None,
):
    """Verify user belongs to the organization or is a superadmin.

    Args:
        current_user: The current authenticated user.
        organization_id: Optional org ID (used by FastAPI DI).

    Returns:
        The current user if authorized.

    Raises:
        HTTPException: If user doesn't have access to the organization.
    """
    del organization_id
    if current_user.role != "superadmin" and current_user.organization_id != get_organization_id():
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="You don't have access to this organization.",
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
        return verify_user_belongs_to_organization(get_current_user_from_jwt(jwt_token))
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
        return verify_user_belongs_to_organization(get_current_user_from_jwt(jwt_token))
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
        return verify_user_belongs_to_organization(get_current_user_from_jwt(jwt_token))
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


def contains_special_characters(
    s, allow_spaces=True, allow_underscores=True, allow_special_chars=True
):
    """Check if a string contains special characters based on rules.

    Args:
        s: String to validate.
        allow_spaces: Whether to allow spaces.
        allow_underscores: Whether to allow underscores.
        allow_special_chars: Whether to allow special characters (except $).

    Returns:
        True if invalid characters are found, False otherwise.
    """
    if s.strip() == "":
        return True

    # Check if dollar sign is present (reserved for flattening)
    if "$" in s:
        return True

    # If allowing special characters, only check for dollar sign
    if allow_special_chars:
        return False

    # Legacy validation (letters, numbers, underscores, spaces only)
    pattern = (
        (r"[^a-zA-Z0-9_ ]" if allow_spaces else r"[^a-zA-Z0-9_]")
        if allow_underscores
        else r"[^a-zA-Z0-9]"
    )
    # Search for the pattern in the string
    return bool(re.search(pattern, s))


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
        HTTPException: 401 if no valid credentials are provided; 403 if a JWT
            user does not belong to the organization.
    """
    if jwt_token:
        user = verify_user_belongs_to_organization(get_current_user_from_jwt(jwt_token))
        return ProjectCaller(user=user)
    if api_key:
        return ProjectCaller(principal=resolve_api_key_principal(api_key))
    raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="No credentials provided")


def verify_admin_or_master_key(
    caller: ProjectCaller = Depends(get_project_caller),
) -> ProjectCaller:
    """Allow JWT callers (unchanged) and scoped master keys to manage projects.

    Args:
        caller: The authenticated caller.

    Returns:
        The caller if it may create, update or delete projects.

    Raises:
        HTTPException: 403 for legacy keys and read/write keys.
    """
    if caller.principal is not None and not is_scoped_master(caller.principal):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Only organization-scoped master keys can manage projects",
        )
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


def get_project_for_caller(
    project_id: uuid.UUID,
    jwt_token: str | None = Depends(oauth2_scheme),
    api_key: str | None = Depends(header_scheme),
):
    """Load a project the caller may access, by JWT or API key.

    JWT callers act on the deployment organization (unchanged). Scoped master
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
            does not reach the project; 403 for a master key whose organizations
            do not own the project; 404 if the project does not exist.
    """
    if jwt_token:
        verify_user_belongs_to_organization(get_current_user_from_jwt(jwt_token))
        return check_project_exists(project_id, get_organization_id())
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


def generate_filter_condition(prop_name, operator, prop_value):
    """Generate a filter condition string for database queries.

    Args:
        prop_name: Property name to filter on.
        operator: Comparison operator (eq, ne, lt, gt, in, contains, etc.).
        prop_value: Value or list of values to compare.

    Returns:
        Filter condition string for query.
    """
    if operator == "eq":
        if isinstance(prop_value, (int, float)):
            return f'"{prop_name}" = {prop_value}'
        return f"\"{prop_name}\" = '{prop_value}'"
    if operator == "ne":
        if isinstance(prop_value, (int, float)):
            return f'"{prop_name}" != {prop_value}'
        return f"\"{prop_name}\" != '{prop_value}'"
    if operator in ("lt", "less"):
        if isinstance(prop_value, (int, float)):
            return f'"{prop_name}" < {prop_value}'
        return f"\"{prop_name}\" < '{prop_value}'"
    if operator in ("lte", "le"):
        if isinstance(prop_value, (int, float)):
            return f'"{prop_name}" <= {prop_value}'
        return f"\"{prop_name}\" <= '{prop_value}'"
    if operator in ("gt", "greater"):
        if isinstance(prop_value, (int, float)):
            return f'"{prop_name}" > {prop_value}'
        return f"\"{prop_name}\" > '{prop_value}'"
    if operator in ("gte", "ge"):
        if isinstance(prop_value, (int, float)):
            return f'"{prop_name}" >= {prop_value}'
        return f"\"{prop_name}\" >= '{prop_value}'"
    if operator == "in":
        if all(isinstance(v, (int, float)) for v in prop_value):
            values = ", ".join([str(v) for v in prop_value])
        else:
            values = ", ".join([f"'{v}'" for v in prop_value])
        return f'"{prop_name}" IN ({values})'
    if operator == "contains":
        return f"\"{prop_name}\" CONTAINS '{prop_value}'"
    if operator == "not_contains":
        return f"\"{prop_name}\" NOT CONTAINS '{prop_value}'"
    return ""


def get_interval_start(timestamp, reference_time, interval_unit, interval_value=1):
    """Calculate the start of an interval aligned to a reference time.

    Args:
        timestamp: The timestamp to align.
        reference_time: The reference point for interval alignment.
        interval_unit: Unit of interval (minutes, hours, days, weeks, months).
        interval_value: Number of units per interval.

    Returns:
        The aligned interval start timestamp.

    Raises:
        ValueError: If interval_unit is not supported.
    """
    if interval_unit.lower() in ["minutes", "minute"]:
        # Align to the start of the minute interval from the reference point
        total_minutes_since_reference = int((timestamp - reference_time).total_seconds() // 60)
        interval_start_minutes = (total_minutes_since_reference // interval_value) * interval_value
        interval_start = reference_time + timedelta(minutes=interval_start_minutes)
        return interval_start.replace(second=0, microsecond=0)

    if interval_unit.lower() in ["hours", "hour"]:
        # Align to the start of the hour interval from the reference point
        total_hours_since_reference = int((timestamp - reference_time).total_seconds() // 3600)
        interval_start_hours = (total_hours_since_reference // interval_value) * interval_value
        interval_start = reference_time + timedelta(hours=interval_start_hours)
        return interval_start.replace(minute=0, second=0, microsecond=0)

    if interval_unit.lower() in ["day", "days"]:
        # Align to the start of the day interval, using the reference time
        start_date = reference_time.replace(hour=0, minute=0, second=0, microsecond=0)
        days_offset = (timestamp - start_date).days % interval_value
        interval_start = start_date + timedelta(days=(timestamp - start_date).days - days_offset)
        return interval_start

    if interval_unit.lower() in ["weeks", "week"]:
        # Align to the start of the week interval, starting from the reference
        # week (align to Monday)
        start_of_week = reference_time - timedelta(days=reference_time.weekday())
        weeks_since_reference = (timestamp - start_of_week).days // 7
        interval_start_week = (weeks_since_reference // interval_value) * interval_value
        interval_start = start_of_week + timedelta(weeks=interval_start_week)
        return interval_start.replace(hour=0, minute=0, second=0, microsecond=0)

    if interval_unit.lower() in ["month", "months"]:
        # Calculate the "interval_value" month start from the reference time
        month_offset = (
            (timestamp.year - reference_time.year) * 12 + timestamp.month - reference_time.month
        ) % interval_value
        new_month = timestamp.month - month_offset
        if new_month <= 0:
            new_month += 12
            return timestamp.replace(
                year=timestamp.year - 1,
                month=new_month,
                day=1,
                hour=0,
                minute=0,
                second=0,
                microsecond=0,
            )
        return timestamp.replace(month=new_month, day=1, hour=0, minute=0, second=0, microsecond=0)

    raise ValueError(f"Unsupported interval unit: {interval_unit}")


# Modify the aggregate_data function to support intervals consistently
# aligned with reference time


def aggregate_data(data, interval_value, interval_unit, stat, attribute, group_by):
    """Aggregate time-series data into intervals with statistics.

    Args:
        data: List of data points to aggregate.
        interval_value: Number of interval units.
        interval_unit: Unit of time for intervals.
        stat: Statistical function to apply (mean, sum, min, max, count).
        attribute: Attribute name to aggregate.
        group_by: Optional attribute to group by.

    Returns:
        Aggregated data with interval timestamps and statistics.
    """
    df = pd.DataFrame(data)
    df["timestamp"] = pd.to_datetime(df["timestamp"])

    # Convert DECIMAL values to float for pandas processing
    if attribute in df.columns:
        df[attribute] = pd.to_numeric(df[attribute], errors="coerce")

    # If group_by is not in the DataFrame, raise an error
    if group_by not in df.columns:
        raise KeyError(f"The column '{group_by}' does not exist in the data.")

    # Find the earliest timestamp to use as a reference point for interval
    # calculation
    reference_time = df["timestamp"].min()

    # Calculate the interval start times consistently using the reference time
    df["interval_start"] = df.apply(
        lambda row: get_interval_start(
            row["timestamp"], reference_time, interval_unit, interval_value
        ),
        axis=1,
    )

    # Check if 'interval_start' was successfully added
    if "interval_start" not in df.columns:
        raise KeyError("The 'interval_start' column could not be created.")
    if stat == "avg":
        grouped = df.groupby([group_by, "interval_start"]).agg({attribute: "mean"}).reset_index()
    elif stat == "max":
        grouped = df.groupby([group_by, "interval_start"]).agg({attribute: "max"}).reset_index()
    elif stat == "min":
        grouped = df.groupby([group_by, "interval_start"]).agg({attribute: "min"}).reset_index()
    elif stat == "sum":
        grouped = df.groupby([group_by, "interval_start"]).agg({attribute: "sum"}).reset_index()
    elif stat == "count":
        grouped = df.groupby([group_by, "interval_start"]).agg({attribute: "count"}).reset_index()
    elif stat == "distinct":
        # For distinct operations, we shouldn't reach this point as they're handled separately
        # But if we do, just return the distinct values per group and interval
        grouped = df.groupby([group_by, "interval_start"])[attribute].nunique().reset_index()
        grouped.rename(columns={attribute: f"distinct_{attribute}"}, inplace=True)
        return grouped.to_dict(orient="records")
    else:
        raise ValueError(f"Unsupported statistical operation: {stat}")

    grouped.rename(columns={attribute: f"{stat}_{attribute}"}, inplace=True)

    # Round the values to 3 decimal places
    grouped[f"{stat}_{attribute}"] = grouped[f"{stat}_{attribute}"].round(3)

    # Replace NaN and infinite values with None for JSON serialization
    grouped = grouped.replace([float("inf"), float("-inf"), np.inf, -np.inf, np.nan, pd.NA], None)
    return grouped.to_dict(orient="records")
