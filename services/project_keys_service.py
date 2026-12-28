"""Project API key service layer.

This module provides business logic for managing the API keys that reach a
project: legacy keys bound to the project and scoped keys granted to it.
New keys are always scoped read/write keys; master keys are organization
scoped and are created through /api/v1/api-keys.
"""

from uuid import UUID

from fastapi import HTTPException, status

from dependencies import KeyManager
from models.api_keys_models import ScopedKeyCreateRequest
from models.project_keys_models import (
    DeleteKeyRequest,
    ProjectKeyCreateRequest,
    ProjectKeyResponse,
    RegenerateKeyRequest,
)
from utilities.api_keys_utils import create_api_key, delete_api_key, regenerate_api_key
from utilities.project_keys_utils import (
    MANAGED_KEY_TYPES,
    create_managed_project_key,
    delete_managed_key,
    fetch_keys_reaching_project,
    fetch_project_keys_by_category,
    get_project_key_by_value,
    get_project_organization_id,
    regenerate_managed_key,
)

KEY_NOT_FOUND_DETAIL = "Key not found or doesn't reach this project."


def _response_from_key(project_id: UUID, secret: str, key: dict) -> ProjectKeyResponse:
    """Build a response for a key dict returned by utilities.api_keys_utils."""
    return ProjectKeyResponse(
        api_key=secret,
        project_id=project_id,
        key_type=key["key_type"],
        created_at=key["created_at"].isoformat(),
        id=key["id"],
        name=key["name"],
        scope=key["scope"],
        status=key["status"],
    )


def _is_scoped_manager(manager: KeyManager) -> bool:
    """Return True when the caller is limited to some organizations."""
    return manager.allowed_org_ids is not None


def _require_project_in_scope(organization_id: UUID | None, manager: KeyManager) -> None:
    """Raise 404 unless a scoped caller is granted the project's organization."""
    if not _is_scoped_manager(manager):
        return
    if organization_id is None or organization_id not in manager.allowed_org_ids:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Project not found")


def _require_project_id_in_scope(project_id: UUID, manager: KeyManager) -> None:
    """Resolve the project's organization and apply _require_project_in_scope."""
    if _is_scoped_manager(manager):
        _require_project_in_scope(get_project_organization_id(project_id), manager)


def _visible_to(manager: KeyManager, key) -> bool:
    """Scoped callers never see or touch master keys."""
    return not _is_scoped_manager(manager) or key.key_type in MANAGED_KEY_TYPES


def _require_visible(manager: KeyManager, key, detail: str):
    """Return the key, or raise 404 if the caller may not touch it."""
    if not _visible_to(manager, key):
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=detail)
    return key


def _find_key_reaching_project(project_id: UUID, key_id: UUID, manager: KeyManager):
    """Return the key with this id if it reaches the project and is visible, else 404."""
    for key in fetch_keys_reaching_project(project_id, "all"):
        if key.id == key_id:
            return _require_visible(manager, key, KEY_NOT_FOUND_DETAIL)
    raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=KEY_NOT_FOUND_DETAIL)


def _regenerate(key_id: UUID, manager: KeyManager):
    """Regenerate through the helper matching the caller."""
    if _is_scoped_manager(manager):
        return regenerate_managed_key(key_id, manager.actor_user_id, manager.actor_key_id)
    return regenerate_api_key(key_id, manager.actor_user_id)


def _delete(key_id: UUID, manager: KeyManager) -> None:
    """Delete through the helper matching the caller."""
    if _is_scoped_manager(manager):
        delete_managed_key(key_id, manager.actor_user_id, manager.actor_key_id)
    else:
        delete_api_key(key_id, manager.actor_user_id)


# Create a new project key


async def create_project_key_service(
    project, key_data: ProjectKeyCreateRequest, manager: KeyManager
) -> ProjectKeyResponse:
    """Create a scoped read/write key granted only this project.

    Args:
        project: The project record (id, project_name, organization_id).
        key_data: Request containing the key type and optional name.
        manager: The superadmin or scoped master key creating the key.

    Returns:
        ProjectKeyResponse with the raw secret, shown only once.

    Raises:
        HTTPException: 400 for master keys, 404 if the project is out of scope.
    """
    if key_data.key_type == "master":
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Master keys are organization scoped; create them via /api/v1/api-keys.",
        )
    _require_project_in_scope(project.organization_id, manager)
    name = key_data.name or f"{project.project_name}-{key_data.key_type}"
    if _is_scoped_manager(manager):
        secret, key = create_managed_project_key(
            name,
            key_data.key_type,
            project.organization_id,
            project.id,
            manager.actor_user_id,
            manager.actor_key_id,
        )
        return _response_from_key(project.id, secret, key)
    request = ScopedKeyCreateRequest(
        name=name,
        key_type=key_data.key_type,
        organization_id=project.organization_id,
        project_ids=[project.id],
    )
    secret, key = create_api_key(request, manager.actor_user_id)
    return _response_from_key(project.id, secret, key)


# Fetch keys reaching the project by category or all keys


async def fetch_project_keys_by_category_service(
    project_id: UUID, key_category: str, manager: KeyManager
):
    """Retrieve legacy and scoped API keys reaching a project.

    Scoped master callers never see master keys.

    Args:
        project_id: UUID of the project.
        key_category: Category of keys to fetch ('all', 'read', 'write', 'master').
        manager: The superadmin or scoped master key listing the keys.

    Returns:
        List of ProjectKeyResponse objects; empty when no key reaches the project.

    Raises:
        HTTPException: 404 if the project is out of scope.
    """
    _require_project_id_in_scope(project_id, manager)
    return [
        ProjectKeyResponse(
            api_key=key.api_key,
            project_id=project_id,
            key_type=key.key_type,
            created_at=key.created_at.isoformat(),
            id=key.id,
            name=key.name,
            scope=key.scope,
            status=key.status,
        )
        for key in fetch_keys_reaching_project(project_id, key_category)
        if _visible_to(manager, key)
    ]


# Regenerate a legacy project key by providing the key value


async def regenerate_key_service(
    project_id: UUID, key_data: RegenerateKeyRequest, manager: KeyManager
) -> ProjectKeyResponse:
    """Regenerate a project API key identified by its value or hash.

    Args:
        project_id: UUID of the project.
        key_data: Request containing the key value to regenerate.
        manager: The superadmin or scoped master key regenerating the key.

    Returns:
        ProjectKeyResponse with the new raw secret.

    Raises:
        HTTPException: 404 if the key is not found, is a master key for a scoped
            caller, or the project is out of scope.
    """
    _require_project_id_in_scope(project_id, manager)
    existing_key = _require_visible(
        manager, get_project_key_by_value(key_data.key_value, project_id), "Key not found"
    )
    secret, key = _regenerate(existing_key.id, manager)
    return _response_from_key(project_id, secret, key)


# Regenerate any key reaching the project by id


async def regenerate_key_by_id_service(
    project_id: UUID, key_id: UUID, manager: KeyManager
) -> ProjectKeyResponse:
    """Regenerate a legacy or scoped key that reaches the project.

    Args:
        project_id: UUID of the project.
        key_id: UUID of the key.
        manager: The superadmin or scoped master key regenerating the key.

    Returns:
        ProjectKeyResponse with the new raw secret.

    Raises:
        HTTPException: 404 if the key does not reach the project, 409 if revoked.
    """
    _require_project_id_in_scope(project_id, manager)
    existing_key = _find_key_reaching_project(project_id, key_id, manager)
    secret, key = _regenerate(existing_key.id, manager)
    return _response_from_key(project_id, secret, key)


# Delete any key reaching the project by id


async def delete_key_by_id_service(project_id: UUID, key_id: UUID, manager: KeyManager):
    """Delete a legacy or scoped key that reaches the project.

    Args:
        project_id: UUID of the project.
        key_id: UUID of the key.
        manager: The superadmin or scoped master key deleting the key.

    Returns:
        Success message dictionary.

    Raises:
        HTTPException: 404 if the key does not reach the project.
    """
    _require_project_id_in_scope(project_id, manager)
    existing_key = _find_key_reaching_project(project_id, key_id, manager)
    _delete(existing_key.id, manager)
    return {"message": "Key deleted successfully."}


# Delete legacy keys by category


async def delete_keys_by_category_service(project_id: UUID, key_category: str, manager: KeyManager):
    """Delete the legacy keys of a category bound to the project.

    Scoped keys are never deleted here: they may reach other projects and are
    managed through /api/v1/api-keys or deleted by id. Scoped master callers
    may not delete master keys; for them 'all' deletes only read/write keys.

    Args:
        project_id: UUID of the project.
        key_category: Category of keys to delete.
        manager: The superadmin or scoped master key deleting the keys.

    Returns:
        Success message dictionary.

    Raises:
        HTTPException: 403 for category 'master' from a scoped caller, 404 if the
            project is out of scope.
    """
    _require_project_id_in_scope(project_id, manager)
    if _is_scoped_manager(manager) and key_category == "master":
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Master keys can only manage read/write keys",
        )
    for key in fetch_project_keys_by_category(project_id, key_category):
        if _visible_to(manager, key):
            _delete(key.id, manager)
    return {"message": "Keys deleted successfully."}


# Delete a legacy key by value


async def delete_key_by_value_service(
    project_id: UUID, key_data: DeleteKeyRequest, manager: KeyManager
):
    """Delete a project API key identified by its value or hash.

    Args:
        project_id: UUID of the project.
        key_data: Request containing the key value to delete.
        manager: The superadmin or scoped master key deleting the key.

    Returns:
        Success message dictionary.

    Raises:
        HTTPException: 404 if the key is not found, is a master key for a scoped
            caller, or the project is out of scope.
    """
    _require_project_id_in_scope(project_id, manager)
    existing_key = _require_visible(
        manager, get_project_key_by_value(key_data.key_value, project_id), "Key not found"
    )
    _delete(existing_key.id, manager)
    return {"message": "Key deleted successfully."}
