"""Project API key service layer.

This module provides business logic for managing the API keys that reach a
project: legacy keys bound to the project and scoped keys granted to it.
New keys are always scoped read/write keys; master keys are organization
scoped and are created through /api/v1/api-keys.
"""

from uuid import UUID

from fastapi import HTTPException, status

from models.api_keys_models import ScopedKeyCreateRequest
from models.project_keys_models import (
    DeleteKeyRequest,
    ProjectKeyCreateRequest,
    ProjectKeyResponse,
    RegenerateKeyRequest,
)
from utilities.api_keys_utils import create_api_key, delete_api_key, regenerate_api_key
from utilities.project_keys_utils import (
    fetch_keys_reaching_project,
    fetch_project_keys_by_category,
    get_project_key_by_value,
)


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


def _find_key_reaching_project(project_id: UUID, key_id: UUID):
    """Return the key with this id if it reaches the project, else raise 404."""
    for key in fetch_keys_reaching_project(project_id, "all"):
        if key.id == key_id:
            return key
    raise HTTPException(
        status_code=status.HTTP_404_NOT_FOUND,
        detail="Key not found or doesn't reach this project.",
    )


# Create a new project key


async def create_project_key_service(
    project, key_data: ProjectKeyCreateRequest, actor_id: UUID
) -> ProjectKeyResponse:
    """Create a scoped read/write key granted only this project.

    Args:
        project: The project record (id, project_name, organization_id).
        key_data: Request containing the key type and optional name.
        actor_id: The superadmin creating the key.

    Returns:
        ProjectKeyResponse with the raw secret, shown only once.

    Raises:
        HTTPException: 400 for master keys.
    """
    if key_data.key_type == "master":
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Master keys are organization scoped; create them via /api/v1/api-keys.",
        )
    request = ScopedKeyCreateRequest(
        name=key_data.name or f"{project.project_name}-{key_data.key_type}",
        key_type=key_data.key_type,
        organization_id=project.organization_id,
        project_ids=[project.id],
    )
    secret, key = create_api_key(request, actor_id)
    return _response_from_key(project.id, secret, key)


# Fetch keys reaching the project by category or all keys


async def fetch_project_keys_by_category_service(project_id: UUID, key_category: str):
    """Retrieve legacy and scoped API keys reaching a project.

    Args:
        project_id: UUID of the project.
        key_category: Category of keys to fetch ('all', 'read', 'write', 'master').

    Returns:
        List of ProjectKeyResponse objects; empty when no key reaches the project.
    """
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
    ]


# Regenerate a legacy project key by providing the key value


async def regenerate_key_service(
    project_id: UUID, key_data: RegenerateKeyRequest, actor_id: UUID
) -> ProjectKeyResponse:
    """Regenerate a legacy project API key identified by its value or hash.

    Args:
        project_id: UUID of the project.
        key_data: Request containing the key value to regenerate.
        actor_id: The superadmin regenerating the key.

    Returns:
        ProjectKeyResponse with the new raw secret.

    Raises:
        HTTPException: If key not found.
    """
    existing_key = get_project_key_by_value(key_data.key_value, project_id)
    secret, key = regenerate_api_key(existing_key.id, actor_id)
    return _response_from_key(project_id, secret, key)


# Regenerate any key reaching the project by id


async def regenerate_key_by_id_service(
    project_id: UUID, key_id: UUID, actor_id: UUID
) -> ProjectKeyResponse:
    """Regenerate a legacy or scoped key that reaches the project.

    Args:
        project_id: UUID of the project.
        key_id: UUID of the key.
        actor_id: The superadmin regenerating the key.

    Returns:
        ProjectKeyResponse with the new raw secret.

    Raises:
        HTTPException: 404 if the key does not reach the project, 409 if revoked.
    """
    existing_key = _find_key_reaching_project(project_id, key_id)
    secret, key = regenerate_api_key(existing_key.id, actor_id)
    return _response_from_key(project_id, secret, key)


# Delete any key reaching the project by id


async def delete_key_by_id_service(project_id: UUID, key_id: UUID, actor_id: UUID):
    """Delete a legacy or scoped key that reaches the project.

    Args:
        project_id: UUID of the project.
        key_id: UUID of the key.
        actor_id: The superadmin deleting the key.

    Returns:
        Success message dictionary.

    Raises:
        HTTPException: 404 if the key does not reach the project.
    """
    existing_key = _find_key_reaching_project(project_id, key_id)
    delete_api_key(existing_key.id, actor_id)
    return {"message": "Key deleted successfully."}


# Delete legacy keys by category


async def delete_keys_by_category_service(project_id: UUID, key_category: str, actor_id: UUID):
    """Delete the legacy keys of a category bound to the project.

    Scoped keys are never deleted here: they may reach other projects and are
    managed through /api/v1/api-keys or deleted by id.

    Args:
        project_id: UUID of the project.
        key_category: Category of keys to delete.
        actor_id: The superadmin deleting the keys.

    Returns:
        Success message dictionary.
    """
    for key in fetch_project_keys_by_category(project_id, key_category):
        delete_api_key(key.id, actor_id)
    return {"message": "Keys deleted successfully."}


# Delete a legacy key by value


async def delete_key_by_value_service(project_id: UUID, key_data: DeleteKeyRequest, actor_id: UUID):
    """Delete a legacy project API key identified by its value or hash.

    Args:
        project_id: UUID of the project.
        key_data: Request containing the key value to delete.
        actor_id: The superadmin deleting the key.

    Returns:
        Success message dictionary.

    Raises:
        HTTPException: If key not found.
    """
    existing_key = get_project_key_by_value(key_data.key_value, project_id)
    delete_api_key(existing_key.id, actor_id)
    return {"message": "Key deleted successfully."}
