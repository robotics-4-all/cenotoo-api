"""Project API key management endpoints.

This module provides API endpoints for creating, retrieving, regenerating,
and deleting the API keys that reach a project. Only superadmin JWTs may
manage keys; API keys and organization admins are refused.
"""

import uuid

from fastapi import APIRouter, Depends, Query

from dependencies import check_project_exists, verify_superadmin
from models.project_keys_models import (
    DeleteKeyRequest,
    ProjectKeyCreateRequest,
    ProjectKeyResponse,
    RegenerateKeyRequest,
)
from services.project_keys_service import (
    create_project_key_service,
    delete_key_by_id_service,
    delete_key_by_value_service,
    delete_keys_by_category_service,
    fetch_project_keys_by_category_service,
    regenerate_key_by_id_service,
    regenerate_key_service,
)

router = APIRouter(dependencies=[Depends(verify_superadmin), Depends(check_project_exists)])
TAG = "Project Key Management"

# Create a new scoped project key


@router.post("/projects/{project_id}/keys", tags=[TAG], response_model=ProjectKeyResponse)
async def create_project_key(
    key_data: ProjectKeyCreateRequest,
    project=Depends(check_project_exists),
    current_user=Depends(verify_superadmin),
):
    """Create a scoped read/write API key granted only this project.

    Args:
        key_data: Request containing the key type and optional name.
        project: The project, resolved from the path.
        current_user: The superadmin creating the key.

    Returns:
        The created API key information, including the raw secret.
    """
    return await create_project_key_service(project, key_data, current_user.id)


# Fetch keys reaching the project by category or all


@router.get("/projects/{project_id}/keys", tags=[TAG], response_model=list[ProjectKeyResponse])
async def fetch_project_keys_by_category(
    project_id: uuid.UUID,
    key_category: str | None = Query(None, enum=["read", "write", "master", "all"]),
):
    """Retrieve legacy and scoped API keys reaching the project.

    Args:
        project_id: UUID of the project.
        key_category: Category of keys to fetch ('read', 'write', 'master', or 'all').

    Returns:
        List of API key information.
    """
    return await fetch_project_keys_by_category_service(project_id, key_category or "all")


# Regenerate a legacy project key by providing the key value in the body


@router.put(
    "/projects/{project_id}/keys/regenerate",
    tags=[TAG],
    response_model=ProjectKeyResponse,
)
async def regenerate_project_key(
    project_id: uuid.UUID,
    key_data: RegenerateKeyRequest,
    current_user=Depends(verify_superadmin),
):
    """Regenerate a legacy project API key identified by its value.

    Args:
        project_id: UUID of the project.
        key_data: Model containing the key value to regenerate.
        current_user: The superadmin regenerating the key.

    Returns:
        The newly generated API key information.
    """
    return await regenerate_key_service(project_id, key_data, current_user.id)


# Delete legacy keys by category (query parameter)


@router.delete("/projects/{project_id}/keys/delete_keys", tags=[TAG])
async def delete_keys_by_category(
    project_id: uuid.UUID,
    key_category: str = Query(..., enum=["read", "write", "master", "all"]),
    current_user=Depends(verify_superadmin),
):
    """Delete the legacy project API keys of a specific category.

    Args:
        project_id: UUID of the project.
        key_category: Category of keys to delete.
        current_user: The superadmin deleting the keys.

    Returns:
        Success message.
    """
    return await delete_keys_by_category_service(project_id, key_category, current_user.id)


# Delete a legacy key by providing the key value in the body


@router.delete("/projects/{project_id}/keys/delete_key", tags=[TAG])
async def delete_key_by_value(
    project_id: uuid.UUID,
    key_data: DeleteKeyRequest,
    current_user=Depends(verify_superadmin),
):
    """Delete a legacy project API key identified by its value.

    Args:
        project_id: UUID of the project.
        key_data: Model containing the key value to delete.
        current_user: The superadmin deleting the key.

    Returns:
        Success message.
    """
    return await delete_key_by_value_service(project_id, key_data, current_user.id)


# Regenerate any key reaching the project by id


@router.put(
    "/projects/{project_id}/keys/{key_id}/regenerate",
    tags=[TAG],
    response_model=ProjectKeyResponse,
)
async def regenerate_project_key_by_id(
    project_id: uuid.UUID,
    key_id: uuid.UUID,
    current_user=Depends(verify_superadmin),
):
    """Regenerate a legacy or scoped key that reaches the project.

    Args:
        project_id: UUID of the project.
        key_id: UUID of the key.
        current_user: The superadmin regenerating the key.

    Returns:
        The newly generated API key information.
    """
    return await regenerate_key_by_id_service(project_id, key_id, current_user.id)


# Delete any key reaching the project by id


@router.delete("/projects/{project_id}/keys/{key_id}", tags=[TAG])
async def delete_project_key_by_id(
    project_id: uuid.UUID,
    key_id: uuid.UUID,
    current_user=Depends(verify_superadmin),
):
    """Delete a legacy or scoped key that reaches the project.

    Args:
        project_id: UUID of the project.
        key_id: UUID of the key.
        current_user: The superadmin deleting the key.

    Returns:
        Success message.
    """
    return await delete_key_by_id_service(project_id, key_id, current_user.id)
