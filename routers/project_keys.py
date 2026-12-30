"""Project API key management endpoints.

This module provides API endpoints for creating, retrieving, regenerating,
and deleting the API keys that reach a project. Superadmin JWTs and
organization-scoped master keys may manage keys; other API keys and organization
admins are refused. Scoped master keys manage read/write keys of projects in their
granted organizations only.
"""

import uuid

from fastapi import APIRouter, Depends, Query

from dependencies import KeyManager, check_project_exists, verify_superadmin_or_scoped_master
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

router = APIRouter(
    dependencies=[Depends(verify_superadmin_or_scoped_master), Depends(check_project_exists)]
)
TAG = "Project Key Management"

# Create a new scoped project key


@router.post("/projects/{project_id}/keys", tags=[TAG], response_model=ProjectKeyResponse)
async def create_project_key(
    key_data: ProjectKeyCreateRequest,
    project=Depends(check_project_exists),
    manager: KeyManager = Depends(verify_superadmin_or_scoped_master),
):
    """Create a scoped read/write API key granted only this project.

    Args:
        key_data: Request containing the key type and optional name.
        project: The project, resolved from the path.
        manager: The superadmin or scoped master key creating the key.

    Returns:
        The created API key information, including the raw secret.
    """
    return await create_project_key_service(project, key_data, manager)


# Fetch keys reaching the project by category or all


@router.get("/projects/{project_id}/keys", tags=[TAG], response_model=list[ProjectKeyResponse])
async def fetch_project_keys_by_category(
    project_id: uuid.UUID,
    key_category: str | None = Query(None, enum=["read", "write", "master", "all"]),
    manager: KeyManager = Depends(verify_superadmin_or_scoped_master),
):
    """Retrieve legacy and scoped API keys reaching the project.

    Args:
        project_id: UUID of the project.
        key_category: Category of keys to fetch ('read', 'write', 'master', or 'all').
        manager: The superadmin or scoped master key listing the keys.

    Returns:
        List of API key information.
    """
    return await fetch_project_keys_by_category_service(project_id, key_category or "all", manager)


# Regenerate a legacy project key by providing the key value in the body


@router.put(
    "/projects/{project_id}/keys/regenerate",
    tags=[TAG],
    response_model=ProjectKeyResponse,
)
async def regenerate_project_key(
    project_id: uuid.UUID,
    key_data: RegenerateKeyRequest,
    manager: KeyManager = Depends(verify_superadmin_or_scoped_master),
):
    """Regenerate a legacy project API key identified by its value.

    Args:
        project_id: UUID of the project.
        key_data: Model containing the key value to regenerate.
        manager: The superadmin or scoped master key regenerating the key.

    Returns:
        The newly generated API key information.
    """
    return await regenerate_key_service(project_id, key_data, manager)


# Delete legacy keys by category (query parameter)


@router.delete("/projects/{project_id}/keys/delete_keys", tags=[TAG])
async def delete_keys_by_category(
    project_id: uuid.UUID,
    key_category: str = Query(..., enum=["read", "write", "master", "all"]),
    manager: KeyManager = Depends(verify_superadmin_or_scoped_master),
):
    """Delete the legacy project API keys of a specific category.

    Args:
        project_id: UUID of the project.
        key_category: Category of keys to delete.
        manager: The superadmin or scoped master key deleting the keys.

    Returns:
        Success message.
    """
    return await delete_keys_by_category_service(project_id, key_category, manager)


# Delete a legacy key by providing the key value in the body


@router.delete("/projects/{project_id}/keys/delete_key", tags=[TAG])
async def delete_key_by_value(
    project_id: uuid.UUID,
    key_data: DeleteKeyRequest,
    manager: KeyManager = Depends(verify_superadmin_or_scoped_master),
):
    """Delete a legacy project API key identified by its value.

    Args:
        project_id: UUID of the project.
        key_data: Model containing the key value to delete.
        manager: The superadmin or scoped master key deleting the key.

    Returns:
        Success message.
    """
    return await delete_key_by_value_service(project_id, key_data, manager)


# Regenerate any key reaching the project by id


@router.put(
    "/projects/{project_id}/keys/{key_id}/regenerate",
    tags=[TAG],
    response_model=ProjectKeyResponse,
)
async def regenerate_project_key_by_id(
    project_id: uuid.UUID,
    key_id: uuid.UUID,
    manager: KeyManager = Depends(verify_superadmin_or_scoped_master),
):
    """Regenerate a legacy or scoped key that reaches the project.

    Args:
        project_id: UUID of the project.
        key_id: UUID of the key.
        manager: The superadmin or scoped master key regenerating the key.

    Returns:
        The newly generated API key information.
    """
    return await regenerate_key_by_id_service(project_id, key_id, manager)


# Delete any key reaching the project by id


@router.delete("/projects/{project_id}/keys/{key_id}", tags=[TAG])
async def delete_project_key_by_id(
    project_id: uuid.UUID,
    key_id: uuid.UUID,
    manager: KeyManager = Depends(verify_superadmin_or_scoped_master),
):
    """Delete a legacy or scoped key that reaches the project.

    Args:
        project_id: UUID of the project.
        key_id: UUID of the key.
        manager: The superadmin or scoped master key deleting the key.

    Returns:
        Success message.
    """
    return await delete_key_by_id_service(project_id, key_id, manager)
