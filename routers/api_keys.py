"""Scoped API key management endpoints.

This module provides /api-keys endpoints for creating, listing, editing,
granting, regenerating, revoking, deleting and converting API keys. Superadmin
JWTs and organization-scoped master keys manage read/write keys; organization
grants, conversion and the audit log stay superadmin-only.
"""

import uuid

from fastapi import APIRouter, Depends, HTTPException, Query, Response, status

from dependencies import KeyManager, verify_superadmin_or_scoped_master
from models.api_keys_models import (
    ApiKeyConvertRequest,
    ApiKeyCreated,
    ApiKeyCreateRequest,
    ApiKeyOrganizationsRequest,
    ApiKeyOut,
    ApiKeyProjectsRequest,
    ApiKeyUpdateRequest,
    AuditEntry,
    KeyStatusFilter,
    KeyType,
)
from utilities.api_keys_utils import (
    add_key_organization,
    add_key_project,
    convert_api_key,
    create_api_key,
    delete_api_key,
    get_api_key,
    list_api_keys,
    list_key_audit,
    regenerate_api_key,
    remove_key_organization,
    remove_key_project,
    revoke_api_key,
    set_key_organizations,
    set_key_projects,
    update_api_key,
)

router = APIRouter()
TAG = "API Key Management"


def require_superadmin(
    manager: KeyManager = Depends(verify_superadmin_or_scoped_master),
) -> KeyManager:
    """Allow only superadmin JWTs; every API key caller is refused with 403."""
    if not manager.is_superadmin:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Only superadmins can perform this action",
        )
    return manager


@router.get("/api-keys", tags=[TAG], response_model=list[ApiKeyOut])
def list_keys(
    organization_id: uuid.UUID | None = None,
    key_type: KeyType | None = None,
    key_status: KeyStatusFilter = Query("all", alias="status"),
    include_legacy: bool = True,
    manager: KeyManager = Depends(verify_superadmin_or_scoped_master),
):
    """List API keys, newest first.

    Args:
        organization_id: Only keys reaching this organization.
        key_type: Only keys of this type.
        key_status: active, revoked, expired or all.
        include_legacy: Include legacy project-bound keys.
        manager: The calling superadmin or scoped master key.
    """
    return list_api_keys(
        organization_id=organization_id,
        key_type=key_type,
        key_status=key_status,
        include_legacy=include_legacy,
        manager=manager,
    )


@router.post(
    "/api-keys",
    tags=[TAG],
    response_model=ApiKeyCreated,
    status_code=status.HTTP_201_CREATED,
)
def create_key(
    key_data: ApiKeyCreateRequest,
    manager: KeyManager = Depends(verify_superadmin_or_scoped_master),
):
    """Create a scoped key. The raw secret is returned only in this response."""
    secret, key = create_api_key(key_data, manager)
    return {**key, "api_key": secret}


@router.get("/api-keys/{key_id}", tags=[TAG], response_model=ApiKeyOut)
def get_key(key_id: uuid.UUID, manager: KeyManager = Depends(verify_superadmin_or_scoped_master)):
    """Return one API key."""
    return get_api_key(key_id, manager)


@router.patch("/api-keys/{key_id}", tags=[TAG], response_model=ApiKeyOut)
def update_key(
    key_id: uuid.UUID,
    key_data: ApiKeyUpdateRequest,
    manager: KeyManager = Depends(verify_superadmin_or_scoped_master),
):
    """Rename a key or set/clear its expiry."""
    return update_api_key(key_id, key_data.model_dump(exclude_unset=True), manager)


@router.put("/api-keys/{key_id}/organizations", tags=[TAG], response_model=ApiKeyOut)
def set_organizations(
    key_id: uuid.UUID,
    grants: ApiKeyOrganizationsRequest,
    manager: KeyManager = Depends(require_superadmin),
):
    """Replace the organization grants of a master key."""
    return set_key_organizations(key_id, grants.organization_ids, manager)


@router.post("/api-keys/{key_id}/organizations/{org_id}", tags=[TAG], response_model=ApiKeyOut)
def add_organization(
    key_id: uuid.UUID, org_id: uuid.UUID, manager: KeyManager = Depends(require_superadmin)
):
    """Grant one organization to a master key."""
    return add_key_organization(key_id, org_id, manager)


@router.delete("/api-keys/{key_id}/organizations/{org_id}", tags=[TAG], response_model=ApiKeyOut)
def remove_organization(
    key_id: uuid.UUID, org_id: uuid.UUID, manager: KeyManager = Depends(require_superadmin)
):
    """Remove one organization grant from a master key."""
    return remove_key_organization(key_id, org_id, manager)


@router.put("/api-keys/{key_id}/projects", tags=[TAG], response_model=ApiKeyOut)
def set_projects(
    key_id: uuid.UUID,
    grants: ApiKeyProjectsRequest,
    manager: KeyManager = Depends(verify_superadmin_or_scoped_master),
):
    """Replace the project grants of a read/write key."""
    return set_key_projects(key_id, grants.project_ids, manager)


@router.post("/api-keys/{key_id}/projects/{project_id}", tags=[TAG], response_model=ApiKeyOut)
def add_project(
    key_id: uuid.UUID,
    project_id: uuid.UUID,
    manager: KeyManager = Depends(verify_superadmin_or_scoped_master),
):
    """Grant one project to a read/write key."""
    return add_key_project(key_id, project_id, manager)


@router.delete("/api-keys/{key_id}/projects/{project_id}", tags=[TAG], response_model=ApiKeyOut)
def remove_project(
    key_id: uuid.UUID,
    project_id: uuid.UUID,
    manager: KeyManager = Depends(verify_superadmin_or_scoped_master),
):
    """Remove one project grant from a read/write key."""
    return remove_key_project(key_id, project_id, manager)


@router.post("/api-keys/{key_id}/regenerate", tags=[TAG], response_model=ApiKeyCreated)
def regenerate_key(
    key_id: uuid.UUID, manager: KeyManager = Depends(verify_superadmin_or_scoped_master)
):
    """Issue a new secret for a key, keeping its id and grants."""
    secret, key = regenerate_api_key(key_id, manager)
    return {**key, "api_key": secret}


@router.post("/api-keys/{key_id}/revoke", tags=[TAG], response_model=ApiKeyOut)
def revoke_key(
    key_id: uuid.UUID, manager: KeyManager = Depends(verify_superadmin_or_scoped_master)
):
    """Revoke a key."""
    return revoke_api_key(key_id, manager)


@router.delete(
    "/api-keys/{key_id}",
    tags=[TAG],
    status_code=status.HTTP_204_NO_CONTENT,
    response_class=Response,
)
def delete_key(
    key_id: uuid.UUID, manager: KeyManager = Depends(verify_superadmin_or_scoped_master)
):
    """Hard-delete a key."""
    delete_api_key(key_id, manager)
    return Response(status_code=status.HTTP_204_NO_CONTENT)


@router.post("/api-keys/{key_id}/convert", tags=[TAG], response_model=ApiKeyOut)
def convert_key(
    key_id: uuid.UUID,
    key_data: ApiKeyConvertRequest | None = None,
    manager: KeyManager = Depends(require_superadmin),
):
    """Convert a legacy read/write key into a scoped key with the same secret."""
    name = key_data.name if key_data else None
    return convert_api_key(key_id, name, manager)


@router.get("/api-keys/{key_id}/audit", tags=[TAG], response_model=list[AuditEntry])
def list_audit(key_id: uuid.UUID, _: KeyManager = Depends(require_superadmin)):
    """List a key's audit entries, newest first."""
    return list_key_audit(key_id)
