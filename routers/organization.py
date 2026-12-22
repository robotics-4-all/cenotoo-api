"""Organization management endpoints."""

import uuid
from typing import Any

from fastapi import APIRouter, Depends, HTTPException, status

from dependencies import (
    check_organization_exists,
    get_current_user_from_jwt,
    get_selected_organization_id,
    verify_superadmin,
)
from models.organization_models import (
    OrganizationCreateRequest,
    OrganizationResponse,
    OrganizationUpdateRequest,
)
from services.organization_service import (
    create_organization_service,
    delete_organization_service,
    get_all_organizations_service,
    get_organization_info_service,
    update_organization_service,
)

router = APIRouter()
TAG = "Organization Management"


@router.post(
    "/organizations",
    tags=[TAG],
    status_code=201,
    dependencies=[Depends(verify_superadmin)],
)
async def create_organization(data: OrganizationCreateRequest):
    """Create a new organization and its associated Cassandra keyspace."""
    return await create_organization_service(data)


@router.get(
    "/organizations",
    tags=[TAG],
    response_model=list[OrganizationResponse],
    dependencies=[Depends(verify_superadmin)],
)
async def list_organizations():
    """List all organizations."""
    return await get_all_organizations_service()


@router.get(
    "/organization",
    tags=[TAG],
    response_model=OrganizationResponse,
)
async def get_organization_info(organization_id: uuid.UUID = Depends(get_selected_organization_id)):
    """Retrieve the user's organization. Superadmins may select another one."""
    organization = check_organization_exists(organization_id)
    return await get_organization_info_service(organization)


@router.put("/organization", tags=[TAG], dependencies=[Depends(verify_superadmin)])
async def update_organization(
    data: OrganizationUpdateRequest,
    organization_id: uuid.UUID = Depends(get_selected_organization_id),
):
    """Update the selected organization. Requires superadmin privileges."""
    return await update_organization_service(organization_id, data)


@router.delete(
    "/organization",
    tags=[TAG],
    dependencies=[Depends(verify_superadmin)],
)
async def delete_organization(
    organization_id: uuid.UUID = Depends(get_selected_organization_id),
    current_user: Any = Depends(get_current_user_from_jwt),
):
    """Delete the selected organization and its Cassandra keyspace.

    Raises:
        HTTPException: 409 if the organization is the caller's own, which would orphan them.
    """
    if organization_id == current_user.organization_id:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="You cannot delete your own organization.",
        )
    organization = check_organization_exists(organization_id)
    return await delete_organization_service(organization)
