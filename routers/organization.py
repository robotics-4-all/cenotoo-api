"""Organization management endpoints."""

from typing import Any

from fastapi import APIRouter, Depends, HTTPException, status

from dependencies import (
    check_organization_exists,
    get_current_user_from_jwt,
    get_organization_id,
    verify_superadmin,
    verify_user_belongs_to_organization,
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
    dependencies=[Depends(verify_user_belongs_to_organization)],
)
async def get_organization_info():
    """Retrieve information for the current organization."""
    organization = check_organization_exists(get_organization_id())
    return await get_organization_info_service(organization)


@router.put("/organization", tags=[TAG])
async def update_organization(data: OrganizationUpdateRequest):
    """Update the current organization."""
    organization_id = get_organization_id()
    return await update_organization_service(organization_id, data)


@router.delete(
    "/organization",
    tags=[TAG],
    dependencies=[Depends(verify_superadmin)],
)
async def delete_organization(
    current_user: Any = Depends(get_current_user_from_jwt),
):
    """Delete the current organization and its Cassandra keyspace.

    Raises:
        HTTPException: 409 if the organization is the caller's own, which would orphan them.
    """
    organization_id = get_organization_id()
    if organization_id == current_user.organization_id:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="You cannot delete your own organization.",
        )
    organization = check_organization_exists(organization_id)
    return await delete_organization_service(organization)
