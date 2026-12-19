"""User management endpoints.

This module provides API endpoints for creating, updating, deleting,
and retrieving organization users.
"""

import uuid
from typing import Any

from fastapi import APIRouter, Depends, Query

from dependencies import get_current_user_from_jwt, get_selected_organization_id, verify_admin
from models.common import MessageResponse, PaginatedResponse
from models.user_models import CurrentUserResponse, Username, UserRequest, UserRoleUpdateRequest
from services.user_service import (
    assign_project_service,
    create_user_service,
    delete_user_service,
    get_all_users_service,
    unassign_project_service,
    update_user_password_service,
    update_user_role_service,
)

# get_selected_organization_id keeps everyone but superadmins inside their own organization.
router = APIRouter(
    tags=["Organization User Management"], dependencies=[Depends(get_selected_organization_id)]
)


@router.get(
    "/users/me",
    response_model=CurrentUserResponse,
    summary="Get current user",
    description="Return the username, role and organization of the logged-in user.",
)
async def get_current_user(current_user: Any = Depends(get_current_user_from_jwt)):
    """Return the identity and role of the logged-in user."""
    return CurrentUserResponse(
        username=current_user.username,
        role=current_user.role or "member",
        organization_id=current_user.organization_id,
    )


@router.post(
    "/organizations/{organization_id}/users",
    summary="Create user",
    description=(
        "Create a new user in an organization. Requires admin privileges. "
        "Only superadmins can create superadmins."
    ),
)
async def create_user(
    organization_id: uuid.UUID,
    user_data: UserRequest,
    current_user: Any = Depends(verify_admin),
):
    """Create a new user in an organization.

    Args:
        organization_id: UUID of the organization.
        user_data: User creation request with username and password.
        current_user: Authenticated admin or superadmin.

    Returns:
        Success message with user ID.
    """
    return await create_user_service(organization_id, user_data, current_user)


@router.get(
    "/organizations/{organization_id}/users",
    summary="List users",
    description="List all users in an organization with pagination. Requires admin privileges.",
)
async def get_all_users(
    organization_id: uuid.UUID,
    offset: int = Query(0, ge=0),
    limit: int = Query(50, ge=1, le=200),
    _current_user: Any = Depends(verify_admin),
):
    """Retrieve all users in an organization."""
    result = await get_all_users_service(organization_id)
    all_users = result.get("users", [])
    page = all_users[offset : offset + limit]
    return PaginatedResponse(items=page, total=len(all_users), offset=offset, limit=limit)


@router.put(
    "/organizations/{organization_id}/users/update_password",
    response_model=MessageResponse,
    summary="Update user password",
    description=(
        "Update a user's password. Superadmins can update any user, admins any user of their "
        "organization except superadmins, and members only their own."
    ),
)
async def update_user_password(
    organization_id: uuid.UUID,
    data: UserRequest,
    current_user: Any = Depends(get_current_user_from_jwt),
):
    """Update a user's password.

    Args:
        organization_id: UUID of the organization.
        data: User request with username and new password.
        current_user: Currently authenticated user.

    Returns:
        Success message.
    """
    return await update_user_password_service(organization_id, data, current_user)


@router.put(
    "/organizations/{organization_id}/users/update_role",
    response_model=MessageResponse,
    summary="Update user role",
    description=(
        "Update a user's role within an organization. Requires admin privileges. "
        "Only superadmins can grant or remove the superadmin role."
    ),
)
async def update_user_role(
    organization_id: uuid.UUID,
    data: UserRoleUpdateRequest,
    current_user: Any = Depends(verify_admin),
):
    """Update the role of a user in the organization."""
    return await update_user_role_service(organization_id, data.username, data.role, current_user)


@router.delete(
    "/organizations/{organization_id}/users",
    response_model=MessageResponse,
    summary="Delete user",
    description=(
        "Delete a user from an organization. Superadmins can delete any user, admins any user "
        "of their organization except superadmins, and members only themselves."
    ),
)
async def delete_user(
    organization_id: uuid.UUID,
    data: Username,
    current_user: Any = Depends(get_current_user_from_jwt),
):
    """Delete a user from an organization.

    Args:
        organization_id: UUID of the organization.
        data: Username model containing username to delete.
        current_user: Currently authenticated user.

    Returns:
        Success message.
    """
    return await delete_user_service(organization_id, data.username, current_user)


@router.put(
    "/organizations/{organization_id}/users/{username}/projects/{project_id}",
    response_model=MessageResponse,
    summary="Assign project",
    description="Give a user access to a project. Requires admin privileges.",
)
async def assign_project(
    organization_id: uuid.UUID,
    username: str,
    project_id: uuid.UUID,
    current_user: Any = Depends(verify_admin),
):
    """Give a user access to a project of the same organization."""
    return await assign_project_service(organization_id, username, project_id, current_user)


@router.delete(
    "/organizations/{organization_id}/users/{username}/projects/{project_id}",
    response_model=MessageResponse,
    summary="Unassign project",
    description="Remove a user's access to a project. Requires admin privileges.",
)
async def unassign_project(
    organization_id: uuid.UUID,
    username: str,
    project_id: uuid.UUID,
    current_user: Any = Depends(verify_admin),
):
    """Remove a user's access to a project."""
    return await unassign_project_service(organization_id, username, project_id, current_user)
