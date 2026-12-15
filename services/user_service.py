"""User service layer.

This module provides business logic for user management operations,
including creation, password updates, and deletion.
"""

import uuid
from typing import Any

from fastapi import HTTPException

from core.validators import validate_password_strength
from dependencies import ADMIN_ROLES, contains_special_characters
from models.user_models import UserRequest
from services.auth_service import hash_password
from utilities.project_utils import get_project_by_id
from utilities.user_utils import (
    assign_project_in_db,
    delete_user_from_db,
    get_all_users_in_organization,
    get_user_by_username,
    get_user_by_username_and_org_id,
    insert_user,
    unassign_project_in_db,
    update_user_password_in_db,
    update_user_role_in_db,
)


async def _get_user_to_change(
    organization_id: uuid.UUID, username: str, current_user: Any, allow_self: bool = False
):
    """Return a user that current_user may change.

    Superadmins may change anyone. Admins may change anyone but superadmins; the routes limit them
    to their own organization. With allow_self, every user may change their own account.

    Raises:
        HTTPException: If the user is not in the organization, or may not be changed.
    """
    user = await get_user_by_username_and_org_id(username, organization_id)
    if not user:
        raise HTTPException(status_code=404, detail="User not found")
    if not (
        current_user.role == "superadmin"
        or (current_user.role in ADMIN_ROLES and user.role != "superadmin")
        or (allow_self and current_user.username == username)
    ):
        raise HTTPException(status_code=403, detail="Unauthorized to change this user")
    return user


def _check_may_grant(role: str, current_user: Any):
    """Only superadmins may create more superadmins."""
    if role == "superadmin" and current_user.role != "superadmin":
        raise HTTPException(status_code=403, detail="Unauthorized to grant the superadmin role")


async def create_user_service(
    organization_id: uuid.UUID, user_data: UserRequest, current_user: Any
):
    """Create a new user in an organization.

    Args:
        organization_id: UUID of the organization.
        user_data: User creation request with username and password.
        current_user: Currently authenticated admin or superadmin.

    Returns:
        Success message with user ID.

    Raises:
        HTTPException: If the role may not be granted, or the username is invalid or exists.
    """
    _check_may_grant(user_data.role, current_user)

    # For usernames, keep strict validation (no special characters except
    # underscore)
    if contains_special_characters(
        user_data.username, allow_spaces=False, allow_underscores=True, allow_special_chars=False
    ):
        raise HTTPException(
            status_code=400,
            detail=(
                "Invalid username format. Usernames can only contain latin letters, "
                "numbers, and underscores."
            ),
        )
    existing_user = get_user_by_username(user_data.username)
    if existing_user:
        raise HTTPException(status_code=409, detail="Username already exists")

    validate_password_strength(user_data.password)
    hashed_password = hash_password(user_data.password)
    user_id = uuid.uuid4()

    await insert_user(user_id, organization_id, user_data.username, hashed_password, user_data.role)

    return {"message": "User created successfully", "user_id": str(user_id)}


async def delete_user_service(organization_id: uuid.UUID, username: str, current_user: Any):
    """Delete a user from an organization.

    Args:
        organization_id: UUID of the organization.
        username: Username of the user to delete.
        current_user: Currently authenticated user.

    Returns:
        Success message.

    Raises:
        HTTPException: If user not found or unauthorized.
    """
    user_to_delete = await _get_user_to_change(
        organization_id, username, current_user, allow_self=True
    )
    await delete_user_from_db(user_to_delete.id)
    return {"message": "User deleted successfully"}


async def update_user_password_service(
    organization_id: uuid.UUID, data: UserRequest, current_user: Any
):
    """Update a user's password.

    Args:
        organization_id: UUID of the organization.
        data: User request with username and new password.
        current_user: Currently authenticated user.

    Returns:
        Success message.

    Raises:
        HTTPException: If user not found or unauthorized.
    """
    user_to_update = await _get_user_to_change(
        organization_id, data.username, current_user, allow_self=True
    )

    validate_password_strength(data.password)
    hashed_password = hash_password(data.password)
    await update_user_password_in_db(user_to_update.id, hashed_password)

    return {"message": "User password updated successfully"}


async def get_all_users_service(organization_id: uuid.UUID):
    """Retrieve all users in an organization.

    Args:
        organization_id: UUID of the organization.

    Returns:
        Dictionary containing list of users.
    """
    users = await get_all_users_in_organization(organization_id)
    return {"users": users}


async def update_user_role_service(
    organization_id: uuid.UUID, username: str, role: str, current_user: Any
):
    """Update a user's role within an organization.

    Args:
        organization_id: UUID of the organization.
        username: Username of the user to update.
        role: The new role to assign.
        current_user: Currently authenticated user.

    Returns:
        Success message.

    Raises:
        HTTPException: If user not found or unauthorized.
    """
    _check_may_grant(role, current_user)
    user = await _get_user_to_change(organization_id, username, current_user)

    await update_user_role_in_db(user.id, role)
    return {"message": "User role updated successfully"}


async def assign_project_service(
    organization_id: uuid.UUID, username: str, project_id: uuid.UUID, current_user: Any
):
    """Give a user access to a project of the same organization.

    Raises:
        HTTPException: If the user or the project is not in the organization, or current_user
            may not change the user.
    """
    user = await _get_user_to_change(organization_id, username, current_user)
    if not get_project_by_id(project_id, organization_id):
        raise HTTPException(status_code=404, detail="Project not found in this organization")

    await assign_project_in_db(user.id, project_id)
    return {"message": "Project assigned successfully"}


async def unassign_project_service(
    organization_id: uuid.UUID, username: str, project_id: uuid.UUID, current_user: Any
):
    """Remove a user's access to a project.

    Raises:
        HTTPException: If the user is not in the organization, or current_user may not change
            the user.
    """
    user = await _get_user_to_change(organization_id, username, current_user)

    await unassign_project_in_db(user.id, project_id)
    return {"message": "Project unassigned successfully"}
