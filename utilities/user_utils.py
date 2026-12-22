"""User database utility functions.

This module provides utility functions for CRUD operations on users
in the PostgreSQL database.
"""

import uuid

from utilities.postgres_connector import pg_execute, pg_fetchall, pg_fetchone


def get_user_by_username(username: str):
    """Retrieve a user by their username.

    Args:
        username: The username to search for.

    Returns:
        User record if found, None otherwise.
    """
    user = pg_fetchone("SELECT * FROM users WHERE username = %s", (username,))
    if user:
        return user
    return None


async def get_user_by_username_and_org_id(username: str, organization_id: uuid.UUID):
    """Retrieve a user by username and organization ID.

    Args:
        username: The username to search for.
        organization_id: UUID of the organization.

    Returns:
        User record from database.
    """
    return pg_fetchone(
        "SELECT id, role FROM users WHERE username=%s AND organization_id=%s",
        (username, organization_id),
    )


async def insert_user(
    user_id: uuid.UUID,
    organization_id: uuid.UUID,
    username: str,
    hashed_password: str,
    role: str = "member",
):
    """Insert a new user into the database.

    Args:
        user_id: UUID for the new user.
        organization_id: UUID of the organization.
        username: The user's username.
        hashed_password: The hashed password.
        role: The user's role within the organization.
    """
    pg_execute(
        "INSERT INTO users (id, organization_id, username, password, role) VALUES (%s, %s, %s, "
        "%s, %s)",
        (user_id, organization_id, username, hashed_password, role),
    )


async def delete_user_from_db(user_id: uuid.UUID):
    """Delete a user from the database.

    Args:
        user_id: UUID of the user to delete.
    """
    pg_execute("DELETE FROM users WHERE id=%s", (user_id,))


async def update_user_password_in_db(user_id: uuid.UUID, hashed_password: str):
    """Update a user's password in the database.

    Args:
        user_id: UUID of the user.
        hashed_password: The new hashed password.
    """
    pg_execute("UPDATE users SET password=%s WHERE id=%s", (hashed_password, user_id))


async def get_all_users_in_organization(organization_id: uuid.UUID):
    """Retrieve all users in an organization.

    Args:
        organization_id: UUID of the organization.

    Returns:
        List of user dictionaries with username, role, organization, and
        assigned project IDs.
    """
    users = pg_fetchall(
        "SELECT users.id, users.username, users.role, users.organization_id, "
        "organization.organization_name, "
        "ARRAY(SELECT project_id FROM user_projects WHERE user_id = users.id) AS projects "
        "FROM users "
        "JOIN organization ON organization.id = users.organization_id "
        "WHERE users.organization_id=%s OR users.role = 'superadmin' "
        "ORDER BY users.username",
        (organization_id,),
    )
    return [
        {
            "username": user.username,
            "role": user.role or "member",
            "organization_id": user.organization_id,
            "organization_name": user.organization_name,
            "projects": user.projects,
        }
        for user in users
    ]


async def update_user_role_in_db(user_id: uuid.UUID, role: str):
    """Update a user's role in the database.

    Args:
        user_id: UUID of the user.
        role: The new role to assign.
    """
    pg_execute("UPDATE users SET role=%s WHERE id=%s", (role, user_id))


async def assign_project_in_db(user_id: uuid.UUID, project_id: uuid.UUID):
    """Give a user access to a project. Does nothing if they already have it."""
    pg_execute(
        "INSERT INTO user_projects (user_id, project_id) VALUES (%s, %s) ON CONFLICT DO NOTHING",
        (user_id, project_id),
    )


async def unassign_project_in_db(user_id: uuid.UUID, project_id: uuid.UUID):
    """Remove a user's access to a project."""
    pg_execute(
        "DELETE FROM user_projects WHERE user_id=%s AND project_id=%s", (user_id, project_id)
    )
