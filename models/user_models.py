# pylint: disable=too-few-public-methods
"""User data models.

This module defines Pydantic models for user-related requests and responses.
"""

import uuid
from typing import Literal

from pydantic import BaseModel

Role = Literal["member", "admin", "superadmin"]


class UserRequest(BaseModel):
    """User creation or authentication request model.

    Attributes:
        username: The user's unique username.
        password: The user's password (plain text for input, hashed for storage).
        role: The user's role within the organization. Defaults to 'member'.
    """

    username: str
    password: str
    role: Role = "member"


class Username(BaseModel):
    """Model containing only a username.

    Attributes:
        username: The user's unique username.
    """

    username: str


class UserRoleUpdateRequest(BaseModel):
    """Request body for changing a user's role."""

    username: str
    role: Role


class CurrentUserResponse(BaseModel):
    """The logged-in user, as returned by GET /users/me.

    Attributes:
        username: The user's unique username.
        role: The user's role. A missing role counts as 'member'.
        organization_id: The organization the user belongs to, if any.
    """

    username: str
    role: Role
    organization_id: uuid.UUID | None = None
