# pylint: disable=too-few-public-methods
"""Project API key data models.

This module defines Pydantic models for project API key-related requests and responses,
including key validation logic.
"""

import re
import uuid
from typing import Literal

from pydantic import BaseModel, Field, field_validator

# Base model to include key validation logic


class BaseKeyModel(BaseModel):
    """Base model for API key operations with validation.

    Attributes:
        key_value: The 64-character hexadecimal API key string.
    """

    key_value: str

    @field_validator("key_value")
    def check_key_format(cls, value):  # pylint: disable=no-self-argument
        """Validate that the key is a 64-character hexadecimal string."""
        if not re.fullmatch(r"^[a-f0-9]{64}$", value):
            raise ValueError("Invalid key format. Expected a 64-character hexadecimal string.")
        return value


class ProjectKeyCreateRequest(BaseModel):
    """Request model for creating a new project API key.

    Master keys are organization scoped and are rejected here; they are created
    through /api/v1/api-keys.

    Attributes:
        key_type: The type of key - 'read' or 'write' ('master' is rejected with 400).
        name: Optional key name; defaults to '{project_name}-{key_type}'.
    """

    key_type: Literal["read", "write", "master"] = Field(
        ...,
        description="The type of the key for the project: 'read' or 'write'. "
        "Master keys are created via /api/v1/api-keys.",
        json_schema_extra={"examples": ["read"]},
    )
    name: str | None = Field(None, min_length=1, description="Human readable key name.")


class ProjectKeyResponse(BaseModel):
    """Response model for project API key information.

    Attributes:
        api_key: The raw secret on create/regenerate, the stored hash when listing.
        project_id: The UUID of the associated project.
        key_type: The type of the key.
        created_at: ISO timestamp of key creation.
        id: The key's UUID.
        name: Human readable key name.
        scope: 'legacy' (bound to the project) or 'scoped'.
        status: 'active', 'revoked' or 'expired'.
    """

    api_key: str
    project_id: uuid.UUID
    key_type: str
    created_at: str
    id: uuid.UUID | None = None
    name: str | None = None
    scope: Literal["legacy", "scoped"] | None = None
    status: Literal["active", "revoked", "expired"] | None = None


class DeleteKeyRequest(BaseModel):
    """Request model for deleting a project API key.

    Attributes:
        key_value: The API key to delete.
    """

    key_value: str


class RegenerateKeyRequest(BaseModel):
    """Request model for regenerating a project key."""

    key_value: str
