# pylint: disable=too-few-public-methods
"""Scoped API key data models.

This module defines Pydantic models for the superadmin /api-keys endpoints.
Create requests are discriminated by ``key_type``: master keys are granted a set
of organizations, read/write keys belong to one organization and are granted a
set of its projects.
"""

import uuid
from datetime import datetime
from typing import Annotated, Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator

KeyStatus = Literal["active", "revoked", "expired"]
KeyStatusFilter = Literal["active", "revoked", "expired", "all"]
KeyType = Literal["master", "read", "write"]


class MasterKeyCreateRequest(BaseModel):
    """Create a scoped master key granted to one or more organizations.

    Attributes:
        name: Human readable key name.
        key_type: Always 'master'.
        organization_ids: Organizations the key may manage (at least one).
        expires_at: Optional expiry timestamp.
    """

    model_config = ConfigDict(extra="forbid")

    name: str = Field(..., min_length=1)
    key_type: Literal["master"]
    organization_ids: list[uuid.UUID] = Field(..., min_length=1)
    organization_id: None = None
    project_ids: None = None
    expires_at: datetime | None = None


class ScopedKeyCreateRequest(BaseModel):
    """Create a scoped read or write key for projects of one organization.

    Attributes:
        name: Human readable key name.
        key_type: 'read' or 'write'.
        organization_id: The organization the key belongs to; a scoped master
            key with a single grant may omit it.
        project_ids: Projects of that organization the key reaches.
        expires_at: Optional expiry timestamp.
    """

    model_config = ConfigDict(extra="forbid")

    name: str = Field(..., min_length=1)
    key_type: Literal["read", "write"]
    organization_id: uuid.UUID | None = None
    project_ids: list[uuid.UUID] = Field(default_factory=list)
    organization_ids: None = None
    expires_at: datetime | None = None


ApiKeyCreateRequest = Annotated[
    MasterKeyCreateRequest | ScopedKeyCreateRequest, Field(discriminator="key_type")
]


class ApiKeyUpdateRequest(BaseModel):
    """Rename a key or change its expiry; key_type and organization are immutable.

    Attributes:
        name: New key name.
        expires_at: New expiry; an explicit null clears it.
    """

    model_config = ConfigDict(extra="forbid")

    name: str | None = Field(None, min_length=1)
    expires_at: datetime | None = None

    @field_validator("name")
    def name_not_null(cls, value):  # pylint: disable=no-self-argument
        """Reject an explicit null name (the column is NOT NULL)."""
        if value is None:
            raise ValueError("name cannot be null")
        return value


class ApiKeyOrganizationsRequest(BaseModel):
    """Replace the organization grants of a master key."""

    organization_ids: list[uuid.UUID]


class ApiKeyProjectsRequest(BaseModel):
    """Replace the project grants of a read/write key."""

    project_ids: list[uuid.UUID]


class ApiKeyConvertRequest(BaseModel):
    """Optional new name for a converted legacy key."""

    name: str | None = Field(None, min_length=1)


class ApiKeyOut(BaseModel):
    """An API key as shown to superadmins. Never carries the secret or its hash.

    Attributes:
        scope: 'scoped' for grant-based keys, 'legacy' for project-bound keys.
        organization_id: Organization of a scoped read/write key.
        organization_ids: Organizations the key reaches.
        project_ids: Granted projects of a scoped read/write key.
        legacy_project_id: Bound project of a legacy key.
        status: active, revoked or expired.
    """

    id: uuid.UUID
    name: str
    key_type: KeyType
    scope: Literal["scoped", "legacy"]
    organization_id: uuid.UUID | None = None
    organization_ids: list[uuid.UUID] = Field(default_factory=list)
    project_ids: list[uuid.UUID] = Field(default_factory=list)
    legacy_project_id: uuid.UUID | None = None
    created_by: uuid.UUID | None = None
    created_at: datetime | None = None
    last_used_at: datetime | None = None
    expires_at: datetime | None = None
    revoked_at: datetime | None = None
    status: KeyStatus


class ApiKeyCreated(ApiKeyOut):
    """An API key together with its raw secret, returned once on create/regenerate."""

    api_key: str


class AuditEntry(BaseModel):
    """One api_key_audit row."""

    id: int
    api_key_id: uuid.UUID | None = None
    action: str
    actor_user_id: uuid.UUID | None = None
    actor_key_id: uuid.UUID | None = None
    details: dict[str, Any] = Field(default_factory=dict)
    created_at: datetime
