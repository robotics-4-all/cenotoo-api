"""Request and response models for devices."""

import uuid
from typing import Any

from pydantic import BaseModel


class DeviceCreateRequest(BaseModel):
    """Request body for creating a device."""

    name: str
    description: str = ""
    tags: list[str] = []


class DeviceUpdateRequest(BaseModel):
    """Request body for updating a device."""

    description: str | None = None
    tags: list[str] | None = None
    status: str | None = None


class DeviceResponse(BaseModel):
    """Response body describing a device."""

    id: uuid.UUID
    project_id: uuid.UUID
    organization_id: uuid.UUID
    name: str
    description: str
    tags: list[str]
    status: str
    last_seen: str | None
    created_at: str


class ShadowUpdateRequest(BaseModel):
    """Request body carrying a device shadow state."""

    state: dict[str, Any]


class DeviceShadowResponse(BaseModel):
    """Response body describing a device's shadow."""

    device_id: uuid.UUID
    reported: dict[str, Any]
    desired: dict[str, Any]
    delta: dict[str, Any]
    reported_at: str | None
    desired_at: str | None
