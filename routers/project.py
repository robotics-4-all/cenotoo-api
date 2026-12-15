"""Project management endpoints.

This module provides API endpoints for creating, updating, deleting,
and retrieving projects within organizations.
"""

import uuid
from typing import Any

from fastapi import APIRouter, Depends, Query

from dependencies import (
    ADMIN_ROLES,
    check_project_exists,
    get_current_user_from_jwt,
    get_selected_organization_id,
    verify_admin,
    verify_endpoint_access,
    verify_project_access,
)
from models.common import PaginatedResponse
from models.project_models import ProjectCreateRequest, ProjectResponse, ProjectUpdateRequest
from services.project_service import (
    create_project_service,
    delete_project_service,
    get_all_projects_service,
    get_project_by_id_service,
    update_project_service,
)

router = APIRouter()
TAG = "Project Management"


@router.post("/projects", tags=[TAG], dependencies=[Depends(verify_admin)])
async def create_project(
    project_data: ProjectCreateRequest,
    organization_id: uuid.UUID = Depends(get_selected_organization_id),
):
    """Create a new project in the organization. Requires admin privileges.

    Args:
        project_data: Project creation request with name, description, and tags.
        organization_id: The selected organization.

    Returns:
        Created project information.
    """
    return await create_project_service(organization_id, project_data)


@router.put(
    "/projects/{project_id}",
    tags=[TAG],
    dependencies=[Depends(verify_project_access), Depends(check_project_exists)],
)
async def update_project(
    project_id: uuid.UUID,
    project_data: ProjectUpdateRequest,
):
    """Update an existing project.

    Args:
        project_id: UUID of the project to update.
        project_data: Project update request with new description and/or tags.

    Returns:
        Success message.
    """
    await update_project_service(project_id, project_data)
    return {"message": "Project successfully updated"}


@router.delete(
    "/projects/{project_id}",
    tags=[TAG],
    dependencies=[
        Depends(verify_project_access),
        Depends(verify_admin),
        Depends(check_project_exists),
    ],
)
async def delete_project(
    project_id: uuid.UUID,
):
    """Delete a project. Requires admin privileges.

    Args:
        project_id: UUID of the project to delete.

    Returns:
        Success message.
    """
    await delete_project_service(project_id)
    return {"message": "Project successfully deleted"}


@router.get("/projects", tags=[TAG])
async def get_all_projects(
    offset: int = Query(0, ge=0),
    limit: int = Query(50, ge=1, le=200),
    organization_id: uuid.UUID = Depends(get_selected_organization_id),
    current_user: Any = Depends(get_current_user_from_jwt),
):
    """Retrieve the organization's projects with pagination.

    Admins get all projects. Members get the projects assigned to them.
    """
    user_id = None if current_user.role in ADMIN_ROLES else current_user.id
    all_projects = await get_all_projects_service(organization_id, user_id)
    page = all_projects[offset : offset + limit]
    return PaginatedResponse(items=page, total=len(all_projects), offset=offset, limit=limit)


@router.get(
    "/projects/{project_id}",
    tags=[TAG],
    response_model=ProjectResponse,
    dependencies=[Depends(verify_endpoint_access)],
)
async def get_project_by_id(project=Depends(check_project_exists)):
    """Retrieve a specific project by its ID.

    Args:
        project: The project object from dependency.

    Returns:
        Project information.
    """
    return await get_project_by_id_service(project)
