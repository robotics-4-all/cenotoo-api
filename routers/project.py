"""Project management endpoints.

This module provides API endpoints for creating, updating, deleting,
and retrieving projects within organizations. Every endpoint accepts a JWT
or an API key; only organization-scoped master keys or admins may create/delete projects.
"""

import uuid

from fastapi import APIRouter, Depends, Query

from dependencies import (
    ADMIN_ROLES,
    ProjectCaller,
    get_project_caller,
    get_project_for_caller,
    get_selected_organization_id,
    is_scoped_master,
    select_master_key_organization,
    verify_admin_or_master_key,
    verify_jwt_or_master_key,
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
from utilities.project_utils import get_api_key_projects_from_db

router = APIRouter()
TAG = "Project Management"


@router.post("/projects", tags=[TAG])
async def create_project(
    project_data: ProjectCreateRequest,
    organization_id: uuid.UUID | None = None,
    caller: ProjectCaller = Depends(verify_admin_or_master_key),
):
    """Create a new project in the organization. Requires admin privileges or a scoped master key.

    Args:
        project_data: Project creation request with name, description, and tags.
        organization_id: Target organization for superadmins or scoped master keys.
        caller: The authenticated JWT user or scoped master key.

    Returns:
        Created project information.
    """
    if caller.principal is not None:
        target_organization_id = select_master_key_organization(caller.principal, organization_id)
    else:
        target_organization_id = get_selected_organization_id(organization_id, caller.user)
    return await create_project_service(target_organization_id, project_data)


@router.put(
    "/projects/{project_id}",
    tags=[TAG],
    dependencies=[Depends(verify_jwt_or_master_key), Depends(get_project_for_caller)],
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
    dependencies=[Depends(verify_admin_or_master_key), Depends(get_project_for_caller)],
)
async def delete_project(
    project_id: uuid.UUID,
):
    """Delete a project. Requires admin privileges or a scoped master key.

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
    organization_id: uuid.UUID | None = None,
    caller: ProjectCaller = Depends(get_project_caller),
):
    """Retrieve the projects the caller reaches, with pagination.

    JWT admins get all projects in the selected organization; JWT members get
    the projects assigned to them. Scoped master keys get the projects of their
    granted organizations; other keys get their own projects.
    """
    if caller.principal is None:
        target_org_id = get_selected_organization_id(organization_id, caller.user)
        user_id = None if caller.user.role in ADMIN_ROLES else caller.user.id
        all_projects = await get_all_projects_service(target_org_id, user_id)
    elif is_scoped_master(caller.principal):
        all_projects = []
        for org_id in caller.principal.organization_ids:
            all_projects.extend(await get_all_projects_service(org_id))
    else:
        rows = await get_api_key_projects_from_db(caller.principal.key_id)
        all_projects = [await get_project_by_id_service(row) for row in rows]
    page = all_projects[offset : offset + limit]
    return PaginatedResponse(items=page, total=len(all_projects), offset=offset, limit=limit)


@router.get(
    "/projects/{project_id}",
    tags=[TAG],
    response_model=ProjectResponse,
)
async def get_project_by_id(project=Depends(get_project_for_caller)):
    """Retrieve a specific project by its ID.

    Args:
        project: Project object retrieved via dependency injection.

    Returns:
        Project information including id, name, description, tags, and creation date.
    """
    return await get_project_by_id_service(project)
