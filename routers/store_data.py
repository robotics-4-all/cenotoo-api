"""Endpoint for writing records directly to Cassandra, bypassing Kafka."""

import logging
import uuid

from fastapi import APIRouter, Body, Depends, HTTPException

from dependencies import (
    check_project_exists,
    get_organization_id,
    verify_write_access,
)
from routers.send_data import prepare_messages
from utilities.collection_utils import (
    check_collection_exists,
    fetch_collection_schema,
    get_collection_by_id,
    insert_data_into_table,
)
from utilities.organization_utils import get_organization_by_id
from utilities.project_utils import get_project_by_id

logger = logging.getLogger(__name__)
router = APIRouter(dependencies=[Depends(check_project_exists)])
TAG = "Store Data"


@router.post(
    "/projects/{project_id}/collections/{collection_id}/store_data",
    tags=[TAG],
    dependencies=[Depends(check_collection_exists), Depends(verify_write_access)],
)
async def store_data_to_collection(
    project_id: uuid.UUID,
    collection_id: uuid.UUID,
    data: dict | list[dict] = Body(...),
):
    """Validate and write data directly to Cassandra (no Kafka)."""
    organization_id = get_organization_id(project_id)
    organization_name = get_organization_by_id(organization_id).organization_name
    project_name = get_project_by_id(project_id, organization_id).project_name
    collection = get_collection_by_id(collection_id, project_id, organization_id)
    collection_name = collection.collection_name

    # Get the collection's schema
    schema = await fetch_collection_schema(organization_name, project_name, collection_name)
    logger.debug("Schema for collection '%s': %s", collection_name, schema)

    if not schema:
        raise HTTPException(
            status_code=400, detail=f"Collection '{collection_name}' does not have a defined schema"
        )

    valid_messages = prepare_messages(data, schema)
    for message in valid_messages:
        message["id"] = uuid.uuid4()

    await insert_data_into_table(organization_name, project_name, collection_name, valid_messages)

    return {
        "message": f"Data stored to collection '{collection_name}' successfully.",
        "stored_count": len(valid_messages),
    }
