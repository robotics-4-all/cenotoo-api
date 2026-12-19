# pylint: disable=too-few-public-methods
"""Data deletion endpoints.

This module provides API endpoints for deleting data from collections
based on time ranges and specific keys.
"""

import uuid
from datetime import datetime
from typing import Any

from fastapi import APIRouter, Body, Depends, HTTPException
from pydantic import BaseModel

from core.validators import cql_table
from dependencies import check_project_exists, get_organization_id, verify_master_access
from utilities.cassandra_connector import get_cassandra_session
from utilities.collection_utils import check_collection_exists, get_collection_by_id
from utilities.organization_utils import get_organization_by_id
from utilities.project_utils import get_project_by_id

session = get_cassandra_session()
router = APIRouter(dependencies=[Depends(check_project_exists)])
TAG = "Delete Data"


class DeleteDataRequest(BaseModel):
    """Request model for deleting data from a collection.

    Attributes:
        key: Optional specific key to delete. If not provided, deletes all keys for the time period.
        timestamp_from: Optional start timestamp for deletion range.
        timestamp_to: Optional end timestamp for deletion range.
    """

    # Optional: if not provided, delete all keys for the time period
    key: str | None = None
    timestamp_from: str | None = None
    timestamp_to: str | None = None


def _parse_timestamp(value: str | None, label: str) -> datetime | None:
    """Parse an ISO timestamp from the request, or return None when absent."""
    if not value:
        return None
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as e:
        raise HTTPException(
            status_code=400, detail=f"Invalid {label} format. Use ISO format."
        ) from e


def _time_conditions(
    ts_from: datetime | None, ts_to: datetime | None
) -> tuple[list[str], list[Any]]:
    """Build the timestamp range conditions and their bind parameters."""
    if ts_from and ts_to:
        return ['"timestamp" >= %s AND "timestamp" <= %s'], [ts_from, ts_to]
    if ts_from:
        return ['"timestamp" >= %s'], [ts_from]
    if ts_to:
        return ['"timestamp" <= %s'], [ts_to]
    return [], []


def _delete_partitions(
    table_ref: str,
    partitions: list[tuple[Any, Any]],
    ts_from: datetime | None,
    ts_to: datetime | None,
) -> None:
    """Delete rows of each (day, key) partition, limited to the timestamp range if given."""
    time_conditions, time_params = _time_conditions(ts_from, ts_to)
    for day, key in partitions:
        day_where_clause = " AND ".join(['"day" = %s', '"key" = %s', *time_conditions])
        day_delete_query = f"DELETE FROM {table_ref} WHERE {day_where_clause}"
        session.execute(day_delete_query, [day, key, *time_params])


def _no_data(message: str, delete_request: DeleteDataRequest) -> dict[str, Any]:
    """Build the response for a deletion that matched no data."""
    return {"message": message, "criteria": _criteria(delete_request)}


def _criteria(delete_request: DeleteDataRequest) -> dict[str, Any]:
    """Echo the deletion criteria from the request."""
    return {
        "key": delete_request.key,
        "timestamp_from": delete_request.timestamp_from,
        "timestamp_to": delete_request.timestamp_to,
    }


def _delete_key(
    table_ref: str,
    delete_request: DeleteDataRequest,
    ts_from: datetime | None,
    ts_to: datetime | None,
) -> dict[str, Any] | None:
    """Delete data of one key; return a response when nothing matched."""
    key = delete_request.key
    if not ts_from and not ts_to:
        # Delete all data for this key across all days
        # We need to select both day and key for DISTINCT to work with
        # WHERE clause
        days_query = (
            f'SELECT DISTINCT "day", "key" FROM {table_ref} WHERE "key" = %s ALLOW FILTERING'
        )
        days = [row.day for row in session.execute(days_query, [key])]
        if not days:
            return _no_data("No data found for the specified key", delete_request)
        for day in days:
            day_delete_query = f'DELETE FROM {table_ref} WHERE "day" = %s AND "key" = %s'
            session.execute(day_delete_query, [day, key])
        return None

    # Since Cassandra doesn't allow DISTINCT with WHERE on clustering columns,
    # we scan for this specific key and extract unique days
    time_conditions, time_params = _time_conditions(ts_from, ts_to)
    time_where = " AND ".join(time_conditions)
    scan_query = (
        f'SELECT "day", "key" FROM {table_ref} WHERE "key" = %s AND {time_where} ALLOW FILTERING'
    )
    unique_days = {row.day for row in session.execute(scan_query, [key, *time_params])}
    if not unique_days:
        return _no_data("No data found for the specified criteria", delete_request)
    _delete_partitions(table_ref, [(day, key) for day in unique_days], ts_from, ts_to)
    return None


def _delete_time_range(
    table_ref: str,
    delete_request: DeleteDataRequest,
    ts_from: datetime | None,
    ts_to: datetime | None,
) -> dict[str, Any] | None:
    """Delete data of all keys within the timestamp range; return a response if none matched."""
    if not ts_from and not ts_to:
        raise HTTPException(
            status_code=400,
            detail="When no key is specified, at least one timestamp filter must be provided",
        )

    # Since Cassandra doesn't allow DISTINCT with WHERE on clustering columns,
    # scan all data in the range and extract the unique (day, key) partitions
    time_conditions, time_params = _time_conditions(ts_from, ts_to)
    time_where = " AND ".join(time_conditions)
    scan_query = f'SELECT "day", "key" FROM {table_ref} WHERE {time_where} ALLOW FILTERING'
    partitions = {(row.day, row.key) for row in session.execute(scan_query, time_params)}
    if not partitions:
        return _no_data("No data found for the specified time range", delete_request)
    _delete_partitions(table_ref, list(partitions), ts_from, ts_to)
    return None


@router.delete(
    "/projects/{project_id}/collections/{collection_id}/delete_data",
    tags=[TAG],
    dependencies=[Depends(check_collection_exists), Depends(verify_master_access)],
)
async def delete_data_from_collection(
    project_id: uuid.UUID,
    collection_id: uuid.UUID,
    delete_request: DeleteDataRequest = Body(...),
):
    """
    Delete data from a collection based on various criteria.

    Deletion scenarios:
    - Delete all data for a specific key (station)
    - Delete data for a key within a timestamp range
    - Delete all data within a timestamp range (all keys)

    Request body should contain:
    {
        "key": "key1",  // Optional: specific station name. If not provided, deletes all keys
        "timestamp_from": "2024-01-01T00:00:00Z",  // Optional: start timestamp
        "timestamp_to": "2024-01-02T00:00:00Z"     // Optional: end timestamp
    }

    Note: This endpoint requires a master API key for authorization.
    """
    organization_id = get_organization_id(project_id)

    # Get names from IDs
    organization_name = get_organization_by_id(organization_id).organization_name
    project_name = get_project_by_id(project_id, organization_id).project_name
    collection_name = get_collection_by_id(
        collection_id, project_id, organization_id
    ).collection_name

    # Form the keyspace and table names
    table_ref = cql_table(organization_name, f"{project_name}_{collection_name}")

    # Validate that at least one criteria is provided
    if (
        not delete_request.key
        and not delete_request.timestamp_from
        and not delete_request.timestamp_to
    ):
        raise HTTPException(
            status_code=400,
            detail=("At least one deletion criteria must be provided (key or timestamp range)"),
        )

    try:
        ts_from = _parse_timestamp(delete_request.timestamp_from, "timestamp_from")
        ts_to = _parse_timestamp(delete_request.timestamp_to, "timestamp_to")

        if delete_request.key:
            no_data = _delete_key(table_ref, delete_request, ts_from, ts_to)
        else:
            no_data = _delete_time_range(table_ref, delete_request, ts_from, ts_to)
        if no_data:
            return no_data

        return {"message": "Data deleted successfully", "criteria": _criteria(delete_request)}

    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to delete data: {str(e)}") from e
