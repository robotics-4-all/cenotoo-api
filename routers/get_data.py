# pylint: disable=too-many-arguments,too-many-locals
"""Endpoint for querying stored collection data."""

import json
import logging
import uuid
from decimal import Decimal
from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import BaseModel

from config import settings
from core.filters import generate_filter_condition_parameterized, or_to_in
from core.validators import cql_table, quote_cql_identifier, validate_cql_identifier
from dependencies import (
    check_project_exists,
    get_organization_id,
    verify_endpoint_access,
)
from utilities.cassandra_connector import get_cassandra_session
from utilities.collection_utils import check_collection_exists, get_collection_by_id
from utilities.organization_utils import get_organization_by_id
from utilities.project_utils import get_project_by_id
from utilities.schema_utils import unflatten_data

logger = logging.getLogger(__name__)

session = get_cassandra_session()


router = APIRouter(dependencies=[Depends(check_project_exists)])
TAG = "Get Data"


class Filter(BaseModel):
    """Filter condition for querying data."""

    property_name: str
    operator: str
    property_value: Any
    operands: list["Filter"] | None = None


class OrderBy(BaseModel):
    """Ordering specification for query results."""

    field: str
    order: str  # 'asc' or 'desc'


def _load_schema(
    organization_name: str, project_name: str, collection_name: str, attributes: list[str] | None
) -> dict[str, str]:
    """Return the column types of the collection table, trying lowercase names as fallback."""
    schema_query = """
    SELECT column_name, type
    FROM system_schema.columns
    WHERE keyspace_name=%s AND table_name=%s
    """

    logger.debug(
        "Looking for schema with: keyspace=%s, table=%s_%s",
        organization_name,
        project_name,
        collection_name,
    )

    # IMPORTANT: For system_schema queries, Cassandra requires EXACT case
    # matching
    rows = session.execute(schema_query, (organization_name, f"{project_name}_{collection_name}"))
    schema = {row.column_name: row.type for row in rows}
    if schema:
        return schema

    logger.debug("No schema found with exact case, trying alternative cases")
    rows = session.execute(
        schema_query,
        (organization_name.lower(), f"{project_name.lower()}_{collection_name.lower()}"),
    )
    schema = {row.column_name: row.type for row in rows}

    if not schema:
        table_query = "SELECT table_name FROM system_schema.tables WHERE keyspace_name=%s"
        tables = [r.table_name for r in session.execute(table_query, (organization_name,))]
        logger.debug("Tables in keyspace: %s", tables)

        # Only raise error if we need to validate attributes
        if attributes:
            raise HTTPException(
                status_code=422,
                detail=f"Collection '{collection_name}' does not have a defined schema",
            )
    return schema


def _parse_order_by(order_by: str | None, schema: dict[str, str]) -> tuple[str | None, bool]:
    """Parse the order_by JSON into (field, descending) and check the field is in the schema."""
    if not order_by:
        return None, False
    try:
        order_by_dict = json.loads(order_by)
        order_field = order_by_dict["field"]
        descending = order_by_dict["order"].lower() == "desc"
    except (json.JSONDecodeError, KeyError, TypeError, AttributeError) as exc:
        raise HTTPException(status_code=422, detail="Invalid order_by format") from exc
    if order_field not in schema:
        raise HTTPException(status_code=422, detail=f"Order field '{order_field}' not in schema")
    return order_field, descending


def _build_filter_conditions(filters: str | None) -> tuple[list[str], list[Any]]:
    """Turn the filters JSON into CQL conditions with bind parameters."""
    conditions: list[str] = []
    params: list[Any] = []
    if not filters:
        return conditions, params
    try:
        filters_list = json.loads(filters)
        for f in filters_list:
            if f["operator"].lower() == "or":
                f = or_to_in(f["operands"])
            filter_condition, filter_params = generate_filter_condition_parameterized(
                f["property_name"], f["operator"], f["property_value"]
            )
            # Only add non-empty filter conditions
            if filter_condition:
                conditions.append(filter_condition)
                params.extend(filter_params)
    except json.JSONDecodeError as exc:
        raise HTTPException(status_code=422, detail="Invalid filter format") from exc
    return conditions, params


def _rows_to_dicts(results, schema: dict[str, str]) -> list[dict[str, Any]]:
    """Convert driver rows to dicts keyed by the original column names."""
    # cassandra-driver turns column names into Python identifiers: special characters
    # become underscores, and % is removed. Map them back to the original names.
    identifiers = str.maketrans(dict.fromkeys("-@./: $", "_") | {"%": None})
    original_names = {col.translate(identifiers): col for col in reversed(schema)}
    all_results = []
    for row in results:
        row_dict = {}
        for column_name, value in zip(row._fields, row, strict=True):
            # Convert DECIMAL values to float for better JSON serialization
            if isinstance(value, Decimal):
                value = float(value)
            row_dict[original_names.get(column_name, column_name)] = value
        all_results.append(row_dict)
    return all_results


def _select_clause(attributes: list[str] | None, order_field: str | None) -> str:
    """Build the quoted column list, adding the sort field when it was not requested."""
    if not attributes:
        return "*"
    selected = list(attributes)
    if order_field and order_field not in attributes:
        selected.append(order_field)
    # Quote each attribute name to handle special characters
    return ", ".join(quote_cql_identifier(attr, "column") for attr in selected)


def _sort_results(
    results: list[dict[str, Any]], order_field: str, descending: bool, drop_field: bool
) -> None:
    """Sort results in place by order_field, dropping the field if it was not requested."""
    # Empty values sort as the lowest, so they never push out real ones in "desc"
    results.sort(
        key=lambda x: (x.get(order_field) is not None, x.get(order_field)),
        reverse=descending,
    )
    if drop_field:
        for item in results:
            item.pop(order_field, None)


@router.get(
    "/projects/{project_id}/collections/{collection_id}/get_data",
    tags=[TAG],
    dependencies=[Depends(check_collection_exists), Depends(verify_endpoint_access)],
)
def get_data_from_collection(  # not async: FastAPI then runs the blocking query in a thread
    project_id: uuid.UUID,
    collection_id: uuid.UUID,
    attributes: list[str] = Query(None),
    filters: str | None = Query(None),
    order_by: str | None = Query(None),
    nested: bool = Query(True),
    offset: int = Query(0, ge=0),
    limit: int | None = Query(None, ge=1, description="Maximum number of records to return"),
):
    """Retrieve data from a collection with optional filtering and pagination.

    Returns 422 when more rows match than one request may read (`max_data_rows`).
    """
    organization_id = get_organization_id(project_id)
    # Get names from IDs
    organization_name = get_organization_by_id(organization_id).organization_name
    project_name = get_project_by_id(project_id, organization_id).project_name
    collection_name = get_collection_by_id(
        collection_id, project_id, organization_id
    ).collection_name

    # Form the keyspace and table names
    validate_cql_identifier(organization_name, "keyspace")
    validate_cql_identifier(project_name, "project")
    validate_cql_identifier(collection_name, "collection")

    schema = _load_schema(organization_name, project_name, collection_name, attributes)

    # Validate attributes
    invalid_attrs = [attr for attr in attributes or [] if attr not in schema]
    if invalid_attrs:
        raise HTTPException(
            status_code=422, detail=f"Attributes not in schema: {', '.join(invalid_attrs)}"
        )

    order_field, descending = _parse_order_by(order_by, schema)

    # Build query
    sort_field_is_extra = bool(attributes and order_field and order_field not in attributes)
    table_ref = cql_table(organization_name, f"{project_name}_{collection_name}")
    query = f"SELECT {_select_clause(attributes, order_field)} FROM {table_ref}"

    conditions, params = _build_filter_conditions(filters)
    if conditions:
        query += " WHERE " + " AND ".join(conditions)

    max_rows = settings.max_data_rows
    too_many_rows = HTTPException(
        status_code=422,
        detail=(
            f"The request needs more than {max_rows} rows, the maximum for one request. "
            "Add filters, or use limit without order_by."
        ),
    )
    if limit is not None and not order_field:
        fetch_cap = offset + limit
        if fetch_cap > max_rows:
            raise too_many_rows
    else:
        # Sorting needs every matching row. One extra row shows that there are too many.
        fetch_cap = max_rows + 1
    query += " LIMIT %s ALLOW FILTERING"
    params.append(fetch_cap)

    try:
        all_results = _rows_to_dicts(session.execute(query, params), schema)

        if len(all_results) > max_rows:
            raise too_many_rows

        # Handle ordering in Python BEFORE applying limit
        if order_field:
            _sort_results(all_results, order_field, descending, sort_field_is_extra)

        total_count = len(all_results)
        results_list = all_results[offset:][:limit] if limit else all_results[offset:]

        if nested:
            results_list = [unflatten_data(item) for item in results_list]
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Database query failed: {str(e)}") from e

    return {"data": results_list, "total_count": total_count}
