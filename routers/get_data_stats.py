# pylint: disable=too-many-arguments,too-many-locals
"""Endpoint for computing statistics over collection data."""

import json
import logging
import re
import time
import uuid
from datetime import datetime
from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Query

from config import settings
from core.aggregation import aggregate_data
from core.filters import generate_filter_condition_parameterized, or_to_in
from core.validators import cql_table, quote_cql_identifier
from dependencies import (
    check_project_exists,
    get_organization_id,
    verify_endpoint_access,
)
from utilities.cassandra_connector import get_cassandra_session
from utilities.collection_utils import check_collection_exists, get_collection_by_id
from utilities.organization_utils import get_organization_by_id
from utilities.project_utils import get_project_by_id

logger = logging.getLogger(__name__)

session = get_cassandra_session()

router = APIRouter(dependencies=[Depends(check_project_exists)])
TAG = "Get Data Statistics"

_INTERVAL_RE = re.compile(r"^every_(\d+)_(minutes|hours|days|weeks|months)$")

_schema_cache: dict[tuple, tuple[dict, float]] = {}
_SCHEMA_CACHE_TTL = 60.0


def _get_schema(cassandra_session, org_name: str, project_name: str, collection_name: str) -> dict:
    cache_key = (org_name, project_name, collection_name)
    cached = _schema_cache.get(cache_key)
    if cached and (time.monotonic() - cached[1]) < _SCHEMA_CACHE_TTL:
        return cached[0]

    schema_query = """
    SELECT column_name, type
    FROM system_schema.columns
    WHERE keyspace_name=%s AND table_name=%s
    """
    rows = cassandra_session.execute(schema_query, (org_name, f"{project_name}_{collection_name}"))
    schema = {row.column_name: row.type for row in rows}

    if not schema:
        rows = cassandra_session.execute(
            schema_query,
            (org_name.lower(), f"{project_name.lower()}_{collection_name.lower()}"),
        )
        schema = {row.column_name: row.type for row in rows}

    _schema_cache[cache_key] = (schema, time.monotonic())
    return schema


def _column_identifier(name: str) -> str:
    """Return the Python attribute name the Cassandra driver uses for a column."""
    return (
        name.replace("-", "_")
        .replace("@", "_")
        .replace("%", "")
        .replace(".", "_")
        .replace("/", "_")
        .replace(":", "_")
        .replace(" ", "_")
        .replace("$", "_")
    )


def _build_conditions(
    filters: str | None, ts_from: datetime | None, ts_to: datetime | None
) -> tuple[list[str], list[Any]]:
    """Build parameterized CQL WHERE fragments from JSON filters and a time range."""
    conditions: list[str] = []
    params: list[Any] = []
    if filters:
        for f in json.loads(filters):
            if f["operator"] == "or":
                f = or_to_in(f["operands"])
            frag, fparams = generate_filter_condition_parameterized(
                f["property_name"], f["operator"], f["property_value"]
            )
            if frag:
                conditions.append(frag)
                params.extend(fparams)

    if ts_from and ts_to:
        conditions.append('"timestamp" >= %s AND "timestamp" <= %s')
        params.extend([ts_from, ts_to])
    elif ts_from:
        conditions.append('"timestamp" >= %s')
        params.append(ts_from)
    elif ts_to:
        conditions.append('"timestamp" <= %s')
        params.append(ts_to)
    return conditions, params


def _distinct_statistics(
    organization_name: str,
    project_name: str,
    collection_name: str,
    attribute: str,
    filters: str | None,
    ts_from: datetime | None,
    ts_to: datetime | None,
    order: str | None,
    limit: int | None,
    interval: str | None,
) -> dict:
    """Return distinct values of an attribute with per-key record counts and time bounds."""
    schema = _get_schema(session, organization_name, project_name, collection_name)
    if attribute not in schema:
        raise HTTPException(
            status_code=422,
            detail=f"Attribute '{attribute}' does not exist in the collection schema.",
        )

    table_ref = cql_table(organization_name, f"{project_name}_{collection_name}")
    attribute_column = quote_cql_identifier(attribute, "attribute")
    query = f'SELECT "key", {attribute_column}, "timestamp" FROM {table_ref}'
    conditions, params = _build_conditions(filters, ts_from, ts_to)
    if conditions:
        query += " WHERE " + " AND ".join(conditions)
    query += " LIMIT %s ALLOW FILTERING"
    params.append(settings.max_stats_rows)

    results_list = list(session.execute(query, params))

    if len(results_list) >= settings.max_stats_rows:
        raise HTTPException(
            status_code=400,
            detail=(
                f"Result set too large (≥{settings.max_stats_rows} rows). Narrow your time range "
                "or add filters."
            ),
        )

    column_name = _column_identifier(attribute)
    key_data: dict[str, Any] = {}

    for row in results_list:
        value = getattr(row, column_name)
        key = row.key
        timestamp = row.timestamp

        if hasattr(value, "__class__") and "Decimal" in value.__class__.__name__:
            value = float(value)

        value_str = str(value) if value is not None else "null"

        if key not in key_data:
            key_data[key] = {
                "distinct_values": {},
                "timestamps": [],
                "min_timestamp": timestamp,
                "max_timestamp": timestamp,
            }

        if value_str not in key_data[key]["distinct_values"]:
            key_data[key]["distinct_values"][value_str] = {"value": value, "count": 1}
        else:
            key_data[key]["distinct_values"][value_str]["count"] += 1

        key_data[key]["min_timestamp"] = min(key_data[key]["min_timestamp"], timestamp)
        key_data[key]["max_timestamp"] = max(key_data[key]["max_timestamp"], timestamp)
        key_data[key]["timestamps"].append(timestamp)

    key_stats = [
        {
            "key": key,
            "min_timestamp": data["min_timestamp"].isoformat(),
            "max_timestamp": data["max_timestamp"].isoformat(),
            "total_records": len(data["timestamps"]),
        }
        for key, data in key_data.items()
    ]

    if order:
        key_stats.sort(key=lambda x: x["key"], reverse=order == "desc")

    if limit is not None:
        key_stats = key_stats[:limit]

    interval_buckets = None
    m = _INTERVAL_RE.match(interval) if interval else None
    if m:
        flat = [
            {"key": r.key, "timestamp": r.timestamp, attribute: getattr(r, column_name)}
            for r in results_list
        ]
        if flat:
            interval_buckets = aggregate_data(
                flat, int(m.group(1)), m.group(2), "distinct", attribute, "key"
            )

    return {
        "collection_name": collection_name,
        "stat": "distinct",
        "attribute": attribute,
        "total_keys": len(key_stats),
        "key_statistics": key_stats,
        "interval_buckets": interval_buckets,
    }


def _parse_iso_time(value: str | None, label: str) -> datetime | None:
    """Parse an ISO 8601 query parameter, raising 422 on bad input."""
    if not value:
        return None
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise HTTPException(
            status_code=422, detail=f"Invalid {label} format. Use ISO 8601."
        ) from exc


def _row_to_dict(row: Any, schema: dict) -> dict:
    """Convert a result row to a dict keyed by the original schema column names."""
    row_dict = {}
    for i, column_name in enumerate(row._fields):
        original_name = next(
            (col for col in schema if _column_identifier(col) == column_name),
            column_name,
        )
        value = row[i]
        if hasattr(value, "__class__") and "Decimal" in value.__class__.__name__:
            value = float(value)
        row_dict[original_name] = value
    return row_dict


def _fetch_stat_rows(
    query: str, params: list, stat: str, schema: dict, group_by: str, attribute: str
) -> list[dict]:
    """Run the statistics query and return rows as dicts, capped at max_stats_rows."""
    results = session.execute(query, params)
    if stat == "count":
        results_list = [
            {group_by: getattr(row, group_by), "timestamp": row.timestamp, attribute: 1}
            for row in results
        ]
    else:
        results_list = [_row_to_dict(row, schema) for row in results]

    if len(results_list) >= settings.max_stats_rows:
        raise HTTPException(
            status_code=400,
            detail=(
                f"Result set too large (≥{settings.max_stats_rows} rows). Narrow your time "
                "range or add filters."
            ),
        )
    return results_list


def _aggregate_statistics(
    organization_name: str,
    project_name: str,
    collection_name: str,
    attribute: str,
    stat: str,
    group_by: str | None,
    filters: str | None,
    ts_from: datetime | None,
    ts_to: datetime | None,
    interval: str | None,
) -> list[dict]:
    """Compute non-distinct statistics for one attribute, optionally bucketed by interval."""
    schema = _get_schema(session, organization_name, project_name, collection_name)
    table_ref = cql_table(organization_name, f"{project_name}_{collection_name}")

    if attribute not in schema:
        raise HTTPException(
            status_code=422,
            detail=f"Attribute '{attribute}' does not exist in the collection schema.",
        )
    if group_by and group_by not in schema:
        raise HTTPException(
            status_code=422,
            detail=f"Group by field '{group_by}' does not exist in the collection schema.",
        )

    final_group_by = group_by or "key"
    group_by_column = quote_cql_identifier(final_group_by, "group by field")
    if stat == "count":
        query = f"SELECT {group_by_column}, timestamp FROM {table_ref}"
    else:
        attribute_column = quote_cql_identifier(attribute, "attribute")
        query = f"SELECT {group_by_column}, timestamp, {attribute_column} FROM {table_ref}"

    conditions, params = _build_conditions(filters, ts_from, ts_to)
    if conditions:
        query += " WHERE " + " AND ".join(conditions)
    query += " LIMIT %s ALLOW FILTERING"
    params.append(settings.max_stats_rows)

    try:
        results_list = _fetch_stat_rows(query, params, stat, schema, final_group_by, attribute)
        if not interval:
            return results_list
        m = _INTERVAL_RE.match(interval)
        assert m is not None
        return aggregate_data(
            results_list, int(m.group(1)), m.group(2), stat, attribute, final_group_by
        )
    except HTTPException:
        raise
    except Exception as e:
        logger.error("Query execution failed", exc_info=True)
        raise HTTPException(status_code=500, detail=f"Query execution failed: {str(e)}") from e


@router.get(
    "/projects/{project_id}/collections/{collection_id}/statistics",
    tags=[TAG],
    dependencies=[Depends(check_collection_exists), Depends(verify_endpoint_access)],
)
async def get_collection_statistics(
    project_id: uuid.UUID,
    collection_id: uuid.UUID,
    attribute: str = Query(None, description="Attribute to perform statistics on"),
    stat: str = Query(
        "avg",
        enum=["avg", "max", "min", "sum", "count", "distinct", "p50", "p90", "p95", "p99"],
        description="Statistical operation to perform",
    ),
    interval: str | None = Query(
        None, description="Interval for time bucketing, e.g. every_1_hours"
    ),
    start_time: str = Query(None, description="Start time in format YYYY-MM-DDTHH:MM:SSZ"),
    end_time: str = Query(None, description="End time in format YYYY-MM-DDTHH:MM:SSZ"),
    filters: str | None = Query(None),
    order: str | None = Query(None, enum=["asc", "desc"]),
    group_by: str | None = Query(None),
    limit: int | None = Query(None, description="Maximum number of results to return"),
):
    """Retrieve aggregated statistics for a collection's data."""
    organization_id = get_organization_id(project_id)
    # Get names from IDs
    organization = get_organization_by_id(organization_id)
    organization_name = organization.organization_name
    project_name = get_project_by_id(project_id, organization_id).project_name
    collection_name = get_collection_by_id(
        collection_id, project_id, organization_id
    ).collection_name

    ts_from = _parse_iso_time(start_time, "start_time")
    ts_to = _parse_iso_time(end_time, "end_time")

    if interval and not _INTERVAL_RE.match(interval):
        raise HTTPException(
            status_code=422,
            detail="interval must be in format 'every_N_<minutes|hours|days|weeks|months>'",
        )

    if not attribute:
        detail = (
            "attribute is required when stat=distinct"
            if stat == "distinct"
            else "Attribute is required for non-distinct statistics"
        )
        raise HTTPException(status_code=422, detail=detail)

    if stat == "distinct":
        try:
            return _distinct_statistics(
                organization_name,
                project_name,
                collection_name,
                attribute,
                filters,
                ts_from,
                ts_to,
                order,
                limit,
                interval,
            )
        except HTTPException:
            raise
        except Exception as e:
            raise HTTPException(
                status_code=500, detail=f"Failed to retrieve distinct values: {str(e)}"
            ) from e

    aggregated_data = _aggregate_statistics(
        organization_name,
        project_name,
        collection_name,
        attribute,
        stat,
        group_by,
        filters,
        ts_from,
        ts_to,
        interval,
    )

    if order:
        stat_key = f"{stat}_{attribute}"

        def _sort_key(x: dict) -> tuple:
            val = x.get(stat_key)
            return (val is None, val if val is not None else 0)

        aggregated_data.sort(key=_sort_key, reverse=order == "desc")

    if limit is not None:
        aggregated_data = aggregated_data[:limit]

    return aggregated_data
