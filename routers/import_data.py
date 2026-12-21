# pylint: disable=too-many-locals
"""Endpoint for bulk importing records into a collection."""

import asyncio
import csv
import datetime
import io
import json
import logging
import uuid
from typing import Any

from fastapi import APIRouter, BackgroundTasks, Depends, File, HTTPException, Query, UploadFile

from dependencies import (
    check_project_exists,
    get_organization_id,
    verify_write_access,
)
from routers.send_data import send_to_kafka, validate_message_against_simple_schema
from utilities.collection_utils import (
    check_collection_exists,
    fetch_collection_schema,
    get_collection_by_id,
    insert_data_into_table,
)
from utilities.organization_utils import get_organization_by_id
from utilities.project_utils import get_project_by_id
from utilities.rule_utils import evaluate_and_fire_rules

logger = logging.getLogger(__name__)
router = APIRouter(dependencies=[Depends(check_project_exists)])
TAG = "Data Import"


def _coerce_csv_value(value: str, expected_type: str | None) -> Any:
    """Convert a CSV string to the schema type; leave it unchanged if conversion fails."""
    try:
        if expected_type == "int":
            return int(value)
        if expected_type == "float":
            return float(value)
    except ValueError:
        return value  # Let validation catch it
    if expected_type == "bool":
        return str(value).lower() in ("true", "1", "yes", "y")
    return value


def _parse_csv(text_content: str, schema: dict) -> list[dict[str, Any]]:
    """Parse CSV text into records typed according to the collection schema."""
    return [
        {k: _coerce_csv_value(v, schema.get(k)) for k, v in row.items() if v}
        for row in csv.DictReader(io.StringIO(text_content))
    ]


def _parse_json(text_content: str) -> list[dict[str, Any]]:
    """Parse a JSON array, a single JSON object, or NDJSON text into records."""
    try:
        parsed = json.loads(text_content)
    except json.JSONDecodeError:
        return [json.loads(line) for line in text_content.splitlines() if line.strip()]
    return parsed if isinstance(parsed, list) else [parsed]


def _prepare_message(
    index: int, original_message: dict, schema: dict
) -> tuple[dict | None, str | None]:
    """Validate a record and fill in key, timestamp, day and id. Return (message, error)."""
    is_valid, error_msg = validate_message_against_simple_schema(original_message, schema)
    if not is_valid:
        return None, error_msg

    message = original_message.copy()
    message.setdefault("key", "key")
    if "timestamp" not in message:
        ts = datetime.datetime.now(datetime.UTC) + datetime.timedelta(milliseconds=index)
        message["timestamp"] = ts.strftime("%Y-%m-%dT%H:%M:%S.%fZ")

    try:
        timestamp_dt = datetime.datetime.fromisoformat(message["timestamp"].replace("Z", "+00:00"))
    except ValueError:
        return None, f"Invalid timestamp format: {message.get('timestamp')}"
    message["day"] = timestamp_dt.strftime("%Y-%m-%d")

    final_is_valid, final_error = validate_message_against_simple_schema(message, schema)
    if not final_is_valid:
        return None, final_error
    message["id"] = uuid.uuid4()
    return message, None


@router.post(
    "/projects/{project_id}/collections/{collection_id}/import",
    tags=[TAG],
    dependencies=[Depends(check_collection_exists), Depends(verify_write_access)],
)
async def import_data(
    project_id: uuid.UUID,
    collection_id: uuid.UUID,
    background_tasks: BackgroundTasks,
    file: UploadFile = File(...),
    evaluate_rules: bool = Query(
        True, description="Evaluate collection rules on the imported records."
    ),
):
    """Import records from an uploaded file into the collection."""
    organization_id = get_organization_id(project_id)
    organization_name = get_organization_by_id(organization_id).organization_name
    project_name = get_project_by_id(project_id, organization_id).project_name
    collection = get_collection_by_id(collection_id, project_id, organization_id)
    collection_name = collection.collection_name
    topic_name = f"{organization_name}.{project_name}.{collection_name}"

    schema = await fetch_collection_schema(organization_name, project_name, collection_name)
    if not schema:
        raise HTTPException(
            status_code=400, detail=f"Collection '{collection_name}' does not have a defined schema"
        )

    content = await file.read()
    if len(content) > 50 * 1024 * 1024:
        raise HTTPException(status_code=400, detail="File too large (max 50MB)")

    filename = file.filename.lower() if file.filename else ""
    try:
        text_content = content.decode("utf-8")
        if filename.endswith(".csv") or file.content_type == "text/csv":
            records = _parse_csv(text_content, schema)
        else:
            records = _parse_json(text_content)
    except Exception as e:
        raise HTTPException(status_code=400, detail=f"Failed to parse file: {str(e)}") from e

    valid_messages = []
    errors = []
    for i, original_message in enumerate(records):
        message, error = _prepare_message(i, original_message, schema)
        if message is None:
            errors.append({"row": i, "error": error})
        else:
            valid_messages.append(message)

    direct_write_failed = False
    if valid_messages:
        await asyncio.to_thread(send_to_kafka, topic_name, valid_messages)
        try:
            await insert_data_into_table(
                organization_name, project_name, collection_name, valid_messages
            )
        except HTTPException:
            # Kafka already has the records and the writer will store them.
            logger.warning(
                "Direct Cassandra write failed for %s; relying on the Kafka writer",
                topic_name,
                exc_info=True,
            )
            direct_write_failed = True
        if evaluate_rules:
            background_tasks.add_task(
                evaluate_and_fire_rules, project_id, collection_id, valid_messages
            )

    return {
        "imported": len(valid_messages),
        "direct_write_failed": direct_write_failed,
        "skipped": len(errors),
        "errors": errors,
        "total": len(records),
    }
