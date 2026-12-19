"""Endpoint for sending records to a collection's Kafka topic."""

import asyncio
import json
import logging
import uuid
from datetime import UTC, datetime
from typing import Any

from fastapi import APIRouter, BackgroundTasks, Body, Depends, HTTPException

from dependencies import (
    check_project_exists,
    get_organization_id,
    verify_write_access,
)
from utilities.collection_utils import (
    check_collection_exists,
    fetch_collection_schema,
    get_collection_by_id,
)
from utilities.kafka_connector import get_kafka_producer
from utilities.organization_utils import get_organization_by_id
from utilities.project_utils import get_project_by_id
from utilities.rule_utils import evaluate_and_fire_rules

logger = logging.getLogger(__name__)
router = APIRouter(dependencies=[Depends(check_project_exists)])
TAG = "Send Data"


def convert_simple_schema_to_jsonschema(simple_schema: dict[str, str]) -> dict:
    """
    Convert simplified schema format to proper JSON Schema format
    """
    type_mapping = {
        "text": "string",
        "int": "integer",
        "float": "number",
        "bool": "boolean",
        "date": "string",  # Will add format validation
        "timestamp": "string",  # Will add format validation
    }

    properties = {}
    required_fields = []

    for field_name, field_type in simple_schema.items():
        json_type = type_mapping.get(field_type, "string")

        property_def = {"type": json_type}

        # Add format validation for special types
        if field_type == "date":
            property_def["format"] = "date"
        elif field_type == "timestamp":
            property_def["pattern"] = r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z?$"

        properties[field_name] = property_def
        required_fields.append(field_name)

    return {
        "type": "object",
        "properties": properties,
        "required": required_fields,
        "additionalProperties": False,  # Don't allow extra fields
    }


_TYPE_CHECKS: dict[str, tuple[type | tuple[type, ...], str]] = {
    "int": (int, "integer"),
    "float": ((int, float), "number"),
    "text": (str, "string"),
    "bool": (bool, "boolean"),
}


def _is_valid_date(value: str) -> bool:
    try:
        datetime.strptime(value, "%Y-%m-%d")
    except ValueError:
        return False
    return True


def _is_valid_timestamp(value: str) -> bool:
    try:
        datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return False
    return True


def _field_type_error(field_name: str, expected_type: str, value: Any) -> str | None:
    """Return an error message if ``value`` does not match ``expected_type``."""
    if value is None:
        if field_name in ("key", "timestamp"):
            return f"Field '{field_name}' cannot be null"
        return None
    if expected_type in _TYPE_CHECKS:
        python_type, label = _TYPE_CHECKS[expected_type]
        if not isinstance(value, python_type):
            return f"Field '{field_name}' should be {label}, got {type(value).__name__}"
        return None
    if not isinstance(value, str):
        return None
    if expected_type == "date" and not _is_valid_date(value):
        return f"Field '{field_name}' should be valid date format (YYYY-MM-DD)"
    if expected_type == "timestamp" and not _is_valid_timestamp(value):
        return f"Field '{field_name}' should be valid timestamp format (ISO 8601)"
    return None


def validate_message_against_simple_schema(
    message: dict, simple_schema: dict[str, str]
) -> tuple[bool, str]:
    """
    Validate message against simplified schema format
    """
    errors = []

    # Check for required fields (excluding auto-generated ones)
    auto_generated_fields = {"key", "timestamp", "day"}
    required_fields = set(simple_schema.keys()) - auto_generated_fields
    message_fields = set(message.keys()) - auto_generated_fields

    # Check for missing required fields
    missing_fields = required_fields - message_fields
    if missing_fields:
        errors.append(f"Missing required fields: {', '.join(missing_fields)}")

    # Check for extra fields
    extra_fields = message_fields - set(simple_schema.keys())
    if extra_fields:
        errors.append(f"Extra fields not allowed: {', '.join(extra_fields)}")

    # Validate field types, allow None (null) values for all fields except
    # 'key' and 'timestamp'
    for field_name, expected_type in simple_schema.items():
        if field_name in message:
            error = _field_type_error(field_name, expected_type, message[field_name])
            if error:
                errors.append(error)
    return len(errors) == 0, "; ".join(errors)


def prepare_messages(data: dict | list[dict], schema: dict[str, str]) -> list[dict]:
    """Validate messages against the schema and add key, timestamp and day.

    Raises:
        HTTPException: 400 listing every invalid message, if any message is invalid.
    """
    # Format data as a list of messages
    messages = [data] if isinstance(data, dict) else data

    valid_messages = []
    invalid_messages = []

    for i, original_message in enumerate(messages):
        # Create a copy to avoid modifying the original
        message = original_message.copy()

        # STEP 1: Validate original message structure against schema (before
        # adding auto-fields)
        is_valid, error_msg = validate_message_against_simple_schema(original_message, schema)

        if not is_valid:
            invalid_messages.append(
                {
                    "message_index": i,
                    "original_message": original_message,
                    "error": error_msg,
                }
            )
            continue

        # STEP 2: Add required auto-generated fields if they don't exist
        if "key" not in message:
            message["key"] = "key"

        if "timestamp" not in message:
            message["timestamp"] = datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
            logger.debug("Added missing 'timestamp' field to message %d", i)
        # Convert the 'timestamp' string to a datetime object and extract 'day'
        try:
            timestamp_dt = datetime.fromisoformat(message["timestamp"].replace("Z", "+00:00"))
            message["day"] = timestamp_dt.strftime("%Y-%m-%d")
        except ValueError:
            invalid_messages.append(
                {
                    "message_index": i,
                    "original_message": original_message,
                    "error": f"Invalid timestamp format: {message.get('timestamp', 'missing')}",
                }
            )
            continue

        # STEP 3: Final validation with all fields
        final_is_valid, final_error = validate_message_against_simple_schema(message, schema)

        if final_is_valid:
            valid_messages.append(message)
        else:
            invalid_messages.append(
                {
                    "message_index": i,
                    "original_message": original_message,
                    "processed_message": message,
                    "error": final_error,
                }
            )

    # If there are invalid messages, return detailed error
    if invalid_messages:
        raise HTTPException(
            status_code=400,
            detail={
                "message": "Some messages failed schema validation",
                "total_messages": len(messages),
                "valid_count": len(valid_messages),
                "invalid_count": len(invalid_messages),
                "invalid_messages": invalid_messages,
                "schema": schema,
            },
        )
    return valid_messages


def send_to_kafka(topic: str, messages: list[dict], timeout: float = 10.0) -> None:
    """Produce messages keyed by their "key" field and wait until Kafka has them all.

    Blocking: call it in a thread from async code.

    Raises:
        HTTPException: 503 if Kafka did not confirm every message within the timeout.
    """
    producer = get_kafka_producer()
    failures: list = []

    def on_delivery(err, _msg):
        if err is not None:
            failures.append(err)

    for message in messages:
        value = json.dumps({k: v for k, v in message.items() if k != "key"}, default=str)
        try:
            producer.produce(topic, key=message["key"], value=value, on_delivery=on_delivery)
        except BufferError:
            producer.flush(timeout)  # local queue full: drain it, then retry once
            producer.produce(topic, key=message["key"], value=value, on_delivery=on_delivery)
        producer.poll(0)

    if producer.flush(timeout) > 0 or failures:
        logger.error("Kafka did not confirm messages for %s: %s", topic, failures[:3])
        raise HTTPException(status_code=503, detail="Kafka is unavailable; data was not stored.")


@router.post(
    "/projects/{project_id}/collections/{collection_id}/send_data",
    tags=[TAG],
    dependencies=[Depends(check_collection_exists), Depends(verify_write_access)],
)
async def send_data_to_collection(
    project_id: uuid.UUID,
    collection_id: uuid.UUID,
    background_tasks: BackgroundTasks,
    data: dict | list[dict] = Body(...),
):
    """Validate and send data to a collection's Kafka topic."""
    organization_id = get_organization_id(project_id)
    organization_name = get_organization_by_id(organization_id).organization_name
    project_name = get_project_by_id(project_id, organization_id).project_name
    collection = get_collection_by_id(collection_id, project_id, organization_id)
    collection_name = collection.collection_name
    topic_name = f"{organization_name}.{project_name}.{collection_name}"

    # Get the collection's schema
    schema = await fetch_collection_schema(organization_name, project_name, collection_name)
    logger.debug("Schema for collection '%s': %s", collection_name, schema)

    if not schema:
        raise HTTPException(
            status_code=400, detail=f"Collection '{collection_name}' does not have a defined schema"
        )

    valid_messages = prepare_messages(data, schema)
    for message in valid_messages:
        message["id"] = str(uuid.uuid4())

    await asyncio.to_thread(send_to_kafka, topic_name, valid_messages)

    background_tasks.add_task(evaluate_and_fire_rules, project_id, collection_id, valid_messages)

    return {
        "message": f"Data sent to collection '{collection_name}' successfully.",
        "processed_count": len(valid_messages),
    }
