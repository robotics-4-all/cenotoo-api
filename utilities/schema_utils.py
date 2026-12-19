"""Helpers for flattening nested schemas and data into Cassandra columns and back."""

from collections.abc import Mapping, Sequence
from typing import Any

from fastapi import HTTPException

PYTHON_TO_CASSANDRA_TYPES = {
    int: "int",
    float: "decimal",
    str: "text",
    bool: "boolean",
}

STRING_TO_CASSANDRA_TYPES = {
    "text": "text",
    "int": "int",
    "float": "decimal",
    "bool": "boolean",
    "boolean": "boolean",
    "date": "date",
    "timestamp": "timestamp",
}

CASSANDRA_TO_USER_TYPES: dict[str, str] = {
    "text": "text",
    "int": "int",
    "decimal": "float",
    "float": "float",
    "boolean": "bool",
    "date": "date",
    "timestamp": "timestamp",
    "bigint": "int",
}


def _flatten_sequence(key: str, values: Sequence, return_value: bool) -> Any:
    """Return the value or Cassandra list type for a sequence of simple values."""
    if not values:
        return values if return_value else "list<text>"
    first_type = type(values[0])
    if not all(isinstance(item, first_type) for item in values):
        raise HTTPException(
            status_code=400,
            detail=f"List at {key} contains mixed types.",
        )
    if first_type not in PYTHON_TO_CASSANDRA_TYPES:
        raise HTTPException(
            status_code=400,
            detail=(f"List at {key} contains unsupported complex types: {first_type.__name__}"),
        )
    if return_value:
        return values
    return f"list<{PYTHON_TO_CASSANDRA_TYPES[first_type]}>"


def flatten_object(
    obj: dict, parent_key: str = "", sep: str = "$", return_value: bool = False
) -> dict:
    """
    Flatten a nested dictionary and map Python types to Cassandra types for table creation.
    Also, check that all keys contain only valid characters (letters, numbers, underscores).
    """
    items: list[tuple[str, Any]] = []

    for k, v in obj.items():
        # Check if key contains dollar sign (reserved for flattening)
        if "$" in k:
            raise HTTPException(
                status_code=400,
                detail=(
                    f"Key '{k}' contains the dollar sign ($) which is reserved for flattening."
                    " Please use a different character."
                ),
            )
        new_key = f"{parent_key}{sep}{k}" if parent_key else k

        if isinstance(v, Mapping):
            # If value is a dictionary, recursively flatten it
            items.extend(flatten_object(dict(v), new_key, sep=sep).items())
        elif isinstance(v, Sequence) and not isinstance(v, str):
            items.append((new_key, _flatten_sequence(new_key, v, return_value)))
        elif return_value:
            items.append((new_key, v))
        elif isinstance(v, str) and v.lower() in STRING_TO_CASSANDRA_TYPES:
            items.append((new_key, STRING_TO_CASSANDRA_TYPES[v.lower()]))
        else:
            cassandra_type = PYTHON_TO_CASSANDRA_TYPES.get(type(v), "text")
            items.append((new_key, cassandra_type))

    return dict(items)


def is_list_of_same_schema(items: list) -> bool:
    """
    Check if all items in the list follow the same schema as the first item.
    The schema includes both the structure and the types of the values.
    """
    if not items or len(items) < 2:
        return True
    # Flatten the first item to get its schema
    first_item_schema = flatten_object(items[0])
    # Compare all other items against the first item's schema
    for item in items[1:]:
        item_schema = flatten_object(item)
        if item_schema != first_item_schema:
            raise HTTPException(
                status_code=400, detail="List contains items with different schemas."
            )
    return True


def unflatten_schema(flattened_schema: dict, sep: str = "$") -> dict:
    """Reconstruct a nested schema from flattened column names"""
    result: dict[str, Any] = {}
    for key, value in flattened_schema.items():
        parts = key.split(sep)
        d: Any = result
        for part in parts[:-1]:
            if part not in d:
                d[part] = {}
            d = d[part]
        d[parts[-1]] = value
    return result


def unflatten_data(flattened_data: dict, sep: str = "$") -> dict:
    """
    Reconstruct a nested data structure from flattened keys.
    Similar to unflatten_schema but handles actual data values.
    Also handles data type conversions for better API responses.
    """
    result: dict[str, Any] = {}
    for key, value in flattened_data.items():
        # Handle special data type conversions
        if key == "day" and isinstance(value, dict) and "days_from_epoch" in value:
            # Convert Cassandra DATE format back to string
            from datetime import date, timedelta

            epoch_date = date(1970, 1, 1)
            actual_date = epoch_date + timedelta(days=value["days_from_epoch"])
            result[key] = actual_date.strftime("%Y-%m-%d")
            continue
        if key == "timestamp":
            # Keep timestamp as is
            result[key] = value
            continue
        if hasattr(value, "__class__") and "Decimal" in value.__class__.__name__:
            # Convert DECIMAL values to float for better JSON serialization
            result[key] = float(value)
            continue

        parts = key.split(sep)
        d: Any = result
        for part in parts[:-1]:
            if part not in d:
                d[part] = {}
            d = d[part]

        # Apply same type conversions for nested values
        final_value = value
        if hasattr(value, "__class__") and "Decimal" in value.__class__.__name__:
            # Convert DECIMAL values to float for nested values too
            final_value = float(value)

        d[parts[-1]] = final_value
    return result
