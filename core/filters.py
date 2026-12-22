"""Translation of API filter expressions into CQL WHERE conditions."""

from typing import Any

from core.exceptions import ValidationError
from core.validators import quote_cql_identifier

_VALID_OPERATORS = {
    "eq",
    "ne",
    "lt",
    "less",
    "lte",
    "le",
    "gt",
    "greater",
    "gte",
    "ge",
    "in",
    "contains",
    "not_contains",
}

_COMPARISON_SYMBOLS = {
    "eq": "=",
    "ne": "!=",
    "lt": "<",
    "less": "<",
    "lte": "<=",
    "le": "<=",
    "gt": ">",
    "greater": ">",
    "gte": ">=",
    "ge": ">=",
}


def escape_cql_string(value: str) -> str:
    """Escape single quotes in a string for safe CQL execution."""
    return value.replace("'", "''")


def _validate_column_name(name: str) -> str:
    if not name or '"' in name:
        raise ValidationError(detail=f"Invalid filter property name: '{name}'")
    return name


def generate_filter_condition(prop_name: str, operator: str, prop_value: Any) -> str:
    """Generate a CQL filter condition string."""
    if operator not in _VALID_OPERATORS:
        return ""

    _validate_column_name(prop_name)
    quoted_name = quote_cql_identifier(prop_name, "filter property")

    if operator in _COMPARISON_SYMBOLS:
        symbol = _COMPARISON_SYMBOLS[operator]
        if isinstance(prop_value, (int, float)):
            condition = f"{quoted_name} {symbol} {prop_value}"
        else:
            condition = f"{quoted_name} {symbol} '{escape_cql_string(str(prop_value))}'"
    elif operator == "in":
        if all(isinstance(v, (int, float)) for v in prop_value):
            values = ", ".join([str(v) for v in prop_value])
        else:
            values = ", ".join([f"'{escape_cql_string(str(v))}'" for v in prop_value])
        condition = f"{quoted_name} IN ({values})"
    elif operator == "contains":
        condition = f"{quoted_name} CONTAINS '{escape_cql_string(str(prop_value))}'"
    elif operator == "not_contains":
        condition = f"{quoted_name} NOT CONTAINS '{escape_cql_string(str(prop_value))}'"
    else:
        condition = ""
    return condition


def generate_filter_condition_parameterized(
    prop_name: str, operator: str, prop_value: Any
) -> tuple[str, list]:
    """Generate a parameterized CQL filter condition and its bind values."""
    if operator not in _VALID_OPERATORS:
        return "", []

    _validate_column_name(prop_name)
    quoted_name = quote_cql_identifier(prop_name, "filter property")

    if operator in _COMPARISON_SYMBOLS:
        symbol = _COMPARISON_SYMBOLS[operator]
        return f"{quoted_name} {symbol} %s", [prop_value]

    if operator == "in":
        placeholders = ", ".join(["%s"] * len(prop_value))
        return f"{quoted_name} IN ({placeholders})", list(prop_value)

    if operator == "contains":
        return f"{quoted_name} CONTAINS %s", [prop_value]

    if operator == "not_contains":
        return f"{quoted_name} NOT CONTAINS %s", [prop_value]

    return "", []


def or_to_in(operands: list[dict]) -> dict:
    """Collapse an OR group into one IN filter; CQL has no OR.

    shortcut: only eq/in operands on one property, upgrade if multi-column OR is needed.
    """
    names = {o["property_name"] for o in operands}
    if len(names) != 1 or any(o["operator"] not in ("eq", "in") for o in operands):
        raise ValidationError(
            detail="OR filters must use eq/in operators on a single property (CQL has no OR)"
        )
    values: list = []
    for o in operands:
        v = o["property_value"]
        values.extend(v if o["operator"] == "in" else [v])
    return {"property_name": names.pop(), "operator": "in", "property_value": values}
