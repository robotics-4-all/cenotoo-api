"""Builders for CQL statements whose identifiers cannot be bound as parameters.

Cassandra only binds values, so keyspace, table and column names must be part of
the statement text. Every builder here quotes the names it receives and returns
statement text with ``%s`` markers; callers pass the values to ``execute``.
"""

from collections.abc import Iterable, Mapping

from core.validators import quote_cql_identifier, validate_cql_identifier


def columns(names: Iterable[str]) -> str:
    """Return a comma-separated list of quoted column names."""
    return ", ".join(quote_cql_identifier(name, "column") for name in names)


def select(
    table_ref: str,
    expressions: str = "*",
    conditions: Iterable[str] = (),
    *,
    distinct: bool = False,
    limit: bool = False,
    allow_filtering: bool = False,
) -> str:
    """Build a SELECT statement.

    Args:
        table_ref: Quoted table reference from ``core.validators.cql_table``.
        expressions: Selected columns or aggregate expressions, already quoted.
        conditions: WHERE conditions that use ``%s`` for values; joined with AND.
        distinct: Add DISTINCT.
        limit: Add ``LIMIT %s``; the caller binds the row limit.
        allow_filtering: Add ALLOW FILTERING.
    """
    parts = ["SELECT"]
    if distinct:
        parts.append("DISTINCT")
    parts += [expressions, "FROM", table_ref]
    conditions = list(conditions)
    if conditions:
        parts += ["WHERE", " AND ".join(conditions)]
    if limit:
        parts.append("LIMIT %s")
    if allow_filtering:
        parts.append("ALLOW FILTERING")
    return " ".join(parts)


def delete(table_ref: str, conditions: Iterable[str]) -> str:
    """Build a DELETE statement; conditions use ``%s`` for values."""
    conditions = list(conditions)
    if not conditions:
        raise ValueError("DELETE needs at least one condition")
    return " ".join(["DELETE FROM", table_ref, "WHERE", " AND ".join(conditions)])


def insert(table_ref: str, names: Iterable[str]) -> str:
    """Build an INSERT statement with one ``%s`` marker per column."""
    names = list(names)
    placeholders = ", ".join("%s" for _ in names)
    return "".join(
        ["INSERT INTO ", table_ref, " (", columns(names), ") VALUES (", placeholders, ")"]
    )


def create_table(
    table_ref: str, column_types: Mapping[str, str], primary_key: str, clustering_order: str
) -> str:
    """Build a CREATE TABLE IF NOT EXISTS statement.

    Args:
        table_ref: Quoted table reference.
        column_types: Column name to CQL type; names are quoted here.
        primary_key: Primary key definition, e.g. ``((day, key), timestamp, id)``.
        clustering_order: Clustering order, e.g. ``timestamp DESC``.
    """
    definitions = ", ".join(
        quote_cql_identifier(name, "column") + " " + cql_type
        for name, cql_type in column_types.items()
    )
    return "".join(
        [
            "CREATE TABLE IF NOT EXISTS ",
            table_ref,
            " (",
            definitions,
            ", PRIMARY KEY ",
            primary_key,
            ") WITH CLUSTERING ORDER BY (",
            clustering_order,
            ")",
        ]
    )


def drop_table(table_ref: str) -> str:
    """Build a DROP TABLE IF EXISTS statement."""
    return "DROP TABLE IF EXISTS " + table_ref


def add_column(table_ref: str, name: str, cql_type: str) -> str:
    """Build an ALTER TABLE ... ADD statement."""
    return " ".join(
        ["ALTER TABLE", table_ref, "ADD", quote_cql_identifier(name, "column"), cql_type]
    )


def drop_column(table_ref: str, name: str) -> str:
    """Build an ALTER TABLE ... DROP statement."""
    return " ".join(["ALTER TABLE", table_ref, "DROP", quote_cql_identifier(name, "column")])


def create_keyspace(keyspace: str, replication_factor: int) -> str:
    """Build a CREATE KEYSPACE IF NOT EXISTS statement with SimpleStrategy."""
    validate_cql_identifier(keyspace, "keyspace")
    replication = (
        "{'class': 'SimpleStrategy', 'replication_factor': '" + str(int(replication_factor)) + "'}"
    )
    return " ".join(
        [
            "CREATE KEYSPACE IF NOT EXISTS",
            quote_cql_identifier(keyspace, "keyspace"),
            "WITH replication =",
            replication,
        ]
    )


def drop_keyspace(keyspace: str) -> str:
    """Build a DROP KEYSPACE IF EXISTS statement."""
    validate_cql_identifier(keyspace, "keyspace")
    return "DROP KEYSPACE IF EXISTS " + quote_cql_identifier(keyspace, "keyspace")
