"""Tests for the CQL statement builders in core/cql.py."""

import pytest

from core import cql
from core.exceptions import ValidationError

TABLE = '"acme"."iot_sensors"'


def test_select_all_columns():
    """Verify a plain SELECT of every column."""
    assert cql.select(TABLE) == 'SELECT * FROM "acme"."iot_sensors"'


def test_select_with_conditions_limit_and_filtering():
    """Verify conditions are joined with AND and LIMIT is a bind marker."""
    query = cql.select(
        TABLE,
        '"key", "temp"',
        ['"key" = %s', '"timestamp" >= %s'],
        limit=True,
        allow_filtering=True,
    )
    assert query == (
        'SELECT "key", "temp" FROM "acme"."iot_sensors" '
        'WHERE "key" = %s AND "timestamp" >= %s LIMIT %s ALLOW FILTERING'
    )


def test_select_distinct():
    """Verify DISTINCT is placed before the column list."""
    query = cql.select(TABLE, cql.columns(["day", "key"]), ['"key" = %s'], distinct=True)
    assert query == 'SELECT DISTINCT "day", "key" FROM "acme"."iot_sensors" WHERE "key" = %s'


def test_columns_escapes_double_quotes():
    """Verify column names are quoted and embedded quotes doubled."""
    assert cql.columns(['a"b', "c"]) == '"a""b", "c"'


def test_delete_requires_condition():
    """Verify a DELETE without conditions is refused."""
    with pytest.raises(ValueError):
        cql.delete(TABLE, [])


def test_delete():
    """Verify a DELETE joins its conditions with AND."""
    query = cql.delete(TABLE, ['"day" = %s', '"key" = %s'])
    assert query == 'DELETE FROM "acme"."iot_sensors" WHERE "day" = %s AND "key" = %s'


def test_insert():
    """Verify an INSERT has one bind marker per column."""
    query = cql.insert(TABLE, ["key", "temp"])
    assert query == 'INSERT INTO "acme"."iot_sensors" ("key", "temp") VALUES (%s, %s)'


def test_create_table():
    """Verify CREATE TABLE quotes column names and keeps key and order."""
    query = cql.create_table(
        TABLE, {"temp": "FLOAT", "key": "TEXT"}, "((day, key), timestamp)", "timestamp DESC"
    )
    assert query == (
        'CREATE TABLE IF NOT EXISTS "acme"."iot_sensors" ("temp" FLOAT, "key" TEXT, '
        "PRIMARY KEY ((day, key), timestamp)) WITH CLUSTERING ORDER BY (timestamp DESC)"
    )


def test_drop_table():
    """Verify DROP TABLE text."""
    assert cql.drop_table(TABLE) == 'DROP TABLE IF EXISTS "acme"."iot_sensors"'


def test_add_and_drop_column():
    """Verify ALTER TABLE statements quote the column name."""
    assert cql.add_column(TABLE, 'x"y', "INT") == (
        'ALTER TABLE "acme"."iot_sensors" ADD "x""y" INT'
    )
    assert cql.drop_column(TABLE, "temp") == 'ALTER TABLE "acme"."iot_sensors" DROP "temp"'


def test_create_keyspace():
    """Verify CREATE KEYSPACE text and replication settings."""
    assert cql.create_keyspace("acme", 2) == (
        'CREATE KEYSPACE IF NOT EXISTS "acme" WITH replication = '
        "{'class': 'SimpleStrategy', 'replication_factor': '2'}"
    )


def test_drop_keyspace():
    """Verify DROP KEYSPACE text."""
    assert cql.drop_keyspace("acme") == 'DROP KEYSPACE IF EXISTS "acme"'


@pytest.mark.parametrize("name", ['ac"me', "acme; DROP", "", "a b"])
def test_keyspace_builders_reject_unsafe_names(name):
    """Verify keyspace builders reject names outside the allowed characters."""
    with pytest.raises(ValidationError):
        cql.create_keyspace(name, 2)
    with pytest.raises(ValidationError):
        cql.drop_keyspace(name)
