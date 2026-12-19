"""Database helpers for collections and their Cassandra tables."""

import datetime
import logging
import uuid
from typing import Any

from confluent_kafka import KafkaError, KafkaException
from confluent_kafka.admin import NewTopic
from fastapi import HTTPException, status

from core.validators import cql_table, quote_cql_identifier, validate_cql_identifier
from dependencies import get_organization_id
from models.collection_models import CollectionCreateRequest, CollectionUpdateRequest
from utilities.cassandra_connector import get_cassandra_session
from utilities.kafka_connector import get_kafka_admin_client
from utilities.organization_utils import create_keyspace_in_db, get_organization_by_id
from utilities.postgres_connector import pg_execute, pg_fetchall, pg_fetchone
from utilities.project_utils import get_project_by_id
from utilities.schema_utils import (
    CASSANDRA_TO_USER_TYPES,
    STRING_TO_CASSANDRA_TYPES,
    flatten_object,
    is_list_of_same_schema,
    unflatten_schema,
)

logger = logging.getLogger(__name__)

session = get_cassandra_session()


# Get collection by ID


def get_collection_by_id(
    collection_id: uuid.UUID, project_id: uuid.UUID, organization_id: uuid.UUID
):
    """Return a collection by its ID."""
    return pg_fetchone(
        "SELECT id, collection_name, description, tags, creation_date, project_id, organization_id "
        "FROM collection WHERE id=%s AND project_id=%s AND organization_id=%s",
        (collection_id, project_id, organization_id),
    )


# Insert a new collection into the database


async def insert_collection(
    organization_id: uuid.UUID, project_id: uuid.UUID, data: CollectionCreateRequest
):
    """Insert a new collection into the database."""
    collection_id = uuid.uuid4()
    pg_execute(
        """
        INSERT INTO collection (id, collection_name, creation_date, description,
        organization_id, project_id, tags)
        VALUES (%s, %s, NOW(), %s, %s, %s, %s)
        """,
        (collection_id, data.name, data.description, organization_id, project_id, data.tags),
    )
    return collection_id


# Update an existing collection


async def update_collection_in_db(collection_id: uuid.UUID, data: CollectionUpdateRequest):
    """Update an existing collection in the database."""
    update_query = "UPDATE collection SET "
    update_params: list[Any] = []

    if data.description:
        update_query += "description=%s, "
        update_params.append(data.description)

    if data.tags:
        update_query += "tags=%s, "
        update_params.append(data.tags)

    update_query = update_query.rstrip(", ") + " WHERE id=%s"
    update_params.append(collection_id)

    pg_execute(update_query, tuple(update_params))


# Delete a collection from the database


async def delete_collection_from_db(collection_id: uuid.UUID):
    """Delete a collection from the database."""
    pg_execute("DELETE FROM collection WHERE id=%s", (collection_id,))


# Fetch a collection by its name


async def fetch_collection_by_name(
    organization_id: uuid.UUID, project_id: uuid.UUID, collection_name: str
):
    """Fetch a collection by its name."""
    return pg_fetchone(
        "SELECT * FROM collection WHERE collection_name=%s AND project_id=%s AND "
        "organization_id=%s",
        (collection_name, project_id, organization_id),
    )


SYSTEM_FIELDS = {"key", "timestamp", "day", "id"}


async def fetch_collection_schema(organization_name: str, project_name: str, collection_name: str):
    """Fetch the schema of a collection."""
    schema_query = """
    SELECT column_name, type
    FROM system_schema.columns
    WHERE keyspace_name=%s AND table_name=%s
    """
    rows = session.execute(schema_query, (organization_name, f"{project_name}_{collection_name}"))
    flat_schema = {
        row.column_name: CASSANDRA_TO_USER_TYPES.get(row.type, row.type)
        for row in rows
        if row.column_name not in SYSTEM_FIELDS
    }

    if not flat_schema:
        rows = session.execute(
            schema_query,
            (organization_name.lower(), f"{project_name.lower()}_{collection_name.lower()}"),
        )
        flat_schema = {
            row.column_name: CASSANDRA_TO_USER_TYPES.get(row.type, row.type)
            for row in rows
            if row.column_name not in SYSTEM_FIELDS
        }

    return unflatten_schema(flat_schema)


# Fetch all collections for a project


def fetch_all_collections(organization_id: uuid.UUID, project_id: uuid.UUID):
    """Fetch all collections for a project."""
    return pg_fetchall(
        "SELECT * FROM collection WHERE organization_id=%s AND project_id=%s",
        (organization_id, project_id),
    )


# Create a Cassandra table for the collection


async def create_cassandra_table(
    organization_name: str, project_name: str, data: CollectionCreateRequest
):
    """Create a Cassandra table for the collection."""
    # Ensure the org keyspace exists: orgs seeded directly in Postgres (bootstrap
    # org, reset-admin) never went through org-create, so CREATE TABLE would 500
    # with InvalidRequest. IF NOT EXISTS makes this a safe no-op otherwise.
    await create_keyspace_in_db(organization_name)
    table_ref = cql_table(organization_name, f"{project_name}_{data.name}")
    # If the schema contains lists, ensure they are consistent
    if isinstance(data.collection_schema, list) and not is_list_of_same_schema(
        data.collection_schema
    ):
        raise HTTPException(
            status_code=400, detail="The provided schema contains lists with inconsistent types."
        )
    flattened_schema = flatten_object(data.collection_schema)
    flattened_schema["timestamp"] = "TIMESTAMP"
    flattened_schema["day"] = "DATE"
    flattened_schema["id"] = "UUID"
    # Check for key column, if not present add it
    has_key = any(key.lower() == "key" for key in flattened_schema)
    if not has_key:
        flattened_schema["key"] = "TEXT"
    columns = ", ".join(
        [
            f"{quote_cql_identifier(col_name, 'column')} {col_type}"
            for col_name, col_type in flattened_schema.items()
        ]
    )
    primary_key = "((day, key), timestamp, id)"
    create_table_query = f"""
    CREATE TABLE IF NOT EXISTS {table_ref} (
        {columns},
        PRIMARY KEY {primary_key}
    ) WITH CLUSTERING ORDER BY (timestamp DESC)
    """
    try:
        session.execute(create_table_query)
    except Exception as e:
        raise HTTPException(
            status_code=500, detail=f"Failed to create the Cassandra table: {str(e)}"
        ) from e


# Delete a Cassandra table


async def delete_cassandra_table(
    organization_id: uuid.UUID, project_id: uuid.UUID, collection_id: uuid.UUID
):
    """Delete a Cassandra table."""
    keyspace_name = get_organization_by_id(organization_id).organization_name
    table_name = (
        f"{get_project_by_id(project_id, organization_id).project_name}_"
        f"{get_collection_by_id(collection_id, project_id, organization_id).collection_name}"
    )
    query = f"DROP TABLE IF EXISTS {cql_table(keyspace_name, table_name)}"
    session.execute(query)


# Create a Kafka topic


async def create_kafka_topic(organization_name: str, project_name: str, collection_name: str):
    """Create a Kafka topic for the collection."""
    kafka_topic_name = f"{organization_name}.{project_name}.{collection_name}"
    kafka_admin_client = get_kafka_admin_client()
    print(kafka_admin_client)
    new_topic = NewTopic(kafka_topic_name, num_partitions=1, replication_factor=1)
    fs = kafka_admin_client.create_topics([new_topic])
    for topic, f in fs.items():
        try:
            f.result()  # The result itself is None
            print(f"Topic {topic} created successfully")
        except KafkaException as e:
            # A failed create can leave the topic behind; reuse it like CREATE TABLE IF NOT EXISTS
            if e.args[0].code() == KafkaError.TOPIC_ALREADY_EXISTS:
                continue
            raise HTTPException(
                status_code=500, detail=f"Failed to create Kafka topic {topic}: {str(e)}"
            ) from e
        except Exception as e:
            print(f"Failed to create topic {topic}: {e}")
            raise HTTPException(
                status_code=500, detail=f"Failed to create Kafka topic {topic}: {str(e)}"
            ) from e


# Delete a Kafka topic


async def delete_kafka_topic(organization_name: str, project_name: str, collection_name: str):
    """Delete a Kafka topic for the collection."""
    kafka_topic_name = f"{organization_name}.{project_name}.{collection_name}"
    kafka_admin_client = get_kafka_admin_client()
    try:
        # Delete the topic and get the futures
        fs = kafka_admin_client.delete_topics([kafka_topic_name])

        # Wait for operation to complete and check results
        for topic, f in fs.items():
            try:
                f.result(timeout=30)  # 30-second timeout
                print(f"Topic {topic} deleted successfully")
            except Exception as e:
                print(f"Failed to delete topic {topic}: {e}")
                raise HTTPException(
                    status_code=500, detail=f"Failed to delete Kafka topic {topic}: {str(e)}"
                ) from e
    except Exception as e:
        raise HTTPException(
            status_code=500, detail=f"Failed to delete Kafka topic {kafka_topic_name}: {str(e)}"
        ) from e


def table_name_is_taken(organization_id: uuid.UUID, table_name: str) -> bool:
    """Check if a collection already uses this Cassandra table.

    Project "a_b" with collection "c" and project "a" with collection "b_c" both map to "a_b_c".
    """
    return bool(
        pg_fetchone(
            "SELECT c.id FROM collection c JOIN project p ON p.id = c.project_id "
            "WHERE c.organization_id=%s AND p.project_name || '_' || c.collection_name = %s",
            (organization_id, table_name),
        )
    )


def check_collection_exists(collection_id: uuid.UUID, project_id: uuid.UUID):
    """Check if a collection exists and return it."""
    collection = get_collection_by_id(collection_id, project_id, get_organization_id(project_id))
    if not collection:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Collection not found.")
    return collection


async def alter_cassandra_table_add_columns(
    organization_name: str, project_name: str, collection_name: str, fields: dict[str, str]
) -> list[str]:
    """Add new columns to a collection's Cassandra table and return them."""
    validate_cql_identifier(organization_name, "keyspace")
    validate_cql_identifier(project_name, "project")
    validate_cql_identifier(collection_name, "collection")

    keyspace_name = organization_name
    table_name = f"{project_name}_{collection_name}"
    table_ref = cql_table(keyspace_name, table_name)

    existing_query = (
        "SELECT column_name FROM system_schema.columns WHERE keyspace_name=%s AND table_name=%s"
    )
    existing_rows = session.execute(existing_query, (keyspace_name, table_name))
    existing_cols = {row.column_name for row in existing_rows}

    added: list[str] = []
    for col, user_type in fields.items():
        if col in SYSTEM_FIELDS:
            raise HTTPException(status_code=400, detail=f"Cannot add system field '{col}'.")
        cql_type = STRING_TO_CASSANDRA_TYPES.get(user_type.lower())
        if cql_type is None:
            raise HTTPException(
                status_code=400, detail=f"Unsupported type '{user_type}' for field '{col}'."
            )
        if col in existing_cols:
            raise HTTPException(status_code=409, detail=f"Field '{col}' already exists.")
        try:
            session.execute(
                f"ALTER TABLE {table_ref} ADD {quote_cql_identifier(col, 'column')} {cql_type}"
            )
            added.append(col)
        except Exception as e:
            raise HTTPException(
                status_code=500, detail=f"Failed to add column '{col}': {str(e)}"
            ) from e
    return added


async def alter_cassandra_table_drop_columns(
    organization_name: str, project_name: str, collection_name: str, fields: list[str]
) -> list[str]:
    """Drop columns from a collection's Cassandra table and return them."""
    validate_cql_identifier(organization_name, "keyspace")
    validate_cql_identifier(project_name, "project")
    validate_cql_identifier(collection_name, "collection")

    keyspace_name = organization_name
    table_name = f"{project_name}_{collection_name}"
    table_ref = cql_table(keyspace_name, table_name)

    existing_query = (
        "SELECT column_name FROM system_schema.columns WHERE keyspace_name=%s AND table_name=%s"
    )
    existing_rows = session.execute(existing_query, (keyspace_name, table_name))
    existing_cols = {row.column_name for row in existing_rows}

    removed: list[str] = []
    for col in fields:
        if col in SYSTEM_FIELDS:
            raise HTTPException(status_code=400, detail=f"Cannot remove system field '{col}'.")
        if col not in existing_cols:
            raise HTTPException(status_code=404, detail=f"Field '{col}' does not exist.")
        try:
            session.execute(f"ALTER TABLE {table_ref} DROP {quote_cql_identifier(col, 'column')}")
            removed.append(col)
        except Exception as e:
            raise HTTPException(
                status_code=500, detail=f"Failed to drop column '{col}': {str(e)}"
            ) from e
    return removed


async def insert_data_into_table(
    organization_name: str, project_name: str, collection_name: str, records: list[dict]
):
    """Insert data records into a Cassandra table."""
    validate_cql_identifier(organization_name, "keyspace")
    validate_cql_identifier(project_name, "project")
    validate_cql_identifier(collection_name, "collection")
    table_ref = cql_table(organization_name, f"{project_name}_{collection_name}")

    # Loop through each record and insert it into the table
    for record in records:
        flattened_record = flatten_object(record, return_value=True)

        # Ensure 'timestamp' is in the record and convert to datetime object
        # (schema expects TIMESTAMP)
        if not any(key.lower() == "timestamp" for key in flattened_record):
            flattened_record["timestamp"] = datetime.datetime.utcnow()
        elif isinstance(flattened_record["timestamp"], str):
            try:
                # Parse string to datetime object (schema expects TIMESTAMP)
                flattened_record["timestamp"] = datetime.datetime.fromisoformat(
                    flattened_record["timestamp"].replace("Z", "+00:00")
                )
            except ValueError:
                flattened_record["timestamp"] = datetime.datetime.utcnow()
        elif not isinstance(flattened_record["timestamp"], datetime.datetime):
            # If it's not a datetime object, use current time
            flattened_record["timestamp"] = datetime.datetime.utcnow()

        # Extract day field as date object (schema expects DATE type)
        flattened_record["day"] = flattened_record["timestamp"].date()
        # Extract the column names and values for insertion
        column_names = ", ".join(quote_cql_identifier(key, "column") for key in flattened_record)
        placeholders = ", ".join(["%s" for _ in flattened_record.values()])
        values = list(flattened_record.values())
        # Insert the record into the table
        insert_query = f"""
        INSERT INTO {table_ref} ({column_names})
        VALUES ({placeholders})
        """
        try:
            session.execute(insert_query, values)
        except Exception as e:
            raise HTTPException(
                status_code=500,
                detail=f"Failed to insert data into Cassandra: {str(e)}",
            ) from e
