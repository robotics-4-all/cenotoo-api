"""Project API key utility functions.

This module provides utility functions for generating, managing, and validating
project API keys for authentication and authorization.
"""

import hashlib
import logging
import secrets
import uuid

import psycopg2.extras
from fastapi import HTTPException, status

from utilities.postgres_connector import (
    get_pg_conn,
    pg_execute,
    pg_fetchall,
    pg_fetchone,
    release_pg_conn,
)


def generate_key() -> str:
    """Generate a secure random API key."""
    return secrets.token_hex(32)


def hash_api_key(key: str) -> str:
    """Return the SHA-256 hash of an API key."""
    return hashlib.sha256(key.encode()).hexdigest()


def insert_project_key(project_id: uuid.UUID, key_type: str) -> str:
    """Create and insert a new project API key.

    Args:
        project_id: UUID of the project.
        key_type: Type of the key (read/write/master).

    Returns:
        The generated API key string.

    Raises:
        HTTPException: If key creation fails.
    """
    try:
        key_value = generate_key()
        key_id = uuid.uuid4()

        pg_execute(
            "INSERT INTO api_keys (id, api_key, created_at, key_type, project_id) VALUES (%s, %s, "
            "NOW(), %s, %s)",
            (key_id, hash_api_key(key_value), key_type, project_id),
        )

        return key_value
    except Exception as e:
        logging.error("Error inserting project key: %s", e)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail="Failed to create project key"
        ) from e


def fetch_project_keys_by_category(project_id: uuid.UUID, key_category: str):
    """Retrieve project API keys by category or all keys.

    Args:
        project_id: UUID of the project.
        key_category: Category of keys to fetch ('all', 'read', 'write', 'master').

    Returns:
        List of matching API key records; empty when none exist.

    Raises:
        HTTPException: If the query fails.
    """
    try:
        if key_category == "all":
            keys = pg_fetchall(
                "SELECT id, api_key, key_type, created_at, project_id "
                "FROM api_keys WHERE project_id=%s",
                (project_id,),
            )
        else:
            keys = pg_fetchall(
                "SELECT id, api_key, key_type, created_at, project_id "
                "FROM api_keys WHERE project_id=%s AND key_type=%s",
                (project_id, key_category),
            )
    except BaseException as e:
        logging.error("Error fetching project keys by category: %s", e)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail="Failed to fetch project keys"
        ) from e
    return keys


# Keys reaching a project, mirroring the reach rules of cenotoo_key_authorize:
# legacy keys bound to the project, scoped master keys granted the project's
# organization, and scoped read/write keys of that organization granted the project.
KEYS_REACHING_PROJECT_QUERY = """
    SELECT k.id, k.api_key, k.key_type, k.name, k.created_at,
           CASE WHEN k.project_id IS NOT NULL THEN 'legacy' ELSE 'scoped' END AS scope,
           CASE
               WHEN k.revoked_at IS NOT NULL THEN 'revoked'
               WHEN k.expires_at IS NOT NULL AND k.expires_at <= now() THEN 'expired'
               ELSE 'active'
           END AS status
    FROM api_keys k
    JOIN project p ON p.id = %s
    WHERE (
        k.project_id = p.id
        OR (
            k.project_id IS NULL AND k.key_type = 'master'
            AND EXISTS (
                SELECT 1 FROM api_key_organizations g
                WHERE g.api_key_id = k.id AND g.organization_id = p.organization_id
            )
        )
        OR (
            k.project_id IS NULL AND k.key_type IN ('read', 'write')
            AND k.organization_id = p.organization_id
            AND EXISTS (
                SELECT 1 FROM api_key_projects g
                WHERE g.api_key_id = k.id AND g.project_id = p.id
            )
        )
    )
"""


def fetch_keys_reaching_project(project_id: uuid.UUID, key_category: str):
    """Retrieve legacy and scoped API keys that reach a project.

    Args:
        project_id: UUID of the project.
        key_category: Category of keys to fetch ('all', 'read', 'write', 'master').

    Returns:
        List of key records with id, api_key (hash), key_type, name, created_at,
        scope ('legacy' or 'scoped') and status ('active', 'revoked' or 'expired').

    Raises:
        HTTPException: If the query fails.
    """
    query = KEYS_REACHING_PROJECT_QUERY
    params: tuple = (project_id,)
    if key_category != "all":
        query += " AND k.key_type = %s"
        params = (project_id, key_category)
    query += " ORDER BY k.created_at, k.id"
    try:
        return pg_fetchall(query, params)
    except Exception as e:
        logging.error("Error fetching keys reaching project: %s", e)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail="Failed to fetch project keys"
        ) from e


def update_project_key(key_id: uuid.UUID, current_key_value: str) -> str:
    """Regenerate a project API key.

    Args:
        key_id: UUID of the key to regenerate.
        current_key_value: Current key value for reference.

    Returns:
        The newly generated API key string.

    Raises:
        HTTPException: If key update fails.
    """
    del current_key_value
    try:
        new_key_value = generate_key()

        pg_execute(
            "UPDATE api_keys SET api_key=%s, created_at=NOW() WHERE id=%s",
            (hash_api_key(new_key_value), key_id),
        )

        return new_key_value
    except Exception as e:
        logging.error("Error updating project key: %s", e)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail="Failed to update project key"
        ) from e


def delete_keys_by_category(project_id: uuid.UUID, key_category: str):
    """Delete all project keys of a specific category.

    Args:
        project_id: UUID of the project.
        key_category: Category of keys to delete.

    Returns:
        Success message dictionary.
    """
    removing_keys = fetch_project_keys_by_category(project_id, key_category)
    for key in removing_keys:
        delete_key_by_value(key.id)
    return {"message": "Keys deleted successfully."}


def delete_key_by_value(key_id: uuid.UUID):
    """Delete a specific project API key by its ID.

    Args:
        key_id: UUID of the key to delete.

    Raises:
        HTTPException: If deletion fails.
    """
    try:
        pg_execute("DELETE FROM api_keys WHERE id=%s", (key_id,))
    except Exception as e:
        logging.error("Error deleting key by value: %s", e)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail="Failed to delete project key"
        ) from e


def _find_scoped_key_by_value(key_value: str, project_id: uuid.UUID):
    """Return a scoped key reaching the project whose raw value or fingerprint matches."""
    fingerprint = hash_api_key(key_value)
    for candidate in fetch_keys_reaching_project(project_id, "all"):
        if candidate.api_key in (fingerprint, key_value):
            return candidate
    return None


def get_project_key_by_value(key_value: str, project_id: uuid.UUID):
    """Retrieve a project API key by raw value or stored fingerprint.

    The dashboard key list returns the stored SHA-256 fingerprint, and it passes
    that value back for delete/regenerate. Accept either form so both the raw key
    and the fingerprint resolve to the same row.

    Args:
        key_value: The API key or its stored fingerprint.
        project_id: UUID of the project.

    Returns:
        API key record from database.

    Raises:
        HTTPException: If key not found or query fails.
    """
    try:
        key = pg_fetchone(
            "SELECT id, api_key, key_type, project_id, created_at "
            "FROM api_keys WHERE (api_key=%s OR api_key=%s) AND project_id=%s LIMIT 1",
            (hash_api_key(key_value), key_value, project_id),
        )
    except Exception as e:
        logging.error("Error retrieving project key by value: %s", e)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail="Failed to fetch project key"
        ) from e
    if not key:
        key = _find_scoped_key_by_value(key_value, project_id)
    if not key:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Key not found")
    return key


def get_project_organization_id(project_id: uuid.UUID) -> uuid.UUID | None:
    """Return the organization owning the project, or None if it does not exist."""
    project = pg_fetchone("SELECT organization_id FROM project WHERE id=%s", (project_id,))
    return project.organization_id if project else None


# Key writes on behalf of a scoped master key. They mirror the superadmin helpers
# of utilities.api_keys_utils, but re-check under the row lock that the target is
# a read/write key and record the acting key in api_key_audit.actor_key_id.

MANAGED_KEY_TYPES = ("read", "write")

MANAGED_KEY_VIEW_QUERY = """
    SELECT k.id, k.name, k.key_type, k.created_at,
           CASE WHEN k.project_id IS NOT NULL THEN 'legacy' ELSE 'scoped' END AS scope,
           CASE
               WHEN k.revoked_at IS NOT NULL THEN 'revoked'
               WHEN k.expires_at IS NOT NULL AND k.expires_at <= now() THEN 'expired'
               ELSE 'active'
           END AS status
    FROM api_keys k WHERE k.id = %s
"""


def _run_managed_write(work):
    """Run ``work(cursor)`` in one transaction; non-HTTP errors become a 500."""
    conn = get_pg_conn()
    try:
        with conn.cursor(cursor_factory=psycopg2.extras.NamedTupleCursor) as cur:
            result = work(cur)
        conn.commit()
        return result
    except HTTPException:
        conn.rollback()
        raise
    except Exception as e:
        conn.rollback()
        logging.error("Managed key operation failed (%s)", type(e).__name__)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="API key operation failed",
        ) from e
    finally:
        release_pg_conn(conn)


def _lock_managed_key(cur, key_id: uuid.UUID):
    """Lock a read/write key for update; any other key is reported as not found."""
    cur.execute("SELECT id, key_type, revoked_at FROM api_keys WHERE id = %s FOR UPDATE", (key_id,))
    key = cur.fetchone()
    if key is None or key.key_type not in MANAGED_KEY_TYPES:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="API key not found")
    return key


def _audit_managed(cur, key_id, action, actor, details=None):
    """Write one api_key_audit row naming the acting user and/or key."""
    actor_user_id, actor_key_id = actor
    cur.execute(
        "INSERT INTO api_key_audit (api_key_id, action, actor_user_id, actor_key_id, details) "
        "VALUES (%s, %s, %s, %s, %s)",
        (key_id, action, actor_user_id, actor_key_id, psycopg2.extras.Json(details or {})),
    )


def _fetch_managed_key(cur, key_id: uuid.UUID) -> dict:
    """Return the key fields used by ProjectKeyResponse."""
    cur.execute(MANAGED_KEY_VIEW_QUERY, (key_id,))
    return cur.fetchone()._asdict()


def create_managed_project_key(
    name: str,
    key_type: str,
    organization_id: uuid.UUID,
    project_id: uuid.UUID,
    actor: tuple[uuid.UUID | None, uuid.UUID | None],
) -> tuple[str, dict]:
    """Create a scoped read/write key granted one project.

    Returns:
        Tuple of (raw secret, key dict).
    """
    if key_type not in MANAGED_KEY_TYPES:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Master keys can only create read/write keys",
        )
    actor_user_id, _ = actor
    secret = secrets.token_urlsafe(32)

    def work(cur):
        cur.execute(
            "INSERT INTO api_keys (api_key, key_type, name, organization_id, created_by) "
            "VALUES (%s, %s, %s, %s, %s) RETURNING id",
            (hash_api_key(secret), key_type, name, organization_id, actor_user_id),
        )
        key_id = cur.fetchone().id
        cur.execute(
            "INSERT INTO api_key_projects (api_key_id, project_id) VALUES (%s, %s) "
            "ON CONFLICT DO NOTHING",
            (key_id, project_id),
        )
        details = {
            "key_type": key_type,
            "organization_id": str(organization_id),
            "project_ids": [str(project_id)],
        }
        _audit_managed(cur, key_id, "create", actor, details)
        return _fetch_managed_key(cur, key_id)

    return secret, _run_managed_write(work)


def regenerate_managed_key(
    key_id: uuid.UUID, actor_user_id: uuid.UUID | None, actor_key_id: uuid.UUID | None
) -> tuple[str, dict]:
    """Replace the secret of a read/write key.

    Raises:
        HTTPException: 404 unknown or master key, 409 revoked key.
    """
    secret = secrets.token_urlsafe(32)

    def work(cur):
        key = _lock_managed_key(cur, key_id)
        if key.revoked_at is not None:
            raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail="API key is revoked")
        cur.execute(
            "UPDATE api_keys SET api_key = %s WHERE id = %s", (hash_api_key(secret), key_id)
        )
        _audit_managed(cur, key_id, "regenerate", (actor_user_id, actor_key_id))
        return _fetch_managed_key(cur, key_id)

    return secret, _run_managed_write(work)


def delete_managed_key(
    key_id: uuid.UUID, actor_user_id: uuid.UUID | None, actor_key_id: uuid.UUID | None
) -> None:
    """Hard-delete a read/write key; the audit row outlives it.

    Raises:
        HTTPException: 404 unknown or master key.
    """

    def work(cur):
        key = _lock_managed_key(cur, key_id)
        cur.execute("DELETE FROM api_keys WHERE id = %s", (key_id,))
        _audit_managed(
            cur, key_id, "delete", (actor_user_id, actor_key_id), {"key_type": key.key_type}
        )

    _run_managed_write(work)
