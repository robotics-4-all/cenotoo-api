"""Scoped API key management utilities.

This module implements the superadmin /api-keys operations on PostgreSQL.
Every public function runs in a single transaction; every mutation writes an
``api_key_audit`` row inside that same transaction. Secrets are only ever
returned to the caller once and are stored as their SHA-256 hash.
"""

import logging
import secrets
import uuid
from types import SimpleNamespace

import psycopg2.extras
from fastapi import HTTPException, status

from dependencies import KeyManager, select_master_key_organization
from utilities.postgres_connector import get_pg_conn, release_pg_conn
from utilities.project_keys_utils import hash_api_key

KEY_VIEW_QUERY = """
    SELECT * FROM (
    SELECT k.id, k.name, k.key_type,
           CASE WHEN k.project_id IS NOT NULL THEN 'legacy' ELSE 'scoped' END AS scope,
           k.organization_id,
           CASE
               WHEN k.project_id IS NOT NULL THEN
                   ARRAY(SELECT p.organization_id::text FROM project p WHERE p.id = k.project_id)
               WHEN k.key_type = 'master' THEN
                   ARRAY(SELECT g.organization_id::text FROM api_key_organizations g
                         WHERE g.api_key_id = k.id ORDER BY g.granted_at, g.organization_id)
               ELSE ARRAY[k.organization_id::text]
           END AS organization_ids,
           ARRAY(SELECT g.project_id::text FROM api_key_projects g
                 WHERE g.api_key_id = k.id ORDER BY g.granted_at, g.project_id) AS project_ids,
           k.project_id AS legacy_project_id,
           k.created_by, k.created_at, k.last_used_at, k.expires_at, k.revoked_at,
           CASE
               WHEN k.revoked_at IS NOT NULL THEN 'revoked'
               WHEN k.expires_at IS NOT NULL AND k.expires_at <= now() THEN 'expired'
               ELSE 'active'
           END AS status
    FROM api_keys k
    ) v
    WHERE (%s::uuid IS NULL OR v.id = %s::uuid)
      AND (%s::text IS NULL OR %s::text = ANY(v.organization_ids))
      AND (%s::text IS NULL OR v.key_type = %s::text)
      AND (%s::text = 'all' OR v.status = %s::text)
      AND (%s::boolean OR v.scope = 'scoped')
      AND (%s::text[] IS NULL
           OR (v.key_type IN ('read', 'write') AND v.organization_ids && %s::text[]))
    ORDER BY v.created_at DESC, v.id
"""

LOCK_KEY_QUERY = """
    SELECT id, name, key_type, project_id, organization_id, revoked_at
    FROM api_keys WHERE id = %s FOR UPDATE
"""


def generate_api_key_secret() -> str:
    """Generate a new raw API key secret."""
    return secrets.token_urlsafe(32)


def _in_transaction(work):
    """Run ``work(cursor)`` in one transaction and return its result.

    HTTPExceptions raised by ``work`` roll back and propagate unchanged; any
    other error rolls back and becomes a 500.
    """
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
        logging.error(
            "Key management operation failed (%s, pgcode=%s)",
            type(e).__name__,
            getattr(e, "pgcode", None),
        )
        logging.debug("API key operation error detail", exc_info=True)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="API key operation failed",
        ) from e
    finally:
        release_pg_conn(conn)


def _key_view_params(key_id: uuid.UUID | None = None, **filters) -> tuple:
    """Build the bind parameters for KEY_VIEW_QUERY; ``None`` disables a filter.

    ``allowed_org_ids`` restricts the result to read/write keys reaching one of
    those organizations (the scope of a scoped master key).
    """
    organization_id = filters.get("organization_id")
    key_type = filters.get("key_type")
    key_status = filters.get("key_status", "all")
    include_legacy = filters.get("include_legacy", True)
    allowed_org_ids = filters.get("allowed_org_ids")
    organization = str(organization_id) if organization_id is not None else None
    allowed = (
        sorted(str(org_id) for org_id in allowed_org_ids) if allowed_org_ids is not None else None
    )
    return (
        key_id,
        key_id,
        organization,
        organization,
        key_type,
        key_type,
        key_status,
        key_status,
        include_legacy,
        allowed,
        allowed,
    )


def _key_from_row(row) -> dict:
    """Convert a KEY_VIEW_QUERY row into an ApiKeyOut-shaped dict."""
    key = row._asdict()
    key["organization_ids"] = [uuid.UUID(value) for value in key["organization_ids"]]
    key["project_ids"] = [uuid.UUID(value) for value in key["project_ids"]]
    return key


def _fetch_key(cur, key_id: uuid.UUID) -> dict:
    """Return one key as a dict, or raise 404."""
    cur.execute(KEY_VIEW_QUERY, _key_view_params(key_id=key_id))
    row = cur.fetchone()
    if row is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="API key not found")
    return _key_from_row(row)


def _lock_key(cur, key_id: uuid.UUID):
    """Lock a key row for update and return it, or raise 404."""
    cur.execute(LOCK_KEY_QUERY, (key_id,))
    row = cur.fetchone()
    if row is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="API key not found")
    return row


def _as_manager(manager) -> KeyManager:
    """Normalize a KeyManager or a bare superadmin user id into a KeyManager.

    A bare UUID is the legacy calling convention (a superadmin actor id) and
    keeps superadmin-only callers such as the project key service working.
    """
    if isinstance(manager, KeyManager):
        return manager
    return KeyManager(user=SimpleNamespace(id=manager, role="superadmin"))


def _key_not_found() -> HTTPException:
    return HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="API key not found")


def _require_manageable(cur, key, manager: KeyManager):
    """Raise the not-found 404 unless ``manager`` may manage the locked ``key``.

    Superadmins manage every key. A scoped master key manages only read/write
    keys of its granted organizations: scoped keys by ``api_keys.organization_id``,
    legacy keys by their bound project's organization.
    """
    allowed = manager.allowed_org_ids
    if allowed is None:
        return
    if key.key_type not in ("read", "write"):
        raise _key_not_found()
    organization_id = key.organization_id
    if organization_id is None and key.project_id is not None:
        cur.execute("SELECT organization_id FROM project WHERE id = %s", (key.project_id,))
        project = cur.fetchone()
        organization_id = project.organization_id if project is not None else None
    if organization_id is None or _as_uuid(organization_id) not in allowed:
        raise _key_not_found()


def _require_visible(key: dict, manager: KeyManager) -> dict:
    """Raise the not-found 404 unless ``manager`` may see the fetched ``key``."""
    allowed = manager.allowed_org_ids
    if allowed is None:
        return key
    if key["key_type"] not in ("read", "write"):
        raise _key_not_found()
    if not allowed.intersection(key["organization_ids"]):
        raise _key_not_found()
    return key


def _as_uuid(value) -> uuid.UUID:
    return value if isinstance(value, uuid.UUID) else uuid.UUID(str(value))


def _audit(cur, key_id: uuid.UUID, action: str, manager: KeyManager, details=None):
    """Write one api_key_audit row attributed to the managing user or key."""
    cur.execute(
        "INSERT INTO api_key_audit (api_key_id, action, actor_user_id, actor_key_id, details) "
        "VALUES (%s, %s, %s, %s, %s)",
        (
            key_id,
            action,
            manager.actor_user_id,
            manager.actor_key_id,
            psycopg2.extras.Json(details or {}),
        ),
    )


def _require_scoped_master(key):
    """Organization grants exist only on scoped master keys."""
    if key.project_id is not None or key.key_type != "master":
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Organization grants require a scoped master key",
        )


def _require_scoped_read_write(key):
    """Project grants exist only on scoped read/write keys."""
    if key.project_id is not None or key.key_type not in ("read", "write"):
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Project grants require a scoped read/write key",
        )


def _require_organizations(cur, organization_ids: list[uuid.UUID]):
    """Raise 404 unless every organization exists."""
    wanted = {str(org_id) for org_id in organization_ids}
    cur.execute(
        "SELECT id::text AS id FROM organization WHERE id = ANY(%s::uuid[])", (list(wanted),)
    )
    found = {row.id for row in cur.fetchall()}
    if wanted - found:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Organization not found")


def _require_projects_in_org(cur, project_ids: list[uuid.UUID], organization_id: uuid.UUID):
    """Raise 404 for unknown projects and 400 for projects of another organization."""
    wanted = {str(project_id) for project_id in project_ids}
    cur.execute(
        "SELECT id::text AS id, organization_id FROM project WHERE id = ANY(%s::uuid[])",
        (list(wanted),),
    )
    rows = cur.fetchall()
    if wanted - {row.id for row in rows}:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Project not found")
    if any(str(row.organization_id) != str(organization_id) for row in rows):
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Project not in key organization",
        )


def _grant_organization(cur, key_id: uuid.UUID, organization_id: uuid.UUID) -> bool:
    """Insert an organization grant; return True if it was new."""
    cur.execute(
        "INSERT INTO api_key_organizations (api_key_id, organization_id) VALUES (%s, %s) "
        "ON CONFLICT DO NOTHING",
        (key_id, organization_id),
    )
    return cur.rowcount == 1


def _grant_project(cur, key_id: uuid.UUID, project_id: uuid.UUID) -> bool:
    """Insert a project grant; return True if it was new."""
    cur.execute(
        "INSERT INTO api_key_projects (api_key_id, project_id) VALUES (%s, %s) "
        "ON CONFLICT DO NOTHING",
        (key_id, project_id),
    )
    return cur.rowcount == 1


def _unique(values: list[uuid.UUID]) -> list[uuid.UUID]:
    """Drop duplicates while keeping the original order."""
    return list(dict.fromkeys(values))


def list_api_keys(
    organization_id: uuid.UUID | None = None,
    key_type: str | None = None,
    key_status: str = "all",
    include_legacy: bool = True,
    manager: KeyManager | None = None,
) -> list[dict]:
    """List keys, newest first, optionally filtered.

    Args:
        organization_id: Only keys reaching this organization.
        key_type: Only keys of this type.
        key_status: 'active', 'revoked', 'expired' or 'all'.
        include_legacy: Include legacy project-bound keys.
        manager: The caller; a scoped master key only sees read/write keys of
            its granted organizations. None means superadmin.

    Returns:
        List of ApiKeyOut-shaped dicts.
    """
    allowed = manager.allowed_org_ids if manager is not None else None
    if allowed is not None and organization_id is not None and organization_id not in allowed:
        return []
    params = _key_view_params(
        organization_id=organization_id,
        key_type=key_type,
        key_status=key_status,
        include_legacy=include_legacy,
        allowed_org_ids=allowed,
    )

    def work(cur):
        cur.execute(KEY_VIEW_QUERY, params)
        return [_key_from_row(row) for row in cur.fetchall()]

    return _in_transaction(work)


def get_api_key(key_id: uuid.UUID, manager: KeyManager | None = None) -> dict:
    """Return one key, or raise 404 when it is unknown or not manageable by ``manager``."""
    manager = _as_manager(manager)
    return _in_transaction(lambda cur: _require_visible(_fetch_key(cur, key_id), manager))


def _create_organization(request, manager: KeyManager) -> uuid.UUID | None:
    """Resolve the organization of a new read/write key and check the caller may create it.

    Returns None for master keys (their organizations are explicit grants).
    """
    if manager.allowed_org_ids is None:
        if request.key_type == "master":
            return None
        if request.organization_id is None:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                detail="organization_id is required",
            )
        return request.organization_id
    if request.key_type == "master" or manager.principal is None:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Master keys can only create read/write keys",
        )
    return select_master_key_organization(manager.principal, request.organization_id)


def create_api_key(request, manager: KeyManager | uuid.UUID) -> tuple[str, dict]:
    """Create a scoped key with its grants.

    Args:
        request: A MasterKeyCreateRequest or ScopedKeyCreateRequest.
        manager: The superadmin or scoped master key creating the key.

    Returns:
        Tuple of (raw secret, ApiKeyOut-shaped dict).

    Raises:
        HTTPException: 403 when a scoped master key creates a master key or a
            key outside its organizations, 422 when the organization is missing
            and cannot be inferred.
    """
    manager = _as_manager(manager)
    scoped_organization_id = _create_organization(request, manager)
    secret = generate_api_key_secret()

    def work(cur):
        if request.key_type == "master":
            organization_ids = _unique(request.organization_ids)
            _require_organizations(cur, organization_ids)
            key_organization_id = None
            details = {
                "key_type": "master",
                "organization_ids": [str(o) for o in organization_ids],
            }
        else:
            project_ids = _unique(request.project_ids)
            _require_organizations(cur, [scoped_organization_id])
            _require_projects_in_org(cur, project_ids, scoped_organization_id)
            key_organization_id = scoped_organization_id
            details = {
                "key_type": request.key_type,
                "organization_id": str(scoped_organization_id),
                "project_ids": [str(p) for p in project_ids],
            }
        cur.execute(
            "INSERT INTO api_keys "
            "(api_key, key_type, name, organization_id, created_by, expires_at) "
            "VALUES (%s, %s, %s, %s, %s, %s) RETURNING id",
            (
                hash_api_key(secret),
                request.key_type,
                request.name,
                key_organization_id,
                manager.actor_user_id,
                request.expires_at,
            ),
        )
        key_id = cur.fetchone().id
        if request.key_type == "master":
            for organization_id in organization_ids:
                _grant_organization(cur, key_id, organization_id)
        else:
            for project_id in project_ids:
                _grant_project(cur, key_id, project_id)
        _audit(cur, key_id, "create", manager, details)
        return _fetch_key(cur, key_id)

    return secret, _in_transaction(work)


def update_api_key(key_id: uuid.UUID, changes: dict, manager: KeyManager | uuid.UUID) -> dict:
    """Rename a key and/or set or clear its expiry.

    Args:
        key_id: The key to update.
        changes: Subset of {'name', 'expires_at'}; a None expiry clears it.
        manager: The superadmin or scoped master key making the change.
    """

    manager = _as_manager(manager)

    def work(cur):
        _require_manageable(cur, _lock_key(cur, key_id), manager)
        if "name" in changes:
            cur.execute("UPDATE api_keys SET name = %s WHERE id = %s", (changes["name"], key_id))
            _audit(cur, key_id, "rename", manager, {"name": changes["name"]})
        if "expires_at" in changes:
            expires_at = changes["expires_at"]
            cur.execute("UPDATE api_keys SET expires_at = %s WHERE id = %s", (expires_at, key_id))
            details = {"expires_at": expires_at.isoformat() if expires_at else None}
            _audit(cur, key_id, "expiry_set", manager, details)
        return _fetch_key(cur, key_id)

    return _in_transaction(work)


def set_key_organizations(
    key_id: uuid.UUID, organization_ids: list[uuid.UUID], manager: KeyManager | uuid.UUID
) -> dict:
    """Replace the organization grants of a scoped master key (may be empty)."""
    organization_ids = _unique(organization_ids)

    manager = _as_manager(manager)

    def work(cur):
        key = _lock_key(cur, key_id)
        _require_manageable(cur, key, manager)
        _require_scoped_master(key)
        _require_organizations(cur, organization_ids)
        cur.execute("DELETE FROM api_key_organizations WHERE api_key_id = %s", (key_id,))
        for organization_id in organization_ids:
            _grant_organization(cur, key_id, organization_id)
        details = {"organization_ids": [str(o) for o in organization_ids]}
        _audit(cur, key_id, "grants_set", manager, details)
        return _fetch_key(cur, key_id)

    return _in_transaction(work)


def add_key_organization(
    key_id: uuid.UUID, organization_id: uuid.UUID, manager: KeyManager | uuid.UUID
) -> dict:
    """Grant one organization to a scoped master key (idempotent)."""

    manager = _as_manager(manager)

    def work(cur):
        key = _lock_key(cur, key_id)
        _require_manageable(cur, key, manager)
        _require_scoped_master(key)
        _require_organizations(cur, [organization_id])
        if _grant_organization(cur, key_id, organization_id):
            _audit(cur, key_id, "grant_add", manager, {"organization_id": str(organization_id)})
        return _fetch_key(cur, key_id)

    return _in_transaction(work)


def remove_key_organization(
    key_id: uuid.UUID, organization_id: uuid.UUID, manager: KeyManager | uuid.UUID
) -> dict:
    """Remove one organization grant from a scoped master key (idempotent)."""

    manager = _as_manager(manager)

    def work(cur):
        key = _lock_key(cur, key_id)
        _require_manageable(cur, key, manager)
        _require_scoped_master(key)
        cur.execute(
            "DELETE FROM api_key_organizations WHERE api_key_id = %s AND organization_id = %s",
            (key_id, organization_id),
        )
        if cur.rowcount:
            details = {"organization_id": str(organization_id)}
            _audit(cur, key_id, "grant_remove", manager, details)
        return _fetch_key(cur, key_id)

    return _in_transaction(work)


def set_key_projects(
    key_id: uuid.UUID, project_ids: list[uuid.UUID], manager: KeyManager | uuid.UUID
) -> dict:
    """Replace the project grants of a scoped read/write key."""
    project_ids = _unique(project_ids)

    manager = _as_manager(manager)

    def work(cur):
        key = _lock_key(cur, key_id)
        _require_manageable(cur, key, manager)
        _require_scoped_read_write(key)
        _require_projects_in_org(cur, project_ids, key.organization_id)
        cur.execute("DELETE FROM api_key_projects WHERE api_key_id = %s", (key_id,))
        for project_id in project_ids:
            _grant_project(cur, key_id, project_id)
        _audit(cur, key_id, "grants_set", manager, {"project_ids": [str(p) for p in project_ids]})
        return _fetch_key(cur, key_id)

    return _in_transaction(work)


def add_key_project(
    key_id: uuid.UUID, project_id: uuid.UUID, manager: KeyManager | uuid.UUID
) -> dict:
    """Grant one project of the key's organization (idempotent)."""

    manager = _as_manager(manager)

    def work(cur):
        key = _lock_key(cur, key_id)
        _require_manageable(cur, key, manager)
        _require_scoped_read_write(key)
        _require_projects_in_org(cur, [project_id], key.organization_id)
        if _grant_project(cur, key_id, project_id):
            _audit(cur, key_id, "grant_add", manager, {"project_id": str(project_id)})
        return _fetch_key(cur, key_id)

    return _in_transaction(work)


def remove_key_project(
    key_id: uuid.UUID, project_id: uuid.UUID, manager: KeyManager | uuid.UUID
) -> dict:
    """Remove one project grant (idempotent)."""

    manager = _as_manager(manager)

    def work(cur):
        key = _lock_key(cur, key_id)
        _require_manageable(cur, key, manager)
        _require_scoped_read_write(key)
        cur.execute(
            "DELETE FROM api_key_projects WHERE api_key_id = %s AND project_id = %s",
            (key_id, project_id),
        )
        if cur.rowcount:
            _audit(cur, key_id, "grant_remove", manager, {"project_id": str(project_id)})
        return _fetch_key(cur, key_id)

    return _in_transaction(work)


def regenerate_api_key(key_id: uuid.UUID, manager: KeyManager | uuid.UUID) -> tuple[str, dict]:
    """Replace a key's secret, keeping its id and grants.

    Raises:
        HTTPException: 404 unknown key, 409 revoked key.
    """
    secret = generate_api_key_secret()

    manager = _as_manager(manager)

    def work(cur):
        key = _lock_key(cur, key_id)
        _require_manageable(cur, key, manager)
        if key.revoked_at is not None:
            raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail="API key is revoked")
        cur.execute(
            "UPDATE api_keys SET api_key = %s WHERE id = %s", (hash_api_key(secret), key_id)
        )
        _audit(cur, key_id, "regenerate", manager)
        return _fetch_key(cur, key_id)

    return secret, _in_transaction(work)


def revoke_api_key(key_id: uuid.UUID, manager: KeyManager | uuid.UUID) -> dict:
    """Revoke a key (idempotent: the first revocation time is kept)."""

    manager = _as_manager(manager)

    def work(cur):
        key = _lock_key(cur, key_id)
        _require_manageable(cur, key, manager)
        if key.revoked_at is None:
            cur.execute("UPDATE api_keys SET revoked_at = now() WHERE id = %s", (key_id,))
            _audit(cur, key_id, "revoke", manager)
        return _fetch_key(cur, key_id)

    return _in_transaction(work)


def delete_api_key(key_id: uuid.UUID, manager: KeyManager | uuid.UUID) -> None:
    """Hard-delete a key (legacy or scoped); the audit row outlives it."""

    manager = _as_manager(manager)

    def work(cur):
        key = _lock_key(cur, key_id)
        _require_manageable(cur, key, manager)
        details = {"key_type": key.key_type, "name": key.name}
        cur.execute("DELETE FROM api_keys WHERE id = %s", (key_id,))
        _audit(cur, key_id, "delete", manager, details)

    _in_transaction(work)


def convert_api_key(key_id: uuid.UUID, name: str | None, manager: KeyManager | uuid.UUID) -> dict:
    """Convert a legacy read/write key into a scoped key with the same secret.

    The key moves to its project's organization with a single project grant.

    Raises:
        HTTPException: 400 for legacy master keys and already scoped keys.
    """

    manager = _as_manager(manager)

    def work(cur):
        key = _lock_key(cur, key_id)
        _require_manageable(cur, key, manager)
        if key.project_id is None:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST, detail="Only legacy keys can be converted"
            )
        if key.key_type == "master":
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="Legacy master keys cannot be converted; create a scoped master key",
            )
        legacy_project_id = key.project_id
        cur.execute(
            "UPDATE api_keys SET organization_id = p.organization_id, project_id = NULL, "
            "name = COALESCE(%s, api_keys.name) "
            "FROM project p WHERE p.id = api_keys.project_id AND api_keys.id = %s",
            (name, key_id),
        )
        _grant_project(cur, key_id, legacy_project_id)
        _audit(cur, key_id, "convert", manager, {"legacy_project_id": str(legacy_project_id)})
        return _fetch_key(cur, key_id)

    return _in_transaction(work)


def list_key_audit(key_id: uuid.UUID) -> list[dict]:
    """Return a key's audit entries, newest first (also for deleted keys)."""

    def work(cur):
        cur.execute(
            "SELECT id, api_key_id, action, actor_user_id, actor_key_id, details, created_at "
            "FROM api_key_audit WHERE api_key_id = %s ORDER BY created_at DESC, id DESC",
            (key_id,),
        )
        return [row._asdict() for row in cur.fetchall()]

    return _in_transaction(work)
