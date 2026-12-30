<p align="center">
  <img src="https://img.shields.io/badge/Python-3.11-3776AB?logo=python&logoColor=white" alt="Python 3.11" />
  <img src="https://img.shields.io/badge/FastAPI-0.100+-009688?logo=fastapi&logoColor=white" alt="FastAPI" />
  <img src="https://img.shields.io/badge/Cassandra-4.x-1287B1?logo=apachecassandra&logoColor=white" alt="Cassandra" />
  <img src="https://img.shields.io/badge/Kafka-KRaft-blue?logo=apachekafka&logoColor=white" alt="Kafka" />
  <img src="https://img.shields.io/badge/tests-456_passing-brightgreen" alt="456 tests passing" />
  <a href="LICENSE"><img src="https://img.shields.io/badge/License-Apache_2.0-orange?logo=apache&logoColor=white" alt="Apache 2.0" /></a>
</p>

<h1 align="center">Cenotoo API</h1>

<p align="center">
  <strong>The REST interface for the Cenotoo IoT data platform.</strong><br/>
  Ingest · Query · Stream · Manage devices — all over HTTP, with JWT and API key auth.
</p>

<p align="center">
  <a href="https://github.com/robotics-4-all/cenotoo">⬅ Platform Repository</a>
  &nbsp;·&nbsp;
  <a href="#-quick-start">Quick Start</a>
  &nbsp;·&nbsp;
  <a href="#features">Features</a>
  &nbsp;·&nbsp;
  <a href="#organization-setup-guide">Setup Guide</a>
</p>

---

## Features

| Feature | Endpoint | Description |
|---------|----------|-------------|
| **Data Ingestion** | `POST /send_data` | Single records or JSON arrays, validated against collection schema |
| **Historical Query** | `GET /get_data` | Filter by field, time range, and order; fully paginated |
| **Time-series Stats** | `GET /statistics` | `avg`, `max`, `min`, `sum`, `count`, `distinct` over configurable intervals |
| **SSE Streaming** | `GET /stream` | Live Kafka messages delivered as Server-Sent Events — zero polling |
| **Schema Evolution** | `PATCH /schema` | Add or remove Cassandra columns on live tables with zero downtime |
| **Device Registry** | `POST/GET/PUT/DELETE /devices` | Register, list, update, and deactivate devices per project |
| **Device Shadow / Twin** | `GET /shadow` | Separate `desired` and `reported` state; automatic `delta` computation |
| **Dual Auth** | `Authorization` / `X-API-Key` | JWT bearer tokens for users; scoped API keys for devices and services |
| **Rate Limiting** | all endpoints | Configurable per-endpoint limits via `slowapi` |
| **OpenTelemetry** | — | Opt-in distributed tracing via `OTLP_ENDPOINT` env var |
| **Pagination** | all list endpoints | `PaginatedResponse` with `items`, `total`, `offset`, `limit` |
| **Collection Metrics** | `GET /metrics` | Health, record count, and last ingested timestamp |
| **Data Export** | `GET /export` | Download collection data in CSV or Parquet format |
| **Bulk Import** | `POST /import` | Upload CSV or JSON files with partial success handling |
| **Webhooks & Alerts** | `CRUD /rules` | Trigger HTTP webhooks based on data thresholds |

---

## 🚀 Quick Start

### Prerequisites

- Python 3.11+
- Docker & Docker Compose (for the full stack)

### Local Development

```bash
git clone https://github.com/robotics-4-all/cenotoo-api.git
cd cenotoo-api

python -m venv .venv && source .venv/bin/activate
make install-dev

cp .env.example .env   # edit with your config
make dev               # starts uvicorn with hot reload
```

Swagger UI: `http://localhost:8000/docs`

### Docker Compose (Full Stack)

Starts the API together with Cassandra and Kafka (KRaft, no ZooKeeper):

```bash
cp .env.example .env
make up
```

### Docker (API Only)

```bash
make build
docker run -p 8000:8000 --env-file .env cenotoo-api
```

---

## Make Targets

| Target | Description |
|--------|-------------|
| `make install` | Install production dependencies |
| `make install-dev` | Install production + dev dependencies |
| `make dev` | Start dev server with hot reload |
| `make test` | Run test suite (456 tests, no infra required) |
| `make lint` | Run ruff linter |
| `make format` | Auto-format with ruff |
| `make build` | Build Docker image |
| `make up` | Start all services (docker compose) |
| `make down` | Stop all services |
| `make logs` | Tail API container logs |
| `make clean` | Remove caches and build artifacts |

---

## Configuration

All configuration is via environment variables. See `.env.example` for the full list.

| Variable | Required | Description |
|----------|:--------:|-------------|
| `JWT_SECRET_KEY` | prod | JWT signing secret |
| `API_KEY_SECRET` | prod | API key HMAC secret |
| `ADMIN_USERNAME` | yes | Admin login username |
| `ADMIN_PASSWORD` | yes | Admin login password |
| `KAFKA_BROKERS` | no | Broker addresses (default: `localhost:9092`) |
| `KAFKA_USERNAME` | no | SASL username (empty = no auth) |
| `KAFKA_PASSWORD` | no | SASL password |
| `KAFKA_SASL_MECHANISM` | no | SASL mechanism (default: `SCRAM-SHA-512`) |
| `KAFKA_SECURITY_PROTOCOL` | no | Security protocol (default: `SASL_PLAINTEXT`) |
| `CASSANDRA_CONTACT_POINTS` | no | Cassandra host (default: `localhost`) |
| `CASSANDRA_PORT` | no | Cassandra port (default: `9042`) |
| `CASSANDRA_USERNAME` | no | Cassandra username (empty = no auth) |
| `CASSANDRA_PASSWORD` | no | Cassandra password |
| `ORGANIZATION_ID` | no | Organization UUID |
| `RATE_LIMIT_DEFAULT` | no | Global rate limit (default: `120/minute`) |
| `RATE_LIMIT_AUTH` | no | Auth endpoint rate limit (default: `10/minute`) |
| `OTLP_ENDPOINT` | no | OpenTelemetry exporter (empty = disabled) |
| `OTLP_SERVICE_NAME` | no | Service name for tracing (default: `cenotoo-api`) |

---

## Project Structure

```
.
├── main.py              # FastAPI app entry point
├── config.py            # Settings (pydantic-settings)
├── dependencies.py      # Auth dependencies (JWT + API key)
├── api/
│   └── v1.py            # All v1 routers assembled here
├── core/                # Framework layer
│   ├── exceptions.py    #   Custom exception hierarchy
│   ├── validators.py    #   CQL identifier + special-char validation
│   ├── filters.py       #   CQL filter generation (injection-safe)
│   ├── aggregation.py   #   Time-series aggregation (pandas)
│   ├── middleware.py     #   Request logging middleware
│   └── tracing.py       #   OpenTelemetry setup
├── routers/             # HTTP route handlers (one file per resource)
├── services/            # Business logic layer
├── models/              # Pydantic request/response models
├── utilities/           # Cassandra + Kafka connectors and CRUD helpers
└── tests/               # 456 pytest tests (no infrastructure required)
```

---

## Testing

```bash
make test
```

All 456 tests mock Cassandra and Kafka — no running infrastructure needed.

---

## Organization Setup Guide

This section describes the step-by-step process for configuring a new organization and preparing it for data ingestion.

### Prerequisites

Ensure the API and its infrastructure services (Cassandra, Kafka) are running and the following environment variables are set:

| Variable | Purpose |
|----------|---------|
| `ADMIN_USERNAME` | Admin account for initial authentication |
| `ADMIN_PASSWORD` | Admin account password |
| `ORGANIZATION_ID` | UUID identifying the organization |
| `JWT_SECRET_KEY` | Secret for signing JWT tokens (must not be default in production) |
| `API_KEY_SECRET` | Secret for API key generation (must not be default in production) |

All examples below use `$BASE_URL` (e.g., `http://localhost:8000`).

### Step 1 — Authenticate

Obtain a JWT access token using the admin credentials:

```bash
curl -X POST "$BASE_URL/api/v1/token" \
  -d "username=$ADMIN_USERNAME&password=$ADMIN_PASSWORD"
```

Response:

```json
{
  "access_token": "<jwt_access_token>",
  "refresh_token": "<jwt_refresh_token>",
  "token_type": "bearer"
}
```

Use the `access_token` in all subsequent requests via the `Authorization` header:

```bash
-H "Authorization: Bearer <jwt_access_token>"
```

### Step 2 — Verify Organization

Confirm the organization is reachable:

```bash
curl -X GET "$BASE_URL/api/v1/organization" \
  -H "Authorization: Bearer <token>"
```

Optionally update the organization description and tags:

```bash
curl -X PUT "$BASE_URL/api/v1/organization" \
  -H "Authorization: Bearer <token>" \
  -H "Content-Type: application/json" \
  -d '{
    "description": "Production data streaming deployment",
    "tags": ["iot", "sensors"]
  }'
```

### Step 3 — Create Users

Create users within the organization (requires superadmin privileges):

```bash
curl -X POST "$BASE_URL/api/v1/organizations/<org_id>/users" \
  -H "Authorization: Bearer <token>" \
  -H "Content-Type: application/json" \
  -d '{
    "username": "operator1",
    "password": "SecurePass1!"
  }'
```

Password requirements: minimum 8 characters, at least one uppercase letter, one lowercase letter, one digit, and one special character.

### Step 4 — Create a Project

Projects are logical containers for collections within an organization:

```bash
curl -X POST "$BASE_URL/api/v1/projects" \
  -H "Authorization: Bearer <token>" \
  -H "Content-Type: application/json" \
  -d '{
    "project_name": "smart_building",
    "description": "Smart building sensor network",
    "tags": ["building", "sensors"]
  }'
```

Response includes the `id` (UUID) of the created project, used in subsequent steps.

### Step 5 — Generate API Keys

A **superadmin** can create and manage every API key. An organization-scoped master key (a **scoped master**) can create and manage read/write keys in its own organizations, see [API Key Model](#api-key-model). Org admins and members get `403` on every key endpoint. The raw key is returned once, on create and regenerate. Only its SHA-256 hash is stored, so save it right away.

The quickest path is a per-project key:

```bash
curl -X POST "$BASE_URL/api/v1/projects/<project_id>/keys" \
  -H "Authorization: Bearer <superadmin_token>" \
  -H "Content-Type: application/json" \
  -d '{"key_type": "write"}'
```

Response:

```json
{
  "api_key": "<raw-key-shown-once>",
  "project_id": "<project_id>",
  "key_type": "write"
}
```

`/projects/{id}/keys` only mints `read` and `write` keys. They're created as scoped keys named `{project_name}-{key_type}` (pass `name` to override). Asking for `master` returns `400`: use `/api-keys` instead.

Keys authenticate through the `X-API-Key` header, as an alternative to JWT tokens. Access levels:

| Key Type | Permissions |
|----------|-------------|
| `read` | Read data from collections |
| `write` | Read and write data to collections |
| `master` | Full access including collection management |

## API Key Model

There are two kinds of keys. Both work side by side.

| | Legacy | Scoped |
|---|---|---|
| Bound to | One project (`project_id`) | Organizations (master) or one organization plus a set of projects (read/write) |
| Created by | Before the scoped model existed | `/api/v1/api-keys`, `/projects/{id}/keys` |
| Managed via | Revoke, delete, or convert | Full CRUD, grants, regenerate, revoke |
| Master type | Yes | Yes |

Legacy keys keep authenticating exactly as before until you revoke or delete them. Nothing is removed by the migration.

Scoped key types:

- **Master**: granted one or more organizations (at least one). Acts as a master key on every project in those orgs, and can create, list, update and delete projects there. It can't manage users or organizations. It can create and manage read/write keys whose organization is one of its grants (see [who can manage keys](#apiv1api-keys-endpoints)), but it never sees or manages master keys.
- **Read / Write**: belong to one organization and are granted a set of projects, all in that organization (enforced in the API with a `400` and in the database with a trigger). A key can't mix read and write: pick the type per key.

Grant changes, revocation and expiry take effect on the next request. Nothing is cached. The API, MQTT auth and the CoAP bridge all call the same SQL function, `cenotoo_key_authorize`, so they agree. Every key mutation writes an `api_key_audit` row in the same transaction.

### `/api/v1/api-keys` endpoints

Callers allowed to manage keys:

- A **superadmin** JWT: every endpoint, every key.
- A **scoped master** key sent in the `X-API-Key` header, with at least one organization grant. Legacy master keys, read/write keys, a scoped master with no grants, and admin/member JWTs get `403`. No credentials returns `401`.

A scoped master only acts on `read` and `write` keys in its granted organizations: for a scoped key, the key's organization; for a legacy project-bound key, the project's organization. Master keys are never visible or manageable to a master key. Out-of-scope keys and master keys return `404 API key not found`, not `403`, so their existence doesn't leak.

On `/api-keys`, a scoped master can list, get, create, update (`PATCH`), change project grants, regenerate, revoke and delete. Details:

- **List**: filtered to read/write keys in its organizations. An `organization_id` filter for an organization it doesn't hold returns an empty list.
- **Create**: `read` and `write` only. Asking for `master` returns `403`. `organization_id` is optional when the key holds exactly one grant. With several grants and no `organization_id` the API returns `422`. An organization it doesn't hold returns `403`. A superadmin creating a read/write key must always send `organization_id`, otherwise `422`.

The organization-grant routes, `convert` and `audit` stay superadmin-only: a scoped master gets `403` on `PUT` / `POST` / `DELETE /api-keys/{key_id}/organizations*`, `POST /api-keys/{key_id}/convert` and `GET /api-keys/{key_id}/audit`.

| Method | Path | Purpose |
|---|---|---|
| `GET` | `/api-keys` | List keys. Filters: `organization_id`, `key_type`, `status` (`active`, `revoked`, `expired`, `all`), `include_legacy` |
| `POST` | `/api-keys` | Create a key. Returns the raw `api_key` once |
| `GET` | `/api-keys/{key_id}` | Get one key |
| `PATCH` | `/api-keys/{key_id}` | Change `name` or `expires_at` (`null` clears it). Type and organization are immutable |
| `PUT` | `/api-keys/{key_id}/organizations` | Replace the organization grants (master only) |
| `POST` / `DELETE` | `/api-keys/{key_id}/organizations/{org_id}` | Add or remove one organization grant (idempotent) |
| `PUT` | `/api-keys/{key_id}/projects` | Replace the project grants (read/write only, projects must be in the key's org) |
| `POST` / `DELETE` | `/api-keys/{key_id}/projects/{project_id}` | Add or remove one project grant (idempotent) |
| `POST` | `/api-keys/{key_id}/regenerate` | New secret, same id and grants. `409` if revoked |
| `POST` | `/api-keys/{key_id}/revoke` | Set `revoked_at` (idempotent) |
| `DELETE` | `/api-keys/{key_id}` | Hard delete, legacy keys too |
| `POST` | `/api-keys/{key_id}/convert` | Turn a legacy read/write key into a scoped one. Legacy master returns `400` |
| `GET` | `/api-keys/{key_id}/audit` | Audit trail, newest first |

Create a master key for two organizations:

```bash
curl -X POST "$BASE_URL/api/v1/api-keys" \
  -H "Authorization: Bearer <superadmin_token>" \
  -H "Content-Type: application/json" \
  -d '{"name": "ops-master", "key_type": "master", "organization_ids": ["<org_id_1>", "<org_id_2>"]}'
```

Create a read key for two projects in one organization, expiring at a set time:

```bash
curl -X POST "$BASE_URL/api/v1/api-keys" \
  -H "Authorization: Bearer <superadmin_token>" \
  -H "Content-Type: application/json" \
  -d '{"name": "dashboards-read", "key_type": "read", "organization_id": "<org_id>", "project_ids": ["<project_id_1>", "<project_id_2>"], "expires_at": "2027-12-31T23:59:59Z"}'
```

Create a write key as a scoped master (the key goes in the `X-API-Key` header):

```bash
curl -X POST "$BASE_URL/api/v1/api-keys" \
  -H "X-API-Key: <scoped_master_key>" \
  -H "Content-Type: application/json" \
  -d '{"name": "sensors-write", "key_type": "write", "organization_id": "<org_id>", "project_ids": ["<project_id>"]}'
```

The body shape must match the type (`organization_ids` for master, `organization_id` plus `project_ids` for read/write), otherwise the API returns `422`. Responses never contain the secret, except on create and regenerate.

Every key mutation records who did it in `api_key_audit`. For a key caller, `actor_user_id` is `NULL`, the master key's id goes in the new nullable `actor_key_id` column, and the created key's `created_by` is `NULL`. Apply the cenotoo DDL (`cenotoo/postgres/init.sql`, `ADD COLUMN IF NOT EXISTS`) before you deploy the API.

### `/projects/{id}/keys` access

These routes used to be open to org admins and members. They now accept a superadmin JWT or a scoped master key, same as `/api-keys`. This is a behaviour change: org admins who minted keys themselves must ask a superadmin or use a scoped master. The list endpoint shows every key that reaches the project, legacy and scoped, with `name`, `scope` and `status` fields added to the response.

A scoped master only works on projects in its granted organizations. A project in another organization returns `404 Project not found`. Master keys stay out of reach:

- The list hides master keys.
- Regenerate or delete by id of a master key, and lookup by value of a master key, return `404`.
- `DELETE` with `key_category=master` returns `403 Master keys can only manage read/write keys`. The `all`, `read` and `write` categories delete read/write keys only.
- Creating a `master` key type returns `400`, as for superadmins.

### Authorization matrix (summary)

| Action | Superadmin JWT | Admin / Member JWT | Scoped master | Scoped write | Scoped read | Legacy keys |
|---|---|---|---|---|---|---|
| `/api-keys` and `/projects/{id}/keys` | Yes | No | Read/write keys in own orgs | No | No | No |
| Org grants, convert and audit on `/api-keys` | Yes | No | No | No | No | No |
| Users and organizations | Yes | Unchanged | No | No | No | No |
| Create / update / delete project | Yes | Unchanged | Own orgs | No | No | No |
| List projects | Yes | Unchanged | Own orgs | Granted projects | Granted projects | Unchanged |
| Collections, devices, cross-collection jobs | Yes | Unchanged | Granted projects | No | No | Master only, own project |
| Ingest data, CoAP publish | Yes | Unchanged | Granted projects | Granted projects | No | Write and master, own project |
| Read data, stats, stream | Yes | Unchanged | Granted projects | Granted projects | Granted projects | All, own project |

"Granted projects" means the project in the URL must belong to an organization the master key holds, or be in the read/write key's project set. Anything else returns `403`. MQTT and CoAP apply the same per-type rules to topics and paths. Revoked and expired keys are rejected everywhere.

### Step 6 — Create a Collection

Collections define the schema for ingested data. Each collection provisions a Cassandra table and a Kafka topic:

```bash
curl -X POST "$BASE_URL/api/v1/projects/<project_id>/collections" \
  -H "Authorization: Bearer <token>" \
  -H "Content-Type: application/json" \
  -d '{
    "name": "temperature_readings",
    "description": "Temperature sensor data",
    "tags": ["temperature"],
    "collection_schema": {
      "sensor_id": "text",
      "temperature": "float",
      "humidity": "float",
      "location": "text"
    }
  }'
```

Supported schema types: `text`, `int`, `float`, `bool`, `date`, `timestamp`.

### Step 7 — Ingest Data

Send data to a collection. The payload is validated against the collection schema:

```bash
curl -X POST \
  "$BASE_URL/api/v1/projects/<project_id>/collections/<collection_id>/send_data" \
  -H "X-API-Key: <write_api_key>" \
  -H "Content-Type: application/json" \
  -d '{
    "sensor_id": "sensor-001",
    "temperature": 23.5,
    "humidity": 45.2,
    "location": "floor-3"
  }'
```

Batch ingestion is supported by sending a JSON array:

```bash
curl -X POST \
  "$BASE_URL/api/v1/projects/<project_id>/collections/<collection_id>/send_data" \
  -H "X-API-Key: <write_api_key>" \
  -H "Content-Type: application/json" \
  -d '[
    {"sensor_id": "sensor-001", "temperature": 23.5, "humidity": 45.2, "location": "floor-3"},
    {"sensor_id": "sensor-002", "temperature": 21.0, "humidity": 50.1, "location": "floor-1"}
  ]'
```

The `key` (unique identifier) and `timestamp` fields are auto-generated if not provided.

### Step 8 — Query Data

Retrieve data with optional filtering, ordering, and pagination:

```bash
curl -X GET \
  "$BASE_URL/api/v1/projects/<project_id>/collections/<collection_id>/get_data?limit=10&offset=0" \
  -H "X-API-Key: <read_api_key>"
```

Retrieve aggregated statistics:

```bash
curl -X GET \
  "$BASE_URL/api/v1/projects/<project_id>/collections/<collection_id>/statistics?attribute=temperature&stat=avg&interval=every_1_days" \
  -H "X-API-Key: <read_api_key>"
```

Available statistics: `avg`, `max`, `min`, `sum`, `count`, `distinct`.

### Step 9 — Stream Live Data (SSE)

Subscribe to a real-time stream of new messages published to a collection:

```bash
curl -N \
  "$BASE_URL/api/v1/projects/<project_id>/collections/<collection_id>/stream" \
  -H "X-API-Key: <read_api_key>"
```

Each message is delivered as a Server-Sent Event:

```
data: {"sensor_id": "sensor-001", "temperature": 23.5, "timestamp": "..."}

data: {"sensor_id": "sensor-002", "temperature": 21.0, "timestamp": "..."}
```

The stream starts from the latest offset (live-only, not historical) and sends `: keepalive` comments every ~15 seconds to keep proxies alive.

### Step 10 — Register and Manage Devices

Register a physical or logical device to a project:

```bash
curl -X POST "$BASE_URL/api/v1/projects/<project_id>/devices" \
  -H "X-API-Key: <master_api_key>" \
  -H "Content-Type: application/json" \
  -d '{
    "name": "temperature-sensor-01",
    "description": "Rooftop temperature sensor",
    "tags": ["rooftop", "temperature"]
  }'
```

Update the device desired state (cloud → device):

```bash
curl -X PUT "$BASE_URL/api/v1/projects/<project_id>/devices/<device_id>/shadow/desired" \
  -H "X-API-Key: <write_api_key>" \
  -H "Content-Type: application/json" \
  -d '{"state": {"mode": "active", "threshold": 30.0}}'
```

Get the device shadow including delta between reported and desired state:

```bash
curl "$BASE_URL/api/v1/projects/<project_id>/devices/<device_id>/shadow" \
  -H "X-API-Key: <read_api_key>"
```

Response:

```json
{
  "device_id": "<uuid>",
  "reported": {"mode": "idle", "threshold": 30.0},
  "desired":  {"mode": "active", "threshold": 30.0},
  "delta":    {"mode": "active"},
  "reported_at": "...",
  "desired_at": "..."
}
```

### Step 11 — Evolve a Collection Schema

Add or remove fields from an existing collection without recreating it:

```bash
curl -X PATCH \
  "$BASE_URL/api/v1/projects/<project_id>/collections/<collection_id>/schema" \
  -H "X-API-Key: <master_api_key>" \
  -H "Content-Type: application/json" \
  -d '{
    "add_fields": {"battery_level": "float", "firmware": "text"},
    "remove_fields": ["legacy_field"]
  }'
```

Supported types for `add_fields`: `text`, `int`, `float`, `bool`, `date`, `timestamp`. System fields (`key`, `timestamp`, `day`) cannot be added or removed. Adding a field that already exists returns `409`; removing a non-existent field returns `404`.

## API

All endpoints are under `/api/v1` except:
- `GET /health` — liveness check
- `GET /ready` — readiness check (Cassandra + Kafka)

## License

This project is licensed under the [Apache License 2.0](LICENSE).
