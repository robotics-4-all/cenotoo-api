# pylint: disable=too-many-arguments
"""Tests for the data import endpoint."""

import json
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from fastapi import HTTPException

SCHEMA = {"key": "text", "timestamp": "text", "day": "text", "temperature": "float"}


class TestImportDataEndpoint:
    """Tests for POST /projects/{id}/collections/{id}/import."""

    kafka: MagicMock
    insert: AsyncMock
    rules: AsyncMock

    @pytest.fixture(autouse=True)
    def _patch_router_deps(self, sample_org_id):
        """Patch name lookups, Kafka, the direct Cassandra write and rule evaluation."""
        self.kafka = MagicMock()
        self.insert = AsyncMock()
        self.rules = AsyncMock()
        with (
            patch("routers.import_data.get_organization_id", return_value=sample_org_id),
            patch(
                "routers.import_data.get_organization_by_id",
                return_value=MagicMock(organization_name="test_org"),
            ),
            patch(
                "routers.import_data.get_project_by_id",
                return_value=MagicMock(project_name="test_project"),
            ),
            patch(
                "routers.import_data.get_collection_by_id",
                return_value=MagicMock(collection_name="test_collection"),
            ),
            patch(
                "routers.import_data.fetch_collection_schema",
                new_callable=AsyncMock,
                return_value=SCHEMA,
            ),
            patch("routers.import_data.send_to_kafka", self.kafka),
            patch("routers.import_data.insert_data_into_table", self.insert),
            patch("routers.import_data.evaluate_and_fire_rules", self.rules),
        ):
            yield

    @staticmethod
    def _post(client, project_id, collection_id, records, params=None):
        """Upload records as a JSON file to the import endpoint."""
        url = f"/api/v1/projects/{project_id}/collections/{collection_id}/import"
        files = {"file": ("data.json", json.dumps(records), "application/json")}
        return client.post(url, files=files, params=params)

    def test_kafka_and_direct_write_get_identical_records(
        self, client, sample_project_id, sample_collection_id
    ):
        """Both writes must carry the same id and timestamp so the second only overwrites."""
        response = self._post(
            client, sample_project_id, sample_collection_id, [{"temperature": 1.0}] * 2
        )

        assert response.status_code == 200
        kafka_messages = self.kafka.call_args.args[1]
        inserted = self.insert.await_args.args[3]
        assert kafka_messages == inserted
        assert len({m["timestamp"] for m in inserted}) == 2
        assert all("id" in m and "timestamp" in m for m in inserted)

    def test_direct_write_failure_still_succeeds(
        self, client, sample_project_id, sample_collection_id
    ):
        """Data accepted by Kafka is stored by the writer, so a direct-write error is not a 500."""
        self.insert.side_effect = HTTPException(status_code=500, detail="cassandra down")

        response = self._post(
            client, sample_project_id, sample_collection_id, [{"temperature": 1.0}]
        )

        assert response.status_code == 200
        body = response.json()
        assert body["imported"] == 1
        assert body["direct_write_failed"] is True

    def test_direct_write_success_is_reported(
        self, client, sample_project_id, sample_collection_id
    ):
        """A successful direct write reports direct_write_failed false."""
        response = self._post(
            client, sample_project_id, sample_collection_id, [{"temperature": 1.0}]
        )

        assert response.json()["direct_write_failed"] is False

    def test_kafka_failure_returns_503_and_skips_direct_write(
        self, client, sample_project_id, sample_collection_id
    ):
        """If Kafka rejects the batch nothing is written and the client sees 503."""
        self.kafka.side_effect = HTTPException(status_code=503, detail="Kafka is unavailable")

        response = self._post(
            client, sample_project_id, sample_collection_id, [{"temperature": 1.0}]
        )

        assert response.status_code == 503
        self.insert.assert_not_awaited()
        self.rules.assert_not_awaited()

    def test_rules_evaluated_by_default(self, client, sample_project_id, sample_collection_id):
        """Imported records go through rule evaluation like send_data."""
        response = self._post(
            client, sample_project_id, sample_collection_id, [{"temperature": 1.0}]
        )

        assert response.status_code == 200
        self.rules.assert_awaited_once()
        project_id, collection_id, records = self.rules.await_args.args
        assert (str(project_id), str(collection_id)) == (
            str(sample_project_id),
            str(sample_collection_id),
        )
        assert records == self.insert.await_args.args[3]

    def test_rules_skipped_when_disabled(self, client, sample_project_id, sample_collection_id):
        """evaluate_rules=false skips rule evaluation, e.g. for backfills of old data."""
        response = self._post(
            client,
            sample_project_id,
            sample_collection_id,
            [{"temperature": 1.0}],
            params={"evaluate_rules": "false"},
        )

        assert response.status_code == 200
        self.rules.assert_not_awaited()

    def test_no_valid_records_skips_writes_and_rules(
        self, client, sample_project_id, sample_collection_id
    ):
        """A file with only invalid rows writes nothing and evaluates no rules."""
        response = self._post(
            client, sample_project_id, sample_collection_id, [{"temperature": "hot"}]
        )

        assert response.status_code == 200
        assert response.json()["skipped"] == 1
        self.kafka.assert_not_called()
        self.insert.assert_not_awaited()
        self.rules.assert_not_awaited()
