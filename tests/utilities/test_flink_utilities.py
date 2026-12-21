# pylint: disable=too-few-public-methods
"""Tests for utilities.flink_utilities."""

import httpx
import pytest
import respx

from models.flink_job_models import GuidedJobRequest
from utilities.flink_utilities import (
    build_sink_topic,
    gateway_cancel_session,
    gateway_create_session,
    gateway_get_operation_status,
    gateway_submit_statement,
    generate_guided_job_statements,
)

GATEWAY_URL = "http://localhost:8083"


class TestBuildSinkTopic:
    """Tests for build_sink_topic."""

    def test_tumbling_topic_format(self):
        """Verify tumbling window builds the expected sink topic format."""
        job = GuidedJobRequest(attribute="temperature", metric="avg", window_size=5, unit="minute")
        topic = build_sink_topic("org", "proj", "coll", job)
        assert topic == "org.proj.coll.stats.5minute.avg.temperature"

    def test_sliding_topic_format(self):
        """Verify sliding window builds the expected sink topic format."""
        job = GuidedJobRequest(
            attribute="humidity",
            metric="sum",
            window_type="sliding",
            window_size=10,
            unit="second",
            sliding_step=2,
        )
        topic = build_sink_topic("myorg", "myproj", "mycoll", job)
        assert topic == "myorg.myproj.mycoll.stats.10second.sum.humidity"


class TestGenerateGuidedJobStatements:
    """Tests for generate_guided_job_statements."""

    def test_returns_five_statements(self):
        """Verify guided job generation returns five statements."""
        job = GuidedJobRequest(attribute="temp", metric="avg", window_size=5, unit="minute")
        stmts = generate_guided_job_statements(
            "org", "proj", "coll", job, "org.proj.coll.stats.5minute.avg.temp"
        )
        assert len(stmts) == 5

    def test_second_statement_sets_source_idle_timeout(self):
        """Verify the second statement sets the source idle timeout."""
        job = GuidedJobRequest(attribute="temp", metric="avg", window_size=5, unit="minute")
        stmts = generate_guided_job_statements("org", "proj", "coll", job, "sink-topic")
        assert stmts[1] == "SET 'table.exec.source.idle-timeout' = '30 s'"

    def test_first_statement_is_add_jar(self):
        """Verify the first statement adds the Kafka connector JAR."""
        job = GuidedJobRequest(attribute="temp", metric="avg", window_size=5, unit="minute")
        stmts = generate_guided_job_statements("org", "proj", "coll", job, "sink-topic")
        assert stmts[0].startswith("ADD JAR")
        assert "flink-sql-connector-kafka" in stmts[0]

    def test_source_ddl_contains_kafka_topic(self):
        """Verify the source DDL contains the Kafka topic and source connector."""
        job = GuidedJobRequest(attribute="temp", metric="avg", window_size=5, unit="minute")
        stmts = generate_guided_job_statements("org", "proj", "coll", job, "sink-topic")
        assert "org.proj.coll" in stmts[2]
        assert "KafkaSource" in stmts[2]

    def test_sink_ddl_contains_sink_topic(self):
        """Verify the sink DDL contains the sink topic and sink connector."""
        job = GuidedJobRequest(attribute="temp", metric="avg", window_size=5, unit="minute")
        stmts = generate_guided_job_statements("org", "proj", "coll", job, "my-sink-topic")
        assert "my-sink-topic" in stmts[3]
        assert "KafkaSink" in stmts[3]

    def test_insert_dml_tumbling(self):
        """Verify the insert DML uses a tumbling window for tumbling jobs."""
        job = GuidedJobRequest(attribute="temp", metric="avg", window_size=5, unit="minute")
        stmts = generate_guided_job_statements("org", "proj", "coll", job, "sink-topic")
        assert "TUMBLE" in stmts[4]
        assert "INSERT INTO KafkaSink" in stmts[4]
        assert "avg_temp" in stmts[4]

    def test_insert_dml_sliding(self):
        """Verify the insert DML uses a hopping window for sliding jobs."""
        job = GuidedJobRequest(
            attribute="temp",
            metric="min",
            window_type="sliding",
            window_size=10,
            unit="minute",
            sliding_step=2,
        )
        stmts = generate_guided_job_statements("org", "proj", "coll", job, "sink-topic")
        assert "HOP" in stmts[4]
        assert "min_temp" in stmts[4]

    def test_count_metric_uses_count_star(self):
        """Verify the count metric uses COUNT(*) in the insert DML."""
        job = GuidedJobRequest(attribute="temp", metric="count", window_size=1, unit="hour")
        stmts = generate_guided_job_statements("org", "proj", "coll", job, "sink-topic")
        assert "COUNT(*)" in stmts[4]

    def test_stddev_metric(self):
        """Verify the stddev metric uses STDDEV_POP in the insert DML."""
        job = GuidedJobRequest(attribute="temp", metric="stddev", window_size=1, unit="hour")
        stmts = generate_guided_job_statements("org", "proj", "coll", job, "sink-topic")
        assert "STDDEV_POP" in stmts[4]


class TestGatewayCreateSession:
    """Tests for gateway_create_session."""

    @pytest.mark.asyncio
    async def test_returns_session_handle(self):
        """Verify session creation returns the session handle."""
        with respx.mock(base_url=GATEWAY_URL) as mock:
            mock.post("/v1/sessions").mock(
                return_value=httpx.Response(200, json={"sessionHandle": "abc-123"})
            )
            handle = await gateway_create_session()
        assert handle == "abc-123"

    @pytest.mark.asyncio
    async def test_raises_on_gateway_error(self):
        """Verify session creation raises on a gateway error."""
        with respx.mock(base_url=GATEWAY_URL) as mock:
            mock.post("/v1/sessions").mock(return_value=httpx.Response(500))
            with pytest.raises(httpx.HTTPStatusError):
                await gateway_create_session()


class TestGatewaySubmitStatement:
    """Tests for gateway_submit_statement."""

    @pytest.mark.asyncio
    async def test_returns_operation_handle(self):
        """Verify statement submission returns the operation handle."""
        with respx.mock(base_url=GATEWAY_URL) as mock:
            mock.post("/v1/sessions/sess-1/statements").mock(
                return_value=httpx.Response(200, json={"operationHandle": "op-42"})
            )
            handle = await gateway_submit_statement("sess-1", "SELECT 1")
        assert handle == "op-42"


class TestGatewayGetOperationStatus:
    """Tests for gateway_get_operation_status."""

    @pytest.mark.asyncio
    async def test_returns_status_dict(self):
        """Verify operation status returns the status dict."""
        with respx.mock(base_url=GATEWAY_URL) as mock:
            mock.get("/v1/sessions/sess-1/operations/op-1/status").mock(
                return_value=httpx.Response(200, json={"status": "RUNNING"})
            )
            result = await gateway_get_operation_status("sess-1", "op-1")
        assert result["status"] == "RUNNING"


class TestGatewayCancelSession:
    """Tests for gateway_cancel_session."""

    @pytest.mark.asyncio
    async def test_cancels_successfully(self):
        """Verify cancelling a session succeeds without error."""
        with respx.mock(base_url=GATEWAY_URL) as mock:
            mock.delete("/v1/sessions/sess-1").mock(return_value=httpx.Response(200))
            await gateway_cancel_session("sess-1")

    @pytest.mark.asyncio
    async def test_swallows_http_error(self):
        """Verify cancelling a session swallows HTTP errors."""
        with respx.mock(base_url=GATEWAY_URL) as mock:
            mock.delete("/v1/sessions/sess-bad").mock(return_value=httpx.Response(404))
            await gateway_cancel_session("sess-bad")
