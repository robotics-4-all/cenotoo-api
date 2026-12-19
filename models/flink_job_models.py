"""Flink job data models."""

import uuid
from typing import Annotated, Literal

from pydantic import AfterValidator, BaseModel, Field, model_validator

CROSS_COLLECTION_SENTINEL = uuid.UUID("00000000-0000-0000-0000-000000000000")

WindowType = Literal["tumbling", "sliding"]
TimeUnit = Literal["second", "minute", "hour", "day"]
Metric = Literal[
    "avg",
    "min",
    "max",
    "sum",
    "count",
    "stddev",
    "stddev_samp",
    "var_pop",
    "var_samp",
    "first_value",
    "last_value",
]
JobStatus = Literal["RUNNING", "CANCELLED", "ERROR", "PENDING"]


def _reject_hints(sql: str) -> str:
    """Flink hints can point a table at another Kafka topic, so at another project's data."""
    if "/*+" in sql:
        raise ValueError("SQL hints (/*+ ... */) are not allowed")
    return sql


JobSql = Annotated[str, Field(min_length=10), AfterValidator(_reject_hints)]


class GuidedJobRequest(BaseModel):
    """Request model for creating a guided Flink aggregation job."""

    attribute: str = Field(pattern=r"^[\w$]+$")  # becomes part of the job's SQL
    metric: Metric
    window_type: WindowType = "tumbling"
    window_size: int = Field(gt=0)
    unit: TimeUnit = "minute"
    sliding_step: int | None = Field(default=None, gt=0)

    @model_validator(mode="after")
    def sliding_step_required_for_sliding(self) -> "GuidedJobRequest":
        """Require sliding_step when window_type is 'sliding'."""
        if self.window_type == "sliding" and self.sliding_step is None:
            raise ValueError("sliding_step is required when window_type is 'sliding'")
        return self


class FlinkJobResponse(BaseModel):
    """Response model for a Flink job."""

    id: uuid.UUID
    collection_id: uuid.UUID
    project_id: uuid.UUID
    job_type: str
    config: dict
    sink_topic: str
    status: JobStatus
    created_at: str


class FlinkJobListResponse(BaseModel):
    """Response model for a list of Flink jobs."""

    items: list[FlinkJobResponse]
    total: int


class CustomJobRequest(BaseModel):
    """Request model for creating a custom Flink SQL job."""

    name: str = Field(min_length=1, max_length=100)
    sql: JobSql


class CustomSchemaResponse(BaseModel):
    """Source table DDL and required sink columns for custom SQL jobs."""

    source_ddl: str
    sink_columns: list[str]


class FlinkJobResult(BaseModel):
    """A single window result from a Flink aggregation job."""

    key: str
    window_start: str
    window_end: str
    record_count: int
    value: float | None


class FlinkJobResultsResponse(BaseModel):
    """Response model for Flink job window results."""

    items: list[FlinkJobResult]
    total: int
    metric: str
    attribute: str
    sink_topic: str


class CrossCollectionJobRequest(BaseModel):
    """Request body for creating a cross-collection job."""

    name: str = Field(min_length=1, max_length=100)
    collection_ids: list[uuid.UUID] = Field(min_length=2)
    sql: JobSql


class CrossCollectionJobResponse(BaseModel):
    """Response body describing a cross-collection job."""

    id: uuid.UUID
    project_id: uuid.UUID
    name: str
    collection_ids: list[uuid.UUID]
    config: dict
    sink_topic: str
    status: JobStatus
    created_at: str


class CrossCollectionJobListResponse(BaseModel):
    """Response body listing cross-collection jobs."""

    items: list[CrossCollectionJobResponse]
    total: int


class CrossCollectionSourceSchema(BaseModel):
    """Source collection schema for a cross-collection job."""

    collection_id: str
    collection_name: str
    table_name: str
    source_ddl: str


class CrossCollectionSchemaResponse(BaseModel):
    """Response body describing cross-collection source schemas and sink columns."""

    collections: list[CrossCollectionSourceSchema]
    sink_columns: list[str]
