"""Percentile math and schema version stamping."""
from chatbridge.services.metrics import NullMetrics
from chatbridge.storage.postgres import SCHEMA_VERSION, PostgresStorage


def test_null_percentiles():
    assert NullMetrics().percentiles() == {
        "task_ms_p50": None, "task_ms_p95": None, "task_ms_p99": None}


def test_schema_version_stamped(tmp_path):
    storage = PostgresStorage(f"sqlite:///{tmp_path}/t.db")
    assert storage.schema_version() == SCHEMA_VERSION
