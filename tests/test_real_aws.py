"""Things the emulators accept and real AWS does not."""

from __future__ import annotations

import gzip

import pytest

from glue.run import _only_source
from logwarehouse import aws
from logwarehouse.config import Settings
from monitoring import alarms, metrics

# https://docs.aws.amazon.com/AmazonCloudWatch/latest/APIReference/API_MetricDatum.html
CLOUDWATCH_UNITS = {"Seconds", "Microseconds", "Milliseconds", "Percent", "Count", "None"}


def test_empty_endpoint_means_real_aws(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in ("AWS", "KINESIS", "GLUE", "FIREHOSE"):
        monkeypatch.setenv(f"{name}_ENDPOINT_URL", "")
    settings = Settings()
    for service in ("s3", "kinesis", "glue", "firehose", "cloudwatch"):
        assert aws._endpoint_for(service, settings) is None


def test_units_exist_in_cloudwatch(monkeypatch: pytest.MonkeyPatch) -> None:
    sent: list[dict] = []

    class Fake:
        def put_metric_data(self, *, Namespace: str, MetricData: list[dict]) -> None:
            sent.extend(MetricData)

    monkeypatch.setattr(metrics, "client", lambda *a, **k: Fake())
    fields = ("freshness_minutes", "ingest_lag_p50", "ingest_lag_p95", "ingest_lag_p99",
              "error_rate_overall", "quarantine_rate", "duplicate_rate", "events_last_hour",
              "events_last_hour_drop_pct", "total_events")
    snapshot = dict.fromkeys(fields, 1.0)
    metrics.publish_metrics({**snapshot, "error_rate_by_service": {"auth": 1.0},
                             "events_last_hour_by_source": {"app_log": 1}})
    units = {d["MetricName"]: d["Unit"] for d in sent}
    assert set(units.values()) <= CLOUDWATCH_UNITS
    # An alarm only sees data sent with the same unit.
    for spec in alarms.alarm_specs(Settings()):
        assert spec.unit == units[spec.metric]


def test_mixed_firehose_object_is_split_by_source() -> None:
    app = b'{"source":"app_log","event_id":"1"}\n'
    click = b'{"source":"clickstream","event_id":"2"}\n'
    broken = b'{"source":"app_log","event ",," "broken\\x00":\n'
    body = gzip.compress(app + click + broken)
    assert gzip.decompress(_only_source(body, "app_log")) == app + broken
    assert gzip.decompress(_only_source(body, "clickstream")) == click


@pytest.mark.parametrize(("days", "last", "drop"), [(1, 10, 0.0), (2, 100, 0.0), (2, 25, 75.0)])
def test_drop_compares_with_the_same_hour_only(tmp_path, monkeypatch, days, last, drop) -> None:
    """A quiet night after a busy evening is not a drop; fewer events than last night is."""
    import duckdb

    con = duckdb.connect(str(tmp_path / "w.duckdb"))
    con.execute("CREATE SCHEMA warehouse; USE warehouse")
    con.execute("CREATE TABLE dim_service (service_sk INT, service TEXT)")
    con.execute("CREATE TABLE fact_event_activity (event_ts TIMESTAMP, ingest_lag_seconds INT, "
                "is_error BOOLEAN, source TEXT, service_sk INT)")
    # Hours before the newest event: busy evening, then the last complete hour (1), then a partial one.
    rows = {0: 1, 1: last, 2: 1000, 3: 1000} | ({25: 100, 26: 1000} if days == 2 else {})
    for hours, count in rows.items():
        con.execute("INSERT INTO fact_event_activity SELECT TIMESTAMP '2026-12-24 01:00' "
                    f"- INTERVAL {hours} HOUR, 1, false, 'app_log', 1 FROM range({count})")
    con.close()
    monkeypatch.setenv("ARTIFACTS_DIR", str(tmp_path))
    monkeypatch.setenv("DUCKDB_PATH", str(tmp_path / "w.duckdb"))
    assert metrics.compute_metrics(Settings())["events_last_hour_drop_pct"] == drop
