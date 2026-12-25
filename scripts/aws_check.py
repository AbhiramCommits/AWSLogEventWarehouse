#!/usr/bin/env python3
"""Run the pipeline against the resources made by scripts/aws_up.sh and measure it.

Kinesis, Firehose, S3, the Glue catalog, Athena and CloudWatch are the real services.
Spark and DuckDB run on this computer. Writes artifacts/aws_run.json.
"""

from __future__ import annotations

import argparse
import gzip
import json
import os
import re
import time
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
WORK = ROOT / "artifacts" / "aws"

QUERIES = {
    "hourly_error_rate_by_service": """
        SELECT dt, hour, service, count(*) AS requests,
               avg(CASE WHEN is_error THEN 1.0 ELSE 0 END) AS error_rate
        FROM curated_app_log GROUP BY 1, 2, 3 ORDER BY 1, 2, 3""",
    "slowest_routes_p95": """
        SELECT service, route, count(*) AS requests,
               approx_percentile(latency_ms, 0.95) AS p95_ms
        FROM curated_app_log GROUP BY 1, 2 ORDER BY p95_ms DESC LIMIT 20""",
    "one_day_only": """
        SELECT count(*) FROM curated_app_log WHERE dt = (SELECT max(dt) FROM curated_app_log)""",
}


def publish_one(source: str, events: int) -> dict:
    from producers.publish import publish

    return publish(source, events)


def raw_objects(s3, settings) -> list[dict]:
    pages = s3.get_paginator("list_objects_v2").paginate(
        Bucket=settings.raw_bucket, Prefix=f"{settings.raw_prefix}/")
    return [o for page in pages for o in page.get("Contents", [])]


class Athena:
    def __init__(self, settings) -> None:
        from logwarehouse.aws import client

        self.client = client("athena", settings)
        self.output = f"s3://{settings.curated_bucket}/athena-results/"
        self.scanned = 0

    def run(self, sql: str, database: str) -> dict:
        qid = self.client.start_query_execution(
            QueryString=sql, QueryExecutionContext={"Database": database},
            ResultConfiguration={"OutputLocation": self.output})["QueryExecutionId"]
        while True:
            q = self.client.get_query_execution(QueryExecutionId=qid)["QueryExecution"]
            if q["Status"]["State"] in ("SUCCEEDED", "FAILED", "CANCELLED"):
                break
            time.sleep(0.3)
        if q["Status"]["State"] != "SUCCEEDED":
            raise RuntimeError(f"{q['Status'].get('StateChangeReason')}\n{sql}")
        stats = q["Statistics"]
        # Athena bills at least 10 MB for each query that reads data.
        if stats.get("DataScannedInBytes"):
            self.scanned += max(stats["DataScannedInBytes"], 10_000_000)
        rows = self.client.get_query_results(QueryExecutionId=qid)["ResultSet"]["Rows"]
        return {"ms": stats["TotalExecutionTimeInMillis"],
                "bytes_scanned": stats.get("DataScannedInBytes", 0),
                "rows": [[c.get("VarCharValue") for c in r["Data"]] for r in rows[1:]]}


def wait_for_alarms(state: str, seconds: float) -> tuple[dict[str, str], float]:
    from monitoring.alarms import describe_alarm_states

    start = time.perf_counter()
    while True:
        states = describe_alarm_states()
        waited = time.perf_counter() - start
        if (len(states) == 5 and set(states.values()) == {state}) or waited > seconds:
            return states, round(waited, 1)
        time.sleep(3)


def check_alarms() -> dict:
    """All five must be quiet on real data first, or their firing would prove nothing."""
    from logwarehouse.config import get_settings
    from monitoring import alarms, metrics, simulate_incident

    (WORK / "incident_active.json").unlink(missing_ok=True)
    metrics.run()
    alarms.ensure_alarms()
    healthy, ok_after = wait_for_alarms("OK", 480)
    out: dict = {"on_real_data": healthy, "until_all_ok_s": ok_after}
    print("alarms", out, flush=True)
    if set(healthy.values()) != {"OK"}:
        raise SystemExit("an alarm fires on healthy data")
    simulate_incident.simulate(wait_seconds=0)
    fired, fired_after = wait_for_alarms("ALARM", 300)
    (get_settings().artifacts_dir / "incident_active.json").unlink(missing_ok=True)
    return {**out, "after_bad_values": fired, "until_all_fired_s": fired_after}


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--events-per-source", type=int, default=100_000)
    parser.add_argument("--alarms-only", action="store_true",
                        help="repeat the alarm test with the warehouse of the last run")
    args = parser.parse_args()

    for name in ("AWS", "KINESIS", "GLUE", "FIREHOSE"):
        os.environ[f"{name}_ENDPOINT_URL"] = ""
    os.environ["ARTIFACTS_DIR"] = str(WORK)
    os.environ["DUCKDB_PATH"] = str(WORK / "warehouse.duckdb")
    WORK.mkdir(parents=True, exist_ok=True)

    import boto3

    account = boto3.client("sts").get_caller_identity()["Account"]
    os.environ["RAW_BUCKET"] = f"logwarehouse-raw-{account}"
    os.environ["CURATED_BUCKET"] = f"logwarehouse-curated-{account}"

    from glue import catalog
    from glue import run as glue_run
    from logwarehouse.aws import client
    from logwarehouse.config import get_settings
    from warehouse import load

    settings = get_settings(reload=True)
    if args.alarms_only:
        path = ROOT / "artifacts" / "aws_run.json"
        out = json.loads(path.read_text())
        out["alarms"] = check_alarms()
        path.write_text(json.dumps(out, indent=2) + "\n")
        print(json.dumps(out["alarms"], indent=2))
        return 0 if set(out["alarms"]["after_bad_values"].values()) == {"ALARM"} else 1
    s3 = client("s3", settings)
    if raw_objects(s3, settings):
        raise SystemExit("the raw bucket already has events: run aws_down.sh and aws_up.sh first")
    out: dict = {"date": time.strftime("%Y-%m-%d"), "region": settings.region, "shards": 2}

    # 1. Both producers at the same time.
    started = time.perf_counter()
    with ProcessPoolExecutor(2) as pool:
        jobs = [pool.submit(publish_one, s, args.events_per_source)
                for s in ("app_log", "clickstream")]
        sent = [j.result() for j in jobs]
    published = time.time()
    seconds = time.perf_counter() - started
    total = sum(s["events"] for s in sent)
    raw_bytes = sum(s["bytes"] for s in sent)
    out["publish"] = {"events": total, "bytes": raw_bytes, "seconds": round(seconds, 1),
                      "events_per_s": round(total / seconds)}
    print("publish", out["publish"], flush=True)

    # 2. Firehose delivers to S3 by itself.
    lines: dict[str, int] = {}

    def count(key: str) -> int:
        body = s3.get_object(Bucket=settings.raw_bucket, Key=key)["Body"].read()
        return len(gzip.decompress(body).splitlines())

    while sum(lines.values()) < total and time.time() - published < 300:
        new = [o["Key"] for o in raw_objects(s3, settings) if o["Key"] not in lines]
        with ThreadPoolExecutor(8) as pool:
            lines.update(zip(new, pool.map(count, new), strict=True))
        time.sleep(2)
    objects = raw_objects(s3, settings)
    last = max(o["LastModified"].timestamp() for o in objects)
    errors = s3.list_objects_v2(Bucket=settings.raw_bucket, Prefix="raw/errors/")["KeyCount"]
    out["firehose"] = {"lines_in_s3": sum(lines.values()), "objects": len(objects),
                       "gzip_bytes": sum(o["Size"] for o in objects), "error_objects": errors,
                       "last_event_sent_until_last_object_s": round(last - published, 1)}
    print("firehose", out["firehose"], flush=True)
    (WORK / "ingest_report.json").write_text(json.dumps({"raw_bytes": raw_bytes}))

    # 3. Transform here, register in Glue, query with Athena.
    t = time.perf_counter()
    totals = glue_run.run(["app_log", "clickstream"])["totals"]
    out["transform"] = {k: totals[k] for k in ("rows_in", "rows_out", "duplicates_removed",
                        "quarantined_rows", "null_key_rows", "curated_bytes", "curated_files")}
    out["transform"]["seconds"] = round(time.perf_counter() - t, 1)
    print("transform", out["transform"], flush=True)
    t = time.perf_counter()
    summary = catalog.run()
    out["catalog"] = {"partitions": {k: len(v["partitions"]) for k, v in summary["tables"].items()},
                      "seconds": round(time.perf_counter() - t, 1)}

    athena = Athena(settings)
    union = ("SELECT (SELECT count(*) FROM curated_app_log) + "
             "(SELECT count(*) FROM curated_clickstream)")
    first = athena.run(union, settings.glue_database)
    out["last_event_sent_until_all_rows_in_athena_s"] = round(time.time() - published, 1)
    out["athena"] = {"rows_from_glue_catalog": int(first["rows"][0][0]), "queries": {}}
    for name, sql in QUERIES.items():
        runs = [athena.run(sql, settings.glue_database) for _ in range(3)]
        out["athena"]["queries"][name] = {
            "median_ms": sorted(r["ms"] for r in runs)[1], "bytes_scanned": runs[0]["bytes_scanned"]}

    # The tables in sql/ddl_athena.sql, in a second database.
    ddl = (ROOT / "sql" / "ddl_athena.sql").read_text().replace(
        "<CURATED_BUCKET>", settings.curated_bucket).replace("logwarehouse.", "logwarehouse_ddl.")
    ddl = ddl.replace("EXISTS logwarehouse;", "EXISTS logwarehouse_ddl;")
    ddl = re.sub(r"--[^\n]*", "", ddl)
    try:
        for statement in filter(str.strip, ddl.split(";")):
            athena.run(statement, settings.glue_database)
        out["athena"]["rows_from_ddl_file"] = int(
            athena.run(union, "logwarehouse_ddl")["rows"][0][0])
        out["athena"]["quarantine_rows"] = int(athena.run(
            "SELECT count(raw_payload) FROM quarantine", "logwarehouse_ddl")["rows"][0][0])
    finally:
        client("glue", settings).delete_database(Name="logwarehouse_ddl")
    out["athena"]["billed_bytes"] = athena.scanned
    print("athena", out["athena"], flush=True)

    # 4. Warehouse, metrics, alarms: healthy first, then the bad values.
    out["warehouse"] = {k: v for k, v in load.run().items()
                        if k in ("fact_rows", "fact_matches_curated", "passed")}
    out["alarms"] = check_alarms()
    (ROOT / "artifacts" / "aws_run.json").write_text(json.dumps(out, indent=2) + "\n")
    print(json.dumps(out, indent=2))
    ok = (sum(lines.values()) >= total and set(out["alarms"]["after_bad_values"].values()) == {"ALARM"}
          and out["athena"]["rows_from_ddl_file"] == out["transform"]["rows_out"])
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
