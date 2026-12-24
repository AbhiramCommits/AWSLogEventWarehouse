# AWSLogEventWarehouse

A pipeline for application logs and clickstream events: Kinesis, S3, a PySpark job, partitioned Parquet and a dimensional warehouse.
Three SQL queries are timed before and after tuning, and five CloudWatch alarms watch freshness, volume and errors.
A Streamlit dashboard shows the results.

Environment: everything below ran on one Apple M3 laptop. LocalStack and moto stand in for AWS, local Spark for Glue, and DuckDB for Redshift. Nothing has run in an AWS account yet.

```
generators -> Kinesis -> delivery worker -> S3 raw -> PySpark -> S3 Parquet -> DuckDB -> queries, dashboard
                                                        |                         |
                                                        +-> quarantine            +-> CloudWatch metrics -> alarms
```

## Results

One run with 200,000 generated events:

| Step | Result |
|---|---|
| Publish to the emulated Kinesis | 224.6 s, about 890 events/s |
| Deliver to S3 | 9.9 s, 68 files |
| Clean and convert in Spark | 21.4 s |
| Whole pipeline | 267 s |
| Rows kept | 193,128 |
| Duplicates removed | 3,919 |
| Unreadable rows quarantined | 2,018 |
| Rows without a key dropped | 935 |
| Size | 76.2 MB of JSON to 20.3 MB of Parquet; the gzipped JSON was 13.8 MB |

Query times in DuckDB, median of 5 runs on 193,128 rows:

| Query | One CSV file | Tuned | Faster | What changed |
|---|---:|---:|---:|---|
| Hourly error rate by service | 173.9 ms | 0.7 ms | 251× | Reads a small table that was summed in advance |
| Funnel by variant | 173.6 ms | 6.5 ms | 27× | Parquet, only the needed days and columns |
| Slowest routes, p95 | 156.5 ms | 1.5 ms | 102× | The same, plus sorted files |

The starting point is a CSV with no tuning at all, so these factors would be smaller against a normal Parquet table. Both versions return the same rows.

When the producer was stopped and errors were raised on purpose, all five alarms went off in LocalStack.

Sources: [pipeline run](artifacts/pipeline_run.json), [transform](artifacts/transform_report.json), [query benchmark](artifacts/query_benchmark.md), [alarms](artifacts/alarm_evidence.json).

![Event volume in the dashboard](docs/img/dashboard_volume.png)

## What has been checked

| Checked | Not checked |
|---|---|
| The pipeline on the emulators, in CI | Any AWS service |
| Row counts match between Parquet and the warehouse, no orphan keys | The Redshift and Athena table definitions |
| Alarms in LocalStack | Firehose: moto accepted the data but delivered nothing, so a Python worker writes to S3 |
| The Terraform plan for AWS, with a mocked provider | The QuickSight files |

## How to run

Needs Docker, Python 3.11, Terraform 1.7 or newer and Java 17.

```bash
make install
make up
make tf-init tf-apply
make pipeline
make dashboard   # http://localhost:8501
make test
```

`scripts/aws_up.sh` creates the resources in the AWS account you are signed in to, with a $10 budget alert. `scripts/aws_down.sh` deletes them. See the [runbook](docs/runbook.md) and the [data model](docs/data_model.md).

## Limitations

- The events are generated, and almost every clickstream session has only one event. The funnel query is a speed test; its conversion rates mean nothing.
- 200,000 events is small. Kinesis speed here is the emulator's speed.
- DuckDB on one computer says nothing about Redshift's distribution and sort keys.

## What I learned

- Reading less beats reading faster. The 251× result came from summing the data in advance, not from a better query.
- An emulator can accept a call and do nothing. Firehose looked healthy in moto until I checked S3 for files.
- Parquet was 3.75 times smaller than the plain JSON but larger than the gzipped JSON. Its advantage is skipping columns and days, not size.
- The switch from emulator to real AWS needs its own test. The Terraform still sent the emulator's fake keys with LocalStack turned off.
