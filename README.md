# AWSLogEventWarehouse

A pipeline for application logs and clickstream events: Kinesis, S3, a PySpark job, partitioned Parquet and a dimensional warehouse.
Three SQL queries are timed before and after tuning, and five CloudWatch alarms watch freshness, volume and errors.
A Streamlit dashboard shows the results.

Environment: one Apple M3 laptop with emulators (LocalStack, moto), plus one run in AWS us-east-1 in December 2026. In both, Spark ran on the laptop instead of Glue, and DuckDB took the place of Redshift.

```
generators -> Kinesis -> Firehose (AWS) or worker (local) -> S3 raw -> PySpark -> S3 Parquet -> DuckDB -> queries, dashboard
                                                                       |                         |
                                                                       +-> quarantine            +-> CloudWatch metrics -> alarms
```

## Results

One run each with 200,000 generated events:

| Step | Emulators | AWS |
|---|---:|---:|
| Publish to Kinesis | 224.6 s, 890 events/s | 107.8 s, 1,856 events/s |
| Deliver to S3 | 9.9 s, Python worker | 52 s after the last event, Firehose |
| Events that reached S3 | 200,000 | 200,000 |
| Clean and convert in Spark | 21.4 s | 24.9 s |
| Rows kept | 193,128 | 192,990 |
| Duplicates removed | 3,919 | 4,035 |
| Unreadable rows quarantined | 2,018 | 2,008 |
| Rows without a key dropped | 935 | 967 |

On AWS, all rows could be queried in Athena 87 seconds after the last event was sent. The hourly error rate query took 0.9 s there. Two shards accept at most 2,000 events/s, so the producer ran close to that limit.

Query times in DuckDB, median of 5 runs on 193,128 rows:

| Query | One CSV file | Tuned | Faster | What changed |
|---|---:|---:|---:|---|
| Hourly error rate by service | 173.9 ms | 0.7 ms | 251× | Reads a small table that was summed in advance |
| Funnel by variant | 173.6 ms | 6.5 ms | 27× | Parquet, only the needed days and columns |
| Slowest routes, p95 | 156.5 ms | 1.5 ms | 102× | The same, plus sorted files |

The starting point is a CSV with no tuning at all, so these factors would be smaller against a normal Parquet table. Both versions return the same rows.

On AWS, all five alarms were quiet on the real data. After the test script sent bad metric values, all five fired within 57 seconds. The script sets those values itself; it does not stop a real producer.

Sources: [pipeline run](artifacts/pipeline_run.json), [transform](artifacts/transform_report.json), [query benchmark](artifacts/query_benchmark.md), [AWS run](artifacts/aws_run.json).

![Event volume in the dashboard](docs/img/dashboard_volume.png)

## What has been checked

| Checked | Not checked |
|---|---|
| Kinesis, Firehose, S3, the Glue catalog, Athena and CloudWatch alarms on AWS | The Spark job inside Glue |
| The whole pipeline on the emulators, in CI | The Redshift tables |
| Row counts match between Parquet, Athena and the warehouse | The QuickSight files |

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

For AWS, `scripts/aws_up.sh` creates the resources with a $10 budget alert, `scripts/aws_check.py` runs and measures the pipeline, and `scripts/aws_down.sh` deletes everything. See the [runbook](docs/runbook.md) and the [data model](docs/data_model.md).

## Limitations

- The events are generated, and almost every clickstream session has only one event. The funnel query is a speed test; its conversion rates mean nothing.
- 200,000 events is small.
- DuckDB on one computer says nothing about Redshift's distribution and sort keys.

## What I learned

- Reading less beats reading faster. The 251× result came from summing the data in advance, not from a better query.
- An emulator can accept what AWS does not. The first real run needed five fixes: the code could only reach `localhost`, Firehose joined records without line breaks and filed clickstream events as application logs, CloudWatch has no "Minutes" unit, and the Athena quarantine table expected the wrong file format.
- An alarm test needs a quiet start. The volume alarm was already firing on healthy data, because it compared midnight with the evening. Its firing later had proved nothing.
- Parquet was 3.75 times smaller than the plain JSON but larger than the gzipped JSON. Its advantage is skipping columns and days, not size.
