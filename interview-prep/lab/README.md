# Hands-on lab: a mini version of the target platform

Runs on your laptop with Docker: **MinIO** (object storage) + **Iceberg REST catalog** + **Spark 3.5 with Iceberg**
(+ Jupyter), plus an **Airflow DAG** and production-style **PySpark jobs** with **Protegrity-style tokenization** (mock).

```
lab/
├── docker-compose.yml          MinIO, bucket setup, Iceberg REST catalog, Spark + Jupyter
├── minio/Dockerfile            builds MinIO from source (official free images are no longer published)
├── spark/Dockerfile            Spark-Iceberg image + hadoop-aws (S3A connector)
├── run_pipeline.sh             runs the whole pipeline for given dates, like Airflow would
├── jobs/
│   ├── common/spark_session.py SparkSession + Iceberg catalog config from env vars (rest / hive / local)
│   ├── common/protection.py    tokenization as a pandas UDF; Protegrity call site + mock
│   ├── common/args.py          every job takes --run-date (Airflow's {{ ds }})
│   ├── generate_sample_data.py fake "Hive extract" with duplicates, bad rows and a late correction
│   ├── 00_create_tables.py     Iceberg DDL: bronze / silver / rejects / gold / audit
│   ├── 01_bronze_ingest.py     land + tokenize PII + audit columns, idempotent partition overwrite
│   ├── 02_silver_merge.py      DQ rules → rejects, dedupe (window), MERGE INTO with late-update handling
│   ├── 03_gold_aggregate.py    daily aggregates with a lookback window
│   ├── 04_reconcile.py         source vs target checks → audit table, fails the run on mismatch
│   └── 05_table_maintenance.py compaction, manifest rewrite, snapshot expiry, orphan cleanup
├── dags/card_txn_lakehouse_dag.py   Airflow: sensor → create → bronze → silver → gold → reconcile → publish
└── notebooks/iceberg_walkthrough.ipynb   every Iceberg feature interviewers ask about, runnable
```

## Run it

Needs Docker Desktop (or Docker Engine) with ~6 GB RAM for Docker, and `zip`.

```bash
cd interview-prep/lab
docker compose up -d --build
```

The first build compiles MinIO from source and downloads the S3 connector jars, so it takes several minutes. After that:

| What | Where |
|---|---|
| Jupyter (open `lab/iceberg_walkthrough.ipynb`) | http://localhost:8888 |
| MinIO console (admin / password) | http://localhost:9001 |
| Spark UI while a job runs | http://localhost:4040 |

Run the pipeline for two business days, then re-run the second day to see idempotency:

```bash
./run_pipeline.sh 2026-12-19 2026-12-20 2026-12-20
```

Each day ends with a reconciliation table like this; any FAIL makes the job exit non-zero:

```
|run_date  |check_name                  |source_value|target_value|status|
|2026-12-20|row_count                   |204         |204         |PASS  |
|2026-12-20|amount_sum                  |55205.83    |55205.83    |PASS  |
|2026-12-20|valid_keys_missing_in_silver|0           |0           |PASS  |
|2026-12-20|silver_duplicate_keys       |0           |0           |PASS  |
|2026-12-20|keys_accounted_for          |203         |203         |PASS  |
```

Weekly maintenance:

```bash
docker exec -w /home/iceberg/jobs spark-iceberg spark-submit --py-files common.zip 05_table_maintenance.py --run-date 2026-12-21
```

To explore the tables, open a new notebook in Jupyter and run this in a cell. (Our catalog is called `lake`; the
image's own `spark-sql` shell only knows its built-in catalog `demo`, so use Jupyter.)

```python
import sys; sys.path.insert(0, "/home/iceberg/jobs")
from common.spark_session import get_spark
spark = get_spark("explore")
spark.sql("SELECT txn_id, card_number, customer_name, amount FROM lake.silver.card_transactions LIMIT 5").show()
spark.sql("SELECT * FROM lake.silver.card_transactions.snapshots").show()
spark.sql("SELECT * FROM lake.audit.reconciliation ORDER BY run_date, check_name").show(truncate=False)
```

Then look at the same table in the MinIO console: bucket `warehouse` → `silver/card_transactions/` → `data/`
(Parquet files per `txn_ts_day=` partition, plus `-deletes.parquet` files from merge-on-read) and `metadata/`
(`*.metadata.json`, manifest lists `snap-*.avro`, manifests `*-m0.avro`). That's the metadata tree from
`01_tools_explained.md`, for real.

Stop everything (`-v` also deletes the data):

```bash
docker compose down -v
```

## Things to try (and to talk about in the interview)

1. **Break reconciliation.** Delete a row from silver, re-run `04_reconcile.py` for that day, see it FAIL.
2. **Roll back** that delete with `CALL lake.system.rollback_to_snapshot(...)` using an id from `.snapshots`.
3. **Late data.** Each day's extract contains a correction of the previous day's first transaction (amount 999.99).
   Check that silver holds one row for it with the new amount, and time-travel to see the old amount.
4. **Skew.** Change `generate_sample_data.py` so 90% of rows have one customer; watch task times in the Spark UI.
5. **Airflow.** The DAG isn't wired into this compose file (Airflow adds several containers). To run it, use the
   official Airflow docker-compose (`airflow.apache.org` → Running Airflow in Docker), install
   `apache-airflow-providers-apache-spark` and `apache-airflow-providers-amazon`, mount `dags/` and `jobs/`, and create
   the connections `spark_default` and `minio_s3` (type AWS, `endpoint_url` = `http://minio:9000`) plus a pool
   `spark_jobs`.

## Running without Docker (CI-style smoke test)

`LAKE_MODE=local` uses an Iceberg catalog on the local disk, no MinIO needed:

```bash
pip install pyspark==3.5.5 pandas pyarrow          # Spark 3.5 needs Java 17 and Python ≤ 3.12
export LAKE_MODE=local ICEBERG_WAREHOUSE=/tmp/wh ICEBERG_JAR=/path/to/iceberg-spark-runtime-3.5_2.12-1.8.1.jar
cd jobs
python 00_create_tables.py
python generate_sample_data.py --run-date 2026-12-19 --landing-path /tmp/landing
python 01_bronze_ingest.py     --run-date 2026-12-19 --landing-path /tmp/landing
# ... 02, 03, 04 the same way
```

## Problems hit while building this (good interview stories)

| Problem | Cause | Fix |
|---|---|---|
| `ModuleNotFoundError: No module named 'common'` inside a UDF | Executors are separate processes and don't have the driver's `sys.path` | Ship code with `--py-files common.zip` / `addPyFile`, or bake into the image |
| `Column` created at import time fails (`_active_spark_context is None`) | `F.col(...)` needs an active SparkSession in Spark 3.5 | Build DQ rule expressions inside a function, after the session exists |
| `Suspicious Path Character` 400 from the REST catalog on `table.snapshots` queries | Iceberg client 1.8.1 talking to a newer REST server | Pin catalog server and client to the same Iceberg version |
| `No FileSystem for scheme "s3"` in `remove_orphan_files` / `add_files` | Those procedures use Hadoop FileSystem, not Iceberg's S3FileIO | Add `hadoop-aws` (matching Hadoop version) and map `fs.s3.impl` to S3A |
| `mismatched input '(' expecting STRING` in `expire_snapshots` | Spark 3.5 procedure args must be literals (`current_timestamp()` not allowed) | Compute the timestamp in Python and pass `TIMESTAMP '...'` |
| `minio/minio` image not found on Docker Hub | MinIO stopped publishing free community images | Build from source (`minio/Dockerfile`), or use the commercial/internal image |
| Arrow errors on Java 21 / Python 3.13 with Spark 3.5 | Spark 3.5 supports Java 8/11/17 and Python up to 3.12 for these features | Match runtime versions to the Spark release (Spark 4.0 supports Java 21) |

## Tested

Run end to end on 2026-12-21: on the Docker stack (MinIO built from source, `apache/iceberg-rest-fixture:1.8.1`,
Spark 3.5.5 + Iceberg 1.8.1): pipeline for two days plus re-run, maintenance including orphan cleanup, and all 13
notebook cells. Also in `LAKE_MODE=local` on Spark 4.0.1 + Iceberg 1.10.0. The DAG was loaded in Airflow 2.10.5
(no import errors, templates render), but not executed against a running Spark cluster. The Protegrity class is
illustrative and was not tested: the real SDK isn't freely available.
