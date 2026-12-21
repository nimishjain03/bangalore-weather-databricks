# 03 · "Explain your project / how it runs in production": a script you can speak

Interviewers for this role will almost certainly say *"Walk me through a pipeline you've built"* or *"How is this
implemented in production?"*. Below is a 3–4 minute answer built on the lab, plus how each piece maps to what you'll
see on the real Standard Chartered platform. Learn the **flow**, not the words.

> Be honest about your experience. Say: *"Professionally I've built medallion pipelines on Databricks with Delta and
> MERGE. To prepare for this platform I built the same pattern on the open-source stack (MinIO, Iceberg, Spark,
> Airflow, with a tokenization layer) and ran it end to end."* That is a strong, truthful answer. Don't claim
> production Protegrity experience you don't have; explain the integration pattern instead.

---

## The 4-minute walkthrough

**1. Context (20 s)**
"Card transactions arrive daily as extracts from the source system, in the old world into HDFS and Hive. The target
is an Iceberg lakehouse on MinIO, orchestrated by Airflow, with PII tokenized."

**2. Orchestration (30 s)**
"An Airflow DAG runs once per business date. It starts with an S3 sensor in reschedule mode waiting for the `_SUCCESS`
marker of that date's extract in the MinIO landing bucket. Every Spark task gets `{{ ds }}` as `--run-date`, so retries
and backfills process exactly that day. Tasks have retries with backoff, timeouts, a failure callback for alerting,
and run in a pool so we don't overload the cluster. `max_active_runs=1` because MERGE order matters."

**3. Bronze (30 s)**
"The ingest job reads the extract, **tokenizes PII at the door** (card number, name, phone, email) through a pandas
UDF wrapping the protector, so clear text never lands in the lake. It adds audit columns: load date, source file,
batch id, ingestion time. It writes with `overwritePartitions()` on the load-date partition, so re-running a day
replaces it instead of duplicating it."

**4. Silver (60 s)**
"Silver applies data-quality rules: null keys, non-positive amounts, invalid currency. Failing rows go to a rejects
table with the reason; we never silently drop data. Then we dedupe within the batch with `row_number()` over
`txn_id` ordered by `updated_at` desc. Then a `MERGE INTO` the silver Iceberg table: insert new keys, update existing
ones only if the incoming version is newer. That handles late corrections, and re-running the day is a no-op. The
table is partitioned by `days(txn_ts)` with hidden partitioning, uses merge-on-read so the daily MERGE writes small
delete files instead of rewriting files, and the MERGE condition includes a `txn_ts` range so Iceberg prunes partitions
instead of scanning the whole table."

**5. Gold (20 s)**
"Gold builds daily spend per customer and merchant category. Because tokens are deterministic, grouping by the
tokenized customer works. It recomputes the run date plus a one-day lookback for late data and overwrites just those
partitions."

**6. Reconciliation (40 s)**
"Before we publish, a reconciliation job compares source and target: row counts, sum of amounts, every valid source
key present in silver, no duplicate keys, and valid plus rejected equals total, so nothing is lost. Results go into an
audit Iceberg table, which is our evidence for sign-off, and any failure fails the Airflow task with no retries, so
downstream doesn't run and on-call is alerted."

**7. Operations (30 s)**
"A separate weekly DAG runs Iceberg maintenance: compaction with `rewrite_data_files`, which also folds in the
merge-on-read deletes; `rewrite_manifests`; `expire_snapshots` with a retention window; and `remove_orphan_files`. For
incidents, time travel and `rollback_to_snapshot` let us undo a bad load in seconds; month-end snapshots get tags so
they're kept for audit."

**8. Close (10 s)**
"So: idempotent, auditable, PII-safe by design, and every layer on open standards."

---

## Lab → production mapping

| Concern | Lab | Typical production at a bank |
|---|---|---|
| Storage | MinIO single node, admin/password | MinIO (commercial) cluster, erasure coding, TLS, KMS encryption, site replication to DR |
| Catalog | Iceberg REST fixture (in-memory) | REST catalog (Polaris / Gravitino / Lakekeeper / vendor) on Postgres, or Hive Metastore during transition |
| Compute | Spark local in one container | Spark on Kubernetes / OpenShift (Spark Operator) or YARN during transition; dynamic allocation |
| Orchestration | `run_pipeline.sh`, DAG file | Airflow (Celery/K8s executor), DAGs deployed by CI/CD from Git |
| Code packaging | `common.zip` via `--py-files` | Versioned Docker image with jobs + dependencies, built in CI |
| Secrets | env vars in compose | Vault / CyberArk / K8s secrets; Airflow secrets backend |
| Tokenization | `MockTokenizer` (HMAC) | Protegrity protector on every executor, policies from ESA, audited |
| Access control | none | MinIO bucket policies per service account, catalog-level grants, Protegrity roles for unprotect |
| DQ | hand-written rules | Same, or Great Expectations / Deequ / Soda; rejects tables; DQ dashboards |
| Monitoring | logs | Spark history server, Airflow alerts → PagerDuty/Teams, Prometheus/Grafana, OpenLineage for lineage |
| Environments | one | DEV → SIT → UAT → PROD, change approvals, masked or synthetic data below PROD |

---

## Where the code shows each production pattern

| Pattern | File |
|---|---|
| Config from environment, no hard-coded endpoints/keys | `lab/jobs/common/spark_session.py` |
| Same code runs against REST catalog, Hive Metastore or local disk | `LAKE_MODE` in `spark_session.py` |
| Batched (vectorized) tokenization, data elements from config, NULL-safe | `lab/jobs/common/protection.py` |
| Idempotent writes (`overwritePartitions`) | `01_bronze_ingest.py`, `03_gold_aggregate.py` |
| DQ rules + rejects table | `02_silver_merge.py` |
| Dedupe with window + MERGE with "newer wins" + partition pruning predicate | `02_silver_merge.py` |
| Reconciliation as a gate with audit trail | `04_reconcile.py` |
| Table maintenance | `05_table_maintenance.py` |
| Sensor, retries, timeouts, pools, callbacks, TaskGroup, logical date | `lab/dags/card_txn_lakehouse_dag.py` |
| Hidden partitioning, MOR properties, format v2 | `00_create_tables.py` |
| Time travel, rollback, tags, WAP branches, `add_files` migration | `lab/notebooks/iceberg_walkthrough.ipynb` |

---

## Connect it to what you already built

Your Bangalore weather project in this same repo is the same architecture on Databricks:

| Weather project (Databricks) | This platform |
|---|---|
| Delta Lake tables | Iceberg tables |
| Unity Catalog | Iceberg REST catalog / Hive Metastore |
| Databricks-managed storage | MinIO buckets |
| Lakeflow Job every 15 min | Airflow DAG |
| `bronze.weather_raw` append-only | Bronze with partition overwrite per load date |
| Incremental MERGE into silver, no duplicates | Same MERGE pattern on Iceberg |
| Gold tables for the dashboard | Gold aggregates for BI / Trino |

Say it: *"The patterns are the same: medallion layers, idempotent incremental MERGE, scheduled orchestration. What
changes is the open-source component behind each layer, plus the bank-specific parts: tokenization, reconciliation and
audit."*
