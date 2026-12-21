# 02 · Interview questions with model answers

Answers are written the way you should **say** them: short, structured, with one concrete example. ⭐ = asked very often.
Practise saying them out loud. Where a question touches the lab, the file is named so you can show you've done it.

---

## A. Project and migration (expect these first)

**⭐ A1. Why would a bank move from Hadoop to MinIO + Iceberg + Spark + Airflow?**
> Four reasons. **Cost**: HDFS stores everything 3 times and ties storage to compute; MinIO uses erasure coding
> (~1.3–1.5x) and scales storage separately. **Capability**: Hive tables have no real ACID, so updates, deletes and
> concurrent writes are painful; Iceberg gives ACID, MERGE, time travel and schema evolution on object storage.
> **Lock-in and support**: CDH/HDP are end-of-life and licensing is expensive; this stack is open standards, so we can
> swap engines (Spark, Trino, Flink) on the same tables. **Operations**: Spark on Kubernetes plus Airflow is easier
> to scale, deploy with CI/CD and monitor than YARN plus Oozie.

**⭐ A2. Walk me through how you would migrate one Hive table.**
> 1. **Assess**: size, partitions, file format, downstream consumers, SLAs, PII columns.
> 2. **Create the Iceberg table** in the new catalog with the right partitioning (usually hidden partitioning on the
>    event date) and properties (format v2, compression, target file size).
> 3. **Historical load**: either DistCp the files to MinIO and register them with `add_files`, or read the Hive table
>    with Spark and write to Iceberg (CTAS) when we also tokenize PII or change partitioning.
> 4. **Incremental loads**: re-point the daily pipeline (Oozie job rewritten as an Airflow DAG) to write to Iceberg
>    with MERGE.
> 5. **Parallel run and reconcile**: run old and new side by side for a few cycles; compare counts, sums,
>    checksums per partition; record results in an audit table.
> 6. **Cutover**: switch consumers, freeze the Hive table read-only, keep it for a rollback window, then decommission.

**⭐ A3. How do you prove the migrated data is correct?**
> Reconciliation at several levels: row counts per partition; aggregates on numeric columns (sum of amount, min/max of
> dates); key checks (no missing or duplicate primary keys); hash-based comparison (hash each row's columns and compare
> totals, or compare row-level hashes for a sample); and business checks with the users (same report numbers). Results
> go to an audit table and a failed check stops the pipeline. *My lab's `04_reconcile.py` does count, sum, key coverage,
> duplicate and "nothing silently lost" checks and fails the Airflow task on any mismatch.*

**A4. `snapshot` vs `migrate` vs `add_files` vs CTAS?**
> `snapshot` creates an Iceberg table over the Hive table's files without touching the source: good for testing.
> `migrate` converts the Hive table in place. `add_files` registers existing Parquet files into an Iceberg table.
> CTAS reads and rewrites everything: slower, but lets you move storage, repartition, compact and tokenize in one go.
> For HDFS → MinIO with tokenization, CTAS/rewrite is the usual choice.

**A5. How do you convert Oozie workflows to Airflow?**
> Map each Oozie action to an operator (Spark action → `SparkSubmitOperator` or `KubernetesPodOperator`, Hive action →
> Spark SQL job, shell → `BashOperator`), coordinators (time/data triggers) → DAG schedule plus sensors, and
> `${coord:...}` dates → Airflow templates like `{{ ds }}`. Then add what Oozie lacked: retries with backoff, timeouts,
> alerting callbacks, pools. Convert in batches, run in parallel with Oozie, reconcile, then switch off Oozie.

**A6. How do you migrate Hive SQL / Impala SQL?**
> Most HiveQL runs on Spark SQL as is. Watch for: Hive UDFs (rewrite or register the jar), `INSERT OVERWRITE` with
> static partitions (on Iceberg use `overwritePartitions()` / dynamic overwrite), implicit type casting differences,
> date functions, `MSCK REPAIR` (not needed on Iceberg), and Impala-specific syntax. Test by running both and
> comparing outputs.

**A7. What risks would you plan for?**
> Data mismatch (reconciliation), performance regressions (small files, wrong partitioning: benchmark early),
> PII exposure during the move (tokenize before data lands in shared storage), downstream breakage (inventory
> consumers, parallel run), security model change (Ranger policies → MinIO policies + catalog access + Protegrity
> roles), and a rollback plan for each cutover.

---

## B. PySpark

**⭐ B1. Explain Spark architecture.**
> Driver builds a logical plan, Catalyst optimizes it into a physical plan, the DAG scheduler splits it into stages at
> shuffle boundaries, and the task scheduler sends one task per partition to executors. Executors run tasks and cache
> data. A cluster manager (YARN, Kubernetes) gives out resources.

**⭐ B2. Transformation vs action; lazy evaluation?**
> Transformations (`select`, `filter`, `join`) return a new DataFrame and only extend the plan. Actions (`count`,
> `collect`, `write`, `show`) trigger execution. Laziness lets Spark optimize the whole plan, e.g. push a filter
> below a join or read only needed columns.

**⭐ B3. Narrow vs wide transformations?**
> Narrow: each output partition depends on one input partition (`filter`, `map`, `withColumn`), no network. Wide: needs
> data from many partitions (`groupBy`, `join`, `distinct`, `orderBy`), causes a shuffle and a new stage.

**⭐ B4. `repartition` vs `coalesce`?**
> `repartition(n)` does a full shuffle and can increase or decrease partitions, giving even sizes; `repartition(col)`
> also clusters by key. `coalesce(n)` only reduces, merging partitions without a full shuffle: cheap, but can be
> uneven. Use coalesce before writing to avoid too many small files.

**⭐ B5. How do you handle data skew?**
> First confirm in the Spark UI (one task much slower, much more shuffle read). Then: enable AQE skew join
> (`spark.sql.adaptive.skewJoin.enabled`), broadcast the small side, **salt** the hot key (add a random suffix 0..N on
> the big side, replicate the small side N times, join, then aggregate), or handle the hot keys separately and union.

**⭐ B6. Broadcast join: when and how?**
> When one side is small (default threshold 10 MB, `spark.sql.autoBroadcastJoinThreshold`; often raised to ~100 MB).
> Spark ships it to every executor so the big side does not shuffle. Force with `F.broadcast(df)`. Don't broadcast
> something large: driver and executor OOM.

**B7. What is AQE?**
> Adaptive Query Execution re-optimizes at runtime using real shuffle statistics: coalesces small shuffle partitions,
> splits skewed partitions, and switches sort-merge join to broadcast join if a side turns out small. On by default
> since Spark 3.2.

**B8. cache vs persist?**
> `cache()` = `persist(MEMORY_AND_DISK)` for DataFrames. `persist` lets you choose the storage level. Cache only what
> you reuse several times (e.g. the DQ-checked DataFrame in `02_silver_merge.py` is used for both rejects and good
> rows), and `unpersist()` afterwards.

**B9. Your job fails with executor OOM. What do you check?**
> Spark UI: which stage, skew, spill. Fixes: more shuffle partitions (smaller each), fix skew, avoid `collect()` and
> huge broadcasts, increase `spark.executor.memoryOverhead` (especially for Python UDFs / Arrow), fewer cores per
> executor (less concurrent memory), avoid caching big DataFrames.

**B10. Why are Python UDFs slow and what do you do?**
> Each row is serialized from the JVM to a Python worker and back. Prefer built-in functions. If you need Python,
> use a **pandas UDF** (vectorized with Arrow, processes batches). *The lab's tokenization is a pandas UDF so the
> protector is called once per batch, not once per row.*

**B11. How do you ship your own Python modules to executors?**
> `spark-submit --py-files common.zip` (or `sc.addPyFile`), or bake them into the Docker image. Otherwise UDFs fail on
> executors with `ModuleNotFoundError` even though the driver imports fine. *(Hit this exact error in my lab notebook.)*

**⭐ B12. Coding: keep the latest record per key.**
```python
from pyspark.sql import Window, functions as F
w = Window.partitionBy("txn_id").orderBy(F.col("updated_at").desc())
latest = df.withColumn("rn", F.row_number().over(w)).where("rn = 1").drop("rn")
```
> Why `row_number` and not `rank`: rank gives ties the same number, so you could keep two rows.

**B13. Coding: top 3 merchants by spend per customer.**
```python
w = Window.partitionBy("customer_id").orderBy(F.desc("spend"))
(df.groupBy("customer_id", "merchant").agg(F.sum("amount").alias("spend"))
   .withColumn("r", F.dense_rank().over(w)).where("r <= 3"))
```

**B14. Coding: running balance per account.**
```python
w = Window.partitionBy("account_id").orderBy("txn_ts").rowsBetween(Window.unboundedPreceding, Window.currentRow)
df.withColumn("running_balance", F.sum("amount").over(w))
```

**B15. Coding: find duplicates / rows in A not in B.**
```python
df.groupBy("txn_id").count().where("count > 1")
a.join(b, "txn_id", "left_anti")   # in A, missing from B (reconciliation!)
```

**B16. Coding: SCD Type 2 with MERGE (very common in banking).**
```sql
-- 1) close the current row when attributes changed
MERGE INTO silver.dim_customer t
USING staged s ON t.customer_id = s.customer_id AND t.is_current = true
WHEN MATCHED AND t.row_hash <> s.row_hash THEN UPDATE SET is_current = false, valid_to = s.effective_ts
WHEN NOT MATCHED THEN INSERT (customer_id, segment, row_hash, valid_from, valid_to, is_current)
                      VALUES (s.customer_id, s.segment, s.row_hash, s.effective_ts, NULL, true);
-- 2) insert the new version for keys whose row was just closed
INSERT INTO silver.dim_customer
SELECT s.customer_id, s.segment, s.row_hash, s.effective_ts, NULL, true
FROM staged s JOIN silver.dim_customer t
  ON t.customer_id = s.customer_id AND t.valid_to = s.effective_ts AND t.is_current = false;
```
> One-statement trick: union the staged rows with a NULL merge key copy for changed keys, so MERGE both closes and inserts.

**B17. Spark config for a production job?** See `01_tools_explained.md` §1. Mention: executors 4–5 cores, memory
per core, dynamic allocation, `spark.sql.shuffle.partitions` sized to data (~128–200 MB per partition), AQE on.

**B18. What's the difference between `client` and `cluster` deploy mode?**
> Client: driver runs where you submit (your edge node / Airflow worker); logs are local, and if that machine dies the
> job dies. Cluster: driver runs inside the cluster. Production schedulers use cluster mode.

---

## C. Apache Iceberg

**⭐ C1. What is Iceberg? Is it a database?**
> A table format: a spec for tracking a table's files, schema, partitioning and snapshots in metadata files on object
> storage. Not a database or a file format; data stays Parquet. Engines (Spark, Trino, Flink) implement the spec.

**⭐ C2. Explain Iceberg's metadata architecture.** (Draw it.)
> Catalog → current `metadata.json` → manifest list (per snapshot) → manifest files (list data files with column
> stats) → data files. A commit writes new files and then atomically swaps the catalog pointer to the new
> metadata.json. Readers use the snapshot they started with.

**⭐ C3. How does Iceberg give ACID on object storage that has no atomic rename?**
> All changes go into new immutable files; the only atomic step is the catalog's compare-and-swap of the metadata
> pointer. Concurrent writers use optimistic concurrency: if the pointer moved, the loser re-validates and retries.
> Readers have snapshot isolation.

**⭐ C4. Hidden partitioning; why is it better than Hive partitioning?**
> You partition by a transform (`days(ts)`, `bucket(16, id)`, `truncate`) and Iceberg derives partition values. Users
> filter on the real column and still get pruning. In Hive you need a separate `dt` column, users must filter on it,
> and wrong values silently go to wrong partitions.

**⭐ C5. Partition evolution?**
> `ALTER TABLE ... ADD/DROP/REPLACE PARTITION FIELD`. Only new data uses the new spec; old files keep theirs (each
> file records its `spec_id`). No rewrite. Queries plan across both. *Shown in lab notebook section 4.*

**⭐ C6. Copy-on-write vs merge-on-read?**
> COW: an update rewrites the affected data files: slower writes, fastest reads. Good for read-heavy tables with rare
> updates. MOR: writes small delete files (position or equality deletes) and new rows; reads merge them: fast
> writes, slower reads until compaction. Good for frequent MERGE/CDC. Set per operation with
> `write.update.mode`, `write.delete.mode`, `write.merge.mode`. MOR needs regular `rewrite_data_files`.

**⭐ C7. Time travel; how long can you go back?**
> `VERSION AS OF <snapshot_id>` or `TIMESTAMP AS OF '...'`, or by tag/branch name. You can go back as far as snapshots
> have not been expired by `expire_snapshots`. For regulatory points in time, create **tags** with long retention.

**C8. A bad load corrupted a table. What do you do?**
> Find the last good snapshot in `table.snapshots` / `table.history`, then
> `CALL catalog.system.rollback_to_snapshot('db.t', <id>)` (instant, metadata-only). Fix the job, re-run that date
> (idempotent). Or query the old snapshot with time travel to repair specific rows.

**⭐ C9. What maintenance does Iceberg need?**
> `expire_snapshots` (bounds metadata and storage), `rewrite_data_files` (compaction, also applies MOR deletes),
> `rewrite_manifests` (faster planning), `remove_orphan_files` (leftovers from failed writes; use a safe
> `older_than` so in-flight writes aren't deleted). Schedule weekly or daily for hot tables. *Lab: `05_table_maintenance.py`.*

**C10. Small files problem in Iceberg?**
> Streaming and frequent small batches create many small files and MOR delete files. Fix with compaction
> (`rewrite_data_files` binpack or sort), sensible `write.target-file-size-bytes`, write distribution mode
> (`write.distribution-mode=hash` so each partition is written by fewer tasks), and fewer, larger commits.

**C11. Schema evolution: what's safe?**
> Add, drop, rename, reorder columns, widen types (int→long, float→double, decimal precision up). Safe because
> columns are tracked by unique IDs, not names or positions, so a renamed column never reads the wrong data.

**C12. Iceberg vs Delta Lake vs Hudi?**
> Same goal (ACID tables on files). Delta: transaction log in `_delta_log`, strongest in Databricks. Hudi: strong for
> upsert-heavy/CDC with record-level indexes. Iceberg: most engine-neutral, hidden partitioning, partition evolution,
> REST catalog standard, broad vendor support. *I've used Delta on Databricks (MERGE-based medallion pipeline), so
> Iceberg's concepts were familiar.*

**C13. Which catalogs exist and which would you choose?**
> Hive Metastore (reuse during Hadoop migration), REST catalog (Polaris, Gravitino, Lakekeeper: engine-neutral,
> credential vending, the modern standard), Nessie (Git-like multi-table branches), JDBC, AWS Glue. For a new
> platform: REST; for a phased migration, HMS first is pragmatic.

**C14. What are branches, tags and Write-Audit-Publish?**
> Tags name a snapshot (month-end) and survive expiry. Branches are independent lines of snapshots. WAP: write the
> day's data to a branch (`spark.wap.branch`), run DQ checks on it, then `fast_forward` main. Consumers never see
> unvalidated data. *Lab notebook section 6.*

**C15. How does Iceberg make queries fast without listing directories?**
> Manifests store per-file partition values and column min/max/null counts. Planning reads manifests (small), skips
> whole manifests by partition ranges, then skips files by column stats. No `LIST` calls on object storage.

**C16. Two jobs write the same table at the same time. What happens?**
> Both write files; the first commit wins; the second sees the pointer moved, checks for conflicts (e.g. overlapping
> partitions for overwrite, or same rows for MERGE in serializable isolation), and either retries the commit or fails
> with `CommitFailedException` / `ValidationException`. Avoid by design: `max_active_runs=1`, separate partitions per
> writer, or isolation level settings.

---

## D. MinIO / object storage

**⭐ D1. What is MinIO and why use it instead of HDFS?**
> Self-hosted S3-compatible object storage. Separates storage from compute, uses erasure coding instead of 3x
> replication, no NameNode bottleneck, and every modern tool speaks the S3 API. Data stays on-prem for data-residency rules.

**D2. Object storage vs file system: what changes for Spark?**
> No real directories (prefixes), no atomic rename (so classic Hadoop output committers that rename are slow and
> unsafe; Iceberg avoids renames entirely, otherwise use S3A "magic"/staging committers), LIST is expensive, and
> eventual-consistency concerns are gone on modern S3/MinIO (strong read-after-write).

**⭐ D3. How does Spark connect to MinIO?**
> S3A connector (`fs.s3a.endpoint`, `fs.s3a.path.style.access=true`, credentials provider) for plain files; Iceberg's
> `S3FileIO` (`s3.endpoint`, `s3.path-style-access`) for table data. Credentials from env/secret store, never in code.
> Path-style because MinIO usually doesn't use bucket subdomains.

**D4. What is erasure coding?**
> Data is split into data shards plus parity shards across drives/nodes (e.g. EC 12+4). Any 12 of 16 shards rebuild
> the object, so you survive 4 drive failures with 1.33x overhead instead of 3x.

**D5. How is MinIO secured in a bank?**
> TLS, IAM-style users/service accounts with least-privilege bucket/prefix policies, LDAP/OIDC integration, server-side
> encryption with keys in KMS/HSM (KES + Vault), bucket versioning and object lock for WORM retention, audit logging to
> SIEM, site replication for DR.

**D6. How do you move data from HDFS to MinIO?**
> `hadoop distcp` with the S3A connector (parallel MapReduce copy, `-update` for incremental, `-m` to control
> parallelism, bandwidth limits so production isn't starved), then verify counts/checksums. Or rewrite through Spark
> when transforming at the same time.

---

## E. Airflow

**⭐ E1. Explain Airflow architecture.**
> Scheduler parses DAG files and creates task instances when dependencies and schedule are met; executor
> (Celery/Kubernetes) runs them on workers; metadata DB stores state; webserver/API server shows UI and logs.
> Airflow orchestrates; Spark does the heavy work.

**⭐ E2. What makes a good production DAG?**
> Idempotent tasks keyed on the logical date (`{{ ds }}`), `catchup=False` with deliberate backfills, retries with
> backoff, `execution_timeout`, failure callbacks/alerts, sensors in `reschedule` mode, pools to protect shared
> resources, `max_active_runs` where order matters, no heavy code at DAG top level (it's parsed constantly), secrets
> in connections/secrets backend, small XComs only. *All of these are in `lab/dags/card_txn_lakehouse_dag.py`.*

**⭐ E3. What is idempotency and why does it matter?**
> Running a task twice for the same date gives the same result. Airflow retries and humans re-run, so every write must
> be an overwrite-partition or MERGE, never a blind append. *Lab: re-running a day leaves silver unchanged; the last
> snapshot added 0 rows.*

**E4. `execution_date` / logical date vs actual run time?**
> The logical date is the start of the data interval the run covers. The daily run for 2026-12-20 actually starts after
> that interval ends (2026-12-21 02:00 in my DAG). Use `{{ ds }}`, `{{ data_interval_start }}` in jobs, never `now()`.

**E5. Catchup vs backfill?**
> Catchup: scheduler automatically creates runs for all missed intervals since `start_date`. Backfill: you explicitly
> run a date range (`airflow dags backfill -s ... -e ...`, or the backfill UI in Airflow 3). Usually `catchup=False`
> and backfill deliberately.

**E6. Sensor modes?**
> `poke` holds a worker slot while waiting; `reschedule` releases it between checks. Deferrable operators (triggerer
> process) are even lighter. Always set a timeout.

**E7. How do tasks share data?**
> They don't share data; they share **references** via XCom (path, row count, snapshot id). Data goes through storage
> (Iceberg tables).

**E8. How do you trigger DAG B when DAG A's table is updated?**
> Data-aware scheduling: A's task declares `outlets=[Dataset("lake.silver.card_transactions")]` (Airflow 3: `Asset`),
> B has `schedule=[Dataset(...)]`. Or `ExternalTaskSensor` / `TriggerDagRunOperator`.

**E9. How would you run Spark from Airflow?**
> `SparkSubmitOperator` (spark-submit to YARN/K8s), `SparkKubernetesOperator` (Spark Operator CRD), or
> `KubernetesPodOperator` running a container with spark-submit. Pass the logical date as an argument.

**E10. A task failed at 3 AM. Walk me through it.**
> Alert arrives with DAG/task/date/log link → read the task log and the Spark UI/driver log → classify: infra
> (retry/clear), data (bad source file: quarantine, contact source), code (hotfix through CI) → re-run by clearing the
> task (safe because idempotent) → downstream continues → write a short incident note.

**E11. Airflow 2 vs 3?**
> Airflow 3 (April 2025): Task SDK (`airflow.sdk`), tasks talk to an API server instead of the metadata DB, DAG
> versioning, Assets replace Datasets, new React UI, backfills managed by the scheduler. Many enterprises are still
> migrating from 2.x.

---

## F. Protegrity and data security

**⭐ F1. What is tokenization and how is it different from encryption?**
> Tokenization replaces a sensitive value with a surrogate of the same format; only the protection service with the
> right policy can reverse it. Encryption is reversible with a key and changes format/length. Tokens keep schemas,
> validations and joins working; encrypted values usually don't.

**⭐ F2. Explain how Protegrity works.**
> Security team defines **data elements** (e.g. `DE_PAN` = tokenize card numbers, keep last 4) and **policies**
> (which roles can protect/unprotect each element) in the **ESA**. Policies are pushed to **protectors** deployed where
> data is processed (Big Data Protector for Spark/Hive, Application Protector SDKs). Jobs call protect/unprotect with
> a data element name; the protector checks the user's role, and every operation is audited. Tokenization is
> vaultless (static token tables), so it is fast and scales.

**⭐ F3. How did you integrate Protegrity with PySpark?**
> Wrapped the protector in a **pandas UDF** so each Arrow batch is protected in one bulk call; the mapping of columns
> to data elements is config reviewed by InfoSec; NULLs pass through; tokenization happens at ingestion so no clear
> PII lands in the lake; the Spark service account can only protect, not unprotect. *Lab: `common/protection.py`
> (mock with the same shape).*

**F4. Why must tokens be deterministic?**
> So the same card number always maps to the same token in every table: joins, group-bys and distinct counts still
> work on tokenized data. *Lab notebook section 8 joins two tables on tokenized card numbers.*

**F5. Who can see clear text?**
> Only roles the policy allows to `unprotect` (e.g. fraud investigations), only through the protector, and every call is
> audited. Others get NULL/masked/token output depending on policy. Analysts work on tokens.

**F6. Tokenization vs masking vs hashing?**
> Masking hides at display time (`XXXX-1234`), often irreversible. Hashing is one-way (salted hash can't be joined
> across systems unless same salt; small domains like phone numbers can be brute-forced). Tokenization is reversible
> under policy and format-preserving.

**F7. Other controls in a bank data platform?**
> Encryption at rest (MinIO SSE + KMS) and in transit (TLS), least-privilege access on buckets and catalog, PII
> classification, data retention and right-to-erasure handling (Iceberg `DELETE` + `expire_snapshots` so old snapshots
> don't keep the data), audit logs to SIEM, separate lower environments with masked/synthetic data, regulations
> (GDPR, PDPA in Singapore, MAS TRM, BCBS 239 for risk data lineage).

**F8. A customer asks to be forgotten (GDPR). How on Iceberg?**
> `DELETE FROM t WHERE customer_id = ...` creates a new snapshot, but old snapshots still reference the old files. So
> also expire snapshots past the deletion (respecting legal retention), compact (MOR delete files), and remove orphan
> files. Tokenization helps: deleting the token mapping/vault entry where applicable, or crypto-shredding.

---

## G. Scenario / design questions

**⭐ G1. Design the daily pipeline for card transactions on this platform.**
> Source extract lands in a MinIO landing bucket with a `_SUCCESS` marker → Airflow sensor → Spark ingest to Bronze
> Iceberg (tokenize PII, audit columns, overwrite the day's partition) → Silver (DQ rules with rejects table, dedupe,
> MERGE by txn_id, handles late corrections) → Gold aggregates (recompute a lookback window) → reconciliation gate →
> publish. Weekly maintenance DAG. This is exactly my lab project; I can walk through the code.

**G2. Daily job used to take 1 hour, now takes 4. How do you investigate?**
> Compare Spark UI of a good and bad run: input size growth? a skewed stage? more files to plan (small files, too many
> snapshots → check `.files`/`.snapshots` counts and run maintenance)? MERGE scanning the whole target (add a partition
> predicate)? Executor loss/spill? Cluster contention (pool limits)? Fix the cause, then add a duration alert.

**G3. Late-arriving data: a transaction for 3 days ago arrives today.**
> MERGE handles it by key, not by load date. Silver is partitioned by event time, so it lands in the right partition.
> Gold recomputes a lookback window (or recomputes affected dates found from the batch). *Lab handles a late correction
> of the previous day's transaction.*

**G4. How would you handle CDC from a core banking database?**
> Debezium/Kafka or the source's CDC extract → Bronze append of change events with operation and sequence number →
> Silver MERGE applying the latest change per key in sequence order (`WHEN MATCHED AND op='D' THEN DELETE`) →
> merge-on-read with frequent compaction.

**G5. How do you test Spark code?**
> Unit tests with pytest and a local SparkSession on small DataFrames (DQ rules, dedupe, transformations as pure
> functions); integration tests against a local Iceberg catalog (my lab's `LAKE_MODE=local`); DAG tests with
> `DagBag` import checks; data tests (reconciliation) in every run; CI runs all of these.

**G6. How do you deploy?**
> Git → PR review → CI (lint, unit tests, DAG import test, build Spark image / zip jobs) → deploy DAGs and images to
> dev → SIT → UAT → prod with approvals (change management, CAB in banks). Config per environment, secrets from Vault.

---

## H. Behavioural (prepare your own stories)

Use **STAR** (Situation, Task, Action, Result), 1–2 minutes each.

1. *"Tell me about a data pipeline you built."* → this repo: Bangalore weather medallion on Databricks (Bronze
   append-only raw, Silver incremental MERGE without duplicates, Gold for dashboard, scheduled every 15 minutes).
2. *"A time a job failed in production / you debugged something hard."*
3. *"How do you learn a new technology quickly?"* → you built this lab: MinIO + Iceberg REST + Spark + Airflow
   locally, hit real problems (executor module shipping, MinIO images no longer on Docker Hub) and solved them.
4. *"A disagreement with a teammate or client."*
5. *"Why Tech Mahindra / this project?"*

Questions to ask them: *Which Iceberg catalog are you using? Spark on Kubernetes or still YARN? Which query engine
for analysts (Trino/Starburst/Dremio)? Is tokenization at ingestion or in Silver? What's the cutover approach: big bang
or table by table? How is reconciliation signed off?*
