# 01 · The tools, explained from zero

The project: **Standard Chartered is moving off an on-prem Hadoop (Cloudera/Hortonworks) platform onto an open-source
"lakehouse"** built from PySpark, MinIO, Apache Iceberg, Apache Airflow and Protegrity. Before learning each tool,
understand *why* the bank is doing this. Interviewers love this question.

---

## 0. The big picture: why migrate off Hadoop?

### What the old Hadoop platform looks like

```
 Source systems ──► Sqoop / NiFi / Flume ──► HDFS (storage) ──► Hive / Impala (SQL) ──► reports
 (core banking,                               YARN (compute)     MapReduce / Spark 2
  cards, payments)                            Oozie (scheduling)
                                              Ranger + Kerberos (security)
```

| Hadoop piece | Job it does |
|---|---|
| **HDFS** | Distributed file system. Files split into 128 MB blocks, each block stored 3 times on different servers. |
| **YARN** | Resource manager: hands out CPU and memory on the cluster to jobs. |
| **Hive** | SQL on files in HDFS. The **Hive Metastore (HMS)** stores table definitions: columns, partitions, file locations. |
| **Impala** | Faster interactive SQL engine on the same Hive tables. |
| **Sqoop** | Bulk copy from relational databases (Oracle, DB2) into HDFS. |
| **Oozie** | XML-based workflow scheduler. |
| **Ranger / Sentry + Kerberos** | Authorization (who can read which table) and authentication. |

### Problems with it (your "why migrate" answer)

1. **Storage and compute are glued together.** To get more disk you buy servers that also come with CPU you may not need, and vice versa.
2. **3x replication is expensive.** 1 PB of data uses 3 PB of disk. Object storage with erasure coding uses about 1.3x to 1.5x.
3. **Hive tables are just folders.** No ACID transactions for most tables, no safe concurrent writes, and `UPDATE`/`DELETE` are painful. Listing millions of files and partitions is slow.
4. **Small-files problem.** The HDFS NameNode keeps every file in memory, so millions of small files hurt the whole cluster.
5. **Vendor lock-in and cost.** Cloudera licensing is expensive and CDH/HDP versions reached end of life.
6. **Old tooling.** Oozie XML is hard to maintain; MapReduce is slow.

### What the new platform looks like

```
                     ┌─────────────── Apache Airflow (orchestration: schedules, retries, dependencies) ───────────────┐
                     │                                                                                                │
 Source systems ──► Landing zone ──► PySpark job ──► BRONZE ──► PySpark + Protegrity ──► SILVER ──► PySpark ──► GOLD ──► BI / Trino / reports
                    (MinIO bucket)    (ingest)       raw         (clean, dedupe,          clean,    (aggregate)  business
                                                     Iceberg      tokenize PII)            tokenized              tables
                                                     tables                                Iceberg
                                                     │
                     Iceberg catalog (REST / Hive Metastore / Nessie): "which metadata file is the current version of each table"
                     MinIO: every data file and metadata file lives here, as S3 objects
```

**One-line pitch:** *"We separate storage (MinIO, S3-compatible), table format (Iceberg, which brings ACID and time travel
to files in object storage), compute (PySpark on Kubernetes or YARN), orchestration (Airflow) and data protection
(Protegrity tokenization), all open standards, so each layer can scale or be swapped independently."*

> **Your edge:** you already built a Bronze → Silver → Gold pipeline on Databricks (this repo) with Delta Lake and
> incremental `MERGE`. Iceberg is the open-source equivalent of Delta, and Airflow is the equivalent of Lakeflow Jobs.
> Say this in the interview: *"I've implemented the medallion pattern with MERGE-based incremental loads; the concepts map
> directly onto Iceberg and Airflow."*

---

## 1. PySpark

### What it is
Apache Spark is a distributed compute engine: it splits data into **partitions** and processes them in parallel on many
machines. PySpark is its Python API. In this project it does all the heavy lifting: reading from Hadoop, transforming,
tokenizing, and writing Iceberg tables.

### How it works

```
         spark-submit
              │
         ┌────▼─────┐   builds a plan (DAG of stages), sends tasks
         │  DRIVER  │──────────────────────────────────────────┐
         └──────────┘                                          │
     ┌────────────┐  ┌────────────┐  ┌────────────┐            │
     │ EXECUTOR 1 │  │ EXECUTOR 2 │  │ EXECUTOR 3 │ ◄──────────┘   each executor runs tasks,
     │ task task  │  │ task task  │  │ task task  │               one task = one partition
     └────────────┘  └────────────┘  └────────────┘
   Cluster manager (YARN on Hadoop, Kubernetes on the new platform) gives the executors their CPU and memory.
```

Key ideas you must be able to explain:

| Concept | Meaning |
|---|---|
| **Driver / executors** | Driver plans the work and coordinates; executors do the work. |
| **Partition** | A chunk of data. One task processes one partition. Too few = no parallelism; too many tiny ones = overhead. |
| **Lazy evaluation** | Transformations (`filter`, `select`, `join`) only build a plan. Nothing runs until an **action** (`count`, `write`, `collect`, `show`). |
| **Narrow vs wide transformation** | Narrow (`filter`, `withColumn`): each output partition needs one input partition. Wide (`groupBy`, `join`, `distinct`): data must move between machines = **shuffle**. |
| **Shuffle** | The expensive part: data written to disk and sent over the network. Most tuning is about reducing shuffles. |
| **Job → stage → task** | An action creates a job; a job is split into stages at shuffle boundaries; a stage is a set of tasks. |
| **Catalyst optimizer** | Rewrites your DataFrame plan (pushes filters down, prunes columns, picks join strategies). |
| **AQE (Adaptive Query Execution)** | Spark 3 feature: re-optimizes at runtime: merges small shuffle partitions, splits skewed ones, switches to broadcast join. |
| **Broadcast join** | Small table copied to every executor so the big table does not shuffle. `F.broadcast(small_df)`. |
| **Data skew** | One key has much more data (e.g. one huge merchant), so one task runs for hours. Fixes: AQE skew join, salting, broadcast. |
| **cache / persist** | Keep a DataFrame in memory when it is reused several times. Unpersist afterwards. |
| **repartition vs coalesce** | `repartition(n)` does a full shuffle to n partitions (can increase). `coalesce(n)` merges partitions without a full shuffle (only decrease). |

### Typical production spark-submit

```bash
spark-submit \
  --master k8s://https://k8s-api:6443 --deploy-mode cluster \
  --conf spark.executor.instances=10 --conf spark.executor.cores=4 --conf spark.executor.memory=16g \
  --conf spark.driver.memory=8g \
  --conf spark.sql.adaptive.enabled=true \
  --conf spark.sql.shuffle.partitions=400 \
  --conf spark.dynamicAllocation.enabled=true \
  --py-files jobs.zip \
  jobs/silver_merge.py --run-date 2026-12-20 --env prod
```

Rule of thumb for executors: 4 to 5 cores each, memory 4 to 8 GB per core, leave headroom for overhead
(`spark.executor.memoryOverhead`, around 10%).

---

## 2. MinIO

### What it is
**MinIO is S3-compatible object storage you run yourself** (on-prem servers or Kubernetes). It speaks exactly the same
API as Amazon S3, so Spark, Iceberg, Trino and Airflow talk to it as if it were S3. For a bank this matters: data stays
in the bank's own data centre (data residency rules), but the platform uses cloud-style tools.

### Object storage vs HDFS

| | HDFS | MinIO / S3 |
|---|---|---|
| Model | Real file system with directories | Flat **bucket + key**. `s3a://lake/silver/txn/part-0.parquet` is one key; "folders" are just prefixes |
| Rename | Cheap, atomic | **Expensive**: copy + delete, not atomic. Important for Spark output commits, and a big reason Iceberg exists |
| Durability | 3x replication | **Erasure coding** (data + parity shards, e.g. 12 data + 4 parity), survives disk/node loss with ~1.33x overhead |
| Scaling | Storage tied to compute nodes | Storage scales independently of compute |
| Metadata | NameNode in memory (bottleneck) | No central NameNode |

### Features a bank cares about
- **Buckets and IAM-style policies**: per-team access keys with read/write rules on bucket prefixes.
- **Server-side encryption** with keys held in a KMS (MinIO KES backed by HashiCorp Vault / HSM).
- **Versioning and object lock (WORM)**: objects cannot be deleted or overwritten for a retention period, useful for regulatory retention.
- **Lifecycle rules**: expire or move old objects automatically.
- **Site replication**: replicate buckets to a disaster-recovery data centre.
- **TLS** everywhere.

> Good to know: MinIO is AGPLv3. In 2025 MinIO cut back its free community edition (admin features removed from the
> web console, then pre-built community binaries and images stopped) and pushes its paid AIStor product. Banks
> typically run the commercial version. If asked, showing you know this is a plus; don't dwell on it.

### How Spark talks to MinIO
Two ways, both appear in real projects:

1. **Hadoop S3A connector** (`s3a://` paths), used for plain Parquet/CSV reads and DistCp:
   ```python
   spark.conf.set("spark.hadoop.fs.s3a.endpoint", "https://minio.bank.internal:9000")
   spark.conf.set("spark.hadoop.fs.s3a.path.style.access", "true")   # MinIO needs path-style URLs
   spark.conf.set("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
   # access/secret keys come from a secret store or K8s secret, never hard-coded
   ```
2. **Iceberg's own `S3FileIO`** (`s3://` paths inside the Iceberg catalog), which Iceberg uses to read and write table files:
   ```
   spark.sql.catalog.lake.io-impl = org.apache.iceberg.aws.s3.S3FileIO
   spark.sql.catalog.lake.s3.endpoint = https://minio.bank.internal:9000
   spark.sql.catalog.lake.s3.path-style-access = true
   ```

Moving bulk data from HDFS to MinIO: `hadoop distcp hdfs://nn/warehouse/db.db/txn s3a://lake/raw/txn`.

---

## 3. Apache Iceberg

### What it is
**Iceberg is a table format**: a specification for which data files make up a table and what the table's schema and
partitions are. It turns a pile of Parquet files in MinIO into a real database table with:
ACID transactions, `UPDATE` / `DELETE` / `MERGE`, schema evolution, partition evolution, **time travel**, and safe
concurrent writers. It is not a database server and it is not a file format (data is still Parquet/ORC/Avro).

Iceberg vs Delta Lake (which you know): same goals, different design. Delta keeps a `_delta_log/` of JSON commit files;
Iceberg keeps a tree of metadata files plus a catalog pointer. Iceberg is vendor-neutral and supported by Spark, Trino,
Flink, Dremio, Snowflake, Athena, and others.

### How it works: the metadata tree (draw this in the interview)

```
  CATALOG  (Hive Metastore / REST catalog / Nessie / JDBC)
     │   "lake.silver.transactions → s3://lake/silver/transactions/metadata/v12.metadata.json"
     ▼
  metadata.json   (schema, partition spec, properties, list of SNAPSHOTS, current snapshot id)
     │
     ▼
  manifest list   (one per snapshot: which manifest files belong to it, with partition value ranges)
     │
     ▼
  manifest files  (list of data files + per-file stats: row count, min/max of each column, null counts)
     │
     ▼
  data files      (Parquet in MinIO)            + delete files (for merge-on-read, format v2)
```

- **A commit** = write new data files → write new manifests → write a new `metadata.json` → **atomically swap the
  catalog pointer** from v11 to v12. If two writers race, one swap fails and that writer retries (optimistic
  concurrency). No file renames are needed, which is exactly why Iceberg works well on S3/MinIO.
- **Readers** read whatever snapshot the pointer referenced when they started, so they never see half-written data
  (snapshot isolation).
- **Query planning** uses manifest min/max stats to skip files without listing directories. Fast even with millions of files.

### Features you must know

| Feature | What it means | Example |
|---|---|---|
| **Hidden partitioning** | Partition by a transform of a column; users just filter on the column. No separate `txn_date` column, no wrong-partition queries. | `PARTITIONED BY (days(txn_ts), bucket(16, account_id))` |
| **Partition evolution** | Change partitioning without rewriting old data. Old files keep the old spec. | `ALTER TABLE t ADD PARTITION FIELD hours(txn_ts)` |
| **Schema evolution** | Add, drop, rename, reorder columns, widen types safely. Columns are tracked by ID, not by name. | `ALTER TABLE t ADD COLUMN channel STRING` |
| **Time travel** | Query an old snapshot. Great for audits and debugging. | `SELECT * FROM t TIMESTAMP AS OF '2026-12-01 00:00:00'` / `VERSION AS OF 123456` |
| **Rollback** | Undo a bad load. | `CALL lake.system.rollback_to_snapshot('silver.txn', 123456)` |
| **Row-level changes** | `MERGE INTO`, `UPDATE`, `DELETE` (format v2). | see lab |
| **Copy-on-write vs merge-on-read** | COW rewrites whole files on update (fast reads, slow writes). MOR writes small delete files (fast writes, reads must merge; needs compaction). | `'write.merge.mode'='merge-on-read'` |
| **Metadata tables** | Inspect the table as data. | `SELECT * FROM lake.silver.txn.snapshots` (also `.history`, `.files`, `.manifests`, `.partitions`) |
| **Branches and tags** | Git-like. Tag month-end snapshot for audit; write to a branch, validate, then publish (Write-Audit-Publish). | `ALTER TABLE t CREATE TAG eom_2026_11` |

### Maintenance (production jobs, usually a weekly Airflow DAG)

```sql
-- delete old snapshots (and files only they reference); keeps time travel window bounded
CALL lake.system.expire_snapshots(table => 'silver.txn', older_than => TIMESTAMP '2026-12-14 00:00:00', retain_last => 10);
-- compact small files into ~512 MB files
CALL lake.system.rewrite_data_files(table => 'silver.txn', strategy => 'binpack');
-- compact the metadata itself
CALL lake.system.rewrite_manifests('silver.txn');
-- remove files not referenced by any snapshot (failed job leftovers)
CALL lake.system.remove_orphan_files(table => 'silver.txn', older_than => TIMESTAMP '2026-12-18 00:00:00');
```

### Migrating Hive tables to Iceberg (directly relevant!)

| Method | What happens | When |
|---|---|---|
| `CALL catalog.system.snapshot('db.hive_tbl', 'db.ice_tbl')` | Creates an Iceberg table pointing at the Hive table's existing files. Source untouched. | Testing / validation before cutover |
| `CALL catalog.system.migrate('db.hive_tbl')` | Converts the Hive table in place into Iceberg, reusing its data files. | Data already in the right place, quick cutover |
| `CALL catalog.system.add_files(...)` | Registers existing Parquet files into an existing Iceberg table. | Bulk-loading files copied by DistCp |
| **CTAS / `INSERT ... SELECT`** (full rewrite) | Read Hive table with Spark, write a new Iceberg table in MinIO. | Moving storage HDFS → MinIO, changing partitioning, adding tokenization. **Most common in this kind of project.** |

### Catalog options
- **Hive Metastore**: reuse the existing HMS; easiest in a Hadoop migration.
- **REST catalog** (Apache Polaris, Gravitino, Lakekeeper, Nessie's REST API): the modern standard, engine-neutral, can vend credentials.
- **Nessie**: Git-like branches across many tables.
- **JDBC**: catalog pointer stored in Postgres.

---

## 4. Apache Airflow

### What it is
A scheduler and orchestrator for workflows written **in Python**. It replaces Oozie (and Control-M/Autosys in some
banks). Airflow does not process data itself; it tells Spark *when* to run, in what order, retries failures,
and alerts people.

### How it works

```
  DAG files (Python) ──► Scheduler ──► decides which task instances are ready ──► Executor ──► Workers run tasks
                            │                                                    (Celery / Kubernetes)
                            ▼
                     Metadata DB (Postgres): DAG runs, task states, XComs, connections
                     Web UI / API server: see runs, logs, clear/retry tasks
```

| Concept | Meaning |
|---|---|
| **DAG** | Directed Acyclic Graph: the workflow. Tasks + dependencies, no cycles. |
| **Task / Operator** | One step. Operators are templates: `SparkSubmitOperator`, `BashOperator`, `PythonOperator`, `KubernetesPodOperator`. |
| **Sensor** | A task that waits for something: a file landing in MinIO (`S3KeySensor`), another DAG finishing (`ExternalTaskSensor`). Use `mode="reschedule"` so it doesn't hold a worker slot. |
| **Logical date (`ds`)** | The date the run is *for*, not when it runs. Pass `{{ ds }}` to Spark so re-runs process the same data. |
| **Idempotency** | Re-running a task for the same date gives the same result (overwrite partition / MERGE, never blind append). **The most important Airflow design rule.** |
| **Catchup / backfill** | Run past dates. `catchup=False` stops a new DAG from running every missed day since `start_date`. |
| **Retries, retry_delay, SLA/timeouts** | Resilience. `execution_timeout` kills hung tasks. |
| **XCom** | Passing *small* values between tasks (a row count, a path). Never DataFrames. |
| **Connections / Variables** | Stored credentials and config (`spark_default`, `minio_s3`). Back them with a secrets backend (Vault, CyberArk). |
| **Pools** | Limit concurrency against a shared resource (e.g. max 5 Spark jobs at once). |
| **TaskGroup** | Visual grouping of tasks. |
| **Datasets / Assets** | Data-aware scheduling: DAG B runs when DAG A updates a table. Called Datasets in 2.x, **Assets** in Airflow 3. |

Airflow 3 (released April 2025) changed some things: new `airflow.sdk` imports, tasks talk to an API server instead of
the DB directly, DAG versioning, and `Asset` replacing `Dataset`. Many banks are still on 2.x; the lab DAG uses 2.x
syntax that still works in 3.x with the providers installed.

---

## 5. Protegrity

### What it is
A commercial **data-protection platform**, heavily used by banks. It replaces sensitive values (card numbers, account
numbers, names, national IDs, phone numbers) with **tokens** *before* the data lands in the analytics platform. Only
authorized users or services can turn tokens back into real values.

### Key terms

| Term | Meaning |
|---|---|
| **Tokenization** | Replace a value with a surrogate of the same format: `4111 1111 1111 1234` → `7352 9810 4471 1234`. |
| **Vaultless tokenization** | Protegrity's approach: tokens are generated from static random lookup tables, not by storing every value-token pair in a giant database. Fast and scalable. |
| **Format-preserving** | Token keeps length and character type (and can keep e.g. the last 4 digits), so schemas, joins and validations don't break. |
| **Deterministic** | The same input always produces the same token, so you can still **join and group by tokenized columns**. |
| **Data element** | A named protection rule in the policy, e.g. `DE_PAN` (tokenize, keep last 4), `DE_NAME` (alphanumeric token), `DE_EMAIL`. Code references the data element, never the method. |
| **Policy** | Which roles can `protect`, `unprotect` (see clear text), or `reprotect` which data elements. Unauthorized unprotect returns NULL, a mask, or the token itself, depending on policy. |
| **ESA (Enterprise Security Administrator)** | Central server where security teams define policies and keys; it pushes them to protectors. Also collects **audit logs** of every unprotect. |
| **Protectors** | The libraries/agents that do the work where the data is: **Big Data Protector** (Hive/Spark UDFs on Hadoop), **Application Protector** (Java/Python/C SDKs), Database Protector, Cloud Protector, etc. |

### How it is used in the pipeline

```
 source (clear PII) ──► PySpark ingest ──► protect() card_no, name, phone, email ──► SILVER (tokens only)
                                                                                          │
                       analysts / BI see tokens ◄─────────────────────────────────────────┤
                       fraud ops role ──► unprotect() via policy, every call audited ◄────┘
```

In PySpark the protector is called inside a UDF. Production tips (good interview material):
- **Use batched calls** (`pandas_udf` or `mapPartitions`), protecting a whole batch per call instead of one value
  at a time. Much faster.
- **Tokenize as early as possible** (Bronze → Silver, or even at ingestion), so clear text never sits in shared storage.
- **Deterministic tokens** keep joins working between tables tokenized with the same data element.
- The Spark service account needs `protect` rights only; very few roles get `unprotect`.
- Clear-text Bronze (if it exists at all) sits in a locked-down bucket with short retention.
- Protegrity calls need policy/keys available on every executor, so the protector is installed on the Spark image/nodes.

> Exact API names depend on product version, so don't over-claim. Say: *"In PySpark we wrapped the Protegrity
> protector in a pandas UDF and referenced data elements from config, e.g. `protect(col, 'DE_PAN')`."* The lab uses a
> **mock** with the same shape because Protegrity isn't freely downloadable.

### Tokenization vs encryption vs masking
- **Encryption**: reversible with a key, output looks random and changes length/format. Protects data at rest/in transit.
- **Tokenization**: format-preserving surrogate, deterministic, reversible only via the protection service and policy.
- **Masking**: display-time hiding (`XXXX-1234`), often irreversible. Used in reports and lower environments.
- **Hashing**: one-way; same input → same hash; not reversible.

---

## 6. Other words you may hear

| Term | One-liner |
|---|---|
| **Trino / Starburst / Dremio** | SQL query engines that read Iceberg tables in MinIO, replacing Impala for analysts. |
| **Kubernetes (K8s) / OpenShift** | Where Spark and Airflow run in the new platform (Spark on K8s instead of YARN). |
| **Parquet** | Columnar file format; Iceberg's default data format. Compression with Snappy/ZSTD. |
| **DistCp** | Hadoop distributed copy, used to move HDFS data to MinIO. |
| **Great Expectations / Deequ / Soda** | Data quality check frameworks. |
| **OpenLineage / Marquez / DataHub** | Data lineage: which job produced which table. Required by BCBS 239. |
| **BCBS 239** | Banking regulation on risk-data aggregation and reporting: accuracy, completeness, lineage. |
| **MAS TRM** | Monetary Authority of Singapore Technology Risk Management guidelines (SCB is headquartered in London, with a large Singapore presence). |
| **CI/CD** | Jenkins / GitLab CI / Azure DevOps builds the Spark image and deploys DAGs. |
