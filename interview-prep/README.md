# Interview prep: Tech Mahindra × Standard Chartered, Hadoop → open lakehouse migration

**Role context:** migrate a Hadoop big-data platform to an open-source lakehouse built with **PySpark, MinIO,
Apache Iceberg, Apache Airflow and Protegrity**.

## What's here

| File | Use it for |
|---|---|
| [`01_tools_explained.md`](01_tools_explained.md) | Learn each tool from zero: what it is, how it works inside, diagrams, the bank angle |
| [`02_interview_questions.md`](02_interview_questions.md) | ~70 questions with spoken-style model answers: migration, PySpark (with code), Iceberg, MinIO, Airflow, Protegrity, scenarios, behavioural |
| [`03_explain_your_project.md`](03_explain_your_project.md) | A 4-minute "walk me through your pipeline" script, and lab → production mapping |
| [`study_page.html`](study_page.html) | Phone-friendly study page: tappable platform diagram, all questions with search and "got it" tracking, flashcards, 10-day checklist |
| [`lab/`](lab/README.md) | Runnable mini platform (MinIO + Iceberg REST + Spark + Jupyter in Docker), production-style PySpark jobs, Airflow DAG, Iceberg feature notebook. Tested end to end. |

## 10-day plan (about 2 hours a day)

| Day | Learn | Do |
|---|---|---|
| 1 | `01` §0 (why migrate) + §1 PySpark | Spark architecture from memory: draw driver/executors/stages |
| 2 | `02` section B (PySpark) | Type out B12–B16 coding answers without looking |
| 3 | `01` §3 Iceberg | Draw the metadata tree; `docker compose up -d --build` in `lab/` |
| 4 | `02` section C | Run `lab/notebooks/iceberg_walkthrough.ipynb` cell by cell; look at the files in the MinIO console |
| 5 | `01` §2 MinIO + `02` section D | `./run_pipeline.sh 2026-12-19 2026-12-20`; read `01_bronze_ingest.py` and `02_silver_merge.py` line by line |
| 6 | `01` §4 Airflow + `02` section E | Read `lab/dags/card_txn_lakehouse_dag.py`; explain each `default_args` entry aloud |
| 7 | `01` §5 Protegrity + `02` section F | Read `common/protection.py`; explain why pandas UDF and deterministic tokens |
| 8 | `02` section A (migration) + G (scenarios) | Do the "things to try" list in `lab/README.md` |
| 9 | `03` | Record yourself giving the 4-minute walkthrough; fix weak spots |
| 10 | `02` section H | Prepare 5 STAR stories; mock interview with a friend using random questions from `02` |

## Ten things to have at your fingertips

1. **Why migrate:** storage/compute separation, 3x replication cost, no ACID on Hive, end-of-life CDH/HDP and licensing, open standards.
2. **Iceberg commit:** new files → new metadata.json → atomic swap of the catalog pointer. No renames.
3. **Hidden partitioning** `days(ts)` and **partition evolution** without rewrites.
4. **COW vs MOR**, and why MOR needs compaction.
5. **Maintenance:** `expire_snapshots`, `rewrite_data_files`, `rewrite_manifests`, `remove_orphan_files`.
6. **Time travel / rollback / tags** for audit and incident recovery.
7. **Idempotency** in Airflow: `{{ ds }}`, partition overwrite or MERGE, never blind append.
8. **Shuffle, skew, broadcast, AQE**: the core of Spark tuning.
9. **Tokenization vs encryption vs masking**; deterministic tokens keep joins working; tokenize at ingestion; batch calls in a pandas UDF.
10. **Reconciliation** (counts, sums, keys, nothing lost) as the gate for migration sign-off.

## A note on honesty

Professionally you've worked with Databricks and Delta (see the weather project in this repo). Present the lab as how
you prepared for this stack. Interviewers respect *"I haven't used Protegrity in production, but here's exactly how
the integration works and how I'd implement it"* far more than an overclaim that falls apart on the second question.
