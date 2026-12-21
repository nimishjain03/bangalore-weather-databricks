"""Generates iceberg_walkthrough.ipynb from the cells below (keeps the notebook reviewable as plain Python).
Run:  python build_notebook.py
"""
import json
from pathlib import Path

CELLS = [
("md", """# Iceberg + MinIO + Protegrity-style tokenization: hands-on walkthrough

Run each cell top to bottom inside the lab's Jupyter (http://localhost:8888). Every section maps to an interview topic:

1. Create a table with **hidden partitioning**
2. **Metadata tables** (snapshots, files, partitions): how Iceberg tracks data
3. **Row-level changes**: UPDATE / DELETE / MERGE
4. **Schema evolution** and **partition evolution**
5. **Time travel** and **rollback**
6. **Tags** (month-end audit) and **branches** (Write-Audit-Publish)
7. **Migrating existing Parquet/Hive data** into Iceberg (`add_files`)
8. **Tokenization**: joins still work on tokens
9. **Maintenance** procedures"""),
("code", """import os, shutil, sys
JOBS_DIR = os.path.abspath(os.getenv("JOBS_DIR", "/home/iceberg/jobs"))
sys.path.insert(0, JOBS_DIR)                         # driver can import the production job code
from common.spark_session import get_spark
from pyspark.sql import functions as F

spark = get_spark("iceberg_walkthrough")   # catalog "lake"; namespace "sandbox" (the lab image also defines a catalog called "demo")
# Executors are separate Python processes: they need the code too, or UDFs fail with
# "ModuleNotFoundError: No module named 'common'". Same thing as spark-submit --py-files common.zip.
spark.sparkContext.addPyFile(shutil.make_archive("/tmp/common", "zip", JOBS_DIR, "common"))
spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.sandbox")
spark.sql("DROP TABLE IF EXISTS lake.sandbox.payments PURGE")"""),
("md", """## 1. Hidden partitioning
We partition by `days(pay_ts)` and `bucket(8, account_id)`. Nobody has to know that: queries just filter on `pay_ts`,
and Iceberg prunes files automatically. (In Hive you needed an extra `dt` string column and had to remember to filter on it.)"""),
("code", """spark.sql(\"\"\"
CREATE TABLE lake.sandbox.payments (
    pay_id BIGINT, account_id STRING, amount DECIMAL(18,2), currency STRING, pay_ts TIMESTAMP)
USING iceberg
PARTITIONED BY (days(pay_ts), bucket(8, account_id))
TBLPROPERTIES ('format-version'='2', 'write.merge.mode'='merge-on-read')
\"\"\")
spark.sql(\"\"\"
INSERT INTO lake.sandbox.payments VALUES
 (1, 'ACC001', 120.50, 'SGD', TIMESTAMP '2026-12-01 09:15:00'),
 (2, 'ACC002',  75.00, 'SGD', TIMESTAMP '2026-12-01 11:00:00'),
 (3, 'ACC001', 300.00, 'USD', TIMESTAMP '2026-12-02 14:30:00'),
 (4, 'ACC003',  15.25, 'SGD', TIMESTAMP '2026-12-02 18:45:00')
\"\"\")
spark.table("lake.sandbox.payments").show()"""),
("md", "## 2. Metadata tables: every commit is a snapshot; every data file has stats"),
("code", """spark.sql("SELECT snapshot_id, operation, summary['added-records'] AS added FROM lake.sandbox.payments.snapshots").show(truncate=False)
spark.sql("SELECT partition, record_count, file_size_in_bytes FROM lake.sandbox.payments.files").show(truncate=False)
spark.sql("SELECT partition, record_count, file_count FROM lake.sandbox.payments.partitions").show(truncate=False)"""),
("code", """# Filter on the real column; the plan shows Iceberg pushing the filter down for pruning
spark.sql("SELECT * FROM lake.sandbox.payments WHERE pay_ts >= '2026-12-02'").explain()"""),
("md", "## 3. Row-level changes (needs format-version 2)"),
("code", """snap_before_changes = spark.sql("SELECT snapshot_id FROM lake.sandbox.payments.snapshots ORDER BY committed_at DESC LIMIT 1").first()[0]

spark.sql("UPDATE lake.sandbox.payments SET amount = 130.50 WHERE pay_id = 1")
spark.sql("DELETE FROM lake.sandbox.payments WHERE pay_id = 4")

spark.createDataFrame(
    [(3, "ACC001", 310.00, "USD", "2026-12-02 14:30:00"), (5, "ACC004", 42.00, "SGD", "2026-12-03 08:00:00")],
    "pay_id long, account_id string, amount double, currency string, pay_ts string",
).selectExpr("pay_id", "account_id", "CAST(amount AS DECIMAL(18,2)) amount", "currency",
             "CAST(pay_ts AS TIMESTAMP) pay_ts").createOrReplaceTempView("updates")

spark.sql(\"\"\"
MERGE INTO lake.sandbox.payments t USING updates s ON t.pay_id = s.pay_id
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
\"\"\")
spark.table("lake.sandbox.payments").orderBy("pay_id").show()
# merge-on-read: updates/deletes wrote small *delete files* instead of rewriting data files
spark.sql("SELECT content, file_path, record_count FROM lake.sandbox.payments.files").show(truncate=60)"""),
("md", """## 4. Schema evolution and partition evolution
Columns are tracked by ID, so rename/add/drop are metadata-only: no data rewrite. Partition evolution also keeps old
files as they are; only new data uses the new spec."""),
("code", """spark.sql("ALTER TABLE lake.sandbox.payments ADD COLUMN channel STRING COMMENT 'MOBILE / WEB / BRANCH'")
spark.sql("ALTER TABLE lake.sandbox.payments RENAME COLUMN amount TO amount_local")
spark.sql("ALTER TABLE lake.sandbox.payments ALTER COLUMN amount_local TYPE DECIMAL(20,2)")   # safe widening
spark.sql("ALTER TABLE lake.sandbox.payments ADD PARTITION FIELD currency")
spark.sql("INSERT INTO lake.sandbox.payments VALUES (6, 'ACC005', 99.99, 'SGD', TIMESTAMP '2026-12-04 10:00:00', 'MOBILE')")
spark.table("lake.sandbox.payments").orderBy("pay_id").show()
spark.sql("SELECT spec_id, partition, record_count FROM lake.sandbox.payments.files WHERE content = 0").show(truncate=False)"""),
("md", "## 5. Time travel and rollback"),
("code", """spark.sql("SELECT committed_at, snapshot_id, operation FROM lake.sandbox.payments.snapshots ORDER BY committed_at").show(truncate=False)

print("Table as it was before any UPDATE/DELETE/MERGE:")
spark.sql(f"SELECT * FROM lake.sandbox.payments VERSION AS OF {snap_before_changes} ORDER BY pay_id").show()
# also possible: SELECT * FROM t TIMESTAMP AS OF '2026-12-21 10:00:00'"""),
("code", """# A bad load happened? Roll the table pointer back (a metadata operation, instant, no data copied)
spark.sql("INSERT INTO lake.sandbox.payments VALUES (999, 'BAD', -1, 'XXX', current_timestamp(), 'BATCH')")
good = spark.sql("SELECT snapshot_id FROM lake.sandbox.payments.snapshots ORDER BY committed_at DESC LIMIT 1 OFFSET 1").first()[0]
spark.sql(f"CALL lake.system.rollback_to_snapshot('sandbox.payments', {good})").show()
spark.sql("SELECT count(*) AS bad_rows FROM lake.sandbox.payments WHERE pay_id = 999").show()"""),
("md", """## 6. Tags and branches
* **Tag**: a named snapshot that maintenance won't expire, e.g. month-end for regulators.
* **Branch + WAP (Write-Audit-Publish)**: write to a branch, validate it, then fast-forward `main`. Consumers never see unvalidated data."""),
("code", """spark.sql("ALTER TABLE lake.sandbox.payments CREATE TAG `eom_2026_12` RETAIN 3650 DAYS")
spark.sql("SELECT name, type, snapshot_id FROM lake.sandbox.payments.refs").show(truncate=False)
spark.sql("SELECT count(*) FROM lake.sandbox.payments VERSION AS OF 'eom_2026_12'").show()"""),
("code", """spark.sql("ALTER TABLE lake.sandbox.payments SET TBLPROPERTIES ('write.wap.enabled'='true')")
spark.sql("ALTER TABLE lake.sandbox.payments CREATE BRANCH IF NOT EXISTS `audit`")

spark.conf.set("spark.wap.branch", "audit")             # WRITE: goes to the branch only
spark.sql("INSERT INTO lake.sandbox.payments VALUES (7, 'ACC006', 55.00, 'SGD', TIMESTAMP '2026-12-05 12:00:00', 'WEB')")
spark.conf.unset("spark.wap.branch")

main_count = spark.sql("SELECT count(*) FROM lake.sandbox.payments").first()[0]
audit = spark.sql("SELECT * FROM lake.sandbox.payments VERSION AS OF 'audit'")
print("main rows:", main_count, "| audit branch rows:", audit.count())

# AUDIT: run data-quality checks on the branch
assert audit.where("amount_local <= 0 OR pay_id IS NULL").count() == 0, "DQ failed, main untouched"

# PUBLISH: move main to the branch head
spark.sql("CALL lake.system.fast_forward('sandbox.payments', 'main', 'audit')").show()
print("main rows after publish:", spark.sql("SELECT count(*) FROM lake.sandbox.payments").first()[0])"""),
("md", """## 7. Bringing existing (Hive/HDFS) Parquet data into Iceberg
In the real migration, data copied from HDFS with DistCp can be **registered** into an Iceberg table with `add_files`
(no rewrite), or rewritten with CTAS when you also want new partitioning or tokenization. For Hive tables there are
also `snapshot` (test copy, source untouched) and `migrate` (in-place conversion)."""),
("code", """legacy_path = os.getenv("LEGACY_PATH", "/tmp/legacy_hive_export/payments")
spark.sql("SELECT * FROM lake.sandbox.payments VERSION AS OF 'eom_2026_12'") \\
     .drop("channel").withColumnRenamed("amount_local", "amount") \\
     .write.mode("overwrite").parquet(legacy_path)          # pretend: files exported from HDFS

spark.sql("DROP TABLE IF EXISTS lake.sandbox.payments_migrated PURGE")
spark.sql(\"\"\"CREATE TABLE lake.sandbox.payments_migrated (
    pay_id BIGINT, account_id STRING, amount DECIMAL(18,2), currency STRING, pay_ts TIMESTAMP) USING iceberg\"\"\")
spark.sql(f\"\"\"CALL lake.system.add_files(
    table => 'sandbox.payments_migrated', source_table => '`parquet`.`{legacy_path}`')\"\"\").show()
spark.table("lake.sandbox.payments_migrated").orderBy("pay_id").show()"""),
("md", """## 8. Tokenization: analytics still work on tokens
Deterministic, format-preserving tokens mean the same card number always becomes the same token, so you can join and
group without ever seeing clear text. (Mock tokenizer here; Protegrity in the real platform.)"""),
("code", """from common.protection import protect_pii
customers = spark.createDataFrame([("C1", "Asha Rao", "4111111111111111"), ("C2", "John Lee", "5500005555555559")],
                                  "customer_id string, customer_name string, card_number string")
cards = spark.createDataFrame([("4111111111111111", 120.0), ("4111111111111111", 80.0), ("5500005555555559", 20.0)],
                              "card_number string, amount double")
tok_customers, tok_cards = protect_pii(customers), protect_pii(cards)
tok_customers.show(truncate=False)
tok_cards.join(tok_customers, "card_number").groupBy("customer_name").agg(F.sum("amount").alias("spend")).show()"""),
("md", "## 9. Maintenance"),
("code", """spark.sql("CALL lake.system.rewrite_data_files(table => 'sandbox.payments', options => map('min-input-files','2'))").show()
spark.sql("CALL lake.system.rewrite_manifests('sandbox.payments')").show()
import datetime as dt
now = dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S")      # procedure arguments must be literals, not functions
spark.sql(f"CALL lake.system.expire_snapshots(table => 'sandbox.payments', older_than => TIMESTAMP '{now}', retain_last => 3)").show()
spark.sql("SELECT count(*) AS snapshots_left FROM lake.sandbox.payments.snapshots").show()
spark.sql("SELECT name, type FROM lake.sandbox.payments.refs").show()   # the tag survives expiry"""),
]


def to_nb(cells):
    def src(text):
        lines = text.split("\n")
        return [line + "\n" for line in lines[:-1]] + [lines[-1]]

    return {
        "cells": [
            {"cell_type": "markdown", "metadata": {}, "source": src(t)} if kind == "md" else
            {"cell_type": "code", "metadata": {}, "execution_count": None, "outputs": [], "source": src(t)}
            for kind, t in cells
        ],
        "metadata": {"kernelspec": {"display_name": "Python 3", "language": "python", "name": "python3"},
                     "language_info": {"name": "python"}},
        "nbformat": 4, "nbformat_minor": 5,
    }


if __name__ == "__main__":
    out = Path(__file__).with_name("iceberg_walkthrough.ipynb")
    out.write_text(json.dumps(to_nb(CELLS), indent=1))
    # also emit the code as a script, handy for smoke-testing outside Jupyter
    out.with_suffix(".py").write_text("\n\n".join(t for k, t in CELLS if k == "code") + "\n")
    print("wrote", out)
