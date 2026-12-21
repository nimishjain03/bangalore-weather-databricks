"""Creates the namespaces and Iceberg tables. Idempotent (IF NOT EXISTS), so it runs as the first task of every DAG run.

In real projects DDL is version-controlled like this and applied by CI/CD or a migration tool, not typed by hand.
"""
from common.spark_session import CATALOG, get_logger, get_spark

log = get_logger("create_tables")

DDL = [
    f"CREATE NAMESPACE IF NOT EXISTS {CATALOG}.bronze",
    f"CREATE NAMESPACE IF NOT EXISTS {CATALOG}.silver",
    f"CREATE NAMESPACE IF NOT EXISTS {CATALOG}.gold",
    f"CREATE NAMESPACE IF NOT EXISTS {CATALOG}.audit",

    # BRONZE: as received, but PII already tokenized (clear text never lands in the lake).
    # Partitioned by load date so a re-run can overwrite exactly one day (idempotent).
    f"""CREATE TABLE IF NOT EXISTS {CATALOG}.bronze.card_txn_raw (
        txn_id STRING, card_number STRING, customer_id STRING, customer_name STRING, phone STRING, email STRING,
        merchant STRING, mcc STRING, amount DECIMAL(18,2), currency STRING,
        txn_ts TIMESTAMP, updated_at TIMESTAMP,
        _load_date DATE, _source_file STRING, _batch_id STRING, _ingested_at TIMESTAMP)
    USING iceberg
    PARTITIONED BY (_load_date)
    TBLPROPERTIES ('format-version'='2', 'write.parquet.compression-codec'='zstd')""",

    # SILVER: one row per txn_id (latest version), hidden partitioning on the event time.
    # merge-on-read keeps the daily MERGE cheap; the maintenance DAG compacts the delete files.
    f"""CREATE TABLE IF NOT EXISTS {CATALOG}.silver.card_transactions (
        txn_id STRING NOT NULL, card_number STRING, customer_id STRING, customer_name STRING, phone STRING,
        email STRING, merchant STRING, mcc STRING, amount DECIMAL(18,2), currency STRING,
        txn_ts TIMESTAMP, updated_at TIMESTAMP, _batch_id STRING, _merged_at TIMESTAMP)
    USING iceberg
    PARTITIONED BY (days(txn_ts))
    TBLPROPERTIES ('format-version'='2',
                   'write.merge.mode'='merge-on-read', 'write.update.mode'='merge-on-read',
                   'write.delete.mode'='merge-on-read',
                   'write.target-file-size-bytes'='536870912')""",

    # Rows that failed data-quality rules, with the reason. Never silently drop data in a bank.
    f"""CREATE TABLE IF NOT EXISTS {CATALOG}.silver.card_txn_rejects (
        txn_id STRING, customer_id STRING, amount DECIMAL(18,2), txn_ts TIMESTAMP,
        reject_reason STRING, _load_date DATE, _batch_id STRING)
    USING iceberg PARTITIONED BY (_load_date)""",

    # GOLD: business aggregate. Joins/groups work on tokenized customer data because tokens are deterministic.
    f"""CREATE TABLE IF NOT EXISTS {CATALOG}.gold.daily_customer_spend (
        txn_date DATE, customer_id STRING, mcc STRING, txn_count BIGINT, total_amount DECIMAL(28,2),
        _refreshed_at TIMESTAMP)
    USING iceberg PARTITIONED BY (txn_date)""",

    # AUDIT: reconciliation results, one row per check per run. Auditors and BCBS 239 love this.
    f"""CREATE TABLE IF NOT EXISTS {CATALOG}.audit.reconciliation (
        run_date DATE, check_name STRING, source_value STRING, target_value STRING, status STRING,
        checked_at TIMESTAMP)
    USING iceberg PARTITIONED BY (run_date)""",
]


def main():
    spark = get_spark("create_tables")
    for stmt in DDL:
        spark.sql(stmt)
        log.info("OK: %s", " ".join(stmt.split())[:90])


if __name__ == "__main__":
    main()
