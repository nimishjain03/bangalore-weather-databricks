"""RECONCILIATION: prove the migrated data matches the source. In a bank migration this is what gets you sign-off.

Checks for the run date:
  * row count       source extract == bronze partition
  * amount checksum sum(amount) source == bronze
  * key coverage    every valid source txn_id is in silver, and silver has no duplicate txn_id
  * rejects         valid + rejected == distinct source rows (nothing silently lost)

Results are written to audit.reconciliation; any FAIL makes the task fail so Airflow alerts and downstream stops.
"""
from pyspark.sql import functions as F

from common.args import parse_args
from common.spark_session import CATALOG, get_logger, get_spark

log = get_logger("reconcile")


def main():
    args = parse_args(__doc__)
    spark = get_spark(f"reconcile_{args.run_date}")
    d = F.lit(str(args.run_date)).cast("date")

    src = spark.read.parquet(f"{args.landing_path}/transactions/dt={args.run_date}")
    bronze = spark.table(f"{CATALOG}.bronze.card_txn_raw").where(F.col("_load_date") == d)
    rejects = spark.table(f"{CATALOG}.silver.card_txn_rejects").where(F.col("_load_date") == d)
    silver = spark.table(f"{CATALOG}.silver.card_transactions")

    src_valid_ids = src.where("txn_id IS NOT NULL").select("txn_id").distinct() \
        .join(rejects.select("txn_id"), "txn_id", "left_anti")
    missing_in_silver = src_valid_ids.join(silver.select("txn_id"), "txn_id", "left_anti").count()
    silver_dupes = silver.groupBy("txn_id").count().where("count > 1").count()
    src_distinct_keys = src.select("txn_id").distinct().count()          # NULL counts as one key
    reject_keys = rejects.select("txn_id").distinct().count()

    checks = [
        ("row_count", src.count(), bronze.count()),
        ("amount_sum", src.agg(F.sum("amount")).first()[0], bronze.agg(F.sum("amount")).first()[0]),
        ("valid_keys_missing_in_silver", 0, missing_in_silver),
        ("silver_duplicate_keys", 0, silver_dupes),
        ("keys_accounted_for", src_distinct_keys, src_valid_ids.count() + reject_keys),
    ]

    rows = [(str(args.run_date), name, str(s), str(t), "PASS" if s == t else "FAIL") for name, s, t in checks]
    result = spark.createDataFrame(rows, "run_date string, check_name string, source_value string, "
                                         "target_value string, status string") \
        .withColumn("run_date", F.col("run_date").cast("date")) \
        .withColumn("checked_at", F.current_timestamp())
    result.writeTo(f"{CATALOG}.audit.reconciliation").overwritePartitions()
    result.show(truncate=False)

    failed = [r for r in rows if r[4] == "FAIL"]
    if failed:
        raise RuntimeError(f"Reconciliation failed for {args.run_date}: {failed}")
    log.info("All %d reconciliation checks passed", len(rows))


if __name__ == "__main__":
    main()
