"""SILVER: validate, deduplicate and MERGE one day's bronze data into the silver table.

  1. data-quality rules -> bad rows go to silver.card_txn_rejects with a reason
  2. dedupe within the batch: keep the latest version of each txn_id (window + row_number)
  3. MERGE INTO silver: insert new txn_ids, update existing ones only if the incoming row is newer
     (handles late corrections; re-running the same day changes nothing = idempotent)
"""
from pyspark.sql import Window
from pyspark.sql import functions as F

from common.args import parse_args
from common.spark_session import CATALOG, get_logger, get_spark

log = get_logger("silver_merge")
SOURCE = f"{CATALOG}.bronze.card_txn_raw"
TARGET = f"{CATALOG}.silver.card_transactions"
REJECTS = f"{CATALOG}.silver.card_txn_rejects"

def dq_rules():
    """reason -> condition that marks a row BAD. A function, because Column objects need an active SparkSession."""
    return {
        "NULL_TXN_ID": F.col("txn_id").isNull(),
        "NULL_TXN_TS": F.col("txn_ts").isNull(),
        "NON_POSITIVE_AMOUNT": F.col("amount").isNull() | (F.col("amount") <= 0),
        "BAD_CURRENCY": F.col("currency").isNull() | ~F.col("currency").rlike("^[A-Z]{3}$"),
    }


def main():
    args = parse_args(__doc__)
    spark = get_spark(f"silver_merge_{args.run_date}")

    bronze = spark.table(SOURCE).where(F.col("_load_date") == F.lit(str(args.run_date)))

    # 1. data quality: first failing rule wins
    reason = F.lit(None).cast("string")
    for name, bad in reversed(list(dq_rules().items())):
        reason = F.when(bad, F.lit(name)).otherwise(reason)
    checked = bronze.withColumn("reject_reason", reason).cache()

    rejects = checked.where(F.col("reject_reason").isNotNull())
    rejects.select("txn_id", "customer_id", "amount", "txn_ts", "reject_reason", "_load_date", "_batch_id") \
        .writeTo(REJECTS).overwritePartitions()

    # 2. dedupe: latest updated_at wins, ties broken by ingestion time
    w = Window.partitionBy("txn_id").orderBy(F.col("updated_at").desc(), F.col("_ingested_at").desc())
    good = (
        checked.where(F.col("reject_reason").isNull())
        .withColumn("_rn", F.row_number().over(w))
        .where("_rn = 1")
        .drop("_rn", "reject_reason", "_load_date", "_source_file", "_ingested_at")
        .withColumn("_merged_at", F.current_timestamp())
    )
    good.createOrReplaceTempView("incoming")

    # 3. MERGE. The txn_ts range predicate lets Iceberg prune silver partitions instead of scanning the whole
    #    table (txn_ts is immutable for a transaction, so the match is still correct). Bounds are formatted by
    #    Spark itself to avoid driver/session time-zone mismatches.
    fmt = "yyyy-MM-dd HH:mm:ss.SSSSSS"
    bounds = good.agg(F.date_format(F.min("txn_ts"), fmt).alias("lo"),
                      F.date_format(F.max("txn_ts"), fmt).alias("hi")).first()
    if bounds.lo is None:
        log.warning("No valid rows for %s; nothing to merge", args.run_date)
        return
    spark.sql(f"""
        MERGE INTO {TARGET} t
        USING incoming s
        ON t.txn_id = s.txn_id
           AND t.txn_ts BETWEEN TIMESTAMP '{bounds.lo}' AND TIMESTAMP '{bounds.hi}'
        WHEN MATCHED AND s.updated_at > t.updated_at THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)

    snap = spark.sql(f"SELECT snapshot_id, operation, summary FROM {TARGET}.snapshots "
                     "ORDER BY committed_at DESC LIMIT 1").first()
    log.info("rejects=%d merged snapshot=%s op=%s added=%s", rejects.count(), snap.snapshot_id, snap.operation,
             snap.summary.get("added-records"))
    checked.unpersist()


if __name__ == "__main__":
    main()
