"""GOLD: daily spend per (tokenized) customer and merchant category.

Recomputes the run date AND the previous day (late corrections can change yesterday), then overwrites exactly
those partitions. Re-running is safe.
"""
import datetime as dt

from pyspark.sql import functions as F

from common.args import parse_args
from common.spark_session import CATALOG, get_logger, get_spark

log = get_logger("gold_aggregate")
SOURCE = f"{CATALOG}.silver.card_transactions"
TARGET = f"{CATALOG}.gold.daily_customer_spend"
LOOKBACK_DAYS = 1


def main():
    args = parse_args(__doc__)
    spark = get_spark(f"gold_aggregate_{args.run_date}")
    start = args.run_date - dt.timedelta(days=LOOKBACK_DAYS)

    daily = (
        spark.table(SOURCE)
        .where(F.col("txn_ts") >= F.lit(str(start)).cast("timestamp"))      # Iceberg prunes days(txn_ts)
        .where(F.col("txn_ts") < F.lit(str(args.run_date + dt.timedelta(days=1))).cast("timestamp"))
        .groupBy(F.to_date("txn_ts").alias("txn_date"), "customer_id", "mcc")
        .agg(F.count("*").alias("txn_count"), F.sum("amount").cast("decimal(28,2)").alias("total_amount"))
        .withColumn("_refreshed_at", F.current_timestamp())
    )
    daily.writeTo(TARGET).overwritePartitions()
    log.info("Refreshed %s for %s..%s", TARGET, start, args.run_date)


if __name__ == "__main__":
    main()
