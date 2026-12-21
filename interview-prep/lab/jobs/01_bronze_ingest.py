"""BRONZE: land one day's extract into Iceberg, tokenizing PII on the way in.

Idempotency: we overwrite only the `_load_date` partition for this run date, so an Airflow retry or a manual
re-run for the same day replaces that day instead of appending duplicates.
"""
import uuid

from pyspark.sql import functions as F

from common.args import parse_args
from common.protection import protect_pii
from common.spark_session import CATALOG, get_logger, get_spark

log = get_logger("bronze_ingest")
TARGET = f"{CATALOG}.bronze.card_txn_raw"


def main():
    args = parse_args(__doc__)
    spark = get_spark(f"bronze_ingest_{args.run_date}")
    batch_id = str(uuid.uuid4())
    source = f"{args.landing_path}/transactions/dt={args.run_date}"

    raw = spark.read.parquet(source)
    if raw.isEmpty():
        raise RuntimeError(f"No data at {source}; failing so Airflow alerts instead of loading an empty day")

    df = (
        protect_pii(raw)  # card_number, customer_name, phone, email -> tokens
        .withColumn("_load_date", F.lit(str(args.run_date)).cast("date"))
        .withColumn("_source_file", F.input_file_name())
        .withColumn("_batch_id", F.lit(batch_id))
        .withColumn("_ingested_at", F.current_timestamp())
    )

    # Select in table column order; writeTo().overwritePartitions() = dynamic partition overwrite on Iceberg
    df.select(*spark.table(TARGET).columns).writeTo(TARGET).overwritePartitions()

    count = spark.table(TARGET).where(F.col("_load_date") == F.lit(str(args.run_date))).count()
    log.info("Loaded %d rows into %s for %s (batch %s)", count, TARGET, args.run_date, batch_id)


if __name__ == "__main__":
    main()
