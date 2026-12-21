"""Weekly Iceberg housekeeping. Without it, merge-on-read tables slow down and MinIO fills with old files.

  expire_snapshots     drop snapshots older than the retention window (time travel limit = retention)
  rewrite_data_files   compact small files and apply merge-on-read delete files
  rewrite_manifests    compact metadata so query planning stays fast
  remove_orphan_files  delete files no snapshot references (leftovers of failed writes)

Note: remove_orphan_files lists the table location through Hadoop's FileSystem API, so on MinIO the Spark image
needs the hadoop-aws jar plus `spark.hadoop.fs.s3.impl=org.apache.hadoop.fs.s3a.S3AFileSystem` (both are in the lab).
"""
import datetime as dt

from common.args import parse_args
from common.spark_session import CATALOG, get_logger, get_spark

log = get_logger("table_maintenance")
TABLES = ["bronze.card_txn_raw", "silver.card_transactions", "gold.daily_customer_spend"]
SNAPSHOT_RETENTION_DAYS = 7   # bank policy may require longer, or month-end TAGs that are never expired
ORPHAN_SAFETY_DAYS = 3        # never below the longest possible running write, or you delete in-flight files


def main():
    args = parse_args(__doc__, lambda p: p.add_argument("--skip-orphans", action="store_true"))
    spark = get_spark("table_maintenance")
    run_ts = dt.datetime.combine(args.run_date, dt.time())
    expire_before = run_ts - dt.timedelta(days=SNAPSHOT_RETENTION_DAYS)
    orphan_before = run_ts - dt.timedelta(days=ORPHAN_SAFETY_DAYS)

    for t in TABLES:
        log.info("Maintaining %s", t)
        spark.sql(f"CALL {CATALOG}.system.rewrite_data_files(table => '{t}', strategy => 'binpack', "
                  "options => map('min-input-files', '2', 'delete-file-threshold', '1'))").show(truncate=False)
        spark.sql(f"CALL {CATALOG}.system.rewrite_manifests('{t}')").show(truncate=False)
        spark.sql(f"CALL {CATALOG}.system.expire_snapshots(table => '{t}', "
                  f"older_than => TIMESTAMP '{expire_before}', retain_last => 5)").show(truncate=False)
        if not args.skip_orphans:
            spark.sql(f"CALL {CATALOG}.system.remove_orphan_files(table => '{t}', "
                      f"older_than => TIMESTAMP '{orphan_before}')").show(truncate=False)


if __name__ == "__main__":
    main()
