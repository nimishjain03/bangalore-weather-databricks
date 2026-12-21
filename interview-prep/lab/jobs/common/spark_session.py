"""Builds a SparkSession wired to an Iceberg catalog.

Production rule: no endpoints or credentials in code. Everything comes from environment variables
(set by the Spark image / Kubernetes secrets / Airflow connection), with safe defaults for the local lab.

LAKE_MODE=rest   -> Iceberg REST catalog + MinIO (docker-compose lab, and what prod looks like)
LAKE_MODE=hive   -> Iceberg tables registered in an existing Hive Metastore (common during Hadoop migration)
LAKE_MODE=local  -> Iceberg "hadoop" catalog on the local disk (smoke tests / CI, no MinIO needed)
"""
import logging
import os

from pyspark.sql import SparkSession

CATALOG = os.getenv("LAKE_CATALOG", "lake")


def get_logger(name: str) -> logging.Logger:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s - %(message)s")
    return logging.getLogger(name)


def get_spark(app_name: str) -> SparkSession:
    mode = os.getenv("LAKE_MODE", "rest")
    cat = f"spark.sql.catalog.{CATALOG}"

    builder = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config(cat, "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.defaultCatalog", CATALOG)
        # sensible production defaults
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.skewJoin.enabled", "true")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
    )

    if mode == "rest":
        builder = (
            builder.config(f"{cat}.type", "rest")
            .config(f"{cat}.uri", os.getenv("ICEBERG_REST_URI", "http://rest:8181"))
            .config(f"{cat}.warehouse", os.getenv("ICEBERG_WAREHOUSE", "s3://warehouse/"))
            .config(f"{cat}.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
            .config(f"{cat}.s3.endpoint", os.getenv("S3_ENDPOINT", "http://minio:9000"))
            .config(f"{cat}.s3.path-style-access", "true")  # MinIO needs path-style URLs
            # S3A connector for plain (non-Iceberg) reads such as the landing zone
            .config("spark.hadoop.fs.s3a.endpoint", os.getenv("S3_ENDPOINT", "http://minio:9000"))
            .config("spark.hadoop.fs.s3a.path.style.access", "true")
            .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
            # Iceberg's Hadoop-based procedures (remove_orphan_files, add_files) see table paths as s3://,
            # so map that scheme to S3A too. Needs the hadoop-aws jar on the classpath.
            .config("spark.hadoop.fs.s3.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        )
        # Access keys are read from AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY / AWS_REGION env vars by
        # both S3FileIO and S3A. In prod they come from a Kubernetes secret or Vault, never from code.
    elif mode == "hive":
        builder = builder.config(f"{cat}.type", "hive").config(
            f"{cat}.uri", os.getenv("HIVE_METASTORE_URI", "thrift://metastore:9083")
        )
    elif mode == "local":
        builder = (
            builder.master(os.getenv("SPARK_MASTER", "local[2]"))
            .config(f"{cat}.type", "hadoop")
            .config(f"{cat}.warehouse", os.getenv("ICEBERG_WAREHOUSE", "/tmp/iceberg-warehouse"))
            .config("spark.sql.shuffle.partitions", "4")
        )
        if os.getenv("ICEBERG_JAR"):
            builder = builder.config("spark.jars", os.environ["ICEBERG_JAR"])
    else:
        raise ValueError(f"Unknown LAKE_MODE={mode}")

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
