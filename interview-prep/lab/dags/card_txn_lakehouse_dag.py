"""Daily card-transaction pipeline: landing (MinIO) -> bronze -> silver -> gold -> reconciliation.

Production patterns to talk about in the interview:
  * one DAG run per business date; every task receives {{ ds }} so retries/backfills are deterministic
  * every Spark job is idempotent (overwrite partition / MERGE), so "clear and re-run" is always safe
  * sensor in reschedule mode waits for the upstream _SUCCESS marker without holding a worker slot
  * retries with exponential backoff, execution timeouts, failure callback for alerting
  * a pool caps how many Spark jobs run at once on the shared cluster
  * reconciliation is a gate: if it fails, the "publish" step never runs and the on-call is alerted
  * maintenance lives in its own weekly DAG (different schedule, different failure handling)

Written for Airflow 2.x (2.4+); it also runs on Airflow 3 with the same providers installed
(Airflow 3 prefers `from airflow.sdk import DAG`).
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.providers.amazon.aws.sensors.s3 import S3KeySensor
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.utils.task_group import TaskGroup

JOBS_DIR = "/opt/airflow/jobs"          # baked into the image by CI/CD, or synced from Git
SPARK_CONN = "spark_default"             # Airflow connection -> spark master (k8s://... in prod)
MINIO_CONN = "minio_s3"                  # Airflow connection of type "aws" with endpoint_url = MinIO
LANDING_BUCKET = "landing"

SPARK_CONF = {
    "spark.sql.adaptive.enabled": "true",
    "spark.dynamicAllocation.enabled": "true",
    "spark.dynamicAllocation.maxExecutors": "20",
    "spark.executor.cores": "4",
    "spark.executor.memory": "8g",
}
# Non-secret settings only. Keys come from a K8s secret / Vault mounted into the Spark pods.
SPARK_ENV = {"LAKE_MODE": "rest", "ICEBERG_REST_URI": "http://rest:8181", "S3_ENDPOINT": "http://minio:9000",
             "PROTECTION_PROVIDER": "mock"}


def notify_failure(context):
    """Hook point for PagerDuty / MS Teams / email. Keep it short: what failed, for which date, log link."""
    ti = context["task_instance"]
    print(f"ALERT: {ti.dag_id}.{ti.task_id} failed for {context['ds']} (try {ti.try_number}). Logs: {ti.log_url}")


def spark_job(task_id: str, script: str, **kwargs) -> SparkSubmitOperator:
    return SparkSubmitOperator(
        task_id=task_id,
        application=f"{JOBS_DIR}/{script}",
        py_files=f"{JOBS_DIR}/common.zip",
        application_args=["--run-date", "{{ ds }}", "--landing-path", f"s3a://{LANDING_BUCKET}/cards"],
        conn_id=SPARK_CONN,
        conf=SPARK_CONF,
        env_vars=SPARK_ENV,
        name=f"{task_id}_{{{{ ds_nodash }}}}",
        pool="spark_jobs",
        **kwargs,
    )


default_args = {
    "owner": "data-platform",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "execution_timeout": timedelta(hours=2),
    "on_failure_callback": notify_failure,
}

with DAG(
    dag_id="card_txn_lakehouse_daily",
    description="Card transactions: landing -> bronze -> silver -> gold -> reconcile",
    start_date=datetime(2026, 12, 1),
    schedule="0 2 * * *",          # 02:00 daily, after the source extract lands
    catchup=False,                 # don't auto-run every day since start_date; backfill explicitly instead
    max_active_runs=1,             # one business date at a time: MERGE order matters
    default_args=default_args,
    tags=["cards", "lakehouse", "iceberg"],
) as dag:

    wait_for_extract = S3KeySensor(
        task_id="wait_for_extract",
        bucket_name=LANDING_BUCKET,
        bucket_key="cards/transactions/dt={{ ds }}/_SUCCESS",
        aws_conn_id=MINIO_CONN,
        mode="reschedule",         # frees the worker slot between pokes
        poke_interval=300,
        timeout=6 * 60 * 60,       # give up (and alert) after 6 hours
    )

    create_tables = spark_job("create_tables", "00_create_tables.py")

    with TaskGroup("load") as load:
        bronze = spark_job("bronze_ingest", "01_bronze_ingest.py")
        silver = spark_job("silver_merge", "02_silver_merge.py")
        gold = spark_job("gold_aggregate", "03_gold_aggregate.py")
        bronze >> silver >> gold

    reconcile = spark_job("reconcile", "04_reconcile.py", retries=0)  # a data mismatch won't fix itself on retry

    publish = EmptyOperator(task_id="publish")  # e.g. update an Asset/Dataset, notify consumers, tag a snapshot

    wait_for_extract >> create_tables >> load >> reconcile >> publish


with DAG(
    dag_id="lakehouse_table_maintenance_weekly",
    start_date=datetime(2026, 12, 1),
    schedule="0 4 * * 0",          # Sundays 04:00, quiet time
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["lakehouse", "iceberg", "maintenance"],
) as maintenance_dag:
    spark_job("iceberg_maintenance", "05_table_maintenance.py")
