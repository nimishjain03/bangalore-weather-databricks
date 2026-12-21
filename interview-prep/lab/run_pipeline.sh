#!/usr/bin/env bash
# Runs the whole pipeline for one or more business dates inside the lab's Spark container.
# Usage: ./run_pipeline.sh 2026-12-19 2026-12-20
set -euo pipefail
cd "$(dirname "$0")"
(cd jobs && rm -f common.zip && zip -qr common.zip common)   # same artifact Airflow ships with --py-files
submit() { docker exec -w /home/iceberg/jobs spark-iceberg spark-submit --py-files common.zip "$@"; }
LANDING=s3a://landing/cards                 # landing zone bucket in MinIO

submit 00_create_tables.py
for d in "$@"; do
  echo "================ $d ================"
  submit generate_sample_data.py --run-date "$d" --landing-path "$LANDING"
  submit 01_bronze_ingest.py     --run-date "$d" --landing-path "$LANDING"
  submit 02_silver_merge.py      --run-date "$d" --landing-path "$LANDING"
  submit 03_gold_aggregate.py    --run-date "$d" --landing-path "$LANDING"
  submit 04_reconcile.py         --run-date "$d" --landing-path "$LANDING"
done
