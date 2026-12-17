# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Bronze: ingest raw weather data
# MAGIC
# MAGIC **Goal:** call the weather APIs and store every response **exactly as received**, along with when and how it was fetched.
# MAGIC Bronze is the "source of truth": if a later step has a bug, we can always rebuild Silver and Gold from here.
# MAGIC
# MAGIC **Data sources** (free, no API key needed):
# MAGIC - [Open-Meteo Forecast API](https://open-meteo.com/en/docs): current conditions + hourly weather (past 1 day, next 2 days)
# MAGIC - [Open-Meteo Air Quality API](https://open-meteo.com/en/docs/air-quality-api): current + hourly AQI, PM2.5, PM10
# MAGIC
# MAGIC **Output:** `weather_project.bronze.weather_raw`, one row per locality per API call. The table only grows (append-only).
# MAGIC
# MAGIC Run this notebook on a schedule (every 15 minutes) to keep the dashboard live.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Configuration

# COMMAND ----------

import json
import time
import uuid

import requests
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

CATALOG = "weather_project"
BRONZE_TABLE = f"{CATALOG}.bronze.weather_raw"
TIMEZONE = "Asia/Kolkata"

FORECAST_URL = "https://api.open-meteo.com/v1/forecast"
AIR_QUALITY_URL = "https://air-quality-api.open-meteo.com/v1/air-quality"

# Fields requested from each API
FORECAST_CURRENT = ["temperature_2m", "relative_humidity_2m", "apparent_temperature", "precipitation", "rain",
                    "weather_code", "cloud_cover", "wind_speed_10m", "wind_direction_10m", "surface_pressure", "is_day"]
FORECAST_HOURLY = ["temperature_2m", "relative_humidity_2m", "apparent_temperature", "precipitation_probability",
                   "precipitation", "weather_code", "wind_speed_10m", "uv_index"]
AQ_CURRENT = ["us_aqi", "pm10", "pm2_5", "carbon_monoxide", "nitrogen_dioxide", "ozone"]
AQ_HOURLY = ["us_aqi", "pm10", "pm2_5"]

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Create the bronze table (first run only)
# MAGIC The raw JSON is kept as a plain string in `payload`. Parsing happens in Silver, so a change in the API's format can never break ingestion.

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {BRONZE_TABLE} (
  ingest_id    STRING    COMMENT 'One id per notebook run',
  ingested_at  TIMESTAMP COMMENT 'When the response was stored',
  source       STRING    COMMENT 'forecast | air_quality',
  location_id  STRING    COMMENT 'Key from silver.dim_locations',
  request_url  STRING,
  http_status  INT,
  payload      STRING    COMMENT 'Raw JSON response for this location'
) COMMENT 'Raw Open-Meteo responses for Bangalore localities (append-only)'
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Read the list of localities
# MAGIC Comes from the reference table created in **00_setup**.

# COMMAND ----------

locations = (spark.table(f"{CATALOG}.silver.dim_locations")
             .filter("is_active")
             .orderBy("location_id")
             .collect())
print(f"Fetching weather for {len(locations)} localities: {[l.location_name for l in locations]}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Call the APIs
# MAGIC Open-Meteo accepts several coordinates in **one request** (comma-separated) and returns a list with one result per location,
# MAGIC in the same order. We retry up to 3 times in case of a temporary network error.

# COMMAND ----------

def fetch(url, params, retries=3):
    """GET the url and return (status, request_url, list_of_results_or_error_text)."""
    for attempt in range(1, retries + 1):
        try:
            resp = requests.get(url, params=params, timeout=30)
            if resp.status_code == 200:
                body = resp.json()
                return 200, resp.url, body if isinstance(body, list) else [body]
            if resp.status_code < 500:          # client error: retrying will not help
                return resp.status_code, resp.url, resp.text
        except requests.RequestException as e:
            error = str(e)
            print(f"Attempt {attempt} failed: {error}")
        time.sleep(2 * attempt)
    return 0, url, f"Failed after {retries} attempts"


common = {
    "latitude":  ",".join(str(l.latitude) for l in locations),
    "longitude": ",".join(str(l.longitude) for l in locations),
    "timezone":  TIMEZONE,
    "past_days": 1,
    "forecast_days": 2,
}
requests_to_make = {
    "forecast":    (FORECAST_URL,    {**common, "current": ",".join(FORECAST_CURRENT), "hourly": ",".join(FORECAST_HOURLY)}),
    "air_quality": (AIR_QUALITY_URL, {**common, "current": ",".join(AQ_CURRENT),       "hourly": ",".join(AQ_HOURLY)}),
}

ingest_id = str(uuid.uuid4())
rows = []
for source, (url, params) in requests_to_make.items():
    status, request_url, result = fetch(url, params)
    if status == 200:
        for loc, payload in zip(locations, result):
            rows.append((ingest_id, source, loc.location_id, request_url, status, json.dumps(payload)))
        print(f"{source}: OK ({len(result)} locations)")
    else:
        # Keep a record of failures too, so problems are visible in the data
        for loc in locations:
            rows.append((ingest_id, source, loc.location_id, request_url, status, str(result)[:5000]))
        print(f"{source}: FAILED with status {status}: {str(result)[:300]}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Append to the bronze table

# COMMAND ----------

schema = StructType([
    StructField("ingest_id", StringType()),
    StructField("source", StringType()),
    StructField("location_id", StringType()),
    StructField("request_url", StringType()),
    StructField("http_status", IntegerType()),
    StructField("payload", StringType()),
])

batch = (spark.createDataFrame(rows, schema)
         .withColumn("ingested_at", F.current_timestamp())
         .select("ingest_id", "ingested_at", "source", "location_id", "request_url", "http_status", "payload"))

batch.write.mode("append").saveAsTable(BRONZE_TABLE)
print(f"Appended {len(rows)} rows to {BRONZE_TABLE} (ingest_id={ingest_id})")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Check the result
# MAGIC Every row from this run should have `http_status = 200`. If an API failed, the notebook stops with an error,
# MAGIC so a scheduled job shows the run as **failed** and Databricks can alert you.

# COMMAND ----------

display(spark.sql(f"""
  SELECT source, http_status, count(*) AS locations, max(ingested_at) AS ingested_at
  FROM {BRONZE_TABLE}
  WHERE ingest_id = '{ingest_id}'
  GROUP BY source, http_status
"""))

failed = [r for r in rows if r[4] != 200]
if failed:
    raise RuntimeError(f"{len(failed)} of {len(rows)} API results failed; see the table above.")
