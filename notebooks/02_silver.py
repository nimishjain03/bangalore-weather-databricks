# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Silver: clean, typed, deduplicated data
# MAGIC
# MAGIC **Goal:** turn the raw JSON in Bronze into proper tables with real columns and data types.
# MAGIC
# MAGIC | Silver table | Grain (one row per…) | Source |
# MAGIC |---|---|---|
# MAGIC | `weather_current` | locality × observation time (every 15 min) | forecast → `current` |
# MAGIC | `weather_hourly` | locality × hour (past day + 2-day forecast) | forecast → `hourly` |
# MAGIC | `air_quality_current` | locality × observation time | air_quality → `current` |
# MAGIC | `air_quality_hourly` | locality × hour | air_quality → `hourly` |
# MAGIC
# MAGIC **How it stays correct when run repeatedly:**
# MAGIC 1. **Incremental:** only Bronze rows newer than what Silver already holds are processed (a "watermark").
# MAGIC 2. **Deduplicated:** if the same locality and time arrive more than once, the most recently ingested value wins.
# MAGIC    That matters for forecasts: the forecast for 6 PM is refreshed every run, and becomes the actual value once 6 PM has passed.
# MAGIC 3. **Upsert (MERGE):** existing rows are updated and new rows inserted, so re-running never creates duplicates.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Configuration
# MAGIC Times from the API are Bangalore local time (IST), so the session time zone is set to match.

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

CATALOG = "weather_project"
BRONZE_TABLE = f"{CATALOG}.bronze.weather_raw"
SILVER = f"{CATALOG}.silver"
TIME_FORMAT = "yyyy-MM-dd'T'HH:mm"

spark.sql("SET TIME ZONE 'Asia/Kolkata'")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Create the silver tables (first run only)

# COMMAND ----------

ddl = {
    "weather_current": """
        location_id STRING, observed_at TIMESTAMP,
        temperature_c DOUBLE, feels_like_c DOUBLE, humidity_pct DOUBLE,
        precipitation_mm DOUBLE, rain_mm DOUBLE, weather_code INT, cloud_cover_pct DOUBLE,
        wind_speed_kmh DOUBLE, wind_direction_deg DOUBLE, pressure_hpa DOUBLE, is_day BOOLEAN,
        _ingested_at TIMESTAMP""",
    "weather_hourly": """
        location_id STRING, forecast_time TIMESTAMP,
        temperature_c DOUBLE, feels_like_c DOUBLE, humidity_pct DOUBLE,
        precipitation_probability_pct DOUBLE, precipitation_mm DOUBLE, weather_code INT,
        wind_speed_kmh DOUBLE, uv_index DOUBLE,
        _ingested_at TIMESTAMP""",
    "air_quality_current": """
        location_id STRING, observed_at TIMESTAMP,
        us_aqi DOUBLE, pm10 DOUBLE, pm2_5 DOUBLE, carbon_monoxide DOUBLE, nitrogen_dioxide DOUBLE, ozone DOUBLE,
        _ingested_at TIMESTAMP""",
    "air_quality_hourly": """
        location_id STRING, forecast_time TIMESTAMP,
        us_aqi DOUBLE, pm10 DOUBLE, pm2_5 DOUBLE,
        _ingested_at TIMESTAMP""",
}
for table, columns in ddl.items():
    spark.sql(f"CREATE TABLE IF NOT EXISTS {SILVER}.{table} ({columns})")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. JSON schemas of the API responses
# MAGIC Declaring the schema up front makes parsing fast and turns any missing field into `NULL` instead of an error.

# COMMAND ----------

FORECAST_SCHEMA = """
  current STRUCT<time STRING, temperature_2m DOUBLE, relative_humidity_2m DOUBLE, apparent_temperature DOUBLE,
                 precipitation DOUBLE, rain DOUBLE, weather_code INT, cloud_cover DOUBLE,
                 wind_speed_10m DOUBLE, wind_direction_10m DOUBLE, surface_pressure DOUBLE, is_day INT>,
  hourly  STRUCT<time ARRAY<STRING>, temperature_2m ARRAY<DOUBLE>, relative_humidity_2m ARRAY<DOUBLE>,
                 apparent_temperature ARRAY<DOUBLE>, precipitation_probability ARRAY<DOUBLE>,
                 precipitation ARRAY<DOUBLE>, weather_code ARRAY<INT>, wind_speed_10m ARRAY<DOUBLE>,
                 uv_index ARRAY<DOUBLE>>
"""
AIR_QUALITY_SCHEMA = """
  current STRUCT<time STRING, us_aqi DOUBLE, pm10 DOUBLE, pm2_5 DOUBLE,
                 carbon_monoxide DOUBLE, nitrogen_dioxide DOUBLE, ozone DOUBLE>,
  hourly  STRUCT<time ARRAY<STRING>, us_aqi ARRAY<DOUBLE>, pm10 ARRAY<DOUBLE>, pm2_5 ARRAY<DOUBLE>>
"""

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Helper functions
# MAGIC - `new_bronze_rows`: successful Bronze rows for one source that are newer than the target table's watermark.
# MAGIC - `upsert`: keeps the latest version of each key, then MERGEs into the Silver table.

# COMMAND ----------

def new_bronze_rows(source, target_table, json_schema):
    watermark = spark.table(target_table).agg(F.max("_ingested_at")).first()[0]
    df = spark.table(BRONZE_TABLE).filter((F.col("source") == source) & (F.col("http_status") == 200))
    if watermark is not None:
        df = df.filter(F.col("ingested_at") > F.lit(watermark))
    print(f"{target_table}: watermark = {watermark}")
    return df.withColumn("j", F.from_json("payload", json_schema))


def upsert(df, target_table, keys):
    latest_first = Window.partitionBy(*keys).orderBy(F.col("_ingested_at").desc())
    df = (df.filter(" AND ".join(f"{k} IS NOT NULL" for k in keys))           # basic data-quality rule
            .withColumn("_rn", F.row_number().over(latest_first))
            .filter("_rn = 1").drop("_rn"))
    n = df.count()
    if n == 0:
        print(f"{target_table}: nothing new")
        return
    view = "updates_" + target_table.split(".")[-1]
    df.createOrReplaceTempView(view)
    on = " AND ".join(f"t.{k} = s.{k}" for k in keys)
    spark.sql(f"""
        MERGE INTO {target_table} t USING {view} s ON {on}
        WHEN MATCHED AND s._ingested_at >= t._ingested_at THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)
    print(f"{target_table}: merged {n} rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Current weather
# MAGIC One reading per locality per API call: the `current` block of the forecast response.

# COMMAND ----------

target = f"{SILVER}.weather_current"
raw = new_bronze_rows("forecast", target, FORECAST_SCHEMA)

weather_current = raw.select(
    "location_id",
    F.to_timestamp("j.current.time", TIME_FORMAT).alias("observed_at"),
    F.col("j.current.temperature_2m").alias("temperature_c"),
    F.col("j.current.apparent_temperature").alias("feels_like_c"),
    F.col("j.current.relative_humidity_2m").alias("humidity_pct"),
    F.col("j.current.precipitation").alias("precipitation_mm"),
    F.col("j.current.rain").alias("rain_mm"),
    F.col("j.current.weather_code").alias("weather_code"),
    F.col("j.current.cloud_cover").alias("cloud_cover_pct"),
    F.col("j.current.wind_speed_10m").alias("wind_speed_kmh"),
    F.col("j.current.wind_direction_10m").alias("wind_direction_deg"),
    F.col("j.current.surface_pressure").alias("pressure_hpa"),
    (F.col("j.current.is_day") == 1).alias("is_day"),
    F.col("ingested_at").alias("_ingested_at"),
)
upsert(weather_current, target, ["location_id", "observed_at"])

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Hourly weather
# MAGIC The API returns hourly data as parallel arrays (`time[]`, `temperature_2m[]`, …).
# MAGIC `posexplode` turns the `time` array into one row per hour together with its position, which we use to pick the matching value from every other array.

# COMMAND ----------

target = f"{SILVER}.weather_hourly"
raw = new_bronze_rows("forecast", target, FORECAST_SCHEMA)

exploded = raw.select("location_id", "ingested_at", "j", F.posexplode("j.hourly.time").alias("pos", "time_str"))
at = lambda field: F.expr(f"j.hourly.{field}[pos]")

weather_hourly = exploded.select(
    "location_id",
    F.to_timestamp("time_str", TIME_FORMAT).alias("forecast_time"),
    at("temperature_2m").alias("temperature_c"),
    at("apparent_temperature").alias("feels_like_c"),
    at("relative_humidity_2m").alias("humidity_pct"),
    at("precipitation_probability").alias("precipitation_probability_pct"),
    at("precipitation").alias("precipitation_mm"),
    at("weather_code").alias("weather_code"),
    at("wind_speed_10m").alias("wind_speed_kmh"),
    at("uv_index").alias("uv_index"),
    F.col("ingested_at").alias("_ingested_at"),
)
upsert(weather_hourly, target, ["location_id", "forecast_time"])

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Air quality: current and hourly

# COMMAND ----------

target = f"{SILVER}.air_quality_current"
raw = new_bronze_rows("air_quality", target, AIR_QUALITY_SCHEMA)

aq_current = raw.select(
    "location_id",
    F.to_timestamp("j.current.time", TIME_FORMAT).alias("observed_at"),
    F.col("j.current.us_aqi").alias("us_aqi"),
    F.col("j.current.pm10").alias("pm10"),
    F.col("j.current.pm2_5").alias("pm2_5"),
    F.col("j.current.carbon_monoxide").alias("carbon_monoxide"),
    F.col("j.current.nitrogen_dioxide").alias("nitrogen_dioxide"),
    F.col("j.current.ozone").alias("ozone"),
    F.col("ingested_at").alias("_ingested_at"),
)
upsert(aq_current, target, ["location_id", "observed_at"])

# COMMAND ----------

target = f"{SILVER}.air_quality_hourly"
raw = new_bronze_rows("air_quality", target, AIR_QUALITY_SCHEMA)

exploded = raw.select("location_id", "ingested_at", "j", F.posexplode("j.hourly.time").alias("pos", "time_str"))
aq_hourly = exploded.select(
    "location_id",
    F.to_timestamp("time_str", TIME_FORMAT).alias("forecast_time"),
    at("us_aqi").alias("us_aqi"),
    at("pm10").alias("pm10"),
    at("pm2_5").alias("pm2_5"),
    F.col("ingested_at").alias("_ingested_at"),
)
upsert(aq_hourly, target, ["location_id", "forecast_time"])

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. Data-quality check
# MAGIC Row counts, time coverage, and a sanity check on temperature (Bangalore is normally between about 10 °C and 40 °C).

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 'weather_current' AS table_name, count(*) AS rows, count(DISTINCT location_id) AS locations,
# MAGIC        min(observed_at) AS from_time, max(observed_at) AS to_time,
# MAGIC        sum(CASE WHEN temperature_c NOT BETWEEN 0 AND 50 THEN 1 ELSE 0 END) AS suspicious_temps
# MAGIC FROM weather_project.silver.weather_current
# MAGIC UNION ALL
# MAGIC SELECT 'weather_hourly', count(*), count(DISTINCT location_id), min(forecast_time), max(forecast_time),
# MAGIC        sum(CASE WHEN temperature_c NOT BETWEEN 0 AND 50 THEN 1 ELSE 0 END)
# MAGIC FROM weather_project.silver.weather_hourly
# MAGIC UNION ALL
# MAGIC SELECT 'air_quality_current', count(*), count(DISTINCT location_id), min(observed_at), max(observed_at), NULL
# MAGIC FROM weather_project.silver.air_quality_current
# MAGIC UNION ALL
# MAGIC SELECT 'air_quality_hourly', count(*), count(DISTINCT location_id), min(forecast_time), max(forecast_time), NULL
# MAGIC FROM weather_project.silver.air_quality_hourly
