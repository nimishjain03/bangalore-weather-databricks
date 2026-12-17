# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Gold: dashboard-ready tables
# MAGIC
# MAGIC **Goal:** build small, ready-to-chart tables so the dashboard queries stay simple and fast.
# MAGIC
# MAGIC | Gold table | Used for |
# MAGIC |---|---|
# MAGIC | `latest_conditions` | KPI tiles and the map: the newest reading per locality, with weather description and AQI category |
# MAGIC | `live_observations` | "Live" line chart: every 15-minute reading over the last 24 hours |
# MAGIC | `hourly_weather` | Hourly trend: last 7 days of actuals plus the 2-day forecast, weather and air quality together |
# MAGIC | `daily_summary` | Daily min/max temperature, rainfall, humidity, wind, UV and AQI per locality |
# MAGIC
# MAGIC Gold tables are small, so each run simply **rebuilds** them (`CREATE OR REPLACE`), which is simple and always consistent with Silver.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Bangalore local time for "today", "last 24 hours", etc.
# MAGIC SET TIME ZONE 'Asia/Kolkata';
# MAGIC USE CATALOG weather_project;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Latest conditions per locality
# MAGIC AQI categories follow the US EPA scale: Good (0–50), Moderate (51–100), Unhealthy for Sensitive Groups (101–150),
# MAGIC Unhealthy (151–200), Very Unhealthy (201–300), Hazardous (300+).

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE gold.latest_conditions
# MAGIC COMMENT 'Newest weather and air-quality reading per Bangalore locality'
# MAGIC AS
# MAGIC WITH cur AS (
# MAGIC   SELECT *, row_number() OVER (PARTITION BY location_id ORDER BY observed_at DESC) AS rn
# MAGIC   FROM silver.weather_current
# MAGIC ),
# MAGIC aq AS (
# MAGIC   SELECT *, row_number() OVER (PARTITION BY location_id ORDER BY observed_at DESC) AS rn
# MAGIC   FROM silver.air_quality_current
# MAGIC )
# MAGIC SELECT
# MAGIC   l.location_id, l.location_name, l.area, l.latitude, l.longitude,
# MAGIC   c.observed_at,
# MAGIC   c.temperature_c, c.feels_like_c, c.humidity_pct, c.precipitation_mm, c.rain_mm,
# MAGIC   c.cloud_cover_pct, c.wind_speed_kmh, c.wind_direction_deg, c.pressure_hpa, c.is_day,
# MAGIC   c.weather_code, w.description AS weather_description, w.category AS weather_category,
# MAGIC   a.us_aqi, a.pm2_5, a.pm10, a.nitrogen_dioxide, a.ozone,
# MAGIC   CASE
# MAGIC     WHEN a.us_aqi IS NULL THEN 'Unknown'
# MAGIC     WHEN a.us_aqi <= 50  THEN 'Good'
# MAGIC     WHEN a.us_aqi <= 100 THEN 'Moderate'
# MAGIC     WHEN a.us_aqi <= 150 THEN 'Unhealthy for Sensitive Groups'
# MAGIC     WHEN a.us_aqi <= 200 THEN 'Unhealthy'
# MAGIC     WHEN a.us_aqi <= 300 THEN 'Very Unhealthy'
# MAGIC     ELSE 'Hazardous'
# MAGIC   END AS aqi_category,
# MAGIC   current_timestamp() AS refreshed_at
# MAGIC FROM silver.dim_locations l
# MAGIC LEFT JOIN cur c ON c.location_id = l.location_id AND c.rn = 1
# MAGIC LEFT JOIN aq  a ON a.location_id = l.location_id AND a.rn = 1
# MAGIC LEFT JOIN silver.dim_weather_codes w ON w.weather_code = c.weather_code
# MAGIC WHERE l.is_active;
# MAGIC
# MAGIC SELECT location_name, observed_at, temperature_c, feels_like_c, humidity_pct, weather_description, us_aqi, aqi_category
# MAGIC FROM gold.latest_conditions ORDER BY location_name;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Live observations (last 24 hours)

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE gold.live_observations
# MAGIC COMMENT '15-minute weather readings per locality over the last 24 hours'
# MAGIC AS
# MAGIC SELECT
# MAGIC   l.location_name, l.area, c.location_id, c.observed_at,
# MAGIC   c.temperature_c, c.feels_like_c, c.humidity_pct, c.precipitation_mm,
# MAGIC   c.wind_speed_kmh, c.cloud_cover_pct, w.description AS weather_description
# MAGIC FROM silver.weather_current c
# MAGIC JOIN silver.dim_locations l ON l.location_id = c.location_id
# MAGIC LEFT JOIN silver.dim_weather_codes w ON w.weather_code = c.weather_code
# MAGIC WHERE c.observed_at >= current_timestamp() - INTERVAL 24 HOURS;
# MAGIC
# MAGIC SELECT count(*) AS readings, min(observed_at) AS first_reading, max(observed_at) AS last_reading
# MAGIC FROM gold.live_observations;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Hourly weather + air quality (past 7 days and forecast)
# MAGIC `is_forecast` separates hours that have already happened from forecast hours, so the dashboard can style them differently.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE gold.hourly_weather
# MAGIC COMMENT 'Hourly weather and air quality per locality: last 7 days plus forecast'
# MAGIC AS
# MAGIC SELECT
# MAGIC   l.location_name, l.area, h.location_id,
# MAGIC   h.forecast_time AS hour,
# MAGIC   to_date(h.forecast_time) AS date,
# MAGIC   h.temperature_c, h.feels_like_c, h.humidity_pct,
# MAGIC   h.precipitation_probability_pct, h.precipitation_mm,
# MAGIC   h.weather_code, w.description AS weather_description, w.category AS weather_category,
# MAGIC   h.wind_speed_kmh, h.uv_index,
# MAGIC   a.us_aqi, a.pm2_5, a.pm10,
# MAGIC   h.forecast_time > current_timestamp() AS is_forecast
# MAGIC FROM silver.weather_hourly h
# MAGIC JOIN silver.dim_locations l ON l.location_id = h.location_id
# MAGIC LEFT JOIN silver.air_quality_hourly a
# MAGIC   ON a.location_id = h.location_id AND a.forecast_time = h.forecast_time
# MAGIC LEFT JOIN silver.dim_weather_codes w ON w.weather_code = h.weather_code
# MAGIC WHERE h.forecast_time >= current_timestamp() - INTERVAL 7 DAYS;
# MAGIC
# MAGIC SELECT is_forecast, count(*) AS hours, min(hour) AS from_hour, max(hour) AS to_hour
# MAGIC FROM gold.hourly_weather GROUP BY is_forecast;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Daily summary
# MAGIC `day_type` marks each day as past, today, or forecast. The most frequent hourly description becomes the day's description.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE gold.daily_summary
# MAGIC COMMENT 'Daily weather and air-quality summary per locality'
# MAGIC AS
# MAGIC SELECT
# MAGIC   location_id, location_name, area, date,
# MAGIC   CASE WHEN date < current_date() THEN 'past'
# MAGIC        WHEN date = current_date() THEN 'today'
# MAGIC        ELSE 'forecast' END AS day_type,
# MAGIC   round(min(temperature_c), 1)          AS min_temp_c,
# MAGIC   round(max(temperature_c), 1)          AS max_temp_c,
# MAGIC   round(avg(temperature_c), 1)          AS avg_temp_c,
# MAGIC   round(sum(precipitation_mm), 1)       AS total_precipitation_mm,
# MAGIC   max(precipitation_probability_pct)    AS max_rain_chance_pct,
# MAGIC   round(avg(humidity_pct), 0)           AS avg_humidity_pct,
# MAGIC   round(max(wind_speed_kmh), 1)         AS max_wind_kmh,
# MAGIC   round(max(uv_index), 1)               AS max_uv_index,
# MAGIC   round(avg(pm2_5), 1)                  AS avg_pm2_5,
# MAGIC   max(us_aqi)                           AS max_us_aqi,
# MAGIC   mode(weather_description)             AS weather_description
# MAGIC FROM gold.hourly_weather
# MAGIC GROUP BY location_id, location_name, area, date;
# MAGIC
# MAGIC SELECT * FROM gold.daily_summary ORDER BY date, location_name;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Done
# MAGIC The gold tables are ready. The next step is to build the **AI/BI dashboard** on top of them and schedule
# MAGIC 01 → 02 → 03 as a job that runs every 15 minutes.
