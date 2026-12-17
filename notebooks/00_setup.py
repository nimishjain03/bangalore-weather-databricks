# Databricks notebook source
# MAGIC %md
# MAGIC # 00 · Setup: Bangalore Live Weather Dashboard
# MAGIC
# MAGIC This project builds a **live, interactive weather dashboard for Bangalore** on Databricks, using the
# MAGIC **medallion architecture** (Bronze → Silver → Gold).
# MAGIC
# MAGIC ```
# MAGIC  Open-Meteo APIs ──►  BRONZE  ──►  SILVER  ──►  GOLD  ──►  AI/BI Dashboard
# MAGIC  (weather + air      raw JSON      cleaned,     dashboard-
# MAGIC   quality, free)     as received   typed,       ready tables
# MAGIC                                    deduplicated
# MAGIC ```
# MAGIC
# MAGIC | Notebook | What it does |
# MAGIC |---|---|
# MAGIC | **00_setup** (this one) | Creates the catalog, the three schemas and the reference tables. Run once (safe to re-run). |
# MAGIC | **01_bronze** | Calls the weather and air-quality APIs for every locality and stores the raw responses. |
# MAGIC | **02_silver** | Parses the raw JSON into clean, typed tables and removes duplicates. |
# MAGIC | **03_gold** | Builds the tables the dashboard reads: latest conditions, hourly trend, daily summary. |
# MAGIC
# MAGIC ## Project log: steps completed so far
# MAGIC
# MAGIC **Step 1: Connect to the workspace**
# MAGIC - Installed the Databricks CLI and authenticated with a personal access token
# MAGIC   (Settings → Developer → Access tokens).
# MAGIC - Found a **Serverless Starter Warehouse** for SQL; notebooks run on **serverless compute**.
# MAGIC
# MAGIC **Step 2: Create the catalog `weather_project`**
# MAGIC - This workspace uses *Default Storage*, so the catalog was created with SQL
# MAGIC   (`CREATE CATALOG`) rather than the CLI's `catalogs create` command, which asks for a storage location.
# MAGIC
# MAGIC **Step 3: This notebook**: schemas `bronze`, `silver`, `gold` and the reference tables.
# MAGIC
# MAGIC **Step 4: Medallion notebooks**: `01_bronze`, `02_silver`, `03_gold`, tested end to end with real data.
# MAGIC
# MAGIC **Step 5: Schedule**: Lakeflow Job **`bangalore_weather_pipeline`** (Jobs & Pipelines in the sidebar)
# MAGIC - Tasks: `bronze` → `silver` → `gold` on serverless compute (this setup notebook is not part of the job).
# MAGIC - Schedule: every 15 minutes (`0 0/15 * * * ?`, Asia/Kolkata), one run at a time, 20-minute timeout.
# MAGIC - Bronze retries twice if the weather API has a temporary problem; failures send an email alert.
# MAGIC - To stop it: open the job and click **Pause** on the schedule.
# MAGIC
# MAGIC **Step 6: Dashboard**: AI/BI dashboard **Bangalore Live Weather** (in this folder), built on the `gold` tables
# MAGIC - KPI tiles (temperature, feels like, humidity, AQI), locality map, "right now" table, hourly temperature + forecast,
# MAGIC   live 24-hour readings, hourly air quality, daily low/high, and a daily summary table.
# MAGIC - A **Locality** filter applies to every widget. All times are shown in IST.
# MAGIC - The dashboard queries the gold tables when opened, so it shows the latest 15-minute refresh.
# MAGIC
# MAGIC **Step 7: More localities**: expanded from 6 to 16 localities across Central, North, South, East and West Bangalore.
# MAGIC Trend charts on the dashboard now show one line per area; the map, tables and filter still show every locality.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Configuration
# MAGIC All notebooks use the same catalog name. Change it here (and in the other notebooks) if you rename the project.

# COMMAND ----------

CATALOG = "weather_project"

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Catalog and schemas
# MAGIC One schema per medallion layer. `IF NOT EXISTS` makes this cell safe to run again.

# COMMAND ----------

spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOG} COMMENT 'Live Bangalore weather dashboard project'")

schemas = {
    "bronze": "Raw API responses, stored exactly as received",
    "silver": "Cleaned, typed and deduplicated weather data, plus reference tables",
    "gold":   "Dashboard-ready aggregated tables",
}
for name, comment in schemas.items():
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{name} COMMENT '{comment}'")

display(spark.sql(f"SHOW SCHEMAS IN {CATALOG}"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Reference table: Bangalore localities
# MAGIC The bronze notebook fetches weather for every **active** row in this table.
# MAGIC To track a new area, add a row (name + latitude/longitude) and re-run this cell. No other code changes are needed.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE weather_project.silver.dim_locations (
# MAGIC   location_id   STRING  COMMENT 'Short stable key',
# MAGIC   location_name STRING  COMMENT 'Display name',
# MAGIC   area          STRING  COMMENT 'Part of the city',
# MAGIC   latitude      DOUBLE,
# MAGIC   longitude     DOUBLE,
# MAGIC   is_active     BOOLEAN COMMENT 'Only active locations are fetched'
# MAGIC ) COMMENT 'Bangalore localities tracked by the weather pipeline';
# MAGIC
# MAGIC INSERT INTO weather_project.silver.dim_locations VALUES
# MAGIC   -- Central
# MAGIC   ('mg_road',           'MG Road (Central)',     'Central', 12.9756, 77.6067, true),
# MAGIC   -- East
# MAGIC   ('whitefield',        'Whitefield',            'East',    12.9698, 77.7500, true),
# MAGIC   ('indiranagar',       'Indiranagar',           'East',    12.9784, 77.6408, true),
# MAGIC   ('marathahalli',      'Marathahalli',          'East',    12.9569, 77.7011, true),
# MAGIC   ('kr_puram',          'KR Puram',              'East',    13.0076, 77.6950, true),
# MAGIC   -- South
# MAGIC   ('koramangala',       'Koramangala',           'South',   12.9352, 77.6245, true),
# MAGIC   ('electronic_city',   'Electronic City',       'South',   12.8452, 77.6602, true),
# MAGIC   ('jayanagar',         'Jayanagar',             'South',   12.9250, 77.5938, true),
# MAGIC   ('hsr_layout',        'HSR Layout',            'South',   12.9116, 77.6474, true),
# MAGIC   ('bannerghatta_road', 'Bannerghatta Road',     'South',   12.8890, 77.5970, true),
# MAGIC   -- North
# MAGIC   ('hebbal',            'Hebbal',                'North',   13.0358, 77.5970, true),
# MAGIC   ('yelahanka',         'Yelahanka',             'North',   13.1007, 77.5963, true),
# MAGIC   ('airport',           'Airport (Devanahalli)', 'North',   13.1989, 77.7068, true),
# MAGIC   -- West
# MAGIC   ('rajajinagar',       'Rajajinagar',           'West',    12.9910, 77.5550, true),
# MAGIC   ('malleshwaram',      'Malleshwaram',          'West',    13.0035, 77.5710, true),
# MAGIC   ('kengeri',           'Kengeri',               'West',    12.9077, 77.4826, true);
# MAGIC
# MAGIC SELECT * FROM weather_project.silver.dim_locations;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Reference table: weather codes
# MAGIC The API reports the sky condition as a numeric **WMO weather code**. This table turns codes into readable text for the dashboard.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE weather_project.silver.dim_weather_codes (
# MAGIC   weather_code INT,
# MAGIC   description  STRING,
# MAGIC   category     STRING
# MAGIC ) COMMENT 'WMO weather interpretation codes used by Open-Meteo';
# MAGIC
# MAGIC INSERT INTO weather_project.silver.dim_weather_codes VALUES
# MAGIC   (0,  'Clear sky',                      'Clear'),
# MAGIC   (1,  'Mainly clear',                   'Clear'),
# MAGIC   (2,  'Partly cloudy',                  'Cloudy'),
# MAGIC   (3,  'Overcast',                       'Cloudy'),
# MAGIC   (45, 'Fog',                            'Fog'),
# MAGIC   (48, 'Depositing rime fog',            'Fog'),
# MAGIC   (51, 'Light drizzle',                  'Drizzle'),
# MAGIC   (53, 'Moderate drizzle',               'Drizzle'),
# MAGIC   (55, 'Dense drizzle',                  'Drizzle'),
# MAGIC   (56, 'Light freezing drizzle',         'Drizzle'),
# MAGIC   (57, 'Dense freezing drizzle',         'Drizzle'),
# MAGIC   (61, 'Slight rain',                    'Rain'),
# MAGIC   (63, 'Moderate rain',                  'Rain'),
# MAGIC   (65, 'Heavy rain',                     'Rain'),
# MAGIC   (66, 'Light freezing rain',            'Rain'),
# MAGIC   (67, 'Heavy freezing rain',            'Rain'),
# MAGIC   (71, 'Slight snowfall',                'Snow'),
# MAGIC   (73, 'Moderate snowfall',              'Snow'),
# MAGIC   (75, 'Heavy snowfall',                 'Snow'),
# MAGIC   (77, 'Snow grains',                    'Snow'),
# MAGIC   (80, 'Slight rain showers',            'Rain'),
# MAGIC   (81, 'Moderate rain showers',          'Rain'),
# MAGIC   (82, 'Violent rain showers',           'Rain'),
# MAGIC   (85, 'Slight snow showers',            'Snow'),
# MAGIC   (86, 'Heavy snow showers',             'Snow'),
# MAGIC   (95, 'Thunderstorm',                   'Thunderstorm'),
# MAGIC   (96, 'Thunderstorm with slight hail',  'Thunderstorm'),
# MAGIC   (99, 'Thunderstorm with heavy hail',   'Thunderstorm');
# MAGIC
# MAGIC SELECT count(*) AS weather_codes FROM weather_project.silver.dim_weather_codes;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Done
# MAGIC Next, run **01_bronze** to fetch the first batch of weather data.
