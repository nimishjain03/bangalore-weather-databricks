# Bangalore Live Weather on Databricks

A live, interactive weather and air-quality dashboard for **16 Bangalore localities**, built on Databricks
with the **medallion architecture** (Bronze → Silver → Gold) and refreshed every 15 minutes.

```
Open-Meteo APIs ──► BRONZE ──────────► SILVER ─────────────► GOLD ─────────────► AI/BI dashboard
(weather + air      raw JSON, exactly   cleaned, typed,       dashboard-ready
 quality, free,     as received,        deduplicated          tables
 no API key)        append-only         (incremental MERGE)
```

> **Also in this repo:** [`interview-prep/`](interview-prep/README.md): study guide, interview Q&A and a runnable
> lab (MinIO + Iceberg + Spark + Airflow + tokenization) for a Hadoop-to-open-lakehouse migration role.

## What's in this repository

| Path | What it is |
|---|---|
| `notebooks/00_setup.py` | Creates the catalog, the `bronze` / `silver` / `gold` schemas and the reference tables (localities, weather codes). Also holds the step-by-step project log. Run once; safe to re-run. |
| `notebooks/01_bronze.py` | Calls the Open-Meteo forecast and air-quality APIs for every active locality and appends the raw responses to `bronze.weather_raw`. |
| `notebooks/02_silver.py` | Parses the raw JSON into `weather_current`, `weather_hourly`, `air_quality_current` and `air_quality_hourly`. Processes only new data and never creates duplicates. |
| `notebooks/03_gold.py` | Builds `latest_conditions`, `live_observations`, `hourly_weather` and `daily_summary` for the dashboard. |
| `jobs/bangalore_weather_pipeline.json` | Lakeflow Job definition: bronze → silver → gold every 15 minutes (IST) on serverless compute. |
| `dashboard/build_dashboard.py` | Python script that generates the AI/BI dashboard definition. |
| `dashboard/bangalore_weather_dashboard.json` | The generated dashboard definition. |

The notebooks are in Databricks **source format** (`.py` files with `# COMMAND ----------` cell separators), so they
open as normal notebooks when imported into a workspace.

## Data

- **Source:** [Open-Meteo](https://open-meteo.com/) Forecast API and Air Quality API (free, no API key).
- **Localities (16, in 5 areas):**
  - **Central:** MG Road
  - **East:** Whitefield, Indiranagar, Marathahalli, KR Puram
  - **South:** Koramangala, Electronic City, Jayanagar, HSR Layout, Bannerghatta Road
  - **North:** Hebbal, Yelahanka, Airport (Devanahalli)
  - **West:** Rajajinagar, Malleshwaram, Kengeri
- **Adding a locality:** add a row to `silver.dim_locations` in `00_setup` and re-run that notebook. The pipeline picks it up on its next run with no other changes.
- **Time zone:** the APIs return Bangalore local time; notebooks and dashboard work in IST (`Asia/Kolkata`).

## Dashboard

A single page with Area and Locality filters that apply to every widget:

- KPI tiles: temperature, feels like, humidity, US AQI
- Map of localities coloured by current temperature, and a "right now" table
- Hourly temperature by area (actuals plus a 2-day forecast) and current temperature ranked by locality
- Live 15-minute readings for the last 24 hours, and hourly air quality (AQI, PM2.5)
- Daily low/high temperatures and a daily summary table (rain chance, UV, AQI)

## Set it up in your own workspace

Requirements: a Databricks workspace with Unity Catalog and serverless compute (the free edition works),
outbound internet access from serverless compute to `api.open-meteo.com` and `air-quality-api.open-meteo.com`,
and the [Databricks CLI](https://docs.databricks.com/dev-tools/cli/install.html) authenticated to that workspace.

1. **Create the catalog.** If your workspace uses Default Storage, `databricks catalogs create` asks for a storage
   location, so run this SQL on a SQL warehouse instead:
   ```sql
   CREATE CATALOG IF NOT EXISTS weather_project;
   ```
2. **Import the notebooks** into a workspace folder:
   ```bash
   DIR=/Users/<your-email>/bangalore_weather
   databricks workspace mkdirs "$DIR"
   for n in 00_setup 01_bronze 02_silver 03_gold; do
     databricks workspace import "$DIR/$n" --file notebooks/$n.py --format SOURCE --language PYTHON --overwrite
   done
   ```
3. **Run** `00_setup`, then `01_bronze`, `02_silver` and `03_gold` once, in that order.
4. **Schedule the pipeline:** replace `<your-email>` in `jobs/bangalore_weather_pipeline.json`, then:
   ```bash
   databricks jobs create --json @jobs/bangalore_weather_pipeline.json
   ```
5. **Create the dashboard** (replace `<warehouse-id>` with your SQL warehouse ID from `databricks warehouses list`):
   ```bash
   python3 dashboard/build_dashboard.py
   databricks lakeview create --display-name "Bangalore Live Weather" \
     --warehouse-id <warehouse-id> --dataset-catalog weather_project --dataset-schema gold \
     --serialized-dashboard "$(cat dashboard/bangalore_weather_dashboard.json)" \
     --json '{"parent_path": "/Workspace/Users/<your-email>/bangalore_weather"}'
   databricks lakeview publish <dashboard-id> --warehouse-id <warehouse-id>
   ```

## Operating notes

- The job runs about 96 times a day. On the free edition, change the schedule to every 30 or 60 minutes if you get close to the daily compute limit.
- To stop the pipeline, open the job in **Jobs & Pipelines** and pause its schedule.
- `bronze.weather_raw` keeps every API response (about 3,000 rows a day at 16 localities); add a retention step if it grows larger than you need.
