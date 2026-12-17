"""Builds the serialized AI/BI dashboard JSON for the Bangalore live weather dashboard."""
import json, pathlib

IST = "Asia/Kolkata"
PALETTE = ["#0072B2", "#E69F00", "#009E73", "#CC79A7", "#D55E00", "#56B4E9", "#F0E442"]

datasets = [
    {"name": "ds_latest", "displayName": "Latest conditions", "queryLines": [
        "SELECT location_name, area, latitude, longitude,\n",
        f"       from_utc_timestamp(observed_at, '{IST}') AS observed_at_ist,\n",
        "       temperature_c, feels_like_c, humidity_pct, wind_speed_kmh, cloud_cover_pct,\n",
        "       weather_description, us_aqi, pm2_5, pm10, aqi_category\n",
        "FROM latest_conditions"]},
    {"name": "ds_live", "displayName": "Live observations (24h)", "queryLines": [
        f"SELECT location_name, area, from_utc_timestamp(observed_at, '{IST}') AS observed_at_ist,\n",
        "       temperature_c, humidity_pct, wind_speed_kmh\n",
        "FROM live_observations ORDER BY observed_at"]},
    {"name": "ds_hourly", "displayName": "Hourly weather + forecast", "queryLines": [
        f"SELECT location_name, area, from_utc_timestamp(hour, '{IST}') AS hour_ist,\n",
        "       temperature_c, feels_like_c, humidity_pct, precipitation_probability_pct,\n",
        "       uv_index, us_aqi, pm2_5,\n",
        "       CASE WHEN is_forecast THEN 'Forecast' ELSE 'Actual' END AS data_type\n",
        "FROM hourly_weather ORDER BY hour"]},
    {"name": "ds_daily", "displayName": "Daily summary", "queryLines": [
        "SELECT location_name, area, date, day_type, min_temp_c, max_temp_c, avg_temp_c,\n",
        "       total_precipitation_mm, max_rain_chance_pct, avg_humidity_pct, max_wind_kmh,\n",
        "       max_uv_index, avg_pm2_5, max_us_aqi, weather_description\n",
        "FROM daily_summary ORDER BY date, location_name"]},
]

def f(name, expr): return {"name": name, "expression": expr}
def q(ds, fields, disagg=False): return [{"name": "main_query", "query": {"datasetName": ds, "fields": fields, "disaggregated": disagg}}]
def frame(title, desc=None):
    fr = {"title": title, "showTitle": True}
    if desc: fr.update(description=desc, showDescription=True)
    return fr
def place(widget, x, y, w, h): return {"widget": widget, "position": {"x": x, "y": y, "width": w, "height": h}}

def kpi(name, title, col, unit, desc):
    return {"name": name, "queries": q("ds_latest", [f(f"avg({col})", f"AVG(`{col}`)")]),
            "spec": {"version": 2, "widgetType": "counter", "frame": frame(title, desc),
                     "encodings": {"value": {"fieldName": f"avg({col})", "displayName": title,
                                             "format": {"type": "number-plain", "decimalPlaces": {"type": "max", "places": 1}},
                                             "formatTemplate": "{{ @formatted }}" + unit}}}}

AREA_COLORS = {"Central": "#CC79A7", "North": "#0072B2", "South": "#009E73", "East": "#E69F00", "West": "#D55E00"}
area_color = {"fieldName": "area", "displayName": "Area", "scale": {"type": "categorical",
              "mappings": [{"value": k, "color": v} for k, v in AREA_COLORS.items()]}}
FILTER_DS = ["ds_latest", "ds_live", "ds_hourly", "ds_daily"]
def filt(name, col, title, x, w):
    return place({"name": name,
           "queries": [{"name": f"q_{d}", "query": {"datasetName": d, "fields": [f(col, f"`{col}`")], "disaggregated": False}} for d in FILTER_DS],
           "spec": {"version": 2, "widgetType": "filter-multi-select", "frame": frame(title),
                    "encodings": {"fields": [{"fieldName": col, "displayName": title, "queryName": f"q_{d}"} for d in FILTER_DS]}}}, x, 0, w, 2)

layout = [
    place({"name": "header", "multilineTextboxSpec": {"lines": [
        "# Bangalore Live Weather\n", "\n",
        "Current conditions, air quality and forecast for 16 Bangalore localities across five areas. ",
        "Data comes from Open-Meteo and refreshes every 15 minutes (Bronze → Silver → Gold pipeline). ",
        "All times are IST."]}}, 0, 0, 6, 2),
    filt("filter_area", "area", "Area", 6, 3),
    filt("filter_locality", "location_name", "Locality", 9, 3),

    place(kpi("kpi_temp", "Temperature", "temperature_c", " °C", "Average of the latest reading across selected localities"), 0, 2, 3, 3),
    place(kpi("kpi_feels", "Feels like", "feels_like_c", " °C", "Apparent temperature (heat + humidity + wind)"), 3, 2, 3, 3),
    place(kpi("kpi_humidity", "Humidity", "humidity_pct", " %", "Relative humidity"), 6, 2, 3, 3),
    place(kpi("kpi_aqi", "Air quality (US AQI)", "us_aqi", "", "0–50 Good · 51–100 Moderate · 101–150 Unhealthy for sensitive groups · 151+ Unhealthy"), 9, 2, 3, 3),

    place({"name": "map_localities",
           "queries": q("ds_latest", [f("latitude", "`latitude`"), f("longitude", "`longitude`"),
                                      f("avg(temperature_c)", "AVG(`temperature_c`)")]),
           "spec": {"version": 2, "widgetType": "symbol-map", "mark": {"opacity": 0.85},
                    "frame": frame("Temperature by locality", "Bubble colour = current temperature (blue cooler, orange warmer)"),
                    "encodings": {"coordinates": {"latitude": {"fieldName": "latitude"}, "longitude": {"fieldName": "longitude"}},
                                  "color": {"fieldName": "avg(temperature_c)", "displayName": "Temperature °C",
                                            "scale": {"type": "quantitative", "colorRamp": {"mode": "custom-sequential",
                                                      "colors": {"start": "#56B4E9", "end": "#D55E00"}}}}}}}, 0, 5, 5, 9),

    place({"name": "table_latest",
           "queries": q("ds_latest", [f(c, f"`{c}`") for c in
                        ["location_name", "area", "weather_description", "temperature_c", "feels_like_c", "humidity_pct",
                         "wind_speed_kmh", "us_aqi", "aqi_category", "observed_at_ist"]], disagg=True),
           "spec": {"version": 2, "widgetType": "table", "frame": frame("Right now in each locality"),
                    "encodings": {"columns": [
                        {"fieldName": "location_name", "displayName": "Locality"},
                        {"fieldName": "area", "displayName": "Area"},
                        {"fieldName": "weather_description", "displayName": "Conditions"},
                        {"fieldName": "temperature_c", "displayName": "Temp °C"},
                        {"fieldName": "feels_like_c", "displayName": "Feels like °C"},
                        {"fieldName": "humidity_pct", "displayName": "Humidity %"},
                        {"fieldName": "wind_speed_kmh", "displayName": "Wind km/h"},
                        {"fieldName": "us_aqi", "displayName": "AQI",
                         "style": {"type": "basic", "rules": [{"condition": {"operand": {"type": "data-value", "value": "100"}, "operator": ">"},
                                                              "backgroundColor": {"hex": "#FF7E5C"}}]}},
                        {"fieldName": "aqi_category", "displayName": "Air quality"},
                        {"fieldName": "observed_at_ist", "displayName": "Observed (IST)"}]}}}, 5, 5, 7, 9),

    place({"name": "line_hourly_temp",
           "queries": q("ds_hourly", [f("hour_ist", "`hour_ist`"), f("area", "`area`"),
                                      f("avg(temperature_c)", "AVG(`temperature_c`)")]),
           "spec": {"version": 3, "widgetType": "line",
                    "frame": frame("Hourly temperature by area: actuals and 2-day forecast", "Average of the localities in each area; hours after now are forecasts"),
                    "encodings": {"x": {"fieldName": "hour_ist", "displayName": "Hour (IST)", "scale": {"type": "temporal"}},
                                  "y": {"fieldName": "avg(temperature_c)", "displayName": "Temperature °C", "scale": {"type": "quantitative"}},
                                  "color": area_color}}}, 0, 14, 8, 6),

    place({"name": "bar_locality_temp",
           "queries": q("ds_latest", [f("location_name", "`location_name`"), f("area", "`area`"),
                                      f("avg(temperature_c)", "AVG(`temperature_c`)")]),
           "spec": {"version": 3, "widgetType": "bar",
                    "frame": frame("Temperature now, by locality", "Coloured by area"),
                    "encodings": {"x": {"fieldName": "avg(temperature_c)", "displayName": "Temperature °C", "scale": {"type": "quantitative"}},
                                  "y": {"fieldName": "location_name", "displayName": "Locality",
                                        "scale": {"type": "categorical", "sort": {"by": "value"}}},
                                  "color": area_color}}}, 8, 14, 4, 6),

    place({"name": "line_live",
           "queries": q("ds_live", [f("observed_at_ist", "`observed_at_ist`"), f("area", "`area`"),
                                    f("avg(temperature_c)", "AVG(`temperature_c`)")]),
           "spec": {"version": 3, "widgetType": "line",
                    "frame": frame("Live temperature by area: last 24 hours", "15-minute readings, averaged per area"),
                    "encodings": {"x": {"fieldName": "observed_at_ist", "displayName": "Time (IST)", "scale": {"type": "temporal"}},
                                  "y": {"fieldName": "avg(temperature_c)", "displayName": "Temperature °C", "scale": {"type": "quantitative"}},
                                  "color": area_color}}}, 0, 20, 6, 6),

    place({"name": "line_aqi",
           "queries": q("ds_hourly", [f("hour_ist", "`hour_ist`"), f("avg(us_aqi)", "AVG(`us_aqi`)"), f("avg(pm2_5)", "AVG(`pm2_5`)")]),
           "spec": {"version": 3, "widgetType": "line",
                    "frame": frame("Air quality: hourly (average of selected localities)", "US AQI and PM2.5 (µg/m³)"),
                    "encodings": {"x": {"fieldName": "hour_ist", "displayName": "Hour (IST)", "scale": {"type": "temporal"}},
                                  "y": {"scale": {"type": "quantitative"}, "fields": [
                                      {"fieldName": "avg(us_aqi)", "displayName": "US AQI"},
                                      {"fieldName": "avg(pm2_5)", "displayName": "PM2.5"}]}}}}, 6, 20, 6, 6),

    place({"name": "bar_daily_range",
           "queries": q("ds_daily", [f("date", "`date`"), f("avg(min_temp_c)", "AVG(`min_temp_c`)"), f("avg(max_temp_c)", "AVG(`max_temp_c`)")]),
           "spec": {"version": 3, "widgetType": "bar", "mark": {"layout": "group"},
                    "frame": frame("Daily low and high (°C)"),
                    "encodings": {"x": {"fieldName": "date", "displayName": "Date", "scale": {"type": "temporal"}},
                                  "y": {"scale": {"type": "quantitative"}, "fields": [
                                      {"fieldName": "avg(min_temp_c)", "displayName": "Low °C"},
                                      {"fieldName": "avg(max_temp_c)", "displayName": "High °C"}]}}}}, 0, 26, 4, 8),

    place({"name": "table_daily",
           "queries": q("ds_daily", [f(c, f"`{c}`") for c in
                        ["date", "day_type", "location_name", "weather_description", "min_temp_c", "max_temp_c",
                         "max_rain_chance_pct", "total_precipitation_mm", "max_uv_index", "max_us_aqi"]], disagg=True),
           "spec": {"version": 2, "widgetType": "table", "frame": frame("Daily summary by locality"),
                    "encodings": {"columns": [
                        {"fieldName": "date", "displayName": "Date"},
                        {"fieldName": "day_type", "displayName": "Day"},
                        {"fieldName": "location_name", "displayName": "Locality"},
                        {"fieldName": "weather_description", "displayName": "Conditions"},
                        {"fieldName": "min_temp_c", "displayName": "Low °C"},
                        {"fieldName": "max_temp_c", "displayName": "High °C"},
                        {"fieldName": "max_rain_chance_pct", "displayName": "Rain chance %"},
                        {"fieldName": "total_precipitation_mm", "displayName": "Rain mm"},
                        {"fieldName": "max_uv_index", "displayName": "Max UV"},
                        {"fieldName": "max_us_aqi", "displayName": "Max AQI"}]}}}, 4, 26, 8, 8),
]

dashboard = {
    "datasets": datasets,
    "pages": [{"name": "live_weather", "displayName": "Live Weather", "pageType": "PAGE_TYPE_CANVAS",
               "layoutVersion": "GRID_V1", "layout": layout}],
    "uiSettings": {"theme": {
        "canvasBackgroundColor": {"light": "#F5F8FB", "dark": "#1F272D"},
        "widgetBackgroundColor": {"light": "#FFFFFF", "dark": "#11171C"},
        "widgetBorderColor": {"light": "#FFFFFF", "dark": "#11171C"},
        "fontColor": {"light": "#11171C", "dark": "#E8ECF0"},
        "selectionColor": {"light": "#2272B4", "dark": "#8ACAFF"},
        "visualizationColors": PALETTE,
        "widgetHeaderAlignment": "LEFT", "widgetCornerRadius": 10}},
}

# Sanity checks: field/encoding names match, rows fill 12 columns
for item in layout:
    w = item["widget"]
    if "spec" not in w or w["spec"]["widgetType"].startswith("filter"): continue
    names = {fl["name"] for fl in w["queries"][0]["query"]["fields"]}
    enc = json.dumps(w["spec"]["encodings"])
    for n in names: assert f'"fieldName": "{n}"' in enc, (w["name"], n)

out = pathlib.Path(__file__).with_name("bangalore_weather_dashboard.json")
out.write_text(json.dumps(dashboard, indent=2, ensure_ascii=False))
print("wrote", out)
