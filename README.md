# 🌦️ Weather Data Pipeline

A simple **ETL pipeline** in Python that collects hourly weather data for Philippine cities, cleans it, and stores it in a SQLite database.

```
 Open-Meteo API  ──►  Extract  ──►  Transform (pandas)  ──►  Load (SQLite + CSV)
```

## What it does

| Step | What happens |
|---|---|
| **Extract** | Calls the free [Open-Meteo API](https://open-meteo.com/) for Manila, Cebu and Davao (last 7 days + today, hourly). Retries up to 3 times if the request fails. |
| **Transform** | Converts JSON to a pandas DataFrame, renames columns, converts types, removes duplicates and missing values, and builds a **daily summary** (min / max / avg temperature, total rain). |
| **Load** | Saves to `data/weather.db` (SQLite) using an **upsert** (`INSERT OR REPLACE` + primary key), so re-running never creates duplicate rows. Exports `data/daily_summary.csv`. |

## Tech
Python · requests · pandas · SQLite

## How to run

```bash
python -m venv .venv
.venv\Scripts\activate          # Windows  (Mac/Linux: source .venv/bin/activate)
pip install -r requirements.txt
python pipeline.py
```

## Sample output

```
INFO | Pipeline started for 3 cities
INFO | Manila: loaded 192 hourly rows, 8 daily rows
INFO | Cebu: loaded 192 hourly rows, 8 daily rows
INFO | Davao: loaded 192 hourly rows, 8 daily rows
INFO | Exported 24 daily rows to daily_summary.csv
```

`daily_summary.csv`:

| city | date | min_temp_c | max_temp_c | avg_temp_c | total_rain_mm |
|---|---|---|---|---|---|
| Cebu | 2026-12-05 | 24.9 | 30.6 | 26.8 | 11.1 |
| Cebu | 2026-12-06 | 24.7 | 30.2 | 26.9 | 3.3 |

## Database tables

- `hourly_weather`: city, time, temp_c, humidity_pct, precip_mm, wind_kmh (key: city + time)
- `daily_summary`: city, date, min_temp_c, max_temp_c, avg_temp_c, total_rain_mm (key: city + date)

## Next steps
- [ ] Load into PostgreSQL (in Docker) instead of SQLite
- [ ] Schedule it to run daily (Windows Task Scheduler / cron / Airflow)
- [ ] Add data quality checks and unit tests
