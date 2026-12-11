"""
Simple Weather Data Pipeline (ETL)

    Extract   -> get hourly weather from the free Open-Meteo API
    Transform -> clean it with pandas and build a daily summary
    Load      -> save it into a SQLite database + a CSV file

Run it with:  python pipeline.py
"""

import logging
import sqlite3
import time
from pathlib import Path

import pandas as pd
import requests

# ---------------------------------------------------------------------------
# CONFIG: change these values to change what the pipeline does
# ---------------------------------------------------------------------------
CITIES = [
    {"name": "Manila", "lat": 14.5995, "lon": 120.9842},
    {"name": "Cebu", "lat": 10.3157, "lon": 123.8854},
    {"name": "Davao", "lat": 7.1907, "lon": 125.4553},
]

API_URL = "https://api.open-meteo.com/v1/forecast"
HOURLY_FIELDS = "temperature_2m,relative_humidity_2m,precipitation,wind_speed_10m"

DATA_DIR = Path(__file__).parent / "data"
DB_PATH = DATA_DIR / "weather.db"
CSV_PATH = DATA_DIR / "daily_summary.csv"

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
log = logging.getLogger("pipeline")


# ---------------------------------------------------------------------------
# 1. EXTRACT: download raw data from the API
# ---------------------------------------------------------------------------
def extract(city: dict, retries: int = 3) -> dict:
    """Call the Open-Meteo API for one city and return the raw JSON."""
    params = {
        "latitude": city["lat"],
        "longitude": city["lon"],
        "hourly": HOURLY_FIELDS,
        "past_days": 7,            # last 7 days of history...
        "forecast_days": 1,        # ...plus today
        "timezone": "Asia/Manila",
    }
    for attempt in range(1, retries + 1):
        try:
            response = requests.get(API_URL, params=params, timeout=15)
            response.raise_for_status()          # error if status is not 200 OK
            return response.json()
        except requests.RequestException as err:
            log.warning("%s: attempt %d/%d failed (%s)", city["name"], attempt, retries, err)
            if attempt == retries:
                raise                             # give up after the last try
            time.sleep(2 * attempt)               # wait a bit longer each time


# ---------------------------------------------------------------------------
# 2. TRANSFORM: clean the raw data and make a daily summary
# ---------------------------------------------------------------------------
def transform(raw: dict, city_name: str) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Turn raw JSON into a clean hourly table and a daily summary table."""
    hourly = pd.DataFrame(raw["hourly"])          # dict of lists -> table

    # Rename API column names to short, clear names
    hourly = hourly.rename(columns={
        "temperature_2m": "temp_c",
        "relative_humidity_2m": "humidity_pct",
        "precipitation": "precip_mm",
        "wind_speed_10m": "wind_kmh",
    })

    hourly["time"] = pd.to_datetime(hourly["time"])   # text -> real datetime
    hourly.insert(0, "city", city_name)               # add the city column first

    # Cleaning
    hourly = hourly.dropna(subset=["temp_c"])         # no temperature = useless row
    hourly = hourly.drop_duplicates(subset=["city", "time"])
    hourly["precip_mm"] = hourly["precip_mm"].fillna(0)
    number_cols = ["temp_c", "humidity_pct", "precip_mm", "wind_kmh"]
    hourly[number_cols] = hourly[number_cols].round(1)

    # Aggregation: one row per city per day
    hourly["date"] = hourly["time"].dt.date
    daily = (
        hourly.groupby(["city", "date"])
        .agg(
            min_temp_c=("temp_c", "min"),
            max_temp_c=("temp_c", "max"),
            avg_temp_c=("temp_c", "mean"),
            total_rain_mm=("precip_mm", "sum"),
        )
        .round(1)
        .reset_index()
    )
    hourly = hourly.drop(columns="date")

    # SQLite has no datetime/date type, so store them as text
    hourly["time"] = hourly["time"].dt.strftime("%Y-%m-%d %H:%M")
    daily["date"] = daily["date"].astype(str)
    return hourly, daily


# ---------------------------------------------------------------------------
# 3. LOAD: save the clean data
# ---------------------------------------------------------------------------
def load(hourly: pd.DataFrame, daily: pd.DataFrame) -> None:
    """Save to SQLite. Re-running replaces old rows instead of duplicating them."""
    DATA_DIR.mkdir(exist_ok=True)
    with sqlite3.connect(DB_PATH) as conn:
        conn.execute("""
            CREATE TABLE IF NOT EXISTS hourly_weather (
                city TEXT, time TEXT, temp_c REAL, humidity_pct REAL,
                precip_mm REAL, wind_kmh REAL,
                PRIMARY KEY (city, time)
            )""")
        conn.execute("""
            CREATE TABLE IF NOT EXISTS daily_summary (
                city TEXT, date TEXT, min_temp_c REAL, max_temp_c REAL,
                avg_temp_c REAL, total_rain_mm REAL,
                PRIMARY KEY (city, date)
            )""")
        # INSERT OR REPLACE + PRIMARY KEY = "upsert": same city+time just gets updated
        conn.executemany(
            "INSERT OR REPLACE INTO hourly_weather VALUES (?, ?, ?, ?, ?, ?)",
            hourly[["city", "time", "temp_c", "humidity_pct", "precip_mm", "wind_kmh"]]
            .itertuples(index=False, name=None),
        )
        conn.executemany(
            "INSERT OR REPLACE INTO daily_summary VALUES (?, ?, ?, ?, ?, ?)",
            daily[["city", "date", "min_temp_c", "max_temp_c", "avg_temp_c", "total_rain_mm"]]
            .itertuples(index=False, name=None),
        )


def export_csv() -> None:
    """Export the full daily summary table to CSV (easy to open in Excel)."""
    with sqlite3.connect(DB_PATH) as conn:
        df = pd.read_sql("SELECT * FROM daily_summary ORDER BY city, date", conn)
    df.to_csv(CSV_PATH, index=False)
    log.info("Exported %d daily rows to %s", len(df), CSV_PATH.name)


# ---------------------------------------------------------------------------
# RUN THE PIPELINE
# ---------------------------------------------------------------------------
def main() -> None:
    log.info("Pipeline started for %d cities", len(CITIES))
    for city in CITIES:
        try:
            raw = extract(city)
            hourly, daily = transform(raw, city["name"])
            load(hourly, daily)
            log.info("%s: loaded %d hourly rows, %d daily rows",
                     city["name"], len(hourly), len(daily))
        except Exception as err:          # one bad city shouldn't stop the others
            log.error("%s: failed (%s)", city["name"], err)
    export_csv()
    log.info("Pipeline finished. Database: %s", DB_PATH)


if __name__ == "__main__":
    main()
