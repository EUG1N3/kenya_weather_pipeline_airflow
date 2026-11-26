import os
import sys
import json
import logging
from datetime import date, datetime, timedelta, timezone
from typing import Optional

import pandas as pd
from sqlalchemy import create_engine, text, pool
from sqlalchemy.engine import URL

import config
from extract import main as run_extraction
from transform import run_transformations

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
logger = logging.getLogger(__name__)

JSON_PATH = "full_weather_data.json"


# ---------------------------------------------------------------------------
# 1. Connection
# ---------------------------------------------------------------------------
def get_engine():
    url = URL.create(
        drivername="postgresql+psycopg2",
        database=config.DB_NAME,
        host=config.DB_HOST,
        port=config.DB_PORT,
        username=config.DB_USER,
        password=config.DB_PASSWORD,
    )
    return create_engine(
        url,
        poolclass=pool.NullPool,
        connect_args={"sslmode": config.SSL_MODE, "connect_timeout": 10},
    )


# ---------------------------------------------------------------------------
# 2. DDL
# ---------------------------------------------------------------------------
CREATE_DIM_CITY = f"""
CREATE TABLE IF NOT EXISTS {config.FIRST_TABLE} (
    city_id BIGINT PRIMARY KEY,
    name VARCHAR(100) NOT NULL,
    county VARCHAR(50),
    latitude DOUBLE PRECISION NOT NULL,
    longitude DOUBLE PRECISION NOT NULL,
    elevation DOUBLE PRECISION,
    population INTEGER,
    loaded_at TIMESTAMPTZ DEFAULT now()
);"""

CREATE_DIM_DATE = f"""
CREATE TABLE IF NOT EXISTS {config.SECOND_TABLE} (
    date DATE PRIMARY KEY,
    year INTEGER NOT NULL,
    month INTEGER NOT NULL,
    month_name VARCHAR(20) NOT NULL,
    day_of_week VARCHAR(20) NOT NULL,
    is_weekend BOOLEAN NOT NULL,
    season VARCHAR(30) NOT NULL,
    loaded_at TIMESTAMPTZ DEFAULT now()
);"""

CREATE_FACT_DAILY_WEATHER = f"""
CREATE TABLE IF NOT EXISTS {config.THIRD_TABLE} (
    city_id BIGINT NOT NULL REFERENCES {config.FIRST_TABLE}(city_id),
    weather_date DATE NOT NULL REFERENCES {config.SECOND_TABLE}(date),
    temp_max DOUBLE PRECISION NOT NULL,
    temp_min DOUBLE PRECISION NOT NULL,
    temp_avg DOUBLE PRECISION NOT NULL,
    precipitation DOUBLE PRECISION NOT NULL,
    rain DOUBLE PRECISION NOT NULL,
    wind_max DOUBLE PRECISION NOT NULL,
    is_rainy_day BOOLEAN NOT NULL,
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (city_id, weather_date)
);"""

CREATE_REJECTED_RECORDS = f"""
CREATE TABLE IF NOT EXISTS {config.FOURTH_TABLE} (
    id SERIAL PRIMARY KEY,
    city_id BIGINT,
    town VARCHAR(100),
    weather_date DATE,
    temp_max DOUBLE PRECISION,
    temp_min DOUBLE PRECISION,
    precipitation DOUBLE PRECISION,
    rain DOUBLE PRECISION,
    wind_max DOUBLE PRECISION,
    rejection_reason TEXT NOT NULL,
    rejected_at TIMESTAMPTZ NOT NULL DEFAULT now()
);"""

CREATE_ETL_WATERMARK = f"""
CREATE TABLE IF NOT EXISTS {config.FIFTH_TABLE} (
    city_id BIGINT PRIMARY KEY REFERENCES {config.FIRST_TABLE}(city_id),
    last_loaded_date DATE NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);"""

CREATE_ETL_RUN_LOG = f"""
CREATE TABLE IF NOT EXISTS {config.SIXTH_TABLE} (
    run_id SERIAL PRIMARY KEY,
    start_time TIMESTAMPTZ NOT NULL,
    end_time TIMESTAMPTZ,
    rows_extracted INTEGER DEFAULT 0,
    rows_loaded INTEGER DEFAULT 0,
    rows_rejected INTEGER DEFAULT 0,
    status VARCHAR(20) NOT NULL,
    error_message TEXT
);"""


def create_tables(engine) -> None:
    """Create all six tables in foreign-key dependency order."""
    statements = [
        CREATE_DIM_CITY,
        CREATE_DIM_DATE,
        CREATE_FACT_DAILY_WEATHER,
        CREATE_ETL_WATERMARK,
        CREATE_REJECTED_RECORDS,
        CREATE_ETL_RUN_LOG,
    ]
    with engine.begin() as conn:
        for stmt in statements:
            conn.execute(text(stmt))
    logger.info("All 6 tables are ready.")


# ---------------------------------------------------------------------------
# 3. Helpers
# ---------------------------------------------------------------------------
def _records(df: Optional[pd.DataFrame]) -> list[dict]:
    """DataFrame -> list of dicts with NaN/NaT replaced by None."""
    if df is None or df.empty:
        return []
    return df.astype(object).where(df.notna(), None).to_dict("records")


def _safe_len(df: Optional[pd.DataFrame]) -> int:
    return 0 if df is None else len(df)


def _as_date_column(df: Optional[pd.DataFrame]) -> Optional[pd.DataFrame]:
    """Make sure weather_date holds plain `date` objects."""
    if df is None or df.empty or "weather_date" not in df.columns:
        return df
    df = df.copy()
    df["weather_date"] = pd.to_datetime(df["weather_date"], errors="coerce").dt.date
    return df


# ---------------------------------------------------------------------------
# 4. Incremental watermark logic
# ---------------------------------------------------------------------------
def get_watermarks(engine) -> dict:
    """Return {city_id: last_loaded_date} for cities already loaded."""
    with engine.connect() as conn:
        rows = conn.execute(
            text(f"SELECT city_id, last_loaded_date FROM {config.FIFTH_TABLE}")
        ).fetchall()
    return {r[0]: r[1] for r in rows}


def filter_new_rows(df: Optional[pd.DataFrame], watermarks: dict, end: date):
    """
    Keep rows later than the city's watermark and no later than `end`.
    Rows whose date is missing/unparseable are always kept so rejected records
    are never silently lost; insert_rejected() de-duplicates them.
    """
    if df is None or df.empty:
        return df
    wm = pd.to_datetime(df["city_id"].map(watermarks))
    dates = pd.to_datetime(df["weather_date"], errors="coerce")
    in_window = (wm.isna() | (dates > wm)) & (dates <= pd.Timestamp(end))
    keep = dates.isna() | in_window
    return df[keep].reset_index(drop=True)


# ---------------------------------------------------------------------------
# 5. Upserts (each runs inside the caller's transaction)
# ---------------------------------------------------------------------------
def upsert_dim_city(conn, df: pd.DataFrame) -> int:
    recs = _records(df)
    if not recs:
        return 0
    conn.execute(text(f"""
        INSERT INTO {config.FIRST_TABLE}
            (city_id, name, county, latitude, longitude, elevation, population)
        VALUES
            (:city_id, :name, :county, :latitude, :longitude, :elevation, :population)
        ON CONFLICT (city_id) DO UPDATE SET
            name = EXCLUDED.name,
            county = EXCLUDED.county,
            latitude = EXCLUDED.latitude,
            longitude = EXCLUDED.longitude,
            elevation = EXCLUDED.elevation,
            population = EXCLUDED.population,
            loaded_at = now();
    """), recs)
    return len(recs)


def upsert_dim_date(conn, df: pd.DataFrame) -> int:
    """Returns rows attempted (existing dates are skipped by DO NOTHING)."""
    recs = _records(df)
    if not recs:
        return 0
    conn.execute(text(f"""
        INSERT INTO {config.SECOND_TABLE}
            (date, year, month, month_name, day_of_week, is_weekend, season)
        VALUES
            (:date, :year, :month, :month_name, :day_of_week, :is_weekend, :season)
        ON CONFLICT (date) DO NOTHING;
    """), recs)
    return len(recs)


def upsert_fact(conn, df: pd.DataFrame) -> int:
    recs = _records(df)
    if not recs:
        return 0
    now = datetime.now(timezone.utc)
    for r in recs:
        r["loaded_at"] = now
    conn.execute(text(f"""
        INSERT INTO {config.THIRD_TABLE}
            (city_id, weather_date, temp_max, temp_min, temp_avg,
             precipitation, rain, wind_max, is_rainy_day, loaded_at)
        VALUES
            (:city_id, :weather_date, :temp_max, :temp_min, :temp_avg,
             :precipitation, :rain, :wind_max, :is_rainy_day, :loaded_at)
        ON CONFLICT (city_id, weather_date) DO UPDATE SET
            temp_max = EXCLUDED.temp_max,
            temp_min = EXCLUDED.temp_min,
            temp_avg = EXCLUDED.temp_avg,
            precipitation = EXCLUDED.precipitation,
            rain = EXCLUDED.rain,
            wind_max = EXCLUDED.wind_max,
            is_rainy_day = EXCLUDED.is_rainy_day,
            loaded_at = EXCLUDED.loaded_at;
    """), recs)
    return len(recs)


def insert_rejected(conn, df: pd.DataFrame) -> int:
    recs = _records(df)
    if not recs:
        return 0
    now = datetime.now(timezone.utc)
    for r in recs:
        r["rejected_at"] = now
    # Skip a row if the same city/date/reason is already recorded, so rows that
    # no watermark can track (null city or date) don't pile up on every run.
    conn.execute(text(f"""
        INSERT INTO {config.FOURTH_TABLE}
            (city_id, town, weather_date, temp_max, temp_min,
             precipitation, rain, wind_max, rejection_reason, rejected_at)
        SELECT
            CAST(:city_id AS BIGINT), CAST(:town AS VARCHAR), CAST(:weather_date AS DATE),
            CAST(:temp_max AS DOUBLE PRECISION), CAST(:temp_min AS DOUBLE PRECISION),
            CAST(:precipitation AS DOUBLE PRECISION), CAST(:rain AS DOUBLE PRECISION),
            CAST(:wind_max AS DOUBLE PRECISION), CAST(:rejection_reason AS TEXT),
            CAST(:rejected_at AS TIMESTAMPTZ)
        WHERE NOT EXISTS (
            SELECT 1 FROM {config.FOURTH_TABLE} r
            WHERE r.city_id IS NOT DISTINCT FROM CAST(:city_id AS BIGINT)
              AND r.weather_date IS NOT DISTINCT FROM CAST(:weather_date AS DATE)
              AND r.rejection_reason = CAST(:rejection_reason AS TEXT)
        );
    """), recs)
    return len(recs)


def upsert_watermarks(conn, *frames: Optional[pd.DataFrame]) -> int:
    """
    Advance each city's watermark to the latest date processed, counting both
    loaded and rejected rows. Rejected rows are already recorded in the
    rejected table, so advancing past them avoids re-inserting duplicates.
    """
    parts = [
        f[["city_id", "weather_date"]]
        for f in frames
        if f is not None and not f.empty
    ]
    if not parts:
        return 0
    combined = pd.concat(parts, ignore_index=True).dropna()
    if combined.empty:
        return 0

    max_dates = combined.groupby("city_id")["weather_date"].max().to_dict()
    recs = [{"city_id": int(cid), "last_loaded_date": dt} for cid, dt in max_dates.items()]
    conn.execute(text(f"""
        INSERT INTO {config.FIFTH_TABLE} (city_id, last_loaded_date, updated_at)
        VALUES (:city_id, :last_loaded_date, now())
        ON CONFLICT (city_id) DO UPDATE SET
            last_loaded_date = GREATEST({config.FIFTH_TABLE}.last_loaded_date,
                                        EXCLUDED.last_loaded_date),
            updated_at = now();
    """), recs)
    return len(recs)


# ---------------------------------------------------------------------------
# 6. Atomic load + run log
# ---------------------------------------------------------------------------
def _log_run(conn, start_time, extracted, loaded, rejected, status, error=None) -> None:
    conn.execute(text(f"""
        INSERT INTO {config.SIXTH_TABLE}
            (start_time, end_time, rows_extracted, rows_loaded, rows_rejected,
             status, error_message)
        VALUES (:start, now(), :ext, :ld, :rej, :status, :err);
    """), {
        "start": start_time,
        "ext": extracted,
        "ld": loaded,
        "rej": rejected,
        "status": status,
        "err": error,
    })


def load_all(engine, dim_city, dim_date, fact_df, rejected_df) -> int:
    """Load every table, advance watermarks and write the run log in ONE transaction."""
    start_time = datetime.now(timezone.utc)
    rows_extracted = _safe_len(fact_df) + _safe_len(rejected_df)

    try:
        with engine.begin() as conn:
            upsert_dim_city(conn, dim_city)
            upsert_dim_date(conn, dim_date)
            loaded = upsert_fact(conn, fact_df)
            rejected = insert_rejected(conn, rejected_df)
            upsert_watermarks(conn, fact_df, rejected_df)
            _log_run(conn, start_time, rows_extracted, loaded, rejected, "SUCCESS")

        logger.info("Load complete: %d loaded, %d rejected.", loaded, rejected)
        return loaded

    except Exception as e:
        logger.error("Load failed, transaction rolled back: %s", e)
        # The failed transaction is rolled back, so log the failure in a new one.
        try:
            with engine.begin() as conn:
                _log_run(conn, start_time, rows_extracted, 0, 0, "FAILED", str(e)[:2000])
        except Exception:
            logger.exception("Could not write FAILED row to run log.")
        raise


# ---------------------------------------------------------------------------
# 7. Pipeline entry point
# ---------------------------------------------------------------------------
def main(fresh: bool = False) -> None:
    """Extract (if needed) -> transform -> filter by watermark -> load.

    Uses the saved JSON unless fresh=True or the file doesn't exist.
    Run `python load.py --fresh` to force a new extraction.
    """
    if fresh or not os.path.exists(JSON_PATH):
        logger.info("Running fresh extraction...")
        run_extraction()

    with open(JSON_PATH, "r", encoding="utf-8") as f:
        weather_results = json.load(f)

    dim_city, dim_date, fact_df, rejected_df = run_transformations(weather_results)
    fact_df = _as_date_column(fact_df)
    rejected_df = _as_date_column(rejected_df)

    engine = get_engine()
    try:
        create_tables(engine)

        watermarks = get_watermarks(engine)
        end = datetime.now(timezone.utc).date() - timedelta(days=config.DELAY_DAYS)
        fact_df = filter_new_rows(fact_df, watermarks, end)
        rejected_df = filter_new_rows(rejected_df, watermarks, end)

        if _safe_len(fact_df) == 0 and _safe_len(rejected_df) == 0:
            logger.info("Nothing new to load.")
            start = datetime.now(timezone.utc)
            with engine.begin() as conn:
                _log_run(conn, start, 0, 0, 0, "SUCCESS")
            return

        load_all(engine, dim_city, dim_date, fact_df, rejected_df)
    finally:
        engine.dispose()


if __name__ == "__main__":
    main(fresh="--fresh" in sys.argv)
