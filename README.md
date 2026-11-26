# Kenya City Weather Pipeline

An ETL pipeline that pulls daily weather history for five Kenyan towns (Nairobi, Mombasa, Kisumu, Nakuru, Eldoret), cleans and validates it, and loads it into a **star schema in PostgreSQL (Aiven)**. The pipeline is scheduled and monitored with **Apache Airflow** (run locally with the Astro CLI and Docker).

Built for the LuxDevHQ Data Engineering programme. The business goal is to let an agricultural advisory company query weather insights for farmers and county officers instead of looking up websites by hand.

**Questions the database answers**

1. Which town had the most rainfall each month?
2. How many rainy days did each town have in the long rains (Mar-May) and short rains (Oct-Dec)?
3. What were the hottest and coldest days in each town?

---

## Data source

Both sources come from [Open-Meteo](https://open-meteo.com/) (free for non-commercial use, no API key).

| Source | Used for |
|---|---|
| Geocoding API | Town id, latitude, longitude, elevation, county (`admin1`), population |
| Historical Weather API | Daily max/min temperature, precipitation, rain, max wind speed |

> Weather data by [Open-Meteo.com](https://open-meteo.com/). Historical data is published with a delay of about 5 days, so the pipeline never requests anything later than **today minus 5 days**.

---

## Architecture

```
Geocoding API --+
                +--> EXTRACT --> TRANSFORM --> LOAD (one transaction) --> PostgreSQL (Aiven)
Weather API ----+    extract.py   transform.py   load.py                  dim_city
                                                                          dim_date
                     full_weather_data.json                               fact_daily_weather
                     (raw snapshot)                                       etl_watermark
                                                                          rejected_records
Apache Airflow DAG: kenya_weather_pipeline (daily 06:00)                  etl_run_log
Logs --> Airflow task logs (and logs/pipeline.log for manual runs)
```

### Star schema

```
dim_city (city_id PK)          dim_date (date PK)
        ^                              ^
        |                              |
        +---- fact_daily_weather ------+
              PK (city_id, weather_date)
```

| Table | Type | One row per |
|---|---|---|
| `dim_city` | Dimension | Town |
| `dim_date` | Dimension | Calendar day (built in Python, includes Kenyan season) |
| `fact_daily_weather` | Fact | Town per day |
| `etl_watermark` | Control | Town (last date loaded) |
| `rejected_records` | Quality | Bad record, with the reason |
| `etl_run_log` | Monitoring | Pipeline run |

The fact table uses a **composite primary key** `(city_id, weather_date)` because one row is unique by town and date together.

---

## What each step does

### Extract (`extract.py`)
- Geocodes each town once, filtered to Kenya (`countryCode=KE`).
- Requests daily weather from `START_DATE` (1 Jan 2025) to today minus 5 days.
- Saves the raw response for all towns to `full_weather_data.json`.

### Transform (`transform.py`)
- **Reshape:** the weather API returns one list per column (dates, max temps, rain...). These lists are zipped into one record per town per day.
- **Derive:** `temp_avg = (max + min) / 2`, `is_rainy_day = precipitation >= 1 mm`. All decimals rounded to 1 place.
- **Build `dim_date`:** year, month, month name, day of week, weekend flag, and season (Long rains Mar-May, Short rains Oct-Dec, Dry season otherwise).
- **Validate.** A record goes to `rejected_records` with a reason if:

| Rule | Example |
|---|---|
| A required value is missing | `temperature_2m_max` is null |
| Max temperature is below min | max 18.0, min 21.5 |
| A temperature is outside -5 to 50 °C | max 63.0 |
| Precipitation or rain is negative | -2.0 mm |
| Same town and date twice in one batch | two Nairobi rows for the same day |

### Load (`load.py`)
- Creates all six tables from Python, with foreign keys from the fact table to both dimensions.
- Only loads days after each town's watermark (`etl_watermark.last_loaded_date`), so every run is incremental.
- Loads in order: `dim_city` -> `dim_date` -> `fact_daily_weather`, then rejected rows and watermarks.
- Everything uses **UPSERT** (`ON CONFLICT`), so reruns never create duplicates.
- All tables, the watermark update and the run log commit in **one transaction** (`engine.begin()`), so a failure rolls everything back.
- Writes one row to `etl_run_log` per load, `SUCCESS` or `FAILED` (the failure row is written in a separate transaction so the rollback does not erase it).

### Orchestrator (`pipeline.py`)
Runs Extract -> Transform -> Load in order for manual runs, logs to `logs/pipeline.log` and the console, and exits with a non-zero code on failure. In normal operation Airflow replaces it as the scheduler.

---

## Orchestration with Airflow

The pipeline runs as an Airflow DAG defined in `dags/kenya_weather_dag.py`.

```
extract_weather  -->  transform_and_load
```

| Setting | Value |
|---|---|
| DAG id | `kenya_weather_pipeline` |
| Schedule | `0 6 * * *` (daily at 06:00, Africa/Nairobi) |
| Retries | 2, with a 5 minute delay |
| Catchup | Off (the per-town watermark picks up any missed days) |
| Max active runs | 1 (two loads never overlap) |

| Task | What it does |
|---|---|
| `extract_weather` | Geocodes the towns, pulls weather history from Open-Meteo and writes `full_weather_data.json` |
| `transform_and_load` | Reads the JSON, transforms and validates it, and loads PostgreSQL in one atomic transaction |

Transform and load run in a single task because `load.py` passes the transformed DataFrames to the database in memory. Splitting them would mean writing and re-reading intermediate files.

**Why Airflow**

- **Scheduling:** runs the pipeline automatically every day.
- **Dependencies:** the load only runs if the extraction succeeded.
- **Retries:** temporary failures such as an API timeout are retried automatically.
- **Monitoring:** task logs, durations and run history are visible in the Airflow UI, alongside `etl_run_log` in PostgreSQL.
- **Safe reruns:** UPSERTs and watermarks make it safe to clear and re-run any task.

---

## Project structure

```
kenya_weather_pipeline/
├── dags/
│   └── kenya_weather_dag.py     # Airflow DAG
├── include/                     # ETL modules imported by the DAG
│   ├── config.py                # towns, API URLs, start date, delay days, table names
│   ├── extract.py               # geocoding + weather requests
│   ├── transform.py             # reshape, derive, validate, build dim_date
│   ├── load.py                  # DDL, UPSERTs, watermark, run log, one transaction
│   └── pipeline.py              # manual orchestrator
├── plugins/                     # Custom Airflow plugins (empty)
├── tests/                       # Tests
├── transformed/                 # CSV output when running transform.py directly
├── Dockerfile                   # Astro Runtime image
├── requirements.txt             # Python dependencies
├── packages.txt                 # OS-level packages
├── airflow_settings.yaml        # Local Airflow connections, variables, pools
├── .env                         # secrets (never committed)
├── .gitignore
├── full_weather_data.json       # raw snapshot (generated)
└── README.md
```

---

## Setup

**1. Install the prerequisites:** [Docker](https://docs.docker.com/get-docker/) and the [Astro CLI](https://www.astronomer.io/docs/astro/cli/install-cli).

**2. Add the Python dependencies** to `requirements.txt`, for example:

```
pandas
requests
SQLAlchemy
psycopg2-binary
python-dotenv
```

**3. Create a `.env` file** in the project root. Never commit it.

```env
GEO_URL=https://geocoding-api.open-meteo.com/v1/search
HISTORY_URL=https://archive-api.open-meteo.com/v1/archive

DB_NAME=your_database
DB_HOST=your-service.aivencloud.com
DB_PORT=your_port
DB_USER=your_user
DB_PASSWORD=your_password
SSL_MODE=require
```

**4. Check `.gitignore`** contains at least:

```
.env
__pycache__/
logs/
airflow.db
airflow.db-shm
airflow.db-wal
simple_auth_manager_passwords.json.generated
python-weather/
full_weather_data.json
transformed/
```

---

## Running the pipeline

### With Airflow (recommended)

```bash
astro dev start
```

1. Open the Airflow UI at http://localhost:8080. The generated login password is in `simple_auth_manager_passwords.json.generated`.
2. Find the `kenya_weather_pipeline` DAG and switch it on. It then runs daily at 06:00.
3. To run it immediately, click **Trigger**.
4. Check the run: both tasks should turn green, and `etl_run_log` should have a new `SUCCESS` row.

Useful commands:

```bash
astro dev logs        # view container logs
astro dev restart     # restart after changing requirements.txt, .env or the Dockerfile
astro dev stop        # stop the local environment
```

Changes to files in `dags/` and `include/` are picked up automatically.

> The DAG runs extraction on every run. Never replace it with a skip-extract run in production, because that reuses the old JSON and no new days would arrive.

### Without Airflow (manual runs)

```bash
python include/pipeline.py                  # fresh extraction, then transform and load
python include/pipeline.py --skip-extract   # reuse the saved full_weather_data.json
python include/transform.py                 # transform only, writes CSVs to transformed/
python include/load.py --fresh              # alternative entry point: load with fresh extraction
```

Running the pipeline twice in a row leaves the row counts unchanged because every write is an UPSERT.

---

## Alternative schedulers

Airflow is the primary scheduler. If you run the pipeline without Airflow, use one of these.

**Linux, macOS or WSL (cron).** Cron does not activate virtual environments or set the working directory, so use a launcher script (`run_pipeline.sh`) that changes into the project directory and calls the virtualenv's Python, then add:

```
0 6 * * * /path/to/kenya_weather_pipeline/run_pipeline.sh
```

**Windows (Task Scheduler).** Create a daily task at 06:00 that runs `run_pipeline.bat`.

In both cases, do **not** schedule `--skip-extract`, and write system-level errors that occur before Python logging starts to `logs/scheduler.log`.

---

## Tech stack

Python · pandas · SQLAlchemy · PostgreSQL (Aiven) · Open-Meteo API · Apache Airflow (Astro CLI, Docker)
