# Ecommerce Data Platform

An end-to-end batch data pipeline that simulates e-commerce user behavior, transforms it with PySpark/pandas, and loads aggregated analytics into PostgreSQL — all orchestrated by Apache Airflow.

## Architecture

```
                              ┌──────────────────────────────────┐
                              │        Apache Airflow            │
                              │   (Daily @ 02:00 UTC+8)          │
                              └──────┬───────────┬───────────┬───┘
                                     │           │           │
                              ┌──────▼───┐ ┌─────▼─────┐ ┌───▼────────┐
                              │ Generate  │ │  Spark    │ │   Load     │
                              │   Data    │ │ Transform │ │  to DB     │
                              └──────┬───┘ └─────┬─────┘ └───┬────────┘
                                     │           │           │
                                     ▼           │           │
                              ┌─────────────┐    │           │
                              │ data/raw/   │    │           │
                              │ user_events │    │           │
                              │ _YYYYMMDD   │    │           │
                              │ .csv        │    │           │
                              └─────────────┘    │           │
                                                 ▼           │
                                          ┌──────────────┐   │
                                          │ data/        │   │
                                          │ processed/   │   │
                                          │  dau_*.csv   │   │
                                          │  event_*.csv │   │
                                          └──────────────┘   │
                                                             ▼
                                                      ┌──────────────┐
                                                      │  PostgreSQL  │
                                                      │  ┌──────────┐│
                                                      │  │daily_dau  ││
                                                      │  │daily_event││
                                                      │  │_stats     ││
                                                      │  └──────────┘│
                                                      └──────────────┘
```

## Tech Stack

| Layer | Technology | Purpose |
|-------|-----------|---------|
| Orchestration | Apache Airflow 2.8.0 | DAG scheduling & task management |
| Data Generation | Python (csv, random) | Simulated e-commerce event logs |
| Transformation | PySpark / pandas (fallback) | Dedup, cleaning, aggregation |
| Storage | PostgreSQL 15 | OLAP-style aggregated tables |
| Infrastructure | Docker Compose | One-command environment setup |

## Quick Start

```bash
# 1. Clone the repository
git clone https://github.com/<your-username>/ecommerce-data-platform.git
cd ecommerce-data-platform

# 2. Create required directories
mkdir -p logs plugins

# 3. Start all services
docker compose up -d

# 4. Wait ~2 min for initialization, then check health
docker compose ps
# Expected: postgres (healthy), airflow-webserver (healthy), airflow-scheduler (up)

# 5. Open Airflow UI
#    URL:      http://localhost:8080
#    Username: admin
#    Password: admin

# 6. Enable & trigger the DAG
#    In Airflow UI: toggle "ecommerce_pipeline" ON → click "Trigger DAG"

# 7. Verify data landed in PostgreSQL
docker compose exec postgres psql -U airflow -d ecommerce \
  -c "SELECT * FROM daily_dau;" \
  -c "SELECT * FROM daily_event_stats ORDER BY event_count DESC;"
```

### Services

| Service | Endpoint | Credentials |
|---------|----------|-------------|
| Airflow UI | http://localhost:8080 | admin / admin |
| PostgreSQL | localhost:5432 | airflow / airflow (database: ecommerce) |

## Project Structure

```
ecommerce-data-platform/
├── docker-compose.yml          # Airflow (LocalExecutor) + PostgreSQL 15
├── dags/
│   └── ecommerce_pipeline.py   # DAG: generate → transform → load (daily 02:00)
├── scripts/
│   ├── generate_data.py        # Simulates 10K user events per day → CSV
│   ├── spark_transform.py      # Cleans data, computes DAU & event stats
│   └── load_to_db.py           # Upserts aggregated results into PostgreSQL
├── sql/
│   ├── 00-init-ecommerce.sh    # Bootstrap: creates ecommerce DB + tables on first run
│   └── create_tables.sql       # DDL reference (daily_dau, daily_event_stats)
├── data/
│   ├── raw/                    # Source CSVs (user_events_YYYYMMDD.csv)
│   └── processed/              # Transformed outputs (dau_*.csv, event_stats_*.csv)
├── logs/                       # Airflow task logs
├── plugins/                    # Airflow plugins
└── README.md
```

### Key Design Decisions

- **LocalExecutor** — simplest production-capable executor; avoids Celery/Redis complexity
- **`--date` CLI arg** — all scripts accept `--date YYYYMMDD`, driven by Airflow's `{{ ds_nodash }}` template
- **Idempotent upserts** — `ON CONFLICT ... DO UPDATE` ensures safe re-runs
- **Single init script** — `00-init-ecommerce.sh` embeds DDL directly, avoids PostgreSQL's `docker-entrypoint-initdb.d` double-execution issue (`.sql` files run before `.sh` files alphabetically)

## Data Model

### Source: `data/raw/user_events_YYYYMMDD.csv`

| Column | Type | Description |
|--------|------|-------------|
| user_id | string | Simulated user ID (U00001 – U00500) |
| event_type | string | One of: `view`, `click`, `add_to_cart`, `purchase`, `search` |
| item_id | string | Simulated product ID (I000001 – I002000) |
| timestamp | datetime | Event time within the target date |

### Target: PostgreSQL `ecommerce` database

**`daily_dau`** — Daily Active Users

| Column | Type | Description |
|--------|------|-------------|
| event_date | DATE (PK) | Calendar date |
| dau | INTEGER | Distinct user count |
| updated_at | TIMESTAMP | Last upsert time |

**`daily_event_stats`** — Event type distribution per day

| Column | Type | Description |
|--------|------|-------------|
| event_date | DATE (composite PK) | Calendar date |
| event_type | VARCHAR(32) (composite PK) | Event category |
| event_count | INTEGER | Total occurrences |
| updated_at | TIMESTAMP | Last upsert time |

## Lessons Learned / Pitfalls

### 1. PySpark fails in the Airflow base image (no Java)

The official `apache/airflow` image does not ship a JVM. Running `SparkSession.builder.getOrCreate()` throws `PySparkRuntimeError: JAVA_GATEWAY_EXITED`.

**Solution:** `spark_transform.py` detects Java availability at runtime and falls back to pandas:

```python
def _has_pyspark() -> bool:
    try:
        import subprocess
        return subprocess.run(["java", "-version"], capture_output=True).returncode == 0
    except Exception:
        return False
```

This keeps the code portable — use PySpark when running on a Spark cluster, pandas when running locally or in Airflow.

### 2. Python 3.8 type annotation syntax

Airflow 2.8.0 ships with Python 3.8, which does not support `list[dict]` syntax (PEP 585, Python 3.9+).

```
TypeError: 'type' object is not subscriptable
```

**Solution:** Add `from __future__ import annotations` at the top of the file, enabling postponed evaluation of annotations.

### 3. PostgreSQL init script ordering

Files in `docker-entrypoint-initdb.d` are processed alphabetically: `.sql` files first, then `.sh` scripts. Placing a `CREATE DATABASE` in a `.sh` script and `CREATE TABLE` in a separate `.sql` file causes the `.sql` to execute before the database exists.

**Solution:** Use a single `00-init-ecommerce.sh` that embeds all DDL inline, and mount only that file:

```yaml
volumes:
  - ./sql/00-init-ecommerce.sh:/docker-entrypoint-initdb.d/00-init-ecommerce.sh
```

## Cleanup

```bash
# Stop services (data persists)
docker compose down

# Stop and remove all data (including PostgreSQL volume)
docker compose down -v
```

## License

MIT
