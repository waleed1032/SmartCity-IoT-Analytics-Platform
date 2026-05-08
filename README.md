# 🏙️ Smart City IoT Analytics Platform

> End-to-end Big Data pipeline for processing IoT sensor data across distributed urban infrastructure — from raw ingestion to Snowflake analytics.

![Pipeline](https://img.shields.io/badge/Pipeline-5%20Stages-blue) ![Airflow](https://img.shields.io/badge/Airflow-2.8.0-green) ![Spark](https://img.shields.io/badge/Spark-3.5.0-orange) ![Snowflake](https://img.shields.io/badge/Warehouse-Snowflake-lightblue) ![Docker](https://img.shields.io/badge/Infra-Docker-blue)

---

## Overview

The platform ingests measurements from 100 city-wide IoT sensors across 20 districts, processes them through an Apache Spark cluster, constructs a star schema, and loads the results into Snowflake for BI and analytics. The entire pipeline is orchestrated by Apache Airflow and runs containerized via Docker Compose.

---

## Pipeline Architecture

```
┌─────────────────────────────────────────────────────────────────────────┐
│                   SMART CITY IOT ANALYTICS PIPELINE                     │
│                                                                         │
│  ┌─────────────┐     ┌─────────────┐     ┌─────────────────────────┐  │
│  │   STAGE 1   │     │   STAGE 2   │     │        STAGE 3          │  │
│  │  Ingestion  │────▶│  Data Lake  │────▶│  Distributed Processing │  │
│  │             │     │    HDFS     │     │     Apache Spark         │  │
│  │ 100 sensors │     │  Raw CSVs   │     │  Star Schema Transform   │  │
│  └─────────────┘     └─────────────┘     └────────────┬────────────┘  │
│                                                        │               │
│                                          ┌─────────────▼────────────┐  │
│                                          │        STAGE 4           │  │
│                                          │   Warehouse Loading      │  │
│                                          │   ❄️  Snowflake Cloud    │  │
│                                          └─────────────┬────────────┘  │
│                                                        │               │
│                                          ┌─────────────▼────────────┐  │
│                                          │        STAGE 5           │  │
│                                          │   Quality Validation     │  │
│                                          │  Integrity + Completeness│  │
│                                          └──────────────────────────┘  │
└─────────────────────────────────────────────────────────────────────────┘
```

### DAG Task Flow

```
ingest_sensor_data
       ↓
upload_to_data_lake
       ↓
process_iot_measurements
       ↓
load_to_analytics_warehouse
       ↓
validate_iot_data_quality
```

---

## Data Warehouse — Star Schema

```
             ┌──────────────────┐
             │   dim_sensors    │
             │──────────────────│
             │ sensor_id (PK)   │
             │ sensor_name      │
             │ sensor_type      │
             │ location_id (FK) │
             └────────┬─────────┘
                      │
     ┌────────────────┼────────────────┐
     │                │                │
     ▼                ▼                ▼
┌──────────┐  ┌──────────────────┐  ┌─────────────────┐
│ dim_time │  │ fact_measurements│  │  dim_locations  │
│──────────│  │──────────────────│  │─────────────────│
│ date(PK) │  │measurement_id(PK)│  │ location_id(PK) │
│ hour     │  │ sensor_id (FK)   │  │ location_name   │
│ day      │  │ location_id (FK) │  │ district        │
│ month    │  │ date_key         │  │ sensor_density  │
│ year     │  │ hour_key         │  └─────────────────┘
└──────────┘  │ reading_count    │
              │ anomaly_score    │
              └──────────────────┘
```

| Table | Rows | Description |
|-------|------|-------------|
| `dim_sensors` | 100 | IoT device registry and metadata |
| `dim_locations` | 20 | City locations and district info |
| `dim_time` | 365 | Temporal dimensions (full year) |
| `fact_measurements` | ~1,000 | Granular sensor reading events |

---

## Technology Stack

| Component | Technology | Version | Role |
|-----------|-----------|---------|------|
| Orchestration | Apache Airflow | 2.8.0 | DAG scheduling & monitoring |
| Data Lake | HDFS / Hadoop | 3.2.1 | Raw data durability |
| Processing | Apache Spark | 3.5.0 | Distributed transformation |
| Data Warehouse | Snowflake | Cloud | Analytics & OLAP |
| Metadata DB | PostgreSQL | 15 | Airflow backend |
| Containerization | Docker Compose | — | Infrastructure as code |
| Language | Python | 3.10 | All pipeline scripts |
| Serialization | Parquet | — | Columnar staging format |

---

## Project Structure

```
IOT_BigData/
├── dags/
│   └── smartcity_iot_pipeline.py        # Airflow DAG — 5 orchestrated tasks
│
├── scripts/
│   ├── sensor_data_generator.py         # Stage 1: Generate synthetic IoT data
│   ├── sensor_data_uploader.py          # Stage 2: Upload raw data to HDFS
│   ├── iot_data_processor.py            # Stage 3: Spark transformations
│   ├── load_to_dwh_iot.py               # Stage 4: Load to Snowflake
│   ├── iot_data_validation.py           # Stage 5: Data quality validation
│   └── schema.sql                       # Star schema DDL
│
├── data/
│   ├── sensors.csv                      # 100 generated sensor devices
│   ├── locations.csv                    # 20 city locations
│   ├── measurements.csv                 # ~1000 raw sensor readings
│   └── processed/
│       ├── dim_sensors.parquet
│       ├── dim_locations.parquet
│       ├── dim_time.parquet
│       └── fact_measurements.parquet
│
├── docker-compose.yml                   # Full infrastructure definition
├── Dockerfile.airflow                   # Custom Airflow image
├── requirements.txt                     # Python dependencies
└── README.md
```

---

## Prerequisites

- **Docker Desktop** v20.10+ with minimum **8GB RAM** allocated to Docker
- **WSL2** enabled (Windows) or Linux/macOS
- A **Snowflake** account (free trial works)

---

## Setup & Installation

### Step 1 — Create Snowflake resources

In a Snowflake worksheet, run:

```sql
CREATE DATABASE SMARTCITY_IOT_DWH;
USE DATABASE SMARTCITY_IOT_DWH;
CREATE SCHEMA IOT_ANALYTICS;
```

### Step 2 — Configure credentials

Edit `docker-compose.yml` and set the Snowflake environment variables under **both** `airflow-webserver` and `airflow-scheduler`:

```yaml
SNOWFLAKE_USER: "your_username"
SNOWFLAKE_PASSWORD: "your_password"
SNOWFLAKE_ACCOUNT: "abc12345.us-east-1"    # dot format, not dash
SNOWFLAKE_DATABASE: "SMARTCITY_IOT_DWH"
SNOWFLAKE_SCHEMA: "IOT_ANALYTICS"
SNOWFLAKE_WAREHOUSE: "COMPUTE_WH"
```

> **Finding your account identifier**: Snowflake UI → click your name (bottom-left) → the identifier shown uses dots, e.g. `orgname.accountname`.

### Step 3 — Start infrastructure

```bash
docker compose up -d

# Verify all services are running
docker compose ps
```

### Step 4 — Initialize Airflow database

```bash
# Init metadata DB
docker run --rm \
    --network iot_bigdata_smartcity-net \
    --env AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=postgresql+psycopg2://airflow:airflow@airflow-postgres/airflow \
    --env AIRFLOW__CORE__FERNET_KEY="j3r9Kt7E1T5m2P8cV4xR6yA0bD5fG9hN1qW3sU6iO8w=" \
    iot_bigdata-airflow-webserver \
    airflow db init

# Create admin user
docker run --rm \
    --network iot_bigdata_smartcity-net \
    --env AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=postgresql+psycopg2://airflow:airflow@airflow-postgres/airflow \
    --env AIRFLOW__CORE__FERNET_KEY="j3r9Kt7E1T5m2P8cV4xR6yA0bD5fG9hN1qW3sU6iO8w=" \
    iot_bigdata-airflow-webserver \
    airflow users create --username admin --password admin \
        --firstname Admin --lastname User --role Admin --email admin@example.com
```

---

## Running the Pipeline

### Service URLs

| Service | URL | Login |
|---------|-----|-------|
| Airflow UI | http://localhost:8082 | admin / admin |
| Spark Master | http://localhost:8081 | — |
| HDFS NameNode | http://localhost:9870 | — |

### Trigger the DAG

1. Open **http://localhost:8082**
2. Find `smartcity_iot_analytics_pipeline`
3. Click **▶ Trigger DAG**
4. Watch the Graph view — green = success, red = failed

**Expected runtime: 2–5 minutes**

### Expected Output (Validation Report)

```
VALIDATION 1: TABLE COMPLETENESS
  dim_sensors        →  100 rows
  dim_locations      →   20 rows
  dim_time           →  365 rows
  fact_measurements  →  ~995 rows

VALIDATION 2: ANOMALY SCORE STATISTICS
  avg: ~50.25  |  min: 0.15  |  max: 99.87

VALIDATION 3: REFERENTIAL INTEGRITY
  Orphan records: 0 ✓

VALIDATION COMPLETED SUCCESSFULLY
```

---

## Troubleshooting

| Symptom | Cause | Fix |
|---------|-------|-----|
| Airflow UI not loading / keeps restarting | DB not initialized | Re-run `airflow db init` step |
| `Incorrect username or password` (Snowflake) | Wrong credentials or account format | Check `SNOWFLAKE_ACCOUNT` — must use dots not dashes |
| `Object does not exist` on `USE DATABASE` | DB/schema not created in Snowflake | Run the `CREATE DATABASE` SQL in Snowflake worksheet |
| `Cannot perform DROP` without database | Session has no active database | Fixed in `load_to_dwh_iot.py` via `connect_args` |
| DAG shows import errors | Syntax error in a script | Run `docker exec airflow-scheduler airflow dags list-import-errors` |
| Port conflict | Another service on 8082/9870 | `lsof -i :8082` to identify and stop it |

---

## Shutdown

```bash
# Stop all containers (data is preserved)
docker compose down

# Full reset — removes all volumes and data
docker compose down -v
```

---

## Author

**Waleed seleim , Hisham Idris , Abanoub makram** — 2024
# SmartCity-IoT-Analytics-Platform
