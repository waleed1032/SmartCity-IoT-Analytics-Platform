"""
Smart City IoT Analytics Warehouse Loader
"""

import os
from urllib.parse import quote_plus
import pandas as pd
from sqlalchemy import create_engine, text


def load_to_analytics_warehouse():

    SNOWFLAKE_USER      = os.getenv("SNOWFLAKE_USER")
    SNOWFLAKE_PASSWORD  = os.getenv("SNOWFLAKE_PASSWORD")
    SNOWFLAKE_ACCOUNT   = os.getenv("SNOWFLAKE_ACCOUNT")
    SNOWFLAKE_DATABASE  = os.getenv("SNOWFLAKE_DATABASE", "SMARTCITY_IOT_DWH")
    SNOWFLAKE_SCHEMA    = os.getenv("SNOWFLAKE_SCHEMA", "IOT_ANALYTICS")
    SNOWFLAKE_WAREHOUSE = os.getenv("SNOWFLAKE_WAREHOUSE", "COMPUTE_WH")

    missing = [
        k for k, v in {
            "SNOWFLAKE_USER":     SNOWFLAKE_USER,
            "SNOWFLAKE_PASSWORD": SNOWFLAKE_PASSWORD,
            "SNOWFLAKE_ACCOUNT":  SNOWFLAKE_ACCOUNT,
        }.items() if not v
    ]
    if missing:
        raise ValueError(f"Missing Snowflake environment variables: {missing}")

    encoded_password = quote_plus(SNOWFLAKE_PASSWORD)
    connection_string = (
        f"snowflake://{SNOWFLAKE_USER}:{encoded_password}"
        f"@{SNOWFLAKE_ACCOUNT}/{SNOWFLAKE_DATABASE}/{SNOWFLAKE_SCHEMA}"
        f"?warehouse={SNOWFLAKE_WAREHOUSE}"
    )
    engine = create_engine(
        connection_string,
        connect_args={
            "database": SNOWFLAKE_DATABASE,
            "schema": SNOWFLAKE_SCHEMA,
            "warehouse": SNOWFLAKE_WAREHOUSE,
        }
    )

    print("\n" + "=" * 70)
    print("LOADING IOT DATA INTO SNOWFLAKE DATA WAREHOUSE")
    print("=" * 70)

    try:
        print("\nPreparing warehouse (dropping existing tables)...")
        with engine.begin() as conn:
            conn.execute(text(f"USE DATABASE {SNOWFLAKE_DATABASE}"))
            conn.execute(text(f"USE SCHEMA {SNOWFLAKE_SCHEMA}"))
            conn.execute(text("DROP TABLE IF EXISTS fact_measurements"))
            conn.execute(text("DROP TABLE IF EXISTS dim_time"))
            conn.execute(text("DROP TABLE IF EXISTS dim_locations"))
            conn.execute(text("DROP TABLE IF EXISTS dim_sensors"))
        print("  All tables dropped")

        print("\nLoading dimension tables...")
        df_sensors = pd.read_parquet("/opt/airflow/data/processed/dim_sensors.parquet")
        df_sensors.to_sql("dim_sensors", engine, if_exists="replace", index=False, method="multi", chunksize=1000)
        print(f"  dim_sensors: {len(df_sensors)} rows loaded")

        df_locations = pd.read_parquet("/opt/airflow/data/processed/dim_locations.parquet")
        df_locations.to_sql("dim_locations", engine, if_exists="replace", index=False, method="multi", chunksize=1000)
        print(f"  dim_locations: {len(df_locations)} rows loaded")

        df_time = pd.read_parquet("/opt/airflow/data/processed/dim_time.parquet")
        df_time.to_sql("dim_time", engine, if_exists="replace", index=False, method="multi", chunksize=1000)
        print(f"  dim_time: {len(df_time)} rows loaded")

        print("\nLoading fact table...")
        df_measurements = pd.read_parquet("/opt/airflow/data/processed/fact_measurements.parquet")
        df_measurements.to_sql("fact_measurements", engine, if_exists="replace", index=False, method="multi", chunksize=1000)
        print(f"  fact_measurements: {len(df_measurements)} rows loaded")

        print("\nSNOWFLAKE LOADING COMPLETED SUCCESSFULLY")

    except Exception as e:
        print(f"\nERROR: {e}")
        raise

    finally:
        engine.dispose()


if __name__ == "__main__":
    load_to_analytics_warehouse()
