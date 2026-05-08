
"""
Smart City IoT Data Warehouse Validation
"""

import os
from urllib.parse import quote_plus
import pandas as pd
from sqlalchemy import create_engine, text


def validate_iot_data_quality():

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
            "schema":   SNOWFLAKE_SCHEMA,
            "warehouse": SNOWFLAKE_WAREHOUSE,
        }
    )

    print("\n" + "="*80)
    print("SMART CITY IOT DATA WAREHOUSE VALIDATION REPORT")
    print("="*80)

    try:
        with engine.begin() as conn:
            conn.execute(text(f"USE DATABASE {SNOWFLAKE_DATABASE}"))
            conn.execute(text(f"USE SCHEMA {SNOWFLAKE_SCHEMA}"))

        # VALIDATION 1: Table Completeness
        print("\nVALIDATION 1: TABLE COMPLETENESS")
        print("-" * 80)
        query_row_counts = """
            SELECT 'dim_sensors' as table_name, COUNT(*) as record_count FROM dim_sensors
            UNION ALL SELECT 'dim_locations', COUNT(*) FROM dim_locations
            UNION ALL SELECT 'dim_time', COUNT(*) FROM dim_time
            UNION ALL SELECT 'fact_measurements', COUNT(*) FROM fact_measurements
            ORDER BY table_name
        """
        df_counts = pd.read_sql(query_row_counts, engine)
        print(df_counts.to_string(index=False))
        print(f"\nTotal warehouse records: {df_counts['record_count'].sum():,}")

        # VALIDATION 2: Anomaly Stats
        print("\nVALIDATION 2: SENSOR ANOMALY SCORE STATISTICS")
        print("-" * 80)
        query_anomaly = """
            SELECT
                ROUND(AVG(anomaly_score), 2) as avg_anomaly_score,
                ROUND(MIN(anomaly_score), 2) as min_anomaly_score,
                ROUND(MAX(anomaly_score), 2) as max_anomaly_score,
                COUNT(*) as total_measurements,
                COUNT(DISTINCT sensor_id) as unique_sensors
            FROM fact_measurements
        """
        df_anomaly = pd.read_sql(query_anomaly, engine)
        print(df_anomaly.to_string(index=False))

        # VALIDATION 3: District Coverage
        print("\nVALIDATION 3: SENSOR COVERAGE BY DISTRICT")
        print("-" * 80)
        query_district = """
            SELECT
                l.district,
                COUNT(DISTINCT m.sensor_id) as active_sensors,
                COUNT(m.measurement_id) as total_readings,
                ROUND(AVG(m.anomaly_score), 2) as avg_anomaly_score
            FROM fact_measurements m
            JOIN dim_locations l ON m.location_id = l.location_id
            GROUP BY l.district
            ORDER BY total_readings DESC
        """
        df_district = pd.read_sql(query_district, engine)
        print(df_district.to_string(index=False))

        # VALIDATION 4: Referential Integrity
        print("\nVALIDATION 4: REFERENTIAL INTEGRITY CHECK")
        print("-" * 80)
        query_integrity = """
            SELECT
                (SELECT COUNT(*) FROM fact_measurements) as total_measurements,
                (SELECT COUNT(*) FROM fact_measurements m
                 WHERE NOT EXISTS (SELECT 1 FROM dim_sensors s WHERE s.sensor_id = m.sensor_id)
                ) as orphan_sensor_refs,
                (SELECT COUNT(*) FROM fact_measurements m
                 WHERE NOT EXISTS (SELECT 1 FROM dim_locations l WHERE l.location_id = m.location_id)
                ) as orphan_location_refs
        """
        df_integrity = pd.read_sql(query_integrity, engine)
        orphan_count = df_integrity['orphan_sensor_refs'].values[0] + df_integrity['orphan_location_refs'].values[0]
        if orphan_count == 0:
            print("SUCCESS: All measurements have valid references. Orphan records: 0")
        else:
            print(f"WARNING: Found {orphan_count} orphan records")

        print("\n" + "="*80)
        print("VALIDATION COMPLETED SUCCESSFULLY")
        print("="*80)

    except Exception as e:
        print(f"\nERROR: {e}")
        raise

    finally:
        engine.dispose()


if __name__ == "__main__":
    validate_iot_data_quality()
