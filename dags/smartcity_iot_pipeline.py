"""
Smart City IoT Analytics Pipeline
Enterprise-Grade Apache Airflow DAG for IoT Sensor Data Processing

Pipeline Stages:
1. ingest_sensor_data: Generate synthetic IoT sensor measurements
2. upload_to_data_lake: Persist raw data to HDFS
3. process_iot_measurements: Transform to Star Schema (Spark)
4. load_to_analytics_warehouse: Load into PostgreSQL DWH
5. validate_iot_data_quality: Quality assurance checks

Technologies:
- Orchestrator: Apache Airflow 2.8.0
- Data Lake: HDFS (Hadoop 3.2.1)
- Processing: Apache Spark 3.5.0
- Warehouse: PostgreSQL 15 (Snowflake mock)
- Language: Python 3.10

Replaces: dags/ecommerce_pipeline.py
"""

from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import sys

# Add scripts directory to Python path
sys.path.insert(0, "/opt/airflow/scripts")

# Import pipeline functions
from sensor_data_generator import generate_sensor_data_main
from sensor_data_uploader import upload_to_data_lake
from iot_data_processor import process_iot_measurements
from load_to_dwh_iot import load_to_analytics_warehouse
from iot_data_validation import validate_iot_data_quality


# DAG Configuration
default_args = {
    "owner": "data_engineering_team",
    "depends_on_past": False,
    "start_date": datetime(2024, 1, 1),
    "retries": 1,
    "retry_delay": 0
}

# Define DAG
with DAG(
    "smartcity_iot_analytics_pipeline",
    default_args=default_args,
    schedule_interval=None,  # Manual trigger for on-demand execution
    catchup=False,
    tags=["iot", "analytics", "smartcity", "production"]
) as dag:
    """
    Smart City IoT Analytics Pipeline
    
    Orchestrates the complete flow of IoT sensor data from ingestion through
    analytics. Each task is a critical stage in the data pipeline lifecycle.
    """
    
    # ========================================================================
    # STAGE 1: DATA INGESTION
    # ========================================================================
    task_ingest = PythonOperator(
        task_id="ingest_sensor_data",
        python_callable=generate_sensor_data_main,
        doc="""
        Generate synthetic IoT sensor data
        
        Outputs:
        - sensors.csv: 100 IoT devices
        - locations.csv: 20 city districts
        - measurements.csv: 1000 sensor readings
        """
    )
    
    # ========================================================================
    # STAGE 2: DATA LAKE PERSISTENCE
    # ========================================================================
    task_upload = PythonOperator(
        task_id="upload_to_data_lake",
        python_callable=upload_to_data_lake,
        doc="""
        Upload raw sensor data to HDFS
        
        Storage: /user/airflow/sensor_data/
        Ensures durability and accessibility for distributed processing
        """
    )
    
    # ========================================================================
    # STAGE 3: DISTRIBUTED PROCESSING
    # ========================================================================
    task_process = PythonOperator(
        task_id="process_iot_measurements",
        python_callable=process_iot_measurements,
        doc="""
        Transform raw IoT data to Star Schema using Apache Spark
        
        Outputs:
        - dim_sensors.parquet: Sensor registry
        - dim_locations.parquet: Geographic dimensions
        - dim_time.parquet: Temporal dimensions
        - fact_measurements.parquet: Fact events
        """
    )
    
    # ========================================================================
    # STAGE 4: DATA WAREHOUSE LOADING
    # ========================================================================
    task_load = PythonOperator(
        task_id="load_to_analytics_warehouse",
        python_callable=load_to_analytics_warehouse,
        doc="""
        Load processed data into IoT Analytics Data Warehouse (PostgreSQL)
        
        Database: SMARTCITY_IOT_DWH
        Creates star schema for OLAP analytics and reporting
        """
    )
    
    # ========================================================================
    # STAGE 5: DATA QUALITY VALIDATION
    # ========================================================================
    task_validate = PythonOperator(
        task_id="validate_iot_data_quality",
        python_callable=validate_iot_data_quality,
        doc="""
        Execute comprehensive data quality and integrity checks
        
        Validates:
        - Table completeness
        - Referential integrity
        - Data distribution
        - Anomaly statistics
        """
    )
    
    # ========================================================================
    # PIPELINE ORCHESTRATION
    # ========================================================================
    # Define linear dependency chain (each stage depends on previous)
    task_ingest >> task_upload >> task_process >> task_load >> task_validate
