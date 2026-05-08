"""
Smart City IoT Data Processor
Distributed data processing and transformation layer using Apache Spark.

This PySpark application:
1. Reads raw sensor data from HDFS
2. Performs data validation and cleaning
3. Structures data into Star Schema (fact + dimension tables)
4. Writes processed data to local staging for warehouse loading

Schema Pattern:
- FACT Table: fact_measurements (granular sensor readings)
- DIM Tables: dim_sensors, dim_locations, dim_time (contextual attributes)

Replaces: spark_processing.py
"""

import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, hour, dayofweek, month, year


def process_iot_measurements():
    """
    Orchestrates the distributed processing of IoT sensor measurements.
    Reads raw data from HDFS, applies transformations, and stages for warehouse loading.
    """
    
    # Initialize Spark Session with proper configuration for HDFS and local cluster
    spark = SparkSession.builder \
        .appName("SmartCityIoTProcessing") \
        .master("spark://spark-master:7077") \
        .config("spark.hadoop.fs.defaultFS", "hdfs://namenode:8020") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("ERROR")
    
    # Create output staging directory
    OUTPUT_DIR = "/opt/airflow/data/processed"
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    
    print("\n" + "="*70)
    print("🔄 SMART CITY IOT DATA PROCESSING JOB STARTED")
    print("="*70)
    
    try:
        # ============================================================================
        # STEP 1: DATA INGESTION - Read raw sensor data from HDFS
        # ============================================================================
        print("\n📖 STEP 1: Reading sensor data from HDFS Data Lake...")
        
        measurements_df = spark.read.csv(
            "hdfs://namenode:8020/user/airflow/sensor_data/measurements.csv",
            header=True,
            inferSchema=True
        )
        
        sensors_df = spark.read.csv(
            "hdfs://namenode:8020/user/airflow/sensor_data/sensors.csv",
            header=True,
            inferSchema=True
        )
        
        locations_df = spark.read.csv(
            "hdfs://namenode:8020/user/airflow/sensor_data/locations.csv",
            header=True,
            inferSchema=True
        )
        
        print(f"✓ Measurements: {measurements_df.count()} rows")
        print(f"✓ Sensors: {sensors_df.count()} rows")
        print(f"✓ Locations: {locations_df.count()} rows")
        
        # ============================================================================
        # STEP 2: DATA CLEANING - Handle data quality issues
        # ============================================================================
        print("\n🧹 STEP 2: Cleaning and validating sensor data...")
        
        # Remove measurements with null anomaly scores (data quality test cases)
        measurements_df_clean = measurements_df.dropna(subset=["anomaly_score"])
        rows_removed = measurements_df.count() - measurements_df_clean.count()
        print(f"✓ Removed {rows_removed} records with null anomaly scores")
        
        # ============================================================================
        # STEP 3: DIMENSIONAL SCHEMA CONSTRUCTION - Build Star Schema
        # ============================================================================
        print("\n⭐ STEP 3: Constructing Star Schema dimensions...")
        
        # Dimension: Sensors (Device Registry)
        dim_sensors = sensors_df.select(
            col("sensor_id"),
            col("sensor_name"),
            col("sensor_type"),
            col("location_id")
        )
        print(f"✓ dim_sensors: {dim_sensors.count()} unique sensors")
        
        # Dimension: Locations (Geographic Context)
        dim_locations = locations_df.select(
            col("location_id"),
            col("location_name"),
            col("district"),
            col("sensor_density")
        )
        print(f"✓ dim_locations: {dim_locations.count()} city districts")
        
        # Dimension: Time (Temporal Context)
        # Extract time components for time-series analysis and reporting
        dim_time = measurements_df_clean.select(
            col("measurement_date").alias("date"),
            hour(col("measurement_time")).alias("hour"),
            dayofweek(col("measurement_date")).alias("day_of_week"),
            month(col("measurement_date")).alias("month"),
            year(col("measurement_date")).alias("year")
        ).dropDuplicates(["date", "hour"])
        print(f"✓ dim_time: {dim_time.count()} unique date-hour combinations")
        
        # Fact Table: Measurements (Quantitative Events)
        # Central fact table storing granular sensor readings
        fact_measurements = measurements_df_clean.select(
            col("measurement_id"),
            col("sensor_id"),
            col("location_id"),
            col("measurement_date").alias("measurement_date_key"),
            hour(col("measurement_time")).alias("measurement_hour_key"),
            col("reading_count"),
            col("anomaly_score")
        )
        print(f"✓ fact_measurements: {fact_measurements.count()} sensor readings")
        
        # ============================================================================
        # STEP 4: DATA PERSISTENCE - Write to local staging for DWH loading
        # ============================================================================
        print("\n💾 STEP 4: Staging processed data for warehouse loading...")
        
        # Note: Using local Parquet storage via Pandas instead of direct HDFS writes
        # avoids permission issues in containerized environments
        
        dim_sensors.toPandas().to_parquet(f"{OUTPUT_DIR}/dim_sensors.parquet")
        print(f"✓ Staged: dim_sensors.parquet ({dim_sensors.count()} rows)")
        
        dim_locations.toPandas().to_parquet(f"{OUTPUT_DIR}/dim_locations.parquet")
        print(f"✓ Staged: dim_locations.parquet ({dim_locations.count()} rows)")
        
        dim_time.toPandas().to_parquet(f"{OUTPUT_DIR}/dim_time.parquet")
        print(f"✓ Staged: dim_time.parquet ({dim_time.count()} rows)")
        
        fact_measurements.toPandas().to_parquet(f"{OUTPUT_DIR}/fact_measurements.parquet")
        print(f"✓ Staged: fact_measurements.parquet ({fact_measurements.count()} rows)")
        
        print("\n" + "="*70)
        print("✅ SMART CITY IOT DATA PROCESSING COMPLETED SUCCESSFULLY")
        print("="*70)
        print(f"\nProcessed Data Summary:")
        print(f"  • Measurements processed: {fact_measurements.count()}")
        print(f"  • Sensor devices catalogued: {dim_sensors.count()}")
        print(f"  • City locations covered: {dim_locations.count()}")
        print(f"  • Temporal dimensions: {dim_time.count()} unique periods")
        print(f"\nOutput location: {OUTPUT_DIR}/")
        
    except Exception as e:
        print(f"\n❌ ERROR during IoT data processing: {e}")
        raise
    
    finally:
        spark.stop()
