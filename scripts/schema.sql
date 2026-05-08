-- ============================================================================
-- Smart City IoT Analytics Data Warehouse Schema
-- ============================================================================
-- This schema defines the star schema for IoT sensor data analytics
-- Database: SMARTCITY_IOT_DWH
-- Purpose: Enable comprehensive analysis of city-wide IoT sensor networks
-- ============================================================================

-- Create Schema
CREATE SCHEMA IF NOT EXISTS iot_analytics;

-- ============================================================================
-- DIMENSION TABLES
-- ============================================================================

-- Dimension: Sensors (IoT Device Registry)
-- Contains metadata about IoT sensors deployed across the city
-- Each sensor measures one or more environmental variables
CREATE TABLE IF NOT EXISTS dim_sensors (
    sensor_id INT PRIMARY KEY,
    sensor_name VARCHAR(100) NOT NULL,
    sensor_type VARCHAR(50) NOT NULL,  -- Temperature, AirQuality, TrafficFlow, NoiseLevels, Humidity
    location_id INT NOT NULL
);

-- Dimension: Locations (Geographic Context)
-- Contains city locations, districts, and sensor distribution density
-- Enables geographic aggregation and rollup analysis
CREATE TABLE IF NOT EXISTS dim_locations (
    location_id INT PRIMARY KEY,
    location_name VARCHAR(100) NOT NULL,
    district VARCHAR(50) NOT NULL,  -- North, South, East, West, Central
    sensor_density DECIMAL(10, 2)   -- Sensors per square kilometer
);

-- Dimension: Time (Temporal Context)
-- Contains all unique date-hour combinations for time-series analysis
-- Supports trend analysis, seasonal patterns, and temporal queries
CREATE TABLE IF NOT EXISTS dim_time (
    date DATE PRIMARY KEY,
    hour INT NOT NULL,
    day_of_week INT,       -- 1=Sunday, 7=Saturday
    month INT,
    year INT
);

-- ============================================================================
-- FACT TABLE
-- ============================================================================

-- Fact: Measurements (Sensor Reading Events)
-- Central fact table storing granular IoT sensor measurements
-- Each row represents one sensor reading event at a specific time
-- Enables detailed analytics, anomaly detection, and trend analysis
CREATE TABLE IF NOT EXISTS fact_measurements (
    measurement_id INT PRIMARY KEY,
    sensor_id INT NOT NULL,
    location_id INT NOT NULL,
    measurement_date_key DATE NOT NULL,
    measurement_hour_key INT NOT NULL,
    reading_count INT,             -- Number of raw readings aggregated
    anomaly_score DECIMAL(10, 2),  -- Anomaly detection score (0-100)
    
    -- Foreign Key Constraints for Referential Integrity
    FOREIGN KEY (sensor_id) REFERENCES dim_sensors(sensor_id),
    FOREIGN KEY (location_id) REFERENCES dim_locations(location_id)
);

-- ============================================================================
-- INDEXES FOR PERFORMANCE
-- ============================================================================

-- Fact table indexes for common query patterns
CREATE INDEX idx_fact_measurements_sensor_id ON fact_measurements(sensor_id);
CREATE INDEX idx_fact_measurements_location_id ON fact_measurements(location_id);
CREATE INDEX idx_fact_measurements_date ON fact_measurements(measurement_date_key);
CREATE INDEX idx_fact_measurements_anomaly ON fact_measurements(anomaly_score);

-- ============================================================================
-- COMMENTS & DOCUMENTATION
-- ============================================================================
-- Star Schema Design:
--   - 3 Dimension Tables (Sensors, Locations, Time)
--   - 1 Fact Table (Measurements)
--   - Enables OLAP analytics and dimensional analysis
--
-- Key Metrics:
--   - Sensor Coverage: City-wide distributed IoT network
--   - Data Granularity: Hourly measurements across 365 days
--   - Fact Rows: ~1000 measurements per load cycle
--
-- Typical Queries:
--   - Anomalies by district and time period
--   - Sensor uptime and reliability metrics
--   - Environmental trends and patterns
--   - Infrastructure health monitoring
-- ============================================================================