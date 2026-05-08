"""
Smart City IoT Data Generator
Generates synthetic sensor readings from a distributed network of urban IoT devices
monitoring temperature, air quality, traffic flow, noise levels, and humidity across
multiple city locations/districts.
"""

import csv
import random
import os
from datetime import datetime, timedelta


def generate_sensor_data_main():
    """
    Generates realistic synthetic IoT sensor measurement data.
    - 100 sensors distributed across 20 city locations
    - 1000 measurements with realistic temporal and value distributions
    - Simulated sensor types: Temperature, AirQuality, TrafficFlow, NoiseLevels, Humidity
    - 5 intentional null values for data quality validation testing
    """
    OUTPUT_DIR = "/opt/airflow/data"
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    random.seed(42)
    
    # Generate Sensors (IoT Devices)
    # Replaces: customers.csv
    sensor_types = ["Temperature", "AirQuality", "TrafficFlow", "NoiseLevels", "Humidity"]
    sensors = [
        [
            i,
            f"sensor_{i:03d}",
            random.choice(sensor_types),
            random.randint(1, 20)  # location_id
        ]
        for i in range(1, 101)
    ]
    
    with open(f"{OUTPUT_DIR}/sensors.csv", "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["sensor_id", "sensor_name", "sensor_type", "location_id"])
        writer.writerows(sensors)
    
    print("✓ Generated sensors.csv (100 sensors)")
    
    # Generate Locations (City Districts/Areas)
    # Replaces: products.csv
    districts = ["North", "South", "East", "West", "Central"]
    location_names = [
        "Downtown", "Harbor", "Park District", "Airport Zone", "Industrial Area",
        "Residential North", "Residential South", "University Campus", "Shopping District",
        "Tech Hub", "Waterfront", "Green Belt", "Transit Hub", "Business Park",
        "Historic District", "Medical District", "Entertainment Zone", "Port Area",
        "Suburban North", "Suburban South"
    ]
    
    locations = [
        [
            i,
            location_names[i-1],
            random.choice(districts),
            round(random.uniform(3.5, 25.5), 2)  # sensor_density (sensors per sq km)
        ]
        for i in range(1, 21)
    ]
    
    with open(f"{OUTPUT_DIR}/locations.csv", "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["location_id", "location_name", "district", "sensor_density"])
        writer.writerows(locations)
    
    print("✓ Generated locations.csv (20 city locations)")
    
    # Generate Measurements (Sensor Readings)
    # Replaces: sales.csv
    measurements = []
    base_date = datetime(2024, 1, 1)
    
    for i in range(1, 1001):
        # Random temporal distribution across the year
        measurement_date = base_date + timedelta(days=random.randint(0, 364))
        
        # Random sensor and location
        sensor_id = random.randint(1, 100)
        location_id = random.randint(1, 20)
        
        # Realistic measurement values
        reading_count = random.randint(1, 100)  # Number of raw readings aggregated
        
        # Anomaly score: 0-100 representing deviation from normal (higher = more anomalous)
        # Will be null for 5 records to test data quality validation
        anomaly_score = None if i in [100, 250, 500, 750, 950] else round(random.uniform(0.0, 100.0), 2)
        
        # Time component (HH:MM:SS)
        measurement_time = measurement_date.strftime("%H:%M:%S")
        
        measurements.append([
            i,                              # measurement_id
            sensor_id,                      # sensor_id
            location_id,                    # location_id
            measurement_date.strftime("%Y-%m-%d"),  # measurement_date
            measurement_time,               # measurement_time
            reading_count,                  # reading_count (aggregated readings)
            anomaly_score                   # anomaly_score (NULL for 5 records)
        ])
    
    with open(f"{OUTPUT_DIR}/measurements.csv", "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow([
            "measurement_id", "sensor_id", "location_id", "measurement_date",
            "measurement_time", "reading_count", "anomaly_score"
        ])
        writer.writerows(measurements)
    
    print("✓ Generated measurements.csv (1000 sensor measurements)")
    print("\n✅ IoT Sensor Data Generation Completed Successfully")
    print(f"   - Sensors generated: 100")
    print(f"   - Locations covered: 20 city districts")
    print(f"   - Measurements recorded: 1000")
    print(f"   - Intentional null values (for QA testing): 5")
    print(f"   - Date range: 2024-01-01 to 2024-12-31")
