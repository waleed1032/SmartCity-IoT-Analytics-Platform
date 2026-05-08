"""
Smart City IoT Data Lake Uploader
Uploads sensor measurement data from the ingestion layer to HDFS (distributed file system)
for durable, scalable raw data storage before distributed processing.

Replaces: hdfs_client.py
Handles sensor data files: sensors.csv, locations.csv, measurements.csv
HDFS base path: /user/airflow/sensor_data/
"""

import time
from hdfs import InsecureClient


def upload_to_data_lake():
    """
    Uploads raw IoT sensor data files to HDFS with retry logic for HDFS initialization.
    Ensures data persistence and accessibility for downstream Spark jobs.
    """
    client = InsecureClient("http://namenode:9870", user="root")
    
    print("⏳ Waiting for HDFS Data Lake to be ready...")
    
    # Retry logic: HDFS enters safemode on startup and needs 20-60 seconds to exit
    for attempt in range(30):
        try:
            if client.status("/"):
                print("✅ HDFS Data Lake is ready for writes")
                break
        except Exception as e:
            if attempt < 29:
                time.sleep(2)
            else:
                raise Exception(f"HDFS failed to initialize after 60 seconds: {e}")
    
    # Create directory structure
    client.makedirs("/user/airflow/sensor_data", permission="755")
    print("📁 Created HDFS directory: /user/airflow/sensor_data")
    
    # Files to upload (local → HDFS)
    files_to_upload = [
        "sensors.csv",
        "locations.csv",
        "measurements.csv"
    ]
    
    # Upload each sensor data file
    for filename in files_to_upload:
        try:
            local_path = f"/opt/airflow/data/{filename}"
            hdfs_path = f"/user/airflow/sensor_data/{filename}"
            
            client.upload(hdfs_path, local_path, overwrite=True)
            print(f"✓ Uploaded {filename} → HDFS: {hdfs_path}")
            
        except Exception as e:
            print(f"✗ Error uploading {filename}: {e}")
            raise
    
    print("\n✅ All sensor data files successfully uploaded to HDFS Data Lake")
