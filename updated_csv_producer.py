import csv
import json
import os
import glob
import time
import mysql.connector
from google.cloud import pubsub_v1

# 1. Credentials & Configuration
files = glob.glob("*.json")
os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = files[0]

project_id = "grand-guru-477517-f8"
topic_name = "smartMeter" # Match your existing topic

# MySQL Connection Config (Using your GKE Service IP)
db_config = {
    'host': '',
    'user': 'usr',
    'password': 'sofe4630u',
    'database': 'Readings'
}

# 2. Initialize Publisher
publisher = pubsub_v1.PublisherClient()
topic_path = publisher.topic_path(project_id, topic_name)

def to_int(value):
    try: return int(float(value))
    except: return None

def to_float(value):
    try: return float(value)
    except: return None

# 3. Database Insertion Function
def save_to_db(record):
    try:
        conn = mysql.connector.connect(**db_config)
        cursor = conn.cursor()
        query = """INSERT INTO label_records 
                   (time_stamp, profile_name, temperature, humidity, pressure) 
                   VALUES (%s, %s, %s, %s, %s)"""
        values = (
            record['time'], 
            record['profileName'], 
            record['temperature'], 
            record['humidity'], 
            record['pressure']
        )
        cursor.execute(query, values)
        conn.commit()
        cursor.close()
        conn.close()
        return True
    except Exception as e:
        print(f"Error saving to MySQL: {e}")
        return False

# 4. Main Loop
with open('Labels(1).csv', 'r') as csvfile:
    csv_reader = csv.DictReader(csvfile)

    for row in csv_reader:
        record = {
            'time': to_int(row.get('time')),
            'profileName': row.get('profileName'),
            'temperature': to_float(row.get('temperature')),
            'humidity': to_float(row.get('humidity')),
            'pressure': to_float(row.get('pressure'))
        }

        # Step A: Save to Middle Stage (MySQL)
        if save_to_db(record):
            print(f"Stored in MySQL: {record['profileName']}")
            
            # Step B: Publish to Pub/Sub
            record_value = json.dumps(record).encode('utf-8')
            future = publisher.publish(topic_path, record_value)
            future.result()
            print(f"Published to Pub/Sub: {record['profileName']}")
        
        time.sleep(1) # Slow down for visibility