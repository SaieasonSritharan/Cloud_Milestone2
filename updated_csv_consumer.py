from google.cloud import pubsub_v1
import glob
import json
import os
import mysql.connector

# 1. Automatic Credential Setup
# Finds the JSON service account key in the current directory
files = glob.glob("*.json")
if not files:
    print("Error: No JSON service account key found.")
    exit(1)
os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = files[0]

# 2. Configuration
project_id = "grand-guru-477517-f8"
topic_name = "smartMeter"
subscription_id = "smartMeter-sub"

# MySQL Connection Config (Matches your GKE Service IP)
db_config = {
    'host': '',
    'user': 'usr',
    'password': 'sofe4630u',
    'database': 'Readings'
}

# 3. Initialize Subscriber
subscriber = pubsub_v1.SubscriberClient()
subscription_path = subscriber.subscription_path(project_id, subscription_id)

print(f"Listening for messages on {subscription_path}...\n")

def callback(message: pubsub_v1.subscriber.message.Message) -> None:
    # Deserialize the message
    message_data = json.loads(message.data.decode('utf-8'))
    
    profile_name = message_data.get('profileName')
    time_stamp = message_data.get('time')

    print(f"Consumed record: {profile_name} (Timestamp: {time_stamp})")

    # 4. Update the "Middle Stage" (MySQL)
    try:
        # Establish connection to the database
        conn = mysql.connector.connect(**db_config)
        cursor = conn.cursor()
        
        # SQL query to mark this specific record as processed
        query = "UPDATE label_records SET status = 'processed' WHERE profile_name = %s AND time_stamp = %s"
        cursor.execute(query, (profile_name, time_stamp))
        
        conn.commit()
        cursor.close()
        conn.close()
        print(f"  Successfully updated MySQL status to 'processed'.")
    
    except Exception as e:
        print(f"  Failed to update MySQL storage: {e}")

    # 5. Acknowledge the message to Pub/Sub
    message.ack()

# 6. Keep the consumer running
with subscriber:
    streaming_pull_future = subscriber.subscribe(subscription_path, callback=callback)
    try:
        streaming_pull_future.result()
    except KeyboardInterrupt:
        streaming_pull_future.cancel()
        print("\nConsumer stopped.")