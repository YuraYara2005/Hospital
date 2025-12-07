import json
import time
import pandas as pd
from datetime import datetime
from kafka import KafkaProducer

# --- Configuration ---
KAFKA_TOPIC = "raw_hospital_events"
KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
DATASET_PATH = "hospital_dataset.csv"

# BATCH SETTINGS
BATCH_SIZE = 10  # Send 10 records at a time
BATCH_INTERVAL = 5  # Wait 5 seconds between batches


def json_serializer(data):
    return json.dumps(data).encode("utf-8")


try:
    producer = KafkaProducer(
        bootstrap_servers=[KAFKA_BOOTSTRAP_SERVERS],
        value_serializer=json_serializer
    )
    print("Kafka Producer initialized.")
except Exception as e:
    print(f"Error initializing Kafka: {e}")
    exit(1)


def stream_data():
    print(f"Loading dataset from {DATASET_PATH}...")
    try:
        # Read the generated CSV
        df = pd.read_csv(DATASET_PATH)
        # Ensure we treat everything as string to avoid type errors
        df = df.astype(str)

        current_index = 0

        # Infinite Loop: Restart dataset when finished
        while True:
            # Calculate start and end of the batch
            end_index = current_index + BATCH_SIZE

            # Slice the dataframe to get the batch
            batch = df.iloc[current_index:end_index]

            if batch.empty:
                print("--- End of Dataset. Restarting... ---")
                current_index = 0
                continue

            print(f"\n--- Sending Batch of {len(batch)} records ---")

            for index, row in batch.iterrows():
                # Handle Dirty Data (Pandas 'nan' string to Python None)
                pid_value = row['PID']
                if pid_value.lower() == 'nan' or pid_value == '':
                    pid_value = None

                # Construct the message mapping CSV columns to JSON Schema
                event_record = {
                    "event_id": row['EventID'],  # Read from CSV
                    "patient_id": pid_value,  # Read from CSV (can be null)

                    # We use CURRENT TIME for the 'event_timestamp' so the Real-Time Dashboard works
                    "event_timestamp": datetime.now().isoformat(),

                    # We pass the historical CSV date just for record keeping (Optional)
                    "original_admission_date": row['AdmissionDate'],

                    "event_type": row['EventType'],  # Read from CSV
                    "department": row['Department'],  # Read from CSV
                    "bed_id": row['BedID'],  # Read from CSV
                    "wait_time_minutes": int(float(row['WaitTime'])),  # Read from CSV
                    "notes": row['TriageNotes']  # Read from CSV
                }

                producer.send(KAFKA_TOPIC, event_record)

            # Flush the batch to Kafka
            producer.flush()

            # Move index forward
            current_index += BATCH_SIZE

            print(f"Batch sent. Waiting {BATCH_INTERVAL} seconds...")
            time.sleep(BATCH_INTERVAL)

    except FileNotFoundError:
        print(f"Error: Could not find {DATASET_PATH}. Run generate_dataset.py first!")
    except KeyboardInterrupt:
        print("\nStreaming stopped.")
    except Exception as e:
        print(f"Error: {e}")


if __name__ == "__main__":
    stream_data()