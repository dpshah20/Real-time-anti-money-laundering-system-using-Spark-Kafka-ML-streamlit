# This script acts as the Kafka Producer for our AML system.
# As the project lead, its role is to simulate a live stream of financial
# transactions by reading them from a CSV file and sending them, one by one,
# to a Kafka topic.

# Key Actions:
# 1. Connects to a Kafka broker.
# 2. Reads the `transactions_test.csv` file.
# 3. Loops through each transaction, converts it to a JSON message.
# 4. Sends the message to the 'raw_transactions' topic.
# 5. Pauses briefly between messages to simulate a real-world stream.

import pandas as pd
from kafka import KafkaProducer
import json
import time
import os

print("--- Starting Kafka Producer ---")

# --- 1. Configuration ---
# The Kafka broker address. 'kafka:9092' is the standard hostname
# that will be used within our Docker network.
KAFKA_BROKER = 'kafka:9092'
# The topic to which we'll send the raw transaction data.
TOPIC_NAME = 'raw_transactions'
# The path to our test data. We assume it's mounted in a /data volume.
DATA_PATH = '/data/transactions_test.csv'

# --- 2. Initialize Kafka Producer ---
# We will continuously try to connect to Kafka until successful.
# This is crucial because in a Docker environment, the producer might
# start slightly before the Kafka broker is fully ready.
producer = None
while producer is None:
    try:
        producer = KafkaProducer(
            bootstrap_servers=[KAFKA_BROKER],
            # We encode our messages as JSON, so we use a json serializer.
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            # Set a timeout for connection attempts
            api_version=(0, 10, 2) # A common version that works well
        )
        print("Successfully connected to Kafka broker.")
    except Exception as e:
        print(f"Failed to connect to Kafka, retrying in 5 seconds... Error: {e}")
        time.sleep(5)


# --- 3. Load and Stream Data ---
try:
    print(f"Loading transaction data from {DATA_PATH}...")
    df_transactions = pd.read_csv(DATA_PATH, index_col=0)
    df_transactions.reset_index(inplace=True)
    df_transactions.rename(columns={'index': 'transactionId'}, inplace=True)

    print(f"Data loaded. Found {len(df_transactions)} transactions to stream.")

    # Loop through the DataFrame and send each row as a message
    for index, row in df_transactions.iterrows():
        # Convert the row to a dictionary, which can be serialized to JSON
        message = row.to_dict()
        
        # The 'key' helps Kafka distribute messages to partitions.
        # Using the transactionId as a key is a good practice.
        key = str(message['transactionId']).encode('utf-8')

        # Send the message
        producer.send(TOPIC_NAME, value=message, key=key)
        
        # Log to the console every 100 messages
        if (index + 1) % 100 == 0:
            print(f"Sent {index + 1}/{len(df_transactions)} messages to topic '{TOPIC_NAME}'")
        
        # Simulate a real-time stream by waiting for a short period
        time.sleep(0.05) # 50 milliseconds

    # Ensure all messages are sent before exiting
    producer.flush()
    print("\n--- All transactions have been successfully streamed. ---")

except FileNotFoundError:
    print(f"FATAL ERROR: The data file was not found at {DATA_PATH}.")
    print("Please ensure the 'data' volume is correctly mounted in Docker.")
except Exception as e:
    print(f"An unexpected error occurred: {e}")

finally:
    if producer:
        producer.close()
        print("Kafka producer closed.")
