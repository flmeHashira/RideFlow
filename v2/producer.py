import polars as pl
import json
import time
import uuid
import random
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic
import os

# Read from environment, default to localhost for local Mac testing
KAFKA_BROKER = os.environ.get('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')

# Later in the code, use KAFKA_BROKER:
admin_client = AdminClient({'bootstrap.servers': KAFKA_BROKER})
producer = Producer({'bootstrap.servers': KAFKA_BROKER})

# Import V1 state machine
from src.simulator.generator import generate_trip_events

# Kafka Delivery Callback
def delivery_report(err, msg):
    """ Called once for each message produced to indicate delivery result. """
    if err is not None:
        print(f"❌ Delivery failed for message {msg.key()}: {err}")

# Kafka Topic Creation
def setup_kafka_topic():
    admin_client = AdminClient({'bootstrap.servers': KAFKA_BROKER})
    topic_name = 'ride_events'
    new_topic = NewTopic(topic_name, num_partitions=3, replication_factor=1)
    
    fs = admin_client.create_topics([new_topic])
    for topic, f in fs.items():
        try:
            f.result()
            print(f"✅ Topic {topic} created.")
        except Exception as e:
            if "already exists" in str(e).lower():
                print(f"✅ Topic {topic} already exists.")
            else:
                print(f"❌ Failed to create topic {topic}: {e}")

def main():
    # Ensure topic exists
    setup_kafka_topic()
    
    # Initialize Producer
    producer = Producer({'bootstrap.servers': KAFKA_BROKER})
    print("Producer connected to Kafka.")
    
    # 3. Load TLC Data (Sample 1000 rows for testing)
    df_trips = pl.scan_parquet("data/raw/yellow_tripdata_2024-01.parquet").filter(
        pl.col("tpep_pickup_datetime").dt.year() == 2024
    ).collect().sample(1000)
    
    driver_pool = [str(uuid.uuid4()) for _ in range(5000)]
    
    # 4. Tracking variables
    events_produced = 0
    start_time = time.time()
    
    # 5. Iterate through the trips
    for row in df_trips.iter_rows(named=True):
        driver_id = random.choice(driver_pool)
        events = generate_trip_events(row, driver_id)
        
        for event in events:
            # Serialize to JSON bytes
            value = json.dumps(event).encode('utf-8')
            # Use trip_id as the partition key
            key = event['trip_id'].encode('utf-8')
            
            # Asynchronously produce to Kafka
            producer.produce('ride_events', key=key, value=value, callback=delivery_report)
            
            # CRITICAL: Poll to flush the internal queue and trigger callbacks
            producer.poll(0)
            
            events_produced += 1
            
            if events_produced % 50000 == 0:
                end_time = time.time()
                print(f"Current processing speed: {50000/(end_time-start_time)} events/sec")
                start_time = end_time

            
    # 6. Final flush to ensure all messages are sent before exiting
    producer.flush()
    print(f"Finished! Total events produced: {events_produced}")

if __name__ == '__main__':
    main()