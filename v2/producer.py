import json
import os
import time

from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic


# Configuration
KAFKA_BROKER = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC_NAME = os.getenv("KAFKA_TOPIC", "ride_events").strip()

INPUT_FILE = os.getenv(
    "CHAOS_EVENTS_FILE",
    "data/queue/v2/chaos/events.jsonl"
)

EVENTS_PER_SECOND = float(os.getenv("EVENTS_PER_SECOND", "0"))
PROGRESS_INTERVAL = 5000
FLUSH_TIMEOUT_SECONDS = 30


# Kafka Delivery Callback
def delivery_report(err, msg, stats):
    if err is not None:
        stats["failed"] += 1
        print(f"❌ Delivery failed: {err}")
    else:
        stats["delivered"] += 1


# Kafka Topic Creation
def setup_kafka_topic():
    admin_client = AdminClient({
        "bootstrap.servers": KAFKA_BROKER
    })

    new_topic = NewTopic(
        TOPIC_NAME,
        num_partitions=3,
        replication_factor=1
    )

    futures = admin_client.create_topics([new_topic])

    for topic, future in futures.items():
        try:
            future.result()
            print(f"✅ Topic {topic} created.")

        except Exception as e:
            if "already exists" in str(e).lower():
                print(f"✅ Topic {topic} already exists.")
            else:
                raise RuntimeError(
                    f"❌ Failed to create topic {topic}: {e}"
                )


# Extract trip_id for the Kafka message key.
# Do not re-serialize or modify the original event.
def get_message_key(raw_event):
    try:
        event = json.loads(raw_event)
    except json.JSONDecodeError:
        return None

    if not isinstance(event, dict):
        return None

    trip_id = event.get("trip_id")

    if trip_id is None:
        return None

    return str(trip_id).encode("utf-8")


def main():
    if not TOPIC_NAME:
        raise ValueError("KAFKA_TOPIC must be a non-empty Kafka topic name.")

    if EVENTS_PER_SECOND < 0:
        raise ValueError("EVENTS_PER_SECOND cannot be negative.")

    if EVENTS_PER_SECOND > 0:
        print(f"Publishing rate: {EVENTS_PER_SECOND} events/sec")
    else:
        print("Publishing rate: unlimited")

    print(f"Input: {INPUT_FILE}")
    print(f"Kafka broker: {KAFKA_BROKER}")

    setup_kafka_topic()

    producer = Producer({
        "bootstrap.servers": KAFKA_BROKER,
        "enable.idempotence": True,
        "acks": "all"
    })

    stats = {
        "delivered": 0,
        "failed": 0,
        "unkeyed": 0
    }

    callback = lambda err, msg: delivery_report(err, msg, stats)

    events_queued = 0
    start_time = time.monotonic()

    try:
        with open(INPUT_FILE, "r", encoding="utf-8") as file:

            for line_number, line in enumerate(file, start=1):
                raw_event = line.rstrip("\r\n")

                if not raw_event.strip():
                    continue

                # Preserve the original JSON as the Kafka message value.
                value = raw_event.encode("utf-8")

                # Extract trip_id without changing the event.
                key = get_message_key(raw_event)

                if key is None:
                    stats["unkeyed"] += 1

                # Handle a full producer queue without dropping messages.
                while True:
                    try:
                        producer.produce(
                            TOPIC_NAME,
                            key=key,
                            value=value,
                            callback=callback
                        )
                        break

                    except BufferError:
                        producer.poll(1)

                producer.poll(0)
                events_queued += 1

                if events_queued % PROGRESS_INTERVAL == 0:
                    elapsed = time.monotonic() - start_time
                    speed = events_queued / elapsed if elapsed > 0 else 0

                    print(
                        f"Queued: {events_queued:,} | "
                        f"Rate: {speed:.1f} events/sec"
                    )

                if EVENTS_PER_SECOND > 0:
                    time.sleep(1 / EVENTS_PER_SECOND)

    finally:
        # Wait for outstanding messages and trigger delivery callbacks.
        pending = producer.flush(FLUSH_TIMEOUT_SECONDS)

    elapsed = time.monotonic() - start_time

    print("\n========== Producer Summary ==========")
    print(f"Records queued:     {events_queued:,}")
    print(f"Records delivered:  {stats['delivered']:,}")
    print(f"Delivery failures:  {stats['failed']:,}")
    print(f"Records without key:{stats['unkeyed']:,}")
    print(f"Still pending:      {pending:,}")
    print(f"Elapsed time:       {elapsed:.2f} seconds")

    if (
        pending > 0
        or stats["failed"] > 0
        or stats["delivered"] != events_queued
    ):
        print(
            "❌ Producer finished with delivery issues. "
            f"Queued={events_queued}, delivered={stats['delivered']}, "
            f"failed={stats['failed']}, pending={pending}."
        )
        return 1

    print("✅ All records delivered successfully.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())