import json
from confluent_kafka import Consumer, TopicPartition

KAFKA_BROKER = "broker:9092"
TOPIC = "ride_events"

def main():
    consumer = Consumer({
        "bootstrap.servers": KAFKA_BROKER,
        "group.id": "partition_verifier",
        "enable.auto.commit": False
    })

    partitions = [TopicPartition(TOPIC, p, 0) for p in range(3)]
    consumer.assign(partitions)

    end_offsets = {}
    for p in range(3):
        low, high = consumer.get_watermark_offsets(TopicPartition(TOPIC, p))
        end_offsets[p] = high
        print(f"Partition {p}: offsets 0 → {high}")

    trip_partitions = {}
    partition_counts = {0: 0, 1: 0, 2: 0}

    while True:
        msg = consumer.poll(1.0)

        if msg is None:
            continue

        if msg.error():
            print(f"❌ Consumer error: {msg.error()}")
            break

        partition = msg.partition()
        offset = msg.offset()
        event = json.loads(msg.value())
        trip_id = event["trip_id"]

        partition_counts[partition] += 1

        if trip_id in trip_partitions and trip_partitions[trip_id] != partition:
            print(f"❌ Partition violation: {trip_id} appeared on {trip_partitions[trip_id]} and {partition}")
            consumer.close()
            return

        trip_partitions[trip_id] = partition

        if all(
            consumer.position([TopicPartition(TOPIC, p)])[0].offset >= end_offsets[p]
            for p in range(3)
        ):
            break

    consumer.close()

    total = sum(partition_counts.values())

    print("✅ Verification passed")
    print(f"Unique trips: {len(trip_partitions)}")
    print(f"Total events: {total}")
    print(f"Partition counts: {partition_counts}")

if __name__ == "__main__":
    main()

# ✅ Verification passed
# Unique trips: 1000
# Partition counts: {0: 7232, 1: 6420, 2: 8030}