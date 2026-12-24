from __future__ import annotations

import json
import os
import time
from pathlib import Path
from datetime import datetime, timezone

from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

BROKER = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "rideflow_v2_scale_1m_20261219")
INPUT_FILE = Path(os.getenv(
    "CHAOS_EVENTS_FILE", "data/queue/v2/chaos/events.jsonl"
))
MANIFEST_FILE = Path(os.getenv(
    "PRODUCER_MANIFEST_FILE", "data/queue/v2/producer_manifest.json"
))
PROGRESS_INTERVAL = int(os.getenv("PROGRESS_INTERVAL", "50000"))
FLUSH_TIMEOUT_SECONDS = int(os.getenv("FLUSH_TIMEOUT_SECONDS", "900"))


def atomic_json(path: Path, payload: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    with tmp.open("w", encoding="utf-8") as f:
        json.dump(payload, f, indent=2, allow_nan=False)
        f.write("\n")
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)


def ensure_topic() -> None:
    admin = AdminClient({"bootstrap.servers": BROKER})
    futures = admin.create_topics([
        NewTopic(TOPIC, num_partitions=3, replication_factor=1)
    ])
    for topic, future in futures.items():
        try:
            future.result()
            print(f"Created topic: {topic}")
        except Exception as exc:
            if "already exists" not in str(exc).lower():
                raise
            print(f"Topic already exists: {topic}")


def get_high_watermarks() -> dict[str, int]:
    consumer = Consumer({
        "bootstrap.servers": BROKER,
        "group.id": f"rideflow-offset-probe-{os.getpid()}",
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
    })
    try:
        metadata = consumer.list_topics(TOPIC, timeout=30)
        topic_metadata = metadata.topics.get(TOPIC)
        if topic_metadata is None or topic_metadata.error is not None:
            raise RuntimeError(f"Cannot inspect Kafka topic {TOPIC}: {getattr(topic_metadata, 'error', None)}")
        offsets = {}
        for partition_id in sorted(topic_metadata.partitions):
            _low, high = consumer.get_watermark_offsets(
                TopicPartition(TOPIC, partition_id), timeout=30, cached=False
            )
            offsets[str(partition_id)] = int(high)
        return offsets
    finally:
        consumer.close()


def message_key(raw: str):
    try:
        event = json.loads(raw)
    except json.JSONDecodeError:
        return None
    if not isinstance(event, dict) or event.get("trip_id") is None:
        return None
    return str(event["trip_id"]).encode("utf-8")


def main() -> int:
    if not INPUT_FILE.is_file():
        raise FileNotFoundError(INPUT_FILE)
    if MANIFEST_FILE.exists():
        raise FileExistsError(
            f"Producer manifest already exists: {MANIFEST_FILE}. "
            "Use a fresh batch directory/topic for a retry; do not republish blindly."
        )

    ensure_topic()
    starting_offsets = get_high_watermarks()
    stats = {"queued": 0, "delivered": 0, "failed": 0, "unkeyed": 0}
    started = time.monotonic()

    producer = Producer({
        "bootstrap.servers": BROKER,
        "enable.idempotence": True,
        "acks": "all",
        "compression.type": "lz4",
        "linger.ms": 20,
        "batch.num.messages": 10000,
        "message.timeout.ms": 300000,
    })

    def delivery(err, msg):
        if err is not None:
            stats["failed"] += 1
            if stats["failed"] <= 20:
                print(f"DELIVERY ERROR: {err}")
        else:
            stats["delivered"] += 1

    with INPUT_FILE.open("r", encoding="utf-8") as src:
        for line_no, line in enumerate(src, 1):
            raw = line.rstrip("\r\n")
            if not raw.strip():
                continue
            key = message_key(raw)
            if key is None:
                stats["unkeyed"] += 1
            while True:
                try:
                    producer.produce(
                        TOPIC, key=key, value=raw.encode("utf-8"), callback=delivery
                    )
                    break
                except BufferError:
                    producer.poll(1)
            producer.poll(0)
            stats["queued"] += 1
            if stats["queued"] % PROGRESS_INTERVAL == 0:
                elapsed = time.monotonic() - started
                print(
                    f"Queued {stats['queued']:,} | delivered callbacks "
                    f"{stats['delivered']:,} | {stats['queued']/max(elapsed, 0.001):,.0f} records/sec"
                )

    pending = producer.flush(FLUSH_TIMEOUT_SECONDS)
    ending_offsets = get_high_watermarks()
    elapsed = time.monotonic() - started
    offset_delta = sum(
        ending_offsets[p] - starting_offsets[p] for p in starting_offsets
    )

    manifest = {
        "created_at_utc": datetime.now(timezone.utc).isoformat(),
        "topic": TOPIC,
        "bootstrap_servers": BROKER,
        "input_file": str(INPUT_FILE),
        "starting_offsets": starting_offsets,
        "ending_offsets": ending_offsets,
        "spark_starting_offsets": {TOPIC: starting_offsets},
        "spark_ending_offsets": {TOPIC: ending_offsets},
        "records_queued": stats["queued"],
        "records_delivered": stats["delivered"],
        "delivery_failures": stats["failed"],
        "records_without_key": stats["unkeyed"],
        "still_pending": pending,
        "offset_delta": offset_delta,
        "elapsed_seconds": round(elapsed, 3),
        "records_per_second": round(stats["queued"] / max(elapsed, 0.001), 2),
    }
    atomic_json(MANIFEST_FILE, manifest)

    print("\nPRODUCER SUMMARY")
    print(json.dumps(manifest, indent=2))

    if pending or stats["failed"] or stats["queued"] != stats["delivered"]:
        raise RuntimeError("Kafka delivery did not fully succeed. Do not continue with Bronze.")
    if offset_delta != stats["delivered"]:
        raise RuntimeError(
            f"Kafka offset delta {offset_delta:,} != delivered {stats['delivered']:,}. "
            "Check for another producer writing to this topic."
        )
    print("PRODUCER DELIVERY AND OFFSET RECONCILIATION: PASS")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
