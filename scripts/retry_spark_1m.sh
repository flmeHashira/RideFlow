#!/usr/bin/env bash
set -Eeuo pipefail

# Run from RideFlow repository root. This retries ONLY the failed Spark stage.
RUN_ID="scale_1m_20261219"
TOPIC="rideflow_v2_scale_1m_20261219"
BATCH_ID="batch_000001"
BASE="data/queue/v2/${RUN_ID}"
CLEAN_MANIFEST="${BASE}/clean_batches/${BATCH_ID}/manifest.json"
CHAOS_DIR="${BASE}/chaos_batches/${BATCH_ID}"
CHAOS_MANIFEST="${CHAOS_DIR}/manifest.json"
PRODUCER_MANIFEST="${CHAOS_DIR}/producer_manifest.json"
LANDING_DIR="data/landing/${RUN_ID}"

for f in "$CLEAN_MANIFEST" "$CHAOS_MANIFEST" "$PRODUCER_MANIFEST"; do
  [[ -f "$f" ]] || { echo "Required manifest missing: $f" >&2; exit 2; }
done

# Spark failed before the Parquet write began. Still refuse to touch any path
# that exists, including a possible partial output from another attempt.
if [[ -e "$LANDING_DIR" ]]; then
  echo "Refusing to overwrite existing landing path: $LANDING_DIR" >&2
  echo "Inspect it before choosing a new output path." >&2
  exit 2
fi

# Validate successful upstream stages and obtain exact offset boundaries.
# Use a temp file + read so this works with macOS's default Bash 3.2 (no readarray).
META_FILE="$(mktemp)"
trap 'rm -f "$META_FILE"' EXIT
python3 - "$CLEAN_MANIFEST" "$CHAOS_MANIFEST" "$PRODUCER_MANIFEST" > "$META_FILE" <<'PYCODE'
import json, sys
clean, chaos, producer = [json.load(open(p, encoding="utf-8")) for p in sys.argv[1:]]
checks = {
    "clean_to_chaos": clean["events_written_in_batch"] == chaos["events_read"],
    "chaos_to_producer": chaos["events_written"] == producer["records_queued"],
    "producer_delivery": producer["records_queued"] == producer["records_delivered"],
    "zero_delivery_failures": producer["delivery_failures"] == 0,
    "zero_pending": producer["still_pending"] == 0,
    "offset_delta": producer["offset_delta"] == producer["records_delivered"],
    "topic_identity": producer["topic"] == "rideflow_v2_scale_1m_20261219",
}
for name, passed in checks.items():
    print(f"{name}: {'PASS' if passed else 'FAIL'}", file=sys.stderr)
if not all(checks.values()):
    raise SystemExit("Upstream reconciliation failed; Spark retry aborted.")
topic = producer["topic"]
start = producer["spark_starting_offsets"]
end = producer["spark_ending_offsets"]
if topic not in start or topic not in end:
    raise SystemExit("Producer manifest is missing Spark offset maps")
print(json.dumps(start, separators=(",", ":")),
      json.dumps(end, separators=(",", ":")),
      producer["records_delivered"], sep="\t")
PYCODE

IFS="$(printf '\t')" read -r START_OFFSETS END_OFFSETS EXPECTED_RECORDS < "$META_FILE"
rm -f "$META_FILE"
trap - EXIT

printf '\nRetrying Spark only. Kafka topic and producer output will NOT be modified.\n'
printf 'Topic: %s\nExpected records: %s\nLanding: %s\n' "$TOPIC" "$EXPECTED_RECORDS" "$LANDING_DIR"

docker compose run --rm --entrypoint /opt/spark/bin/spark-submit spark-smoke \
  --master 'local[*]' \
  --conf spark.jars.ivy=/tmp/.ivy2 \
  --conf spark.sql.shuffle.partitions=3 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.2 \
  /opt/spark/work-dir/v2/bronze_pilot_batch.py \
  --bootstrap-servers broker:9092 \
  --topic "$TOPIC" \
  --starting-offsets "$START_OFFSETS" \
  --ending-offsets "$END_OFFSETS" \
  --output "/opt/rideflow/${LANDING_DIR}" \
  --expected-records "$EXPECTED_RECORDS"

# End-to-end local manifest reconciliation after Spark completes.
python3 - "$CLEAN_MANIFEST" "$CHAOS_MANIFEST" "$PRODUCER_MANIFEST" "${LANDING_DIR}/manifest.json" <<'PYCODE'
import json, sys
clean, chaos, producer, bronze = [json.load(open(p, encoding="utf-8")) for p in sys.argv[1:]]
checks = {
    "clean_to_chaos": clean["events_written_in_batch"] == chaos["events_read"],
    "chaos_to_kafka": chaos["events_written"] == producer["records_delivered"],
    "kafka_offsets": producer["offset_delta"] == producer["records_delivered"],
    "kafka_to_bronze": producer["records_delivered"] == bronze["records_written"],
    "bronze_readback": bronze.get("readback_verified") is True,
}
topic = producer["topic"]
starts = producer["spark_starting_offsets"][topic]
ends = producer["spark_ending_offsets"][topic]
parts = {str(x["kafka_partition"]): x for x in bronze["partition_offsets"]}
for partition, start in starts.items():
    row = parts.get(partition)
    expected = int(ends[partition]) - int(start)
    checks[f"partition_{partition}"] = bool(
        row is not None
        and int(row["records"]) == expected
        and int(row["min_offset"]) == int(start)
        and int(row["max_offset"]) == int(ends[partition]) - 1
    )
print("\n1M SPARK RETRY RECONCILIATION")
for name, passed in checks.items():
    print(f"{name:24s}: {'PASS' if passed else 'FAIL'}")
if not all(checks.values()):
    raise SystemExit("Reconciliation failed. Do not upload or acknowledge.")
print("\nLOCAL SPARK LANDING: PASS")
print("Trips:", clean["trips_processed_in_batch"])
print("Clean events:", clean["events_written_in_batch"])
print("Chaos events:", chaos["events_written"])
print("Kafka delivered:", producer["records_delivered"])
print("Bronze rows:", bronze["records_written"])
print("Parquet bytes:", bronze["parquet_total_bytes"])
PYCODE
