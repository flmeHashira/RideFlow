#!/usr/bin/env bash
set -Eeuo pipefail

# Run from the RideFlow repository root.
RUN_ID="${RUN_ID:-scale_1m_20261219}"
TOPIC="${KAFKA_TOPIC:-rideflow_v2_${RUN_ID}}"
BATCH_TRIPS=1000000
BASE="data/queue/v2/${RUN_ID}"
CLEAN_DIR="${BASE}/clean_batches"
CHAOS_DIR="${BASE}/chaos_batches"
STATE_DIR="${BASE}/state"
LANDING_DIR="data/landing/${RUN_ID}"

# The 10K pilot uses its own checkpoint. Never reuse or reset it.
GEN_STATE="${STATE_DIR}/generator_checkpoint.pkl"

mkdir -p "${CLEAN_DIR}" "${CHAOS_DIR}" "${STATE_DIR}"

if [[ -e "${GEN_STATE}" ]]; then
  echo "Refusing to start: scale generator checkpoint already exists: ${GEN_STATE}" >&2
  echo "Inspect it with: python3 v2/resumable_generator.py --state '${GEN_STATE}' --status" >&2
  exit 2
fi

if [[ -e "${LANDING_DIR}" ]]; then
  echo "Refusing to start: landing path already exists: ${LANDING_DIR}" >&2
  exit 2
fi

if [[ ! -f "data/queue/v2/prepared/trips_sorted.parquet" ]]; then
  echo "Prepared Parquet not found at data/queue/v2/prepared/trips_sorted.parquet" >&2
  exit 2
fi

# 1. Kafka broker and producer image.
docker compose up -d broker
docker compose build producer

# 2. Generate one isolated 1M-trip clean batch.
python3 v2/resumable_generator.py \
  --batch-trips "${BATCH_TRIPS}" \
  --output-dir "${CLEAN_DIR}" \
  --state "${GEN_STATE}" \
  --seed 42 \
  --driver-pool-size 5000

BATCH_ID="$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["batch_id"])' "${CLEAN_DIR}/batch_000001/manifest.json")"
CLEAN_FILE="${CLEAN_DIR}/${BATCH_ID}/events.jsonl"
CLEAN_MANIFEST="${CLEAN_DIR}/${BATCH_ID}/manifest.json"

# 3. Run the existing Chaos Engine once over this complete 1M-trip test.
# This is an isolated scale test, so delayed events are flushed at EOF.
BATCH_CHAOS_DIR="${CHAOS_DIR}/${BATCH_ID}"
python3 src/simulator/chaos_engine.py \
  --input "${CLEAN_FILE}" \
  --output-dir "${BATCH_CHAOS_DIR}" \
  --seed 42

CLEAN_EVENTS="$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["events_written_in_batch"])' "${CLEAN_MANIFEST}")"
CHAOS_READ="$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["events_read"])' "${BATCH_CHAOS_DIR}/manifest.json")"
CHAOS_WRITTEN="$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["events_written"])' "${BATCH_CHAOS_DIR}/manifest.json")"

if [[ "${CLEAN_EVENTS}" != "${CHAOS_READ}" ]]; then
  echo "Clean/Chaos input reconciliation failed: ${CLEAN_EVENTS} != ${CHAOS_READ}" >&2
  exit 3
fi

# 4. Publish to a new, isolated Kafka topic. Never reuse ride_events or pilot topics.
PRODUCER_MANIFEST="${BATCH_CHAOS_DIR}/producer_manifest.json"
docker compose run --rm \
  -e CHAOS_EVENTS_FILE="/app/${BATCH_CHAOS_DIR}/events.jsonl" \
  -e KAFKA_TOPIC="${TOPIC}" \
  -e PRODUCER_MANIFEST_FILE="/app/${PRODUCER_MANIFEST}" \
  producer

DELIVERED="$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["records_delivered"])' "${PRODUCER_MANIFEST}")"
if [[ "${DELIVERED}" != "${CHAOS_WRITTEN}" ]]; then
  echo "Kafka delivery mismatch: delivered=${DELIVERED}, chaos=${CHAOS_WRITTEN}" >&2
  exit 4
fi

# 5. Read only this producer's exact Kafka offset interval into a new Parquet path.
START_OFFSETS="$(python3 -c 'import json,sys; print(json.dumps(json.load(open(sys.argv[1]))["spark_starting_offsets"],separators=(",",":")))' "${PRODUCER_MANIFEST}")"
END_OFFSETS="$(python3 -c 'import json,sys; print(json.dumps(json.load(open(sys.argv[1]))["spark_ending_offsets"],separators=(",",":")))' "${PRODUCER_MANIFEST}")"

mkdir -p "$(dirname "${LANDING_DIR}")"
docker compose run --rm --entrypoint /opt/spark/bin/spark-submit spark-smoke \
  --master 'local[*]' \
  --conf spark.jars.ivy=/tmp/.ivy2 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.2 \
  /opt/spark/work-dir/v2/bronze_pilot_batch.py \
  --bootstrap-servers broker:9092 \
  --topic "${TOPIC}" \
  --starting-offsets "${START_OFFSETS}" \
  --ending-offsets "${END_OFFSETS}" \
  --output "/opt/rideflow/${LANDING_DIR}" \
  --expected-records "${DELIVERED}"

# 6. Local reconciliation. No acknowledgement or deletion is performed here.
python3 - "${CLEAN_MANIFEST}" "${BATCH_CHAOS_DIR}/manifest.json" "${PRODUCER_MANIFEST}" "${LANDING_DIR}/manifest.json" <<'PY'
import json, sys
clean, chaos, producer, bronze = [json.load(open(p)) for p in sys.argv[1:]]
checks = {
    "clean_to_chaos": clean["events_written_in_batch"] == chaos["events_read"],
    "chaos_to_kafka": chaos["events_written"] == producer["records_delivered"],
    "kafka_offsets": producer["offset_delta"] == producer["records_delivered"],
    "kafka_to_bronze": producer["records_delivered"] == bronze["records_written"],
    "bronze_nonzero": bronze["records_written"] > 0,
}
print("\n1M LOCAL RECONCILIATION")
for name, passed in checks.items():
    print(f"{name:20s}: {'PASS' if passed else 'FAIL'}")
if not all(checks.values()):
    raise SystemExit("Reconciliation failed. Do not upload or acknowledge.")
print("\nLOCAL SCALE PILOT: PASS")
print("Trips:", clean["trips_processed_in_batch"])
print("Clean events:", clean["events_written_in_batch"])
print("Chaos events:", chaos["events_written"])
print("Kafka delivered:", producer["records_delivered"])
print("Bronze rows:", bronze["records_written"])
print("Parquet bytes:", bronze["parquet_total_bytes"])
PY

printf '\n================ RUN COMPLETE ================\n'
printf 'Run ID:              %s\n' "${RUN_ID}"
printf 'Kafka topic:         %s\n' "${TOPIC}"
printf 'Clean batch:         %s\n' "${CLEAN_FILE}"
printf 'Chaos batch:         %s\n' "${BATCH_CHAOS_DIR}"
printf 'Producer manifest:   %s\n' "${PRODUCER_MANIFEST}"
printf 'Bronze landing:      %s\n' "${LANDING_DIR}"
printf '\nNext: upload and independently verify in Databricks.\n'
printf 'Do NOT acknowledge the generator batch until Databricks row-count verification passes.\n'
