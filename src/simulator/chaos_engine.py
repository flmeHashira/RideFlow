from __future__ import annotations

import argparse
import heapq
import json
import math
import random
import uuid
from collections import Counter
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

DEFAULT_INPUT_PATH = Path("data/queue/v2/clean/events.jsonl")
DEFAULT_OUTPUT_DIR = Path("data/queue/v2/chaos")

REQUIRED_FIELDS = frozenset({
    "event_id",
    "trip_id",
    "event_type",
    "event_sequence",
    "timestamp",
    "payload",
})

FAULT_RATES = {
    "exact_duplicate": 0.01,
    "late_arrival": 0.05,
    "out_of_order": 0.03,
    "negative_payment": 0.001,
    "negative_distance": 0.001,
    "missing_required_field": 0.0005,
    "invalid_zone_id": 0.0005,
    "wrong_field_type": 0.0005,
    "unknown_event_type": 0.0002,
    "conflicting_duplicate_id": 0.0002,
}

LATE_DELAY_HOURS = (1, 48)
OUT_OF_ORDER_DELAY_MINUTES = (1, 60)
DUPLICATE_RETRY_DELAY_SECONDS = (1, 300)
INVALID_ZONE_ID = 99999

# Non-location fields safe to mutate without accidentally creating an invalid zone ID.
CONFLICT_CANDIDATES = {
    "DRIVER_ASSIGNED": ["driver_id"],
    "TRIP_STARTED": ["passenger_count", "vendor_id"],
    "TRIP_COMPLETED": ["trip_distance", "store_and_fwd_flag"],
    "PAYMENT_COMPLETED": [
        "total_amount", "fare_amount", "tip_amount", "tolls_amount",
        "extra", "mta_tax", "improvement_surcharge",
    ],
    "TRIP_REQUESTED": [],
}


def clone_event(event: dict[str, Any]) -> dict[str, Any]:
    return {**event, "payload": dict(event["payload"])}


def is_negative_number(value: Any) -> bool:
    if isinstance(value, bool):
        return False
    try:
        num = float(value)
    except (TypeError, ValueError):
        return False
    return math.isfinite(num) and num < 0


def make_negative(value: Any) -> float:
    try:
        num = float(value)
    except (TypeError, ValueError):
        num = 0.0
    if not math.isfinite(num) or num == 0:
        return -1.0
    return -abs(num)


def find_source_anomalies(event: dict[str, Any]) -> list[dict[str, Any]]:
    payload = event["payload"]
    event_type = event["event_type"]

    if event_type == "PAYMENT_COMPLETED" and is_negative_number(payload.get("total_amount")):
        return [{
            "type": "source_negative_total_amount",
            "field": "payload.total_amount",
            "value": payload["total_amount"],
        }]

    if event_type == "TRIP_COMPLETED" and is_negative_number(payload.get("trip_distance")):
        return [{
            "type": "source_negative_trip_distance",
            "field": "payload.trip_distance",
            "value": payload["trip_distance"],
        }]

    return []


def apply_data_faults(
    event: dict[str, Any],
    rng: random.Random,
    skipped_source_anomalies: Counter,
) -> list[dict[str, Any]]:
    # Short-circuit on unknown type; downstream routers drop it before field validation.
    if rng.random() < FAULT_RATES["unknown_event_type"]:
        old = event["event_type"]
        event["event_type"] = "UNKNOWN_EVENT"
        return [{
            "type": "unknown_event_type",
            "field": "event_type",
            "old_value": old,
            "new_value": "UNKNOWN_EVENT",
        }]

    event_type = event["event_type"]
    payload = event["payload"]

    if event_type == "PAYMENT_COMPLETED":
        if rng.random() < FAULT_RATES["negative_payment"]:
            old = payload.get("total_amount")
            if is_negative_number(old):
                skipped_source_anomalies["negative_payment"] += 1
                return []
            new = make_negative(old)
            payload["total_amount"] = new
            return [{
                "type": "negative_payment",
                "field": "payload.total_amount",
                "old_value": old,
                "new_value": new,
            }]

    elif event_type == "TRIP_COMPLETED":
        roll = rng.random()
        neg_cut = FAULT_RATES["negative_distance"]
        zone_cut = neg_cut + FAULT_RATES["invalid_zone_id"]
        type_cut = zone_cut + FAULT_RATES["wrong_field_type"]

        if roll < neg_cut:
            old = payload.get("trip_distance")
            if is_negative_number(old):
                skipped_source_anomalies["negative_distance"] += 1
                return []
            new = make_negative(old)
            payload["trip_distance"] = new
            return [{
                "type": "negative_distance",
                "field": "payload.trip_distance",
                "old_value": old,
                "new_value": new,
            }]

        if roll < zone_cut:
            old = payload.get("dropoff_location_id")
            payload["dropoff_location_id"] = INVALID_ZONE_ID
            return [{
                "type": "invalid_zone_id",
                "field": "payload.dropoff_location_id",
                "old_value": old,
                "new_value": INVALID_ZONE_ID,
            }]

        if roll < type_cut:
            old = payload.get("trip_distance")
            payload["trip_distance"] = "not-a-number"
            return [{
                "type": "wrong_field_type",
                "field": "payload.trip_distance",
                "old_value": old,
                "new_value": "not-a-number",
            }]

    elif event_type == "DRIVER_ASSIGNED":
        if rng.random() < FAULT_RATES["missing_required_field"]:
            removed = payload.pop("driver_id", None)
            return [{
                "type": "missing_required_field",
                "field": "payload.driver_id",
                "old_value": removed,
            }]

    return []


def make_conflicting_duplicate(
    event: dict[str, Any],
    original_faults: list[dict[str, Any]],
    source_anomalies: list[dict[str, Any]],
) -> tuple[dict[str, Any], dict[str, Any]] | None:
    duplicate = clone_event(event)
    payload = duplicate["payload"]
    protected = {
        item["field"].removeprefix("payload.")
        for item in (*original_faults, *source_anomalies)
        if item.get("field", "").startswith("payload.")
    }

    for field in CONFLICT_CANDIDATES.get(event["event_type"], ()):
        if field in protected or field not in payload:
            continue

        old = payload[field]
        if field == "driver_id" and isinstance(old, str):
            new: Any = str(uuid.uuid5(uuid.NAMESPACE_URL, f"{old}:conflict"))
        elif (
            field == "passenger_count"
            and isinstance(old, (int, float))
            and not isinstance(old, bool)
            and math.isfinite(old)
        ):
            new = 1 if old >= 6 else old + 1
        elif field == "vendor_id" and isinstance(old, int) and not isinstance(old, bool):
            new = 2 if old == 1 else 1
        elif field == "store_and_fwd_flag":
            new = "N" if old == "Y" else "Y"
        elif isinstance(old, float) and math.isfinite(old):
            new = round(old + 1.0, 4)
        elif isinstance(old, int) and not isinstance(old, bool):
            new = old + 1
        else:
            continue

        payload[field] = new
        return duplicate, {
            "type": "conflicting_duplicate_id",
            "field": f"payload.{field}",
            "old_value": old,
            "new_value": new,
        }

    return None


def atomic_write_json(path: Path, payload: dict[str, Any]) -> None:
    tmp = path.with_suffix(path.suffix + ".tmp")
    try:
        with tmp.open("w", encoding="utf-8") as f:
            json.dump(payload, f, indent=2, allow_nan=False)
            f.write("\n")
        tmp.replace(path)
    except Exception:
        tmp.unlink(missing_ok=True)
        raise


def run_chaos(input_path: Path, output_dir: Path, seed: int) -> None:
    if not input_path.exists():
        raise FileNotFoundError(f"Clean event file not found: {input_path}")

    output_dir.mkdir(parents=True, exist_ok=True)

    events_path = output_dir / "events.jsonl"
    injections_path = output_dir / "injections.jsonl"
    manifest_path = output_dir / "manifest.json"
    events_tmp = events_path.with_suffix(".jsonl.tmp")
    injections_tmp = injections_path.with_suffix(".jsonl.tmp")

    rng = random.Random(seed)
    pending: list[tuple[datetime, int, dict[str, Any], list[dict[str, Any]], list[dict[str, Any]]]] = []

    injection_counts: Counter[str] = Counter()
    faulted_record_counts: Counter[str] = Counter()
    source_anomaly_source_counts: Counter[str] = Counter()
    source_anomaly_record_counts: Counter[str] = Counter()
    skipped_source_anomalies: Counter[str] = Counter()
    skipped_injections: Counter[str] = Counter()

    events_read = 0
    events_written = 0
    seq = 0
    prev_ts: datetime | None = None

    try:
        with (
            input_path.open("r", encoding="utf-8") as fin,
            events_tmp.open("w", encoding="utf-8") as fout,
            injections_tmp.open("w", encoding="utf-8") as faudit,
        ):
            def write_record(
                event: dict[str, Any],
                faults: list[dict[str, Any]],
                anomalies: list[dict[str, Any]],
                release_time: datetime,
            ) -> None:
                nonlocal events_written
                fout.write(json.dumps(event, separators=(",", ":"), allow_nan=False) + "\n")
                events_written += 1

                base = {
                    "output_line": events_written,
                    "event_id": event["event_id"],
                    "trip_id": event["trip_id"],
                    "event_timestamp": event["timestamp"],
                    "scheduled_release_time": release_time.isoformat(),
                }
                for fault in faults:
                    faulted_record_counts[fault["type"]] += 1
                    rec = {"record_kind": "injected_fault", "fault_origin": "injected", **base, **fault}
                    faudit.write(json.dumps(rec, separators=(",", ":"), allow_nan=False) + "\n")

                for anomaly in anomalies:
                    source_anomaly_record_counts[anomaly["type"]] += 1
                    rec = {"record_kind": "source_anomaly", "fault_origin": "source", **base, **anomaly}
                    faudit.write(json.dumps(rec, separators=(",", ":"), allow_nan=False) + "\n")

            def emit_due(current_ts: datetime) -> None:
                while pending and pending[0][0] <= current_ts:
                    release_time, _, ev, flts, anoms = heapq.heappop(pending)
                    write_record(ev, flts, anoms, release_time)

            for line_num, line in enumerate(fin, start=1):
                if not line.strip():
                    continue

                try:
                    event = json.loads(line)
                except json.JSONDecodeError as err:
                    raise ValueError(f"Invalid JSON at line {line_num}: {err}") from err

                if not isinstance(event, dict):
                    raise ValueError(f"Line {line_num} is not a JSON object.")

                missing = REQUIRED_FIELDS - event.keys()
                if missing:
                    raise ValueError(f"Line {line_num} missing fields: {sorted(missing)}")

                if not isinstance(event["payload"], dict):
                    raise ValueError(f"Line {line_num} has non-object payload.")

                try:
                    event_ts = datetime.fromisoformat(event["timestamp"])
                except (TypeError, ValueError) as err:
                    raise ValueError(f"Invalid timestamp at line {line_num}.") from err

                if prev_ts is not None and event_ts < prev_ts:
                    raise ValueError(f"Input out of order at line {line_num}.")

                emit_due(event_ts)

                events_read += 1
                prev_ts = event_ts

                source_anomalies = find_source_anomalies(event)
                source_anomaly_source_counts.update(a["type"] for a in source_anomalies)

                data_faults = apply_data_faults(event, rng, skipped_source_anomalies)
                injection_counts.update(f["type"] for f in data_faults)

                # Drop source anomalies that were overwritten or rerouted by an injected fault.
                if any(f["type"] == "unknown_event_type" for f in data_faults):
                    emitted_anomalies: list[dict[str, Any]] = []
                else:
                    mutated_fields = {f.get("field") for f in data_faults}
                    emitted_anomalies = [a for a in source_anomalies if a["field"] not in mutated_fields]

                delay_fault = None
                delay_seconds = 0
                delay_roll = rng.random()

                if delay_roll < FAULT_RATES["late_arrival"]:
                    delay_hours = rng.randint(*LATE_DELAY_HOURS)
                    delay_seconds = delay_hours * 3600
                    delay_fault = {
                        "type": "late_arrival",
                        "delay_seconds": delay_seconds,
                        "delay_hours": delay_hours,
                    }
                elif delay_roll < FAULT_RATES["late_arrival"] + FAULT_RATES["out_of_order"]:
                    delay_minutes = rng.randint(*OUT_OF_ORDER_DELAY_MINUTES)
                    delay_seconds = delay_minutes * 60
                    delay_fault = {
                        "type": "out_of_order",
                        "delay_seconds": delay_seconds,
                        "delay_minutes": delay_minutes,
                    }

                primary_release = event_ts + timedelta(seconds=delay_seconds)
                primary_faults = list(data_faults)
                if delay_fault:
                    primary_faults.append(delay_fault)
                    injection_counts[delay_fault["type"]] += 1

                if delay_seconds:
                    heapq.heappush(pending, (primary_release, seq, event, primary_faults, emitted_anomalies))
                    seq += 1
                else:
                    write_record(event, primary_faults, emitted_anomalies, primary_release)

                # Duplicates clone post-mutation primary and arrive after independent retry jitter.
                if rng.random() < FAULT_RATES["exact_duplicate"]:
                    retry_delay = rng.randint(*DUPLICATE_RETRY_DELAY_SECONDS)
                    dup_faults = [{**f, "fault_origin": "inherited_from_primary"} for f in data_faults]
                    dup_faults.append({"type": "exact_duplicate", "duplicate_retry_delay_seconds": retry_delay})
                    dup_anomalies = [{**a, "fault_origin": "inherited_from_source"} for a in emitted_anomalies]
                    injection_counts["exact_duplicate"] += 1

                    heapq.heappush(
                        pending,
                        (primary_release + timedelta(seconds=retry_delay), seq, clone_event(event), dup_faults, dup_anomalies),
                    )
                    seq += 1

                if rng.random() < FAULT_RATES["conflicting_duplicate_id"]:
                    result = make_conflicting_duplicate(event, data_faults, emitted_anomalies)
                    if result is None:
                        skipped_injections["conflicting_duplicate_id_no_safe_field"] += 1
                    else:
                        dup, conflict_fault = result
                        retry_delay = rng.randint(*DUPLICATE_RETRY_DELAY_SECONDS)
                        dup_faults = [{**f, "fault_origin": "inherited_from_primary"} for f in data_faults]
                        dup_faults.append({**conflict_fault, "duplicate_retry_delay_seconds": retry_delay})
                        dup_anomalies = [{**a, "fault_origin": "inherited_from_source"} for a in emitted_anomalies]
                        injection_counts["conflicting_duplicate_id"] += 1

                        heapq.heappush(
                            pending,
                            (primary_release + timedelta(seconds=retry_delay), seq, dup, dup_faults, dup_anomalies),
                        )
                        seq += 1

            while pending:
                release_time, _, ev, flts, anoms = heapq.heappop(pending)
                write_record(ev, flts, anoms, release_time)

        events_tmp.replace(events_path)
        injections_tmp.replace(injections_path)

    except Exception:
        events_tmp.unlink(missing_ok=True)
        injections_tmp.unlink(missing_ok=True)
        raise

    manifest = {
        "input_file": str(input_path),
        "output_file": str(events_path),
        "injections_file": str(injections_path),
        "seed": seed,
        "events_read": events_read,
        "events_written": events_written,
        "additional_records": events_written - events_read,
        "fault_rates": FAULT_RATES,
        "late_delay_hours": list(LATE_DELAY_HOURS),
        "out_of_order_delay_minutes": list(OUT_OF_ORDER_DELAY_MINUTES),
        "duplicate_retry_delay_seconds": list(DUPLICATE_RETRY_DELAY_SECONDS),
        "invalid_zone_id": INVALID_ZONE_ID,
        "injection_counts": dict(sorted(injection_counts.items())),
        "faulted_record_counts": dict(sorted(faulted_record_counts.items())),
        "source_anomaly_source_counts": dict(sorted(source_anomaly_source_counts.items())),
        "source_anomaly_record_counts": dict(sorted(source_anomaly_record_counts.items())),
        "skipped_source_anomalies": dict(sorted(skipped_source_anomalies.items())),
        "skipped_injections": dict(sorted(skipped_injections.items())),
    }
    atomic_write_json(manifest_path, manifest)

    print(f"\nChaos generation complete: {events_read:,} in -> {events_written:,} out (+{events_written - events_read:,})")
    for fault_type, count in sorted(injection_counts.items()):
        print(f"  {fault_type}: {count:,}")
    print(f"Outputs: {events_path} | {injections_path} | {manifest_path}")


def main() -> None:
    parser = argparse.ArgumentParser(description="Inject reproducible faults into RideFlow V2 clean events.")
    parser.add_argument("--input", type=Path, default=DEFAULT_INPUT_PATH)
    parser.add_argument("--output-dir", type=Path, default=DEFAULT_OUTPUT_DIR)
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()

    if args.seed < 0:
        parser.error("--seed must be >= 0.")

    run_chaos(input_path=args.input, output_dir=args.output_dir, seed=args.seed)


if __name__ == "__main__":
    main()