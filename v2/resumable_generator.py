from __future__ import annotations

import argparse
import hashlib
import heapq
import json
import os
import pickle
import sys
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

try:
    import pyarrow.parquet as pq
except ImportError as error:  # pragma: no cover - exercised on user machine
    raise SystemExit(
        "PyArrow is required for bounded Parquet row-group reading. "
        "Install it with: python -m pip install pyarrow"
    ) from error

# Reuse the existing production event schema and logic. In this repository,
# the canonical implementation is src/simulator/generator.py (not v2/generator.py).
PROJECT_ROOT = Path(__file__).resolve().parents[1]
SIMULATOR_DIR = PROJECT_ROOT / "src" / "simulator"
if not SIMULATOR_DIR.is_dir():
    raise SystemExit(
        f"Could not find the simulator source directory: {SIMULATOR_DIR}. "
        "Run this script from a complete RideFlow checkout."
    )

# Put the canonical generator first so an unrelated installed module named
# `generator` cannot be imported accidentally.
sys.path.insert(0, str(SIMULATOR_DIR))
try:
    import generator as generator_module
    from generator import (
        DriverPool,
        ASSIGNMENT_LEAD_SECONDS,
        REQUEST_LEAD_SECONDS,
        SOURCE_COLUMNS,
        YEAR,
        generate_trip_events,
    )
except ImportError as error:  # pragma: no cover - exercised on user machine
    raise SystemExit(
        "Could not import the canonical src/simulator/generator.py. "
        "Check its dependencies and keep it in the repository unchanged."
    ) from error


DEFAULT_INPUT = Path("data/queue/v2/prepared/trips_sorted.parquet")
DEFAULT_OUTPUT_DIR = Path("data/queue/v2/clean_batches")
DEFAULT_STATE = Path("data/queue/v2/state/generator_checkpoint.pkl")
CHECKPOINT_VERSION = 1



def file_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(8 * 1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def atomic_pickle(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(path.name + ".tmp")
    try:
        with temporary.open("wb") as handle:
            pickle.dump(payload, handle, protocol=pickle.HIGHEST_PROTOCOL)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)
    except Exception:
        temporary.unlink(missing_ok=True)
        raise


def atomic_json(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(path.name + ".tmp")
    try:
        with temporary.open("w", encoding="utf-8") as handle:
            json.dump(payload, handle, indent=2, default=str, allow_nan=False)
            handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)
    except Exception:
        temporary.unlink(missing_ok=True)
        raise


def load_checkpoint(path: Path) -> dict[str, Any]:
    # Only load checkpoints created by this project. Pickle is not safe for
    # untrusted or user-supplied files.
    with path.open("rb") as handle:
        state = pickle.load(handle)
    if not isinstance(state, dict) or state.get("checkpoint_version") != CHECKPOINT_VERSION:
        raise RuntimeError(f"Unsupported or invalid checkpoint: {path}")
    return state


def file_identity(path: Path, parquet_file: Any) -> dict[str, Any]:
    stat = path.stat()
    return {
        "path": str(path.resolve()),
        "size_bytes": stat.st_size,
        "mtime_ns": stat.st_mtime_ns,
        "rows": int(parquet_file.metadata.num_rows),
        "row_groups": int(parquet_file.metadata.num_row_groups),
        "generator_sha256": hashlib.sha256(
            Path(generator_module.__file__).read_bytes()
        ).hexdigest(),
    }


def new_state(
    input_identity: dict[str, Any],
    seed: int,
    driver_pool_size: int,
) -> dict[str, Any]:
    return {
        "checkpoint_version": CHECKPOINT_VERSION,
        "input_identity": input_identity,
        "seed": seed,
        "driver_pool_size": driver_pool_size,
        "cursor": {"row_group": 0, "row_offset": 0},
        "trips_processed": 0,
        "driver_pool": DriverPool(pool_size=driver_pool_size, seed=seed),
        "pending_events": [],
        "heap_insertion_sequence": 0,
        "global_sequence": 0,
        "events_written_total": 0,
        "last_sort_key": None,
        "last_output_timestamp": None,
        "peak_pending_events": 0,
        "next_batch_number": 1,
        "outstanding_batch": None,
        "last_acknowledged_batch": None,
        "complete": False,
    }


def validate_state(
    state: dict[str, Any],
    input_identity: dict[str, Any],
    seed: int,
    driver_pool_size: int,
) -> None:
    if state["input_identity"] != input_identity:
        raise RuntimeError(
            "The sorted input file does not match the checkpoint. Do not replace "
            "or regenerate it while a run is in progress."
        )
    if state["seed"] != seed:
        raise RuntimeError("Seed differs from the existing checkpoint.")
    if state["driver_pool_size"] != driver_pool_size:
        raise RuntimeError("Driver pool size differs from the existing checkpoint.")


def sort_key(row: dict[str, Any]) -> tuple[datetime, str, int]:
    pickup = row["tpep_pickup_datetime"]
    if not isinstance(pickup, datetime):
        raise TypeError(f"Expected datetime pickup, received {type(pickup).__name__}")
    return pickup, str(row["source_month"]), int(row["source_row_id"])


def emit_pending(
    pending: list[tuple[datetime, int, dict[str, Any]]],
    watermark: datetime | None,
    output_file: Any,
    state: dict[str, Any],
    batch_stats: dict[str, Any],
) -> None:
    while pending and (watermark is None or pending[0][0] <= watermark):
        event_time, _, event = heapq.heappop(pending)
        previous = state["last_output_timestamp"]
        if previous is not None and event_time < previous:
            raise RuntimeError(
                "Generated event timestamp moved backwards: "
                f"{event_time.isoformat()} < {previous.isoformat()}"
            )

        state["global_sequence"] += 1
        event["global_sequence"] = state["global_sequence"]
        line = (
            json.dumps(event, separators=(",", ":"), allow_nan=False) + "\n"
        ).encode("utf-8")
        output_file.write(line)
        batch_stats["sha256"].update(line)
        batch_stats["events_written"] += 1
        state["events_written_total"] += 1

        timestamp_text = event["timestamp"]
        if batch_stats["first_event_timestamp"] is None:
            batch_stats["first_event_timestamp"] = timestamp_text
            batch_stats["first_global_sequence"] = state["global_sequence"]
        batch_stats["last_event_timestamp"] = timestamp_text
        batch_stats["last_global_sequence"] = state["global_sequence"]
        state["last_output_timestamp"] = event_time


def process_one_batch(args: argparse.Namespace) -> None:
    input_path = args.input.resolve()
    if not input_path.is_file():
        raise FileNotFoundError(f"Prepared sorted Parquet not found: {input_path}")

    parquet_file = pq.ParquetFile(input_path)
    expected_columns = {"source_row_id", "source_month", *SOURCE_COLUMNS}
    actual_columns = set(parquet_file.schema_arrow.names)
    missing = expected_columns - actual_columns
    if missing:
        raise RuntimeError(f"Prepared Parquet is missing columns: {sorted(missing)}")

    identity = file_identity(input_path, parquet_file)
    args.state.parent.mkdir(parents=True, exist_ok=True)

    if args.state.exists():
        state = load_checkpoint(args.state)
        validate_state(state, identity, args.seed, args.driver_pool_size)
    else:
        state = new_state(identity, args.seed, args.driver_pool_size)
        atomic_pickle(args.state, state)

    if state["outstanding_batch"] is not None:
        outstanding = state["outstanding_batch"]["batch_id"]
        raise RuntimeError(
            f"Batch {outstanding} is still outstanding. Process it, verify its "
            "Databricks upload, then acknowledge it with --ack-batch."
        )
    if state["complete"]:
        print("Generation is already complete; no more batches remain.")
        return

    args.output_dir.mkdir(parents=True, exist_ok=True)
    batch_number = int(state["next_batch_number"])
    batch_id = f"batch_{batch_number:06d}"
    batch_dir = args.output_dir / batch_id
    if batch_dir.exists():
        raise FileExistsError(
            f"{batch_dir} already exists but is not recorded as outstanding. "
            "Inspect it before continuing; the script will not overwrite it."
        )
    batch_dir.mkdir(parents=True)

    events_path = batch_dir / "events.jsonl"
    events_tmp = batch_dir / "events.jsonl.tmp"
    manifest_path = batch_dir / "manifest.json"

    pending = state["pending_events"]
    driver_pool = state["driver_pool"]
    cursor_group = int(state["cursor"]["row_group"])
    cursor_offset = int(state["cursor"]["row_offset"])
    batch_start_cursor = dict(state["cursor"])
    batch_start_trips = int(state["trips_processed"])
    batch_trips = 0
    batch_stats: dict[str, Any] = {
        "events_written": 0,
        "sha256": hashlib.sha256(),
        "first_event_timestamp": None,
        "last_event_timestamp": None,
        "first_global_sequence": None,
        "last_global_sequence": None,
    }

    columns = ["source_row_id", "source_month", *SOURCE_COLUMNS]
    last_sort_key = state["last_sort_key"]
    rows_total = int(identity["rows"])

    try:
        with events_tmp.open("wb") as output_file:
            reached_end = False

            for row_group_index in range(cursor_group, parquet_file.metadata.num_row_groups):
                row_group_rows = int(parquet_file.metadata.row_group(row_group_index).num_rows)
                start_offset = cursor_offset if row_group_index == cursor_group else 0
                batch_row_offset = 0

                for record_batch in parquet_file.iter_batches(
                    batch_size=args.reader_batch_rows,
                    row_groups=[row_group_index],
                    columns=columns,
                ):
                    rows = record_batch.to_pylist()
                    current_batch_start = batch_row_offset

                    for index, row in enumerate(rows):
                        current_row_offset = current_batch_start + index
                        if current_row_offset < start_offset:
                            continue

                        key = sort_key(row)
                        if last_sort_key is not None and key < last_sort_key:
                            raise RuntimeError(
                                "Prepared Parquet is not globally sorted. "
                                f"Found {key!r} after {last_sort_key!r}."
                            )

                        pickup_time = row["tpep_pickup_datetime"]
                        requested_at = pickup_time - timedelta(
                            seconds=REQUEST_LEAD_SECONDS
                        )
                        assigned_at = pickup_time - timedelta(seconds=ASSIGNMENT_LEAD_SECONDS)

                        # Same watermark rule as the original generator: before
                        # each trip, release all earlier/equal event timestamps.
                        emit_pending(
                            pending,
                            requested_at,
                            output_file,
                            state,
                            batch_stats,
                        )

                        driver_id = driver_pool.assign(
                            assignment_time=assigned_at,
                            available_again_at=row["tpep_dropoff_datetime"],
                        )

                        for event_time, event in generate_trip_events(row, driver_id):
                            heapq.heappush(
                                pending,
                                (
                                    event_time,
                                    state["heap_insertion_sequence"],
                                    event,
                                ),
                            )
                            state["heap_insertion_sequence"] += 1

                        state["peak_pending_events"] = max(
                            int(state["peak_pending_events"]), len(pending)
                        )
                        state["trips_processed"] += 1
                        batch_trips += 1
                        last_sort_key = key

                        next_offset = current_row_offset + 1
                        if next_offset >= row_group_rows:
                            state["cursor"] = {
                                "row_group": row_group_index + 1,
                                "row_offset": 0,
                            }
                        else:
                            state["cursor"] = {
                                "row_group": row_group_index,
                                "row_offset": next_offset,
                            }

                        if batch_trips >= args.batch_trips:
                            # Every future trip has pickup >= this pickup, so
                            # its earliest event (request) cannot precede this
                            # watermark. Inclusive flush preserves insertion
                            # tie-breaking for future equal-time pickups.
                            emit_pending(
                                pending,
                                requested_at,
                                output_file,
                                state,
                                batch_stats,
                            )
                            reached_end = state["trips_processed"] >= rows_total
                            break

                    batch_row_offset += len(rows)

                    if batch_trips >= args.batch_trips:
                        break

                if batch_trips >= args.batch_trips:
                    break

                cursor_offset = 0

            if state["trips_processed"] >= rows_total:
                reached_end = True
                # No future source trips remain; release every remaining event,
                # including cross-month drop-offs and payments.
                emit_pending(
                    pending,
                    None,
                    output_file,
                    state,
                    batch_stats,
                )

            output_file.flush()
            os.fsync(output_file.fileno())

        if batch_trips == 0 and batch_stats["events_written"] == 0:
            events_tmp.unlink(missing_ok=True)
            batch_dir.rmdir()
            raise RuntimeError(
                "No trips or events were processed. Check the checkpoint cursor."
            )

        os.replace(events_tmp, events_path)

        state["last_sort_key"] = last_sort_key
        state["complete"] = bool(reached_end)
        state["next_batch_number"] = batch_number + 1
        state["pending_events"] = pending
        state["driver_pool"] = driver_pool

        manifest = {
            "batch_id": batch_id,
            "input_file": str(input_path),
            "input_rows_total": rows_total,
            "source_cursor_start": batch_start_cursor,
            "source_cursor_end": state["cursor"],
            "trips_processed_in_batch": batch_trips,
            "trips_processed_total": state["trips_processed"],
            "events_written_in_batch": batch_stats["events_written"],
            "events_written_total": state["events_written_total"],
            "first_event_timestamp": batch_stats["first_event_timestamp"],
            "last_event_timestamp": batch_stats["last_event_timestamp"],
            "first_global_sequence": batch_stats["first_global_sequence"],
            "last_global_sequence": batch_stats["last_global_sequence"],
            "events_sha256": batch_stats["sha256"].hexdigest(),
            "pending_events_at_checkpoint": len(pending),
            "peak_pending_events": state["peak_pending_events"],
            "driver_pool_size": args.driver_pool_size,
            "drivers_used": len(driver_pool.used_drivers),
            "peak_concurrent_drivers": driver_pool.peak_concurrent_drivers,
            "driver_assignments": driver_pool.total_assignments,
            "global_event_ordering": "event_timestamp_then_insertion_sequence",
            "global_sequence_field": "global_sequence",
            "source_month_is_origin_file": True,
            "complete": state["complete"],
        }
        atomic_json(manifest_path, manifest)

        state["outstanding_batch"] = {
            "batch_id": batch_id,
            "events_path": str(events_path.resolve()),
            "manifest_path": str(manifest_path.resolve()),
            "events_sha256": manifest["events_sha256"],
            "events_written": batch_stats["events_written"],
        }
        atomic_pickle(args.state, state)

    except Exception:
        events_tmp.unlink(missing_ok=True)
        # Remove an empty failed batch directory. Keep any directory that has
        # a published artifact so a checkpoint-write failure is inspectable.
        if not events_path.exists() and not manifest_path.exists():
            batch_dir.rmdir()
        raise

    print(f"\nClean batch generated: {batch_id}")
    print(f"Trips processed:       {batch_trips:,}")
    print(f"Clean events written:  {batch_stats['events_written']:,}")
    print(f"Total trips processed: {state['trips_processed']:,}/{rows_total:,}")
    print(f"Pending events:        {len(pending):,}")
    print(f"Global sequence:       {state['global_sequence']:,}")
    print(f"Events file:           {events_path}")
    print(f"Manifest:              {manifest_path}")
    print(f"Checkpoint:            {args.state}")
    print("Next: process and upload this batch, then acknowledge it before continuing.")


def acknowledge_batch(args: argparse.Namespace) -> None:
    if not args.state.is_file():
        raise FileNotFoundError(f"Checkpoint not found: {args.state}")
    state = load_checkpoint(args.state)
    outstanding = state.get("outstanding_batch")
    if outstanding is None:
        raise RuntimeError("There is no outstanding batch to acknowledge.")
    if outstanding["batch_id"] != args.ack_batch:
        raise RuntimeError(
            f"Outstanding batch is {outstanding['batch_id']}, not {args.ack_batch}."
        )

    # The caller should acknowledge only after the corresponding Parquet batch
    # has been uploaded to Databricks and independently verified there. Always
    # verify the local source artifact before advancing the checkpoint, even if
    # the user intends to retain the JSONL file.
    events_path = Path(outstanding["events_path"])
    if not events_path.is_file():
        raise FileNotFoundError(
            f"Cannot acknowledge a batch whose local event file is missing: {events_path}"
        )
    digest = file_sha256(events_path)
    if digest != outstanding["events_sha256"]:
        raise RuntimeError("Local batch checksum does not match its checkpoint.")

    state["last_acknowledged_batch"] = args.ack_batch
    state["outstanding_batch"] = None
    atomic_pickle(args.state, state)

    if args.delete_local:
        events_path.unlink()

    print(f"Acknowledged {args.ack_batch}.")
    if args.delete_local:
        print("Deleted the local clean JSONL batch; its manifest was retained.")
    print("You may now generate the next batch.")


def show_status(args: argparse.Namespace) -> None:
    if not args.state.is_file():
        print("No generator checkpoint exists yet.")
        return
    state = load_checkpoint(args.state)
    print(json.dumps({
        "trips_processed": state["trips_processed"],
        "events_written_total": state["events_written_total"],
        "global_sequence": state["global_sequence"],
        "cursor": state["cursor"],
        "pending_events": len(state["pending_events"]),
        "next_batch_number": state["next_batch_number"],
        "outstanding_batch": state["outstanding_batch"],
        "last_acknowledged_batch": state["last_acknowledged_batch"],
        "complete": state["complete"],
    }, indent=2, default=str))


def main() -> None:
    parser = argparse.ArgumentParser(
        description=(
            "Generate one globally ordered RideFlow clean-event batch from the "
            "prepared sorted Parquet, checkpointing generator and driver state."
        )
    )
    parser.add_argument("--input", type=Path, default=DEFAULT_INPUT)
    parser.add_argument("--output-dir", type=Path, default=DEFAULT_OUTPUT_DIR)
    parser.add_argument("--state", type=Path, default=DEFAULT_STATE)
    parser.add_argument("--batch-trips", type=int, default=100_000)
    parser.add_argument("--reader-batch-rows", type=int, default=10_000)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--driver-pool-size", type=int, default=5_000)
    parser.add_argument("--ack-batch", type=str)
    parser.add_argument("--delete-local", action="store_true")
    parser.add_argument("--status", action="store_true")
    args = parser.parse_args()

    if args.batch_trips <= 0:
        parser.error("--batch-trips must be positive.")
    if args.reader_batch_rows <= 0:
        parser.error("--reader-batch-rows must be positive.")
    if args.seed < 0:
        parser.error("--seed must be zero or greater.")
    if args.driver_pool_size <= 0:
        parser.error("--driver-pool-size must be positive.")
    if args.delete_local and not args.ack_batch:
        parser.error("--delete-local can only be used with --ack-batch.")
    if args.status and args.ack_batch:
        parser.error("--status and --ack-batch cannot be combined.")

    if args.status:
        show_status(args)
    elif args.ack_batch:
        acknowledge_batch(args)
    else:
        process_one_batch(args)


if __name__ == "__main__":
    main()
