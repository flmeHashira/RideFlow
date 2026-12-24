from __future__ import annotations

import argparse
import heapq
import json
import math
import random
import uuid
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any

import polars as pl


# ---------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------

YEAR = 2025
SOURCE_DIR = Path("data/raw/2025")
DEFAULT_OUTPUT_DIR = Path("data/queue/v2/clean")

RIDEFLOW_NAMESPACE = uuid.uuid5(uuid.NAMESPACE_URL, "rideflow://v2")

REQUEST_LEAD_SECONDS = 30
ASSIGNMENT_LEAD_SECONDS = 15
PAYMENT_DELAY_SECONDS = 10

SOURCE_COLUMNS = [
    "VendorID",
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "passenger_count",
    "trip_distance",
    "RatecodeID",
    "store_and_fwd_flag",
    "PULocationID",
    "DOLocationID",
    "payment_type",
    "fare_amount",
    "extra",
    "mta_tax",
    "tip_amount",
    "tolls_amount",
    "improvement_surcharge",
    "total_amount",
    "congestion_surcharge",
    "Airport_fee",
    "cbd_congestion_fee",
]

NUMERIC_SOURCE_COLUMNS = [
    "VendorID",
    "passenger_count",
    "trip_distance",
    "RatecodeID",
    "PULocationID",
    "DOLocationID",
    "payment_type",
    "fare_amount",
    "extra",
    "mta_tax",
    "tip_amount",
    "tolls_amount",
    "improvement_surcharge",
    "total_amount",
    "congestion_surcharge",
    "Airport_fee",
    "cbd_congestion_fee",
]


# ---------------------------------------------------------------------
# Stable identifiers & JSON sanitization
# ---------------------------------------------------------------------


def stable_id(entity_type: str, name: str) -> str:
    return str(uuid.uuid5(RIDEFLOW_NAMESPACE, f"{entity_type}:{name}"))


def make_source_trip_id(source_month: str, source_row_id: int) -> str:
    return f"nyc_tlc_yellow_{YEAR}:{source_month}:{source_row_id}"


def sanitize_json(value: Any) -> Any:
    """Convert source values into strict JSON-safe Python values."""
    if value is None:
        return None

    if isinstance(value, (datetime, date)):
        return value.isoformat()

    if isinstance(value, float) and not math.isfinite(value):
        return None

    if isinstance(value, dict):
        return {key: sanitize_json(item) for key, item in value.items()}

    if isinstance(value, (list, tuple)):
        return [sanitize_json(item) for item in value]

    # Handles NumPy and other scalar types returned by data libraries.
    if hasattr(value, "item"):
        return sanitize_json(value.item())

    return value


def atomic_write_json(path: Path, payload: dict[str, Any]) -> None:
    temporary_path = path.with_suffix(path.suffix + ".tmp")

    try:
        with temporary_path.open("w", encoding="utf-8") as output_file:
            json.dump(payload, output_file, indent=2, allow_nan=False)

        temporary_path.replace(path)
    except Exception:
        temporary_path.unlink(missing_ok=True)
        raise


# ---------------------------------------------------------------------
# Driver availability
# ---------------------------------------------------------------------

class DriverPool:
    """Track a fixed driver fleet; a driver is busy until trip drop-off."""

    def __init__(self, pool_size: int, seed: int):
        if pool_size <= 0:
            raise ValueError("Driver pool size must be positive.")

        self.free_drivers = [stable_id("driver", str(i)) for i in range(pool_size)]
        self.busy_drivers: list[tuple[datetime, str]] = []
        self.rng = random.Random(seed)

        self.used_drivers: set[str] = set()
        self.peak_concurrent_drivers = 0
        self.total_assignments = 0

    def assign(self, assignment_time: datetime, available_again_at: datetime) -> str:
        # Release drivers whose previous trips have already ended.
        while self.busy_drivers and self.busy_drivers[0][0] <= assignment_time:
            _, driver_id = heapq.heappop(self.busy_drivers)
            self.free_drivers.append(driver_id)

        if not self.free_drivers:
            raise RuntimeError(
                f"Driver pool exhausted at {assignment_time.isoformat()}. "
                "Increase --driver-pool-size or reduce --trips-per-month."
            )

        # Swap-and-pop selects and removes a random available driver in O(1).
        index = self.rng.randrange(len(self.free_drivers))
        driver_id = self.free_drivers[index]
        self.free_drivers[index] = self.free_drivers[-1]
        self.free_drivers.pop()

        heapq.heappush(self.busy_drivers, (available_again_at, driver_id))
        self.used_drivers.add(driver_id)
        self.total_assignments += 1
        self.peak_concurrent_drivers = max(
            self.peak_concurrent_drivers,
            len(self.busy_drivers),
        )

        return driver_id


# ---------------------------------------------------------------------
# Event generation
# ---------------------------------------------------------------------


def build_event(
    *,
    source_trip_id: str,
    trip_id: str,
    source_month: str,
    source_row_id: int,
    event_type: str,
    event_sequence: int,
    timestamp: datetime,
    payload: dict[str, Any],
) -> tuple[datetime, dict[str, Any]]:
    """Return the native timestamp for ordering and the JSON event."""
    event = {
        "event_id": stable_id("event", f"{source_trip_id}:{event_sequence}"),
        "trip_id": trip_id,
        "source_trip_id": source_trip_id,
        "source_month": source_month,
        "source_row_id": source_row_id,
        "event_type": event_type,
        "event_sequence": event_sequence,
        "timestamp": timestamp.isoformat(),
        "payload": sanitize_json(payload),
    }

    return timestamp, event


def generate_trip_events(
    row: dict[str, Any],
    driver_id: str,
) -> list[tuple[datetime, dict[str, Any]]]:
    pickup_time = row["tpep_pickup_datetime"]
    dropoff_time = row["tpep_dropoff_datetime"]
    source_month = row["source_month"]
    source_row_id = int(row["source_row_id"])

    source_trip_id = make_source_trip_id(source_month, source_row_id)
    trip_id = stable_id("trip", source_trip_id)

    common = {
        "source_trip_id": source_trip_id,
        "trip_id": trip_id,
        "source_month": source_month,
        "source_row_id": source_row_id,
    }

    financial_payload = {
        "payment_type": row["payment_type"],
        "fare_amount": row["fare_amount"],
        "extra": row["extra"],
        "mta_tax": row["mta_tax"],
        "tip_amount": row["tip_amount"],
        "tolls_amount": row["tolls_amount"],
        "improvement_surcharge": row["improvement_surcharge"],
        "congestion_surcharge": row["congestion_surcharge"],
        "airport_fee": row["Airport_fee"],
        "cbd_congestion_fee": row["cbd_congestion_fee"],
        "total_amount": row["total_amount"],
    }

    return [
        build_event(
            **common,
            event_type="TRIP_REQUESTED",
            event_sequence=1,
            timestamp=pickup_time - timedelta(seconds=REQUEST_LEAD_SECONDS),
            payload={"pickup_location_id": row["PULocationID"]},
        ),
        build_event(
            **common,
            event_type="DRIVER_ASSIGNED",
            event_sequence=2,
            timestamp=pickup_time - timedelta(seconds=ASSIGNMENT_LEAD_SECONDS),
            payload={
                "driver_id": driver_id,
                "pickup_location_id": row["PULocationID"],
            },
        ),
        build_event(
            **common,
            event_type="TRIP_STARTED",
            event_sequence=3,
            timestamp=pickup_time,
            payload={
                "pickup_location_id": row["PULocationID"],
                "passenger_count": row["passenger_count"],
                "vendor_id": row["VendorID"],
            },
        ),
        build_event(
            **common,
            event_type="TRIP_COMPLETED",
            event_sequence=4,
            timestamp=dropoff_time,
            payload={
                "dropoff_location_id": row["DOLocationID"],
                "trip_distance": row["trip_distance"],
                "ratecode_id": row["RatecodeID"],
                "store_and_fwd_flag": row["store_and_fwd_flag"],
            },
        ),
        build_event(
            **common,
            event_type="PAYMENT_COMPLETED",
            event_sequence=5,
            timestamp=dropoff_time + timedelta(seconds=PAYMENT_DELAY_SECONDS),
            payload=financial_payload,
        ),
    ]


# ---------------------------------------------------------------------
# Source loading and deterministic sampling
# ---------------------------------------------------------------------


def load_selected_trips(
    months: list[int],
    trips_per_month: int,
    seed: int,
) -> tuple[pl.DataFrame, list[dict[str, Any]]]:
    monthly_samples: list[pl.DataFrame] = []
    monthly_summary: list[dict[str, Any]] = []

    pickup = pl.col("tpep_pickup_datetime")
    dropoff = pl.col("tpep_dropoff_datetime")

    in_year = pickup.is_not_null() & (pickup.dt.year() == YEAR)
    has_dropoff = in_year & dropoff.is_not_null()
    is_eligible = has_dropoff & (dropoff > pickup)

    for month in months:
        source_month = f"{YEAR}-{month:02d}"
        path = SOURCE_DIR / f"yellow_tripdata_{source_month}.parquet"

        if not path.exists():
            raise FileNotFoundError(f"Source file not found: {path}")

        print(f"Reading {path} ...")

        # Audit the full source file, while selecting only required expressions.
        audit_expressions = [
            pl.len().alias("source_file_rows"),
            in_year.sum().alias("pickup_rows_in_year"),
            (in_year & dropoff.is_null()).sum().alias("missing_dropoff_timestamps"),
            (has_dropoff & (dropoff <= pickup)).sum().alias("non_positive_duration_rows"),
            is_eligible.sum().alias("eligible_trips"),
        ]

        # Count NaN and +/- Infinity separately from ordinary null values.
        for column in NUMERIC_SOURCE_COLUMNS:
            non_finite = (
                ~pl.col(column)
                .cast(pl.Float64, strict=False)
                .is_finite()
            ).fill_null(False)

            audit_expressions.append(
                non_finite.sum().alias(f"non_finite_{column}")
            )

        audit = (
            pl.scan_parquet(path)
            .select(audit_expressions)
            .collect()
            .row(0, named=True)
        )

        # Add the row index before filtering so it refers to the original Parquet row.
        eligible_df = (
            pl.scan_parquet(path)
            .with_row_index("source_row_id")
            .select(["source_row_id", *SOURCE_COLUMNS])
            .filter(is_eligible)
            .collect()
        )

        sample_size = min(trips_per_month, eligible_df.height)

        if sample_size == 0:
            sampled_df = eligible_df
        else:
            sampled_df = eligible_df.sample(
                n=sample_size,
                with_replacement=False,
                shuffle=False,
                seed=seed + month,
            )

        sampled_df = sampled_df.with_columns(
            pl.lit(source_month).alias("source_month")
        )

        if sampled_df.height > 0:
            monthly_samples.append(sampled_df)

        non_finite_counts = {
            column: int(audit[f"non_finite_{column}"])
            for column in NUMERIC_SOURCE_COLUMNS
        }

        monthly_summary.append({
            "source_month": source_month,
            "source_file_rows": int(audit["source_file_rows"]),
            f"pickup_rows_in_{YEAR}": int(audit["pickup_rows_in_year"]),
            "missing_dropoff_timestamps": int(audit["missing_dropoff_timestamps"]),
            "non_positive_duration_rows": int(audit["non_positive_duration_rows"]),
            "eligible_trips": int(audit["eligible_trips"]),
            "sampled_trips": sampled_df.height,
            "non_finite_values_by_column": non_finite_counts,
        })

        print(
            f"  Eligible: {eligible_df.height:,} | "
            f"Sampled: {sampled_df.height:,}"
        )

    if not monthly_samples:
        raise RuntimeError("No eligible trips were selected.")

    # Composite sort makes ties deterministic across identical pickup timestamps.
    selected_trips = (
        pl.concat(monthly_samples, how="vertical")
        .sort([
            "tpep_pickup_datetime",
            "source_month",
            "source_row_id",
        ])
    )

    return selected_trips, monthly_summary


# ---------------------------------------------------------------------
# Simulation and chronological event emission
# ---------------------------------------------------------------------


def run_simulation(
    selected_trips: pl.DataFrame,
    monthly_summary: list[dict[str, Any]],
    output_dir: Path,
    seed: int,
    driver_pool_size: int,
    trips_per_month: int,
    months: list[int],
) -> None:
    output_dir.mkdir(parents=True, exist_ok=True)

    events_path = output_dir / "events.jsonl"
    temporary_path = output_dir / "events.jsonl.tmp"
    manifest_path = output_dir / "manifest.json"

    driver_pool = DriverPool(pool_size=driver_pool_size, seed=seed)

    # Heap entries are (event_time, insertion_sequence, event).
    # The sequence makes equal-timestamp ordering deterministic.
    pending_events: list[tuple[datetime, int, dict[str, Any]]] = []
    insertion_sequence = 0
    events_written = 0
    trips_simulated = 0

    print(f"\nGenerating events for {selected_trips.height:,} trips ...")

    try:
        with temporary_path.open("w", encoding="utf-8") as output_file:
            for row in selected_trips.iter_rows(named=True):
                pickup_time = row["tpep_pickup_datetime"]
                dropoff_time = row["tpep_dropoff_datetime"]

                requested_at = pickup_time - timedelta(seconds=REQUEST_LEAD_SECONDS)
                assigned_at = pickup_time - timedelta(seconds=ASSIGNMENT_LEAD_SECONDS)

                # Safe to flush: trips are sorted by pickup, and request lead time is fixed.
                while pending_events and pending_events[0][0] <= requested_at:
                    _, _, event = heapq.heappop(pending_events)
                    output_file.write(
                        json.dumps(event, separators=(",", ":"), allow_nan=False)
                        + "\n"
                    )
                    events_written += 1

                driver_id = driver_pool.assign(
                    assignment_time=assigned_at,
                    available_again_at=dropoff_time,
                )

                for event_time, event in generate_trip_events(row, driver_id):
                    heapq.heappush(
                        pending_events,
                        (event_time, insertion_sequence, event),
                    )
                    insertion_sequence += 1

                trips_simulated += 1

                if trips_simulated % 10_000 == 0:
                    print(
                        f"  Simulated {trips_simulated:,} trips "
                        f"({events_written:,} events written)"
                    )

            while pending_events:
                _, _, event = heapq.heappop(pending_events)
                output_file.write(
                    json.dumps(event, separators=(",", ":"), allow_nan=False)
                    + "\n"
                )
                events_written += 1

        temporary_path.replace(events_path)

    except Exception:
        temporary_path.unlink(missing_ok=True)
        raise

    manifest = {
        "source_dataset": "NYC TLC Yellow Taxi",
        "source_year": YEAR,
        "simulation_type": "synthetic_lifecycle_events_from_historical_trips",
        "months": months,
        "seed": seed,
        "trips_per_month_target": trips_per_month,
        "source_summary": monthly_summary,
        "trips_simulated": trips_simulated,
        "events_written": events_written,
        "events_per_trip": 5,
        "driver_pool_size": driver_pool_size,
        "drivers_used": len(driver_pool.used_drivers),
        "peak_concurrent_drivers": driver_pool.peak_concurrent_drivers,
        "driver_assignments": driver_pool.total_assignments,
        "event_ordering": "global_event_timestamp_with_insertion_tiebreak",
        "driver_release_policy": "dropoff_timestamp",
        "driver_repositioning": False,
        "timezone_handling": "source_as_is",
        "gps_events": False,
    }

    atomic_write_json(manifest_path, manifest)

    print("\nGeneration complete.")
    print(f"Trips simulated:         {trips_simulated:,}")
    print(f"Events written:          {events_written:,}")
    print(f"Drivers used:            {len(driver_pool.used_drivers):,}")
    print(f"Peak concurrent drivers: {driver_pool.peak_concurrent_drivers:,}")
    print(f"Events:                  {events_path}")
    print(f"Manifest:                {manifest_path}")


# ---------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Generate RideFlow V2 baseline events from NYC TLC trips."
    )
    parser.add_argument(
        "--months",
        nargs="+",
        type=int,
        default=list(range(1, 13)),
        help="Months to simulate, e.g. --months 1 2 3",
    )
    parser.add_argument(
        "--trips-per-month",
        type=int,
        default=10_000,
        help="Maximum number of trips sampled per month.",
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=42,
        help="Seed for reproducible sampling and driver assignment.",
    )
    parser.add_argument(
        "--driver-pool-size",
        type=int,
        default=5_000,
        help="Number of drivers in the simulated fleet.",
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=DEFAULT_OUTPUT_DIR,
        help="Directory for generated events and manifest.",
    )

    args = parser.parse_args()

    if not args.months or any(month < 1 or month > 12 for month in args.months):
        parser.error("--months values must be between 1 and 12.")

    if len(set(args.months)) != len(args.months):
        parser.error("Duplicate months are not allowed.")

    if args.trips_per_month <= 0:
        parser.error("--trips-per-month must be positive.")

    if args.driver_pool_size <= 0:
        parser.error("--driver-pool-size must be positive.")

    if args.seed < 0:
        parser.error("--seed must be zero or greater.")

    months = sorted(args.months)

    selected_trips, monthly_summary = load_selected_trips(
        months=months,
        trips_per_month=args.trips_per_month,
        seed=args.seed,
    )

    run_simulation(
        selected_trips=selected_trips,
        monthly_summary=monthly_summary,
        output_dir=args.output_dir,
        seed=args.seed,
        driver_pool_size=args.driver_pool_size,
        trips_per_month=args.trips_per_month,
        months=months,
    )


if __name__ == "__main__":
    main()
