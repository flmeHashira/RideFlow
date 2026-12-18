from __future__ import annotations

import argparse
from collections import Counter
from datetime import datetime
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

DEFAULT_INPUT = Path("data/queue/v2/prepared/trips_sorted.parquet")
EXPECTED_ROWS = 48_176_269
REFERENCE = {
    "source_month": "2025-01",
    "source_row_id": 2_840_825,
    "pickup": datetime(2025, 1, 31, 7, 41, 39),
    "dropoff": datetime(2025, 2, 1, 0, 0, 0),
    "pickup_zone": 132,
    "dropoff_zone": 211,
    "distance": 18.94,
    "total_amount": 91.80,
}


def main() -> None:
    parser = argparse.ArgumentParser(
        description=(
            "Verify physical global sort order and source-row lineage in the "
            "prepared RideFlow Parquet file."
        )
    )
    parser.add_argument("--input", type=Path, default=DEFAULT_INPUT)
    parser.add_argument("--expected-rows", type=int, default=EXPECTED_ROWS)
    args = parser.parse_args()

    if not args.input.is_file():
        raise FileNotFoundError(args.input)

    parquet = pq.ParquetFile(args.input)
    required = {
        "source_month",
        "source_row_id",
        "tpep_pickup_datetime",
        "tpep_dropoff_datetime",
        "PULocationID",
        "DOLocationID",
        "trip_distance",
        "total_amount",
    }
    missing = required - set(parquet.schema_arrow.names)
    if missing:
        raise RuntimeError(f"Missing columns: {sorted(missing)}")

    counts: Counter[str] = Counter()
    checked = 0
    previous_key = None
    first_pickup = None
    last_pickup = None
    reference_match = None
    nearby_reference_rows = []

    columns = [
        "source_month",
        "source_row_id",
        "tpep_pickup_datetime",
        "tpep_dropoff_datetime",
        "PULocationID",
        "DOLocationID",
        "trip_distance",
        "total_amount",
    ]

    for batch in parquet.iter_batches(batch_size=50_000, columns=columns):
        months = batch.column(batch.schema.get_field_index("source_month")).to_pylist()
        row_ids = batch.column(batch.schema.get_field_index("source_row_id")).to_numpy()
        pickup_values = batch.column(
            batch.schema.get_field_index("tpep_pickup_datetime")
        ).to_pylist()
        pickups = batch.column(
            batch.schema.get_field_index("tpep_pickup_datetime")
        ).cast(pa.int64()).to_numpy()
        dropoffs = batch.column(
            batch.schema.get_field_index("tpep_dropoff_datetime")
        ).to_pylist()
        pu_zones = batch.column(batch.schema.get_field_index("PULocationID")).to_pylist()
        do_zones = batch.column(batch.schema.get_field_index("DOLocationID")).to_pylist()
        distances = batch.column(batch.schema.get_field_index("trip_distance")).to_pylist()
        totals = batch.column(batch.schema.get_field_index("total_amount")).to_pylist()

        if len(pickups) > 1:
            bad = np.flatnonzero(pickups[1:] < pickups[:-1])
            if len(bad):
                index = int(bad[0])
                raise RuntimeError(
                    "Pickup timestamps are not globally sorted near output row "
                    f"{checked + index:,}."
                )

        for index, (month, row_id, current_pickup) in enumerate(zip(months, row_ids, pickup_values)):
            key = (current_pickup, str(month), int(row_id))
            if previous_key is not None and key < previous_key:
                raise RuntimeError(
                    "Composite sort key is not monotonic near output row "
                    f"{checked + index:,}: {key!r} < {previous_key!r}"
                )
            previous_key = key

            counts[str(month)] += 1
            if first_pickup is None:
                first_pickup = current_pickup
            last_pickup = current_pickup

            if month == REFERENCE["source_month"] and int(row_id) in {
                REFERENCE["source_row_id"] - 1,
                REFERENCE["source_row_id"],
                REFERENCE["source_row_id"] + 1,
            }:
                nearby_reference_rows.append({
                    "source_row_id": int(row_id),
                    "pickup": current_pickup,
                    "dropoff": dropoffs[index],
                    "pickup_zone": pu_zones[index],
                    "dropoff_zone": do_zones[index],
                    "distance": distances[index],
                    "total_amount": totals[index],
                })

            if (
                month == REFERENCE["source_month"]
                and int(row_id) == REFERENCE["source_row_id"]
            ):
                reference_match = {
                    "pickup": current_pickup,
                    "dropoff": dropoffs[index],
                    "pickup_zone": pu_zones[index],
                    "dropoff_zone": do_zones[index],
                    "distance": distances[index],
                    "total_amount": totals[index],
                }

        checked += len(batch)
        if checked % 1_000_000 < len(batch):
            print(f"Checked {checked:,}/{parquet.metadata.num_rows:,} rows ...")

    if checked != args.expected_rows:
        raise RuntimeError(
            f"Row-count mismatch: expected {args.expected_rows:,}, found {checked:,}."
        )

    if reference_match is None:
        print("Reference row ID 2,840,825 was not found under the expected source month.")
        print("Nearby row IDs:")
        for row in nearby_reference_rows:
            print(f"  {row}")
        raise RuntimeError(
            "Source row lineage does not match the known Polars zero-based row index. "
            "Do not start generation until this is resolved."
        )

    expected_values = {
        "pickup": REFERENCE["pickup"],
        "dropoff": REFERENCE["dropoff"],
        "pickup_zone": REFERENCE["pickup_zone"],
        "dropoff_zone": REFERENCE["dropoff_zone"],
        "distance": REFERENCE["distance"],
        "total_amount": REFERENCE["total_amount"],
    }
    if reference_match != expected_values:
        print("Found the expected source row ID, but its values differ:")
        print(f"  Actual:   {reference_match}")
        print(f"  Expected: {expected_values}")
        print("Nearby row IDs:")
        for row in nearby_reference_rows:
            print(f"  {row}")
        raise RuntimeError("Known-row lineage verification failed.")

    print("\nPrepared Parquet verification passed.")
    print(f"Rows checked:       {checked:,}")
    print(f"First pickup:       {first_pickup}")
    print(f"Last pickup:        {last_pickup}")
    print("Global sort order:  valid")
    print("Source row lineage: valid (2025-01 row 2,840,825)")
    print("Rows by source file:")
    for month in sorted(counts):
        print(f"  {month}: {counts[month]:,}")


if __name__ == "__main__":
    main()
