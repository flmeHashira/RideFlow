from __future__ import annotations

import argparse
import hashlib
import json
import subprocess
import sys
import tempfile
from datetime import datetime
from pathlib import Path

import polars as pl

DEFAULT_INPUT = Path("data/queue/v2/prepared/trips_sorted.parquet")
CROSS_MONTH_SOURCE_ROW_ID = 2_840_825


def run_generator(script: Path, args: list[str]) -> str:
    command = [sys.executable, str(script), *args]

    result = subprocess.run(
        command,
        check=False,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
    )

    if result.returncode != 0:
        raise RuntimeError(
            f"\nGenerator failed with exit code {result.returncode}\n"
            f"Command: {' '.join(command)}\n"
            f"Generator output:\n{result.stdout}"
        )

    return result.stdout


def file_hash(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(8 * 1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def concatenated_hash(paths: list[Path]) -> str:
    digest = hashlib.sha256()
    for path in paths:
        with path.open("rb") as handle:
            for chunk in iter(lambda: handle.read(8 * 1024 * 1024), b""):
                digest.update(chunk)
    return digest.hexdigest()


def check_cross_month_trip(path: Path) -> None:
    found = []
    with path.open("r", encoding="utf-8") as handle:
        for line in handle:
            event = json.loads(line)
            if (
                event.get("source_month") == "2025-01"
                and event.get("source_row_id") == CROSS_MONTH_SOURCE_ROW_ID
            ):
                found.append(event)

    expected = [
        ("TRIP_REQUESTED", "2025-01-31T07:41:09"),
        ("DRIVER_ASSIGNED", "2025-01-31T07:41:24"),
        ("TRIP_STARTED", "2025-01-31T07:41:39"),
        ("TRIP_COMPLETED", "2025-02-01T00:00:00"),
        ("PAYMENT_COMPLETED", "2025-02-01T00:00:10"),
    ]
    actual = [(event["event_type"], event["timestamp"]) for event in found]
    if actual != expected:
        raise RuntimeError(
            "Cross-month lifecycle mismatch for source row 2,840,825.\n"
            f"Expected: {expected}\nActual:   {actual}"
        )
    if len({event["trip_id"] for event in found}) != 1:
        raise RuntimeError("Cross-month lifecycle does not share one trip_id.")
    sequences = [event["global_sequence"] for event in found]
    if sequences != sorted(sequences):
        raise RuntimeError("Cross-month lifecycle global_sequence is not increasing.")


def main() -> None:
    parser = argparse.ArgumentParser(
        description=(
            "Compare uninterrupted generation with repeated checkpoint/ack/resume "
            "on a small Jan-Feb fixture containing a real cross-month TLC trip."
        )
    )
    parser.add_argument("--input", type=Path, default=DEFAULT_INPUT)
    args = parser.parse_args()

    input_path = args.input.resolve()
    if not input_path.is_file():
        raise FileNotFoundError(input_path)

    script = Path(__file__).with_name("resumable_generator.py").resolve()
    if not script.is_file():
        raise FileNotFoundError(script)

    pickup = pl.col("tpep_pickup_datetime")
    fixture_filter = (
        (pickup >= datetime(2025, 1, 31, 6, 0, 0))
        & (pickup <= datetime(2025, 2, 1, 1, 0, 0))
    )

    with tempfile.TemporaryDirectory(prefix="rideflow-resume-test-") as temp_name:
        root = Path(temp_name)
        fixture = root / "boundary_fixture.parquet"

        fixture_df = (
            pl.scan_parquet(input_path)
            .filter(fixture_filter)
            .sort(["tpep_pickup_datetime", "source_month", "source_row_id"])
            .collect()
        )
        if fixture_df.height == 0:
            raise RuntimeError("The Jan-Feb test fixture is empty.")

        row_exists = fixture_df.filter(
            (pl.col("source_month") == "2025-01")
            & (pl.col("source_row_id") == CROSS_MONTH_SOURCE_ROW_ID)
        ).height
        if row_exists != 1:
            raise RuntimeError(
                "The prepared input does not contain the known cross-month row "
                "with the expected source_row_id. Run verify_prepared_trips.py first."
            )

        fixture_trip_count = fixture_df.height
        if fixture_trip_count < 2:
            raise RuntimeError("Too few trips in the boundary fixture to test resume.")
        resumed_batch_trips = max(1, fixture_trip_count // 5)
        fixture_df.write_parquet(fixture, compression="zstd", row_group_size=10_000)
        del fixture_df

        baseline_output = root / "baseline_batches"
        baseline_state = root / "baseline_checkpoint.pkl"
        baseline_stdout = run_generator(script, [
            "--input", str(fixture),
            "--output-dir", str(baseline_output),
            "--state", str(baseline_state),
            "--batch-trips", "100000000",
        ])
        baseline_events = baseline_output / "batch_000001" / "events.jsonl"
        if not baseline_events.is_file():
            raise RuntimeError(f"Baseline output missing.\n{baseline_stdout}")

        resumed_output = root / "resumed_batches"
        resumed_state = root / "resumed_checkpoint.pkl"
        common = [
            "--input", str(fixture),
            "--output-dir", str(resumed_output),
            "--state", str(resumed_state),
            "--batch-trips", str(resumed_batch_trips),
        ]

        run_generator(script, common)
        resumed_batch_count = 0
        while True:
            status_text = run_generator(script, [*common, "--status"])
            status = json.loads(status_text)
            outstanding = status["outstanding_batch"]
            if outstanding is None:
                raise RuntimeError("Expected a generated batch to be outstanding.")

            run_generator(script, [
                "--input", str(fixture),
                "--state", str(resumed_state),
                "--ack-batch", outstanding["batch_id"],
            ])
            resumed_batch_count += 1

            if status["complete"]:
                break

            run_generator(script, common)

        resumed_files = sorted(resumed_output.glob("batch_*/events.jsonl"))
        if len(resumed_files) != resumed_batch_count:
            raise RuntimeError(
                f"Expected {resumed_batch_count} resumed batch files, "
                f"found {len(resumed_files)}."
            )
        if len(resumed_files) < 2:
            raise RuntimeError(
                "The test did not create multiple resumed batches."
            )

        baseline_digest = file_hash(baseline_events)
        resumed_digest = concatenated_hash(resumed_files)
        if baseline_digest != resumed_digest:
            raise RuntimeError(
                "Pause/resume output differs from uninterrupted output.\n"
                f"Baseline SHA256: {baseline_digest}\n"
                f"Resumed SHA256:  {resumed_digest}"
            )

        check_cross_month_trip(baseline_events)

        print("\nPause/resume equivalence test PASSED.")
        print(f"Fixture trips:          {fixture_trip_count:,}")
        print(f"Resumed batch size:     {resumed_batch_trips:,} trips")
        print(f"Resumed batches:        {resumed_batch_count}")
        print(f"Baseline SHA256:        {baseline_digest}")
        print("Cross-month lifecycle:  all five expected events found")
        print("Output equality:        byte-for-byte identical")


if __name__ == "__main__":
    main()
