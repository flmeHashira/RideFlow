from __future__ import annotations

import argparse
import json
import re
import shutil
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import duckdb


YEAR = 2025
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


def sql_string(value: str | Path) -> str:
    """Return a safely quoted DuckDB SQL string literal."""
    return "'" + str(value).replace("'", "''") + "'"


def build_source_expression(paths: list[Path]) -> str:
    path_list = ", ".join(sql_string(path.resolve()) for path in paths)
    parquet_scan = (
        "read_parquet(["
        + path_list
        + "], file_row_number = true, filename = true, union_by_name = true)"
    )
    return (
        "(SELECT *, "
        "regexp_extract(filename, "
        "'yellow_tripdata_(2025-[0-9]{2})[.]parquet$', 1) AS source_month "
        f"FROM {parquet_scan}) AS source_rows"
    )


def build_audit_query(source_expression: str) -> str:
    pickup = '"tpep_pickup_datetime"'
    dropoff = '"tpep_dropoff_datetime"'
    in_year = (
        f"{pickup} IS NOT NULL "
        f"AND EXTRACT(YEAR FROM {pickup}) = {YEAR}"
    )
    eligible = (
        f"({in_year}) AND {dropoff} IS NOT NULL AND {dropoff} > {pickup}"
    )

    expressions = [
        "source_month",
        "COUNT(*) AS source_file_rows",
        f"COUNT(*) FILTER (WHERE {in_year}) AS pickup_rows_in_{YEAR}",
        f"COUNT(*) FILTER (WHERE ({in_year}) AND {dropoff} IS NULL) AS missing_dropoff_timestamps",
        (
            f"COUNT(*) FILTER (WHERE ({in_year}) AND {dropoff} IS NOT NULL "
            f"AND {dropoff} <= {pickup}) AS non_positive_duration_rows"
        ),
        f"COUNT(*) FILTER (WHERE {eligible}) AS eligible_trips",
        f"MIN({pickup}) FILTER (WHERE {eligible}) AS min_eligible_pickup",
        f"MAX({pickup}) FILTER (WHERE {eligible}) AS max_eligible_pickup",
        (
            f"COUNT(*) FILTER (WHERE {eligible} "
            f"AND EXTRACT(MONTH FROM {pickup}) <> "
            f"CAST(SUBSTR(source_month, 6, 2) AS INTEGER)) "
            "AS pickup_month_mismatch"
        ),
    ]

    for column in NUMERIC_SOURCE_COLUMNS:
        expressions.append(
            f'COUNT(*) FILTER (WHERE "{column}" IS NOT NULL '
            f'AND NOT isfinite(CAST("{column}" AS DOUBLE))) '
            f'AS non_finite_{column}'
        )

    return (
        "SELECT "
        + ",\n       ".join(expressions)
        + f"\nFROM {source_expression}\n"
        + "GROUP BY source_month\nORDER BY source_month"
    )


def build_sorted_copy_query(
    source_expression: str,
    output_path: Path,
) -> str:
    pickup = '"tpep_pickup_datetime"'
    dropoff = '"tpep_dropoff_datetime"'
    eligible = (
        f"{pickup} IS NOT NULL "
        f"AND EXTRACT(YEAR FROM {pickup}) = {YEAR} "
        f"AND {dropoff} IS NOT NULL "
        f"AND {dropoff} > {pickup}"
    )

    selected_columns = [
        'CAST(file_row_number AS UBIGINT) AS source_row_id',
        "source_month",
        *[f'"{column}"' for column in SOURCE_COLUMNS],
    ]

    return (
        "COPY (\n"
        "    SELECT "
        + ",\n           ".join(selected_columns)
        + f"\n    FROM {source_expression}\n"
        + f"    WHERE {eligible}\n"
        + "    ORDER BY tpep_pickup_datetime, source_month, source_row_id\n"
        + f") TO {sql_string(output_path)}\n"
        + "(FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 100000)"
    )


def rows_to_dicts(cursor: duckdb.DuckDBPyConnection) -> list[dict[str, Any]]:
    names = [column[0] for column in cursor.description]
    return [dict(zip(names, row)) for row in cursor.fetchall()]


def main() -> None:
    parser = argparse.ArgumentParser(
        description=(
            "Prepare one globally pickup-time-sorted Parquet input from all "
            "NYC TLC 2025 monthly files."
        )
    )
    parser.add_argument("--source-dir", type=Path, default=Path("data/raw/2025"))
    parser.add_argument(
        "--output",
        type=Path,
        default=Path("data/queue/v2/prepared/trips_sorted.parquet"),
    )
    parser.add_argument(
        "--manifest",
        type=Path,
        default=Path("data/queue/v2/prepared/trips_sorted.manifest.json"),
    )
    parser.add_argument(
        "--temp-root",
        type=Path,
        default=Path("data/tmp/rideflow_sort"),
    )
    parser.add_argument("--memory-limit", default="2GB")
    parser.add_argument("--max-temp-size", default="10GB")
    parser.add_argument("--threads", type=int, default=2)
    parser.add_argument("--overwrite", action="store_true")
    args = parser.parse_args()

    if args.threads <= 0:
        parser.error("--threads must be positive.")

    paths = [
        args.source_dir / f"yellow_tripdata_{YEAR}-{month:02d}.parquet"
        for month in range(1, 13)
    ]
    missing = [path for path in paths if not path.is_file()]
    if missing:
        missing_lines = "\n".join(f"  - {path}" for path in missing)
        raise FileNotFoundError(f"Missing monthly source files:\n{missing_lines}")

    if args.output.exists() or args.manifest.exists():
        if not args.overwrite:
            raise FileExistsError(
                "Prepared output already exists. Use --overwrite only after "
                "checking that it is safe to replace."
            )

    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.manifest.parent.mkdir(parents=True, exist_ok=True)
    args.temp_root.mkdir(parents=True, exist_ok=True)

    # Use a dedicated spill directory for this run. DuckDB can spill the global
    # ORDER BY to disk rather than requiring all 48M source rows in RAM.
    spill_dir = Path(
        tempfile.mkdtemp(prefix="duckdb-sort-", dir=args.temp_root)
    )
    temporary_output = args.output.with_name(args.output.name + ".tmp")

    if temporary_output.exists():
        temporary_output.unlink()

    source_expression = build_source_expression(paths)
    connection = duckdb.connect(database=":memory:")

    try:
        connection.execute(f"SET memory_limit = {sql_string(args.memory_limit)}")
        connection.execute(f"SET max_temp_directory_size = {sql_string(args.max_temp_size)}")
        connection.execute(f"SET temp_directory = {sql_string(spill_dir.resolve())}")
        connection.execute(f"SET threads = {args.threads}")

        print("Auditing all twelve source files ...")
        connection.execute(build_audit_query(source_expression))
        source_summary = rows_to_dicts(connection)

        if len(source_summary) != 12:
            raise RuntimeError(
                f"Expected 12 source months, found {len(source_summary)}."
            )

        print("Source audit:")
        for row in source_summary:
            print(
                f"  {row['source_month']}: "
                f"{row['eligible_trips']:,} eligible, "
                f"{row['pickup_month_mismatch']:,} pickup-month mismatches"
            )

        print("\nWriting globally sorted Parquet. This may spill to disk ...")
        connection.execute(
            build_sorted_copy_query(source_expression, temporary_output.resolve())
        )

        output_count = connection.execute(
            f"SELECT COUNT(*) FROM read_parquet({sql_string(temporary_output.resolve())})"
        ).fetchone()[0]
        expected_count = sum(int(row["eligible_trips"]) for row in source_summary)
        if output_count != expected_count:
            raise RuntimeError(
                f"Sorted output count mismatch: expected {expected_count:,}, "
                f"found {output_count:,}."
            )

        minimum, maximum = connection.execute(
            "SELECT MIN(tpep_pickup_datetime), MAX(tpep_pickup_datetime) "
            f"FROM read_parquet({sql_string(temporary_output.resolve())})"
        ).fetchone()

        temporary_output.replace(args.output)

        manifest = {
            "source_dataset": "NYC TLC Yellow Taxi",
            "source_year": YEAR,
            "created_at_utc": datetime.now(timezone.utc).isoformat(),
            "input_files": [str(path) for path in paths],
            "output_file": str(args.output),
            "rows_written": output_count,
            "minimum_pickup_timestamp": minimum.isoformat() if minimum else None,
            "maximum_pickup_timestamp": maximum.isoformat() if maximum else None,
            "sort_key": [
                "tpep_pickup_datetime",
                "source_month",
                "source_row_id",
            ],
            "source_row_id_definition": "zero-based Parquet file row number",
            "eligibility_rule": (
                "pickup timestamp in 2025; dropoff timestamp present; "
                "dropoff strictly later than pickup"
            ),
            "source_summary": source_summary,
            "duckdb_memory_limit": args.memory_limit,
            "duckdb_max_temp_size": args.max_temp_size,
            "duckdb_threads": args.threads,
        }

        manifest_tmp = args.manifest.with_name(args.manifest.name + ".tmp")
        with manifest_tmp.open("w", encoding="utf-8") as output_file:
            json.dump(manifest, output_file, indent=2, default=str, allow_nan=False)
            output_file.write("\n")
        manifest_tmp.replace(args.manifest)

        print("\nGlobal sort complete.")
        print(f"Eligible trips: {output_count:,}")
        print(f"Pickup range:   {minimum} → {maximum}")
        print(f"Sorted file:    {args.output}")
        print(f"Manifest:       {args.manifest}")

    except Exception:
        temporary_output.unlink(missing_ok=True)
        raise
    finally:
        connection.close()
        shutil.rmtree(spill_dir, ignore_errors=True)


if __name__ == "__main__":
    main()
