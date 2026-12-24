from __future__ import annotations

import argparse
import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    count,
    get_json_object,
    max as spark_max,
    min as spark_min,
)


def write_manifest(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(path.name + ".tmp")
    with temporary.open("w", encoding="utf-8") as handle:
        json.dump(payload, handle, indent=2, default=str, allow_nan=False)
        handle.write("\n")
    temporary.replace(path)


def main() -> None:
    parser = argparse.ArgumentParser(
        description=(
            "Read a bounded Kafka offset range and stream it directly to Parquet. "
            "Post-write validation reads the Parquet output; the Kafka DataFrame "
            "is deliberately not cached in memory."
        )
    )
    parser.add_argument("--bootstrap-servers", default="broker:9092")
    parser.add_argument("--topic", required=True)
    parser.add_argument("--starting-offsets", required=True)
    parser.add_argument("--ending-offsets", required=True)
    parser.add_argument("--output", required=True)
    parser.add_argument("--expected-records", type=int, required=True)
    args = parser.parse_args()

    if args.expected_records <= 0:
        raise ValueError("--expected-records must be positive")

    output_path = Path(args.output)
    manifest_path = output_path / "manifest.json"
    if output_path.exists():
        raise FileExistsError(
            f"Output already exists: {output_path}. Choose a fresh path; "
            "this script will not overwrite or mix batches."
        )

    # Validate JSON offset maps before starting Spark.
    try:
        start_spec = json.loads(args.starting_offsets)
        end_spec = json.loads(args.ending_offsets)
    except json.JSONDecodeError as exc:
        raise ValueError("Starting/ending offsets must be valid Spark Kafka JSON maps") from exc
    if args.topic not in start_spec or args.topic not in end_spec:
        raise ValueError("Offset maps must contain the requested Kafka topic")
    start_partitions = start_spec[args.topic]
    end_partitions = end_spec[args.topic]
    if set(start_partitions) != set(end_partitions):
        raise ValueError("Starting and ending offset maps have different partitions")
    expected_from_offsets = 0
    for partition, start in start_partitions.items():
        end = end_partitions[partition]
        if int(end) < int(start):
            raise ValueError(f"End offset precedes start for partition {partition}")
        expected_from_offsets += int(end) - int(start)
    if expected_from_offsets != args.expected_records:
        raise ValueError(
            "Expected record count does not equal the sum of the requested offset "
            f"ranges: offsets={expected_from_offsets:,}, argument={args.expected_records:,}"
        )

    spark = (
        SparkSession.builder
        .appName("RideFlow 1M Kafka to Parquet - memory safe")
        .config("spark.sql.shuffle.partitions", "3")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    try:
        kafka_df = (
            spark.read
            .format("kafka")
            .option("kafka.bootstrap.servers", args.bootstrap_servers)
            .option("subscribe", args.topic)
            .option("startingOffsets", args.starting_offsets)
            .option("endingOffsets", args.ending_offsets)
            .option("failOnDataLoss", "true")
            .load()
        )

        # Important: write directly from the bounded Kafka source.
        # Do NOT persist/cache this ~5M-row DataFrame. Spark SQL's cache builder
        # caused the pilot's 434 MiB storage pool to exhaust Java heap.
        records = kafka_df.select(
            col("value").cast("string").alias("raw_event"),
            col("key").cast("string").alias("kafka_key"),
            col("topic").alias("kafka_topic"),
            col("partition").alias("kafka_partition"),
            col("offset").alias("kafka_offset"),
            col("timestamp").alias("kafka_timestamp"),
        )

        # No coalesce/cache: let Spark's Kafka source partitions stream directly
        # into Parquet writers with bounded per-task memory.
        (
            records.write
            .mode("errorifexists")
            .option("compression", "snappy")
            .parquet(str(output_path))
        )

        parquet_files = sorted(
            path for path in output_path.glob("*.parquet") if path.is_file()
        )
        if not parquet_files:
            raise RuntimeError("Spark completed but did not create any Parquet files")
        total_bytes = sum(path.stat().st_size for path in parquet_files)

        # Independently verify the Parquet landing. No caching; all operations
        # scan persisted Parquet rather than materializing Kafka rows in heap.
        landed = spark.read.parquet(str(output_path))
        required_columns = {
            "raw_event", "kafka_key", "kafka_topic", "kafka_partition",
            "kafka_offset", "kafka_timestamp",
        }
        missing = required_columns - set(landed.columns)
        if missing:
            raise RuntimeError(f"Landing schema missing columns: {sorted(missing)}")

        summary = landed.agg(
            count("*").alias("records"),
            spark_min(get_json_object(col("raw_event"), "$.global_sequence").cast("long"))
            .alias("min_global_sequence"),
            spark_max(get_json_object(col("raw_event"), "$.global_sequence").cast("long"))
            .alias("max_global_sequence"),
        ).first()
        record_count = int(summary["records"])
        if record_count != args.expected_records:
            raise RuntimeError(
                f"Parquet read-back count mismatch: expected {args.expected_records:,}, "
                f"read {record_count:,}"
            )

        partition_stats = (
            landed.groupBy("kafka_partition")
            .agg(
                count("*").alias("records"),
                spark_min("kafka_offset").alias("min_offset"),
                spark_max("kafka_offset").alias("max_offset"),
            )
            .orderBy("kafka_partition")
            .collect()
        )
        observed = {str(row["kafka_partition"]): row for row in partition_stats}
        if set(observed) != set(start_partitions):
            raise RuntimeError(
                f"Partition set mismatch: expected {sorted(start_partitions)}, "
                f"observed {sorted(observed)}"
            )
        for partition, start in start_partitions.items():
            row = observed[partition]
            end = int(end_partitions[partition])
            expected_partition_count = end - int(start)
            if int(row["records"]) != expected_partition_count:
                raise RuntimeError(
                    f"Partition {partition} count mismatch: "
                    f"expected {expected_partition_count:,}, got {row['records']:,}"
                )
            if int(row["min_offset"]) != int(start) or int(row["max_offset"]) != end - 1:
                raise RuntimeError(
                    f"Partition {partition} offset boundaries mismatch: "
                    f"expected {start}..{end - 1}, got "
                    f"{row['min_offset']}..{row['max_offset']}"
                )

        manifest = {
            "created_at_utc": datetime.now(timezone.utc).isoformat(),
            "topic": args.topic,
            "bootstrap_servers": args.bootstrap_servers,
            "starting_offsets": args.starting_offsets,
            "ending_offsets": args.ending_offsets,
            "expected_records": args.expected_records,
            "records_written": record_count,
            "readback_verified": True,
            "landing_columns": [
                "raw_event", "kafka_key", "kafka_topic", "kafka_partition",
                "kafka_offset", "kafka_timestamp",
            ],
            "global_sequence_min": summary["min_global_sequence"],
            "global_sequence_max": summary["max_global_sequence"],
            "partition_offsets": [row.asDict() for row in partition_stats],
            "parquet_files": [
                {"name": path.name, "size_bytes": path.stat().st_size}
                for path in parquet_files
            ],
            "parquet_file_count": len(parquet_files),
            "parquet_total_bytes": total_bytes,
        }
        write_manifest(manifest_path, manifest)

        print("\nKafka-to-Parquet scale read completed.")
        print(f"Records written/read back: {record_count:,}")
        print(
            "Global sequence: "
            f"{summary['min_global_sequence']} -> {summary['max_global_sequence']}"
        )
        print(f"Parquet files: {len(parquet_files)}")
        print(f"Parquet size: {total_bytes:,} bytes")
        print(f"Output: {output_path}")
        print(f"Manifest: {manifest_path}")
        print("PARQUET READ-BACK AND PARTITION OFFSET VALIDATION: PASS")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
