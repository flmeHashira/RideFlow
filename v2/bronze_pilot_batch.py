from __future__ import annotations

import argparse
import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from pyspark import StorageLevel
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
            "Read a bounded Kafka offset range and write a one-off Parquet "
            "landing batch for the RideFlow pilot."
        )
    )
    parser.add_argument("--bootstrap-servers", default="broker:9092")
    parser.add_argument("--topic", default="ride_events")
    parser.add_argument("--starting-offsets", default="earliest")
    parser.add_argument("--ending-offsets", default="latest")
    parser.add_argument(
        "--output",
        default="/opt/rideflow/data/landing/pilot/batch_000001",
    )
    parser.add_argument("--expected-records", type=int)
    args = parser.parse_args()

    output_path = Path(args.output)
    manifest_path = output_path / "manifest.json"
    if output_path.exists():
        raise FileExistsError(
            f"Output already exists: {output_path}. Choose a new pilot output path; "
            "this script will not overwrite or mix batches."
        )

    spark = (
        SparkSession.builder
        .appName("RideFlow Kafka to Parquet Pilot")
        .config("spark.sql.shuffle.partitions", "3")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    records = None
    try:
        kafka_df = (
            spark.read
            .format("kafka")
            .option("kafka.bootstrap.servers", args.bootstrap_servers)
            .option("subscribe", args.topic)
            .option("startingOffsets", args.starting_offsets)
            .option("endingOffsets", args.ending_offsets)
            .load()
        )

        records = kafka_df.select(
            col("value").cast("string").alias("raw_event"),
            col("key").cast("string").alias("kafka_key"),
            col("topic").alias("kafka_topic"),
            col("partition").alias("kafka_partition"),
            col("offset").alias("kafka_offset"),
            col("timestamp").alias("kafka_timestamp"),
        ).persist(StorageLevel.DISK_ONLY)

        record_count = records.count()
        if record_count == 0:
            raise RuntimeError(
                "Kafka returned zero records for the requested offset range. "
                "Check topic offsets and confirm the producer completed first."
            )
        if args.expected_records is not None and record_count != args.expected_records:
            raise RuntimeError(
                f"Kafka record count mismatch: expected {args.expected_records:,}, "
                f"read {record_count:,}."
            )

        partition_stats = (
            records.groupBy("kafka_partition")
            .agg(
                count("*").alias("records"),
                spark_min("kafka_offset").alias("min_offset"),
                spark_max("kafka_offset").alias("max_offset"),
            )
            .orderBy("kafka_partition")
            .collect()
        )

        global_sequence = get_json_object(
            col("raw_event"), "$.global_sequence"
        ).cast("long")
        sequence_stats = records.agg(
            count(global_sequence).alias("global_sequence_present"),
            spark_min(global_sequence).alias("min_global_sequence"),
            spark_max(global_sequence).alias("max_global_sequence"),
        ).first()
        if sequence_stats["global_sequence_present"] != record_count:
            raise RuntimeError(
                "At least one Kafka record is missing a valid integer "
                "global_sequence; refusing to publish an incomplete pilot manifest."
            )

        records.coalesce(3).write.mode("errorifexists").option(
            "compression", "snappy"
        ).parquet(str(output_path))

        parquet_files = sorted(
            path for path in output_path.glob("*.parquet") if path.is_file()
        )
        total_bytes = sum(path.stat().st_size for path in parquet_files)
        if not parquet_files:
            raise RuntimeError("Spark completed but did not create any Parquet files.")

        manifest = {
            "created_at_utc": datetime.now(timezone.utc).isoformat(),
            "topic": args.topic,
            "bootstrap_servers": args.bootstrap_servers,
            "starting_offsets": args.starting_offsets,
            "ending_offsets": args.ending_offsets,
            "records_written": record_count,
            "landing_columns": [
                "raw_event",
                "kafka_key",
                "kafka_topic",
                "kafka_partition",
                "kafka_offset",
                "kafka_timestamp",
            ],
            "global_sequence_min": sequence_stats["min_global_sequence"],
            "global_sequence_max": sequence_stats["max_global_sequence"],
            "partition_offsets": [row.asDict() for row in partition_stats],
            "parquet_files": [
                {"name": path.name, "size_bytes": path.stat().st_size}
                for path in parquet_files
            ],
            "parquet_file_count": len(parquet_files),
            "parquet_total_bytes": total_bytes,
        }
        write_manifest(manifest_path, manifest)

        print("\nKafka-to-Parquet pilot completed.")
        print(f"Records written: {record_count:,}")
        print(f"Global sequence: {sequence_stats['min_global_sequence']} → {sequence_stats['max_global_sequence']}")
        print(f"Parquet files:   {len(parquet_files)}")
        print(f"Parquet size:    {total_bytes:,} bytes")
        print(f"Output:          {output_path}")
        print(f"Manifest:        {manifest_path}")
    finally:
        if records is not None:
            records.unpersist()
        spark.stop()


if __name__ == "__main__":
    main()
