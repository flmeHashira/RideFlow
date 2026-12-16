
from pathlib import Path
import polars as pl


SOURCE_DIR = Path("data/raw/2025")
OUTPUT_DIR = Path("data/audits")

def get_valid_zone_ids():
    zones = pl.read_csv(SOURCE_DIR / "taxi_zone_lookup.csv")
    return zones["LocationID"].drop_nulls().unique().to_list()


def profile_month(file_path, valid_zone_ids):
    df = (
        pl.scan_parquet(file_path)
        .with_columns(
            pl.col("tpep_pickup_datetime").cast(pl.Datetime("ns")),
            pl.col("tpep_dropoff_datetime").cast(pl.Datetime("ns"))
        )
    )

    duration = (
        pl.col("tpep_dropoff_datetime")
        - pl.col("tpep_pickup_datetime")
    ).dt.total_seconds()

    metrics = df.select([
        pl.len().alias("rows"),

        pl.col("tpep_pickup_datetime").null_count().alias("null_pickup_time"),
        pl.col("tpep_dropoff_datetime").null_count().alias("null_dropoff_time"),
        pl.col("passenger_count").null_count().alias("null_passenger_count"),

        (duration < 0).fill_null(False).sum().alias("negative_duration"),
        (duration == 0).fill_null(False).sum().alias("zero_duration"),
        (duration > 86400).fill_null(False).sum().alias("duration_over_24h"),

        duration.median().alias("median_duration_seconds"),
        duration.quantile(0.99).alias("p99_duration_seconds"),

        (pl.col("trip_distance") < 0).fill_null(False).sum().alias("negative_distance"),
        (pl.col("trip_distance") == 0).fill_null(False).sum().alias("zero_distance"),

        (pl.col("fare_amount") < 0).fill_null(False).sum().alias("negative_fares"),
        (pl.col("total_amount") < 0).fill_null(False).sum().alias("negative_payments"),
        (pl.col("total_amount") == 0).fill_null(False).sum().alias("zero_payments"),

        pl.col("PULocationID").null_count().alias("null_pickup_zone"),
        pl.col("DOLocationID").null_count().alias("null_dropoff_zone"),

        (
            (~pl.col("PULocationID").is_in(valid_zone_ids))
            .fill_null(False)
        ).sum().alias("unknown_pickup_zone"),

        (
            (~pl.col("DOLocationID").is_in(valid_zone_ids))
            .fill_null(False)
        ).sum().alias("unknown_dropoff_zone"),
    ])

    result = metrics.collect().row(0, named=True)
    result["month"] = file_path.stem[-7:]

    return result


def main():
    files = sorted(
        SOURCE_DIR.glob("yellow_tripdata_2025-*.parquet")
    )

    if len(files) != 12:
        raise ValueError(f"Expected 12 monthly files, found {len(files)}")

    valid_zone_ids = get_valid_zone_ids()

    results = []

    for file_path in files:
        print(f"Profiling {file_path.name}...")
        results.append(profile_month(file_path, valid_zone_ids))

    report = pl.DataFrame(results).sort("month")

    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    report.write_csv(OUTPUT_DIR / "source_quality_2025.csv")

    print("\nSOURCE QUALITY REPORT")
    print(report)

    print(f"\nTotal rides: {report['rows'].sum():,}")
    print(f"Report saved to: {OUTPUT_DIR / 'source_quality_2025.csv'}")


if __name__ == "__main__":
    main()
