
from pathlib import Path
import polars as pl

for month in ["11", "12"]:
    path = Path(
        f"data/raw/2025/yellow_tripdata_2025-{month}.parquet"
    )

    df = (
        pl.scan_parquet(path)
        .filter(
            (pl.col("VendorID") == 2) &
            (pl.col("payment_type") == 0)
        )
    )

    print(f"\n===== 2025-{month}: BY RATE CODE =====")

    summary = (
        df.group_by("RatecodeID")
        .agg([
            pl.len().alias("records"),

            (pl.col("fare_amount") < 0)
            .fill_null(False).sum().alias("negative_fares"),

            (pl.col("total_amount") < 0)
            .fill_null(False).sum().alias("negative_totals"),

            (
                (pl.col("fare_amount") < 0) &
                (pl.col("total_amount") >= 0)
            ).fill_null(False).sum().alias("negative_fare_nonnegative_total")
        ])
        .sort("RatecodeID")
        .collect()
    )

    print(summary)

    print(f"\n===== 2025-{month}: SAMPLE RECORDS =====")

    sample = (
        df.filter(
            (pl.col("fare_amount") < 0) &
            (pl.col("total_amount") >= 0)
        )
        .select([
            "VendorID",
            "payment_type",
            "RatecodeID",
            "fare_amount",
            "extra",
            "mta_tax",
            "tip_amount",
            "tolls_amount",
            "improvement_surcharge",
            "congestion_surcharge",
            "Airport_fee",
            "cbd_congestion_fee",
            "total_amount"
        ])
        .limit(10)
        .collect()
    )

    print(sample)
