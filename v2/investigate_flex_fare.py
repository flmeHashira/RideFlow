
from pathlib import Path
import polars as pl

SOURCE = Path("data/raw/2025")

# Check whether missing passenger counts correspond exactly
# to payment_type = 0.
print("\n=== PASSENGER COUNT CROSS-CHECK ===")

for file in sorted(SOURCE.glob("yellow_tripdata_2025-*.parquet")):
    df = pl.scan_parquet(file)

    result = (
        df.group_by("payment_type")
        .agg([
            pl.len().alias("records"),
            pl.col("passenger_count").null_count().alias("missing_passengers"),
            pl.col("passenger_count").is_not_null().sum().alias("present_passengers"),
        ])
        .sort("payment_type")
        .collect()
    )

    print(f"\n{file.stem[-7:]}")
    print(result)


# Investigate the November/December Flex Fare discontinuity.
print("\n=== FLEX FARE BY VENDOR ===")

for month in ["11", "12"]:
    file = SOURCE / f"yellow_tripdata_2025-{month}.parquet"

    df = pl.scan_parquet(file).filter(
        pl.col("payment_type") == 0
    )

    result = (
        df.group_by("VendorID")
        .agg([
            pl.len().alias("records"),
            (pl.col("fare_amount") < 0).sum().alias("negative_fares"),
            (pl.col("total_amount") < 0).sum().alias("negative_totals"),
            pl.col("fare_amount").min().alias("min_fare"),
            pl.col("fare_amount").median().alias("median_fare"),
            pl.col("fare_amount").max().alias("max_fare"),
            pl.col("total_amount").min().alias("min_total"),
            pl.col("total_amount").median().alias("median_total"),
        ])
        .sort("VendorID")
        .collect()
    )

    print(f"\n2025-{month}")
    print(result)
