
import polars as pl

for month in ["11", "12"]:
    path = f"data/raw/2025/yellow_tripdata_2025-{month}.parquet"

    df = (
        pl.scan_parquet(path)
        .filter(
            (pl.col("VendorID") == 2) &
            (pl.col("payment_type") == 0)
        )
        .select([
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
        .with_columns(
            pl.sum_horizontal(
                pl.exclude("total_amount")
            ).alias("component_sum")
        )
        .with_columns(
            (pl.col("total_amount") - pl.col("component_sum"))
            .alias("difference")
        )
    )

    result = df.select([
        pl.len().alias("records"),
        pl.col("difference").median().alias("median_difference"),
        pl.col("difference").mean().alias("mean_difference"),
        pl.col("difference").min().alias("min_difference"),
        pl.col("difference").max().alias("max_difference"),
        (pl.col("difference").abs() > 0.01)
        .sum().alias("differences_over_one_cent")
    ]).collect()

    print(f"\n2025-{month}")
    print(result)
