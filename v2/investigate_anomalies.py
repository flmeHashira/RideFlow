
from pathlib import Path
import polars as pl

files = sorted(
    Path("data/raw/2025").glob("yellow_tripdata_2025-*.parquet")
)

frames = []

for file in files:
    month = file.stem[-7:]

    frame = (
        pl.scan_parquet(file)
        .select([
            "payment_type",
            "fare_amount",
            "total_amount",
            "cbd_congestion_fee"
        ])
        .with_columns(pl.lit(month).alias("month"))
    )

    frames.append(frame)

df = pl.concat(frames, how="vertical")

result = (
    df.group_by(["month", "payment_type"])
    .agg([
        pl.len().alias("records"),

        (pl.col("fare_amount") < 0)
        .fill_null(False).sum().alias("negative_fares"),

        (pl.col("total_amount") < 0)
        .fill_null(False).sum().alias("negative_totals"),

        (
            (pl.col("fare_amount") < 0) &
            (pl.col("total_amount") < 0)
        ).fill_null(False).sum().alias("both_negative"),

        (pl.col("total_amount") == 0)
        .fill_null(False).sum().alias("zero_totals"),
    ])
    .sort(["month", "payment_type"])
    .collect()
)

pl.Config.set_tbl_rows(100)
pl.Config.set_tbl_cols(-1)

print(result)
