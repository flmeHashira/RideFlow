from pathlib import Path
import polars as pl

files = sorted(
    Path("data/raw/2025").glob("yellow_tripdata_2025-*.parquet")
)

baseline = None

for file in files:
    schema = pl.scan_parquet(file).collect_schema()
    current = {name: str(dtype) for name, dtype in schema.items()}

    print(f"\n{file.name}")
    print(f"Columns: {len(current)}")

    if baseline is None:
        baseline = current
        print("Baseline schema established.")
        continue

    missing = set(baseline) - set(current)
    added = set(current) - set(baseline)

    changed = {
        name: (baseline[name], current[name])
        for name in baseline.keys() & current.keys()
        if baseline[name] != current[name]
    }

    print("Missing:", sorted(missing))
    print("Added:", sorted(added))
    print("Type changes:", changed)