"""B1 (team addition): build a fixed, reproducible starting features store.

Stands in for a featurizer that has been running for a long time. Tiles the
supplied reference features to N rows, so every before/after run starts from
exactly the same stored data.
  rewrite mode: one file   data/processed/features.parquet
  append mode : directory  data/processed/features/part-0000000.parquet
"""
import argparse, os
import pandas as pd

ap = argparse.ArgumentParser()
ap.add_argument("--rows", type=int, required=True)
ap.add_argument("--mode", choices=["rewrite", "append"], required=True)
a = ap.parse_args()
base = pd.read_csv("data/challenges/b3_reference_features.csv")
df = pd.concat([base] * (a.rows // len(base) + 1), ignore_index=True).iloc[: a.rows]
if a.mode == "rewrite":
    os.makedirs("data/processed", exist_ok=True)
    out = "data/processed/features.parquet"
else:
    os.makedirs("data/processed/features", exist_ok=True)
    out = "data/processed/features/part-0000000.parquet"
df.to_parquet(out, engine="pyarrow", index=False)
print(f"[seed] wrote {len(df):,} rows to {out} ({os.path.getsize(out)/1e6:.1f} MB)")
