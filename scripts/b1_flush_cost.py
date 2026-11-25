"""B1 (team addition): cost of ONE 25-row save vs. rows already stored,
for the original rewrite method and the append-only fix. Median of 5 tries."""
import os, shutil, statistics, sys, tempfile, time
import pandas as pd
sys.path.insert(0, "features")
from featurizer import _append_parquet, _write_part

base = pd.read_csv("data/challenges/b3_reference_features.csv")
batch = base.iloc[:25].to_dict("records")
print("stored_rows,rewrite_ms,append_ms")
for n in [10_000, 100_000, 250_000, 500_000, 1_000_000, 2_000_000]:
    seed = pd.concat([base] * (n // len(base) + 1), ignore_index=True).iloc[:n]
    d = tempfile.mkdtemp()
    rw, ap = [], []
    for _ in range(5):
        f = os.path.join(d, "f.parquet"); seed.to_parquet(f, index=False)
        t = time.perf_counter(); _append_parquet(batch, f); rw.append(time.perf_counter() - t)
        p = os.path.join(d, "parts"); shutil.rmtree(p, ignore_errors=True); os.makedirs(p)
        seed.to_parquet(os.path.join(p, "part-0000000.parquet"), index=False)
        t = time.perf_counter(); _write_part(batch, p); ap.append(time.perf_counter() - t)
    print(f"{n},{statistics.median(rw)*1000:.1f},{statistics.median(ap)*1000:.1f}")
    shutil.rmtree(d)
