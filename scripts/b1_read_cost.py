"""B1 tradeoff (team addition): how long does READING the stored features take
as append-only part files accumulate? 1M-row seed + N small 25-row parts,
vs. the same rows in one compacted file. Median of 3 reads."""
import os, shutil, statistics, tempfile, time
import pandas as pd
base = pd.read_csv("data/challenges/b3_reference_features.csv")
seed = pd.concat([base] * 1532, ignore_index=True).iloc[:1_000_000]
part = base.iloc[:25]
print("small_files,read_folder_s,read_one_compacted_file_s")
for n in [0, 500, 2000, 5000, 10000]:
    d = tempfile.mkdtemp(); p = os.path.join(d, "features"); os.makedirs(p)
    seed.to_parquet(os.path.join(p, "part-0000000.parquet"), index=False)
    for i in range(1, n + 1):
        part.to_parquet(os.path.join(p, f"part-{i:07d}.parquet"), index=False)
    ts = []
    for _ in range(3):
        t = time.perf_counter(); df = pd.read_parquet(p); ts.append(time.perf_counter() - t)
    one = os.path.join(d, "compacted.parquet"); df.to_parquet(one, index=False)
    tc = []
    for _ in range(3):
        t = time.perf_counter(); pd.read_parquet(one); tc.append(time.perf_counter() - t)
    print(f"{n},{statistics.median(ts):.3f},{statistics.median(tc):.3f}")
    shutil.rmtree(d)
