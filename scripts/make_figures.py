"""Builds the memo figures from the saved evidence files (team addition)."""
import csv
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

plt.rcParams.update({"font.size": 9, "axes.spines.top": False, "axes.spines.right": False})
GRAY, CORAL, TEAL = "#888780", "#D85A30", "#1D9E75"

def lag(label):
    rows = [r for r in csv.DictReader(open(f"evidence/b1/{label}_lag.csv")) if r["lag"]]
    return [0] + [float(r["t_s"]) for r in rows], [0] + [int(r["lag"]) for r in rows]

fig, ax = plt.subplots(1, 2, figsize=(7.2, 2.6))
for lab, c, name, ls in [("run1_clean_rewrite", GRAY, "Run 1: empty store, original save", "--"),
                         ("run2_seed1M_rewrite", CORAL, "Run 2: 1M rows stored, original save", "-"),
                         ("run3_seed1M_append", TEAL, "Run 3: 1M rows stored, append-only", "-")]:
    x, y = lag(lab); ax[0].plot(x, y, ls, color=c, marker="o", ms=2.5, lw=1.4, label=name)
ax[0].axvspan(0, 39, color="0.93", zorder=0)
ax[0].set_xlabel("Seconds since featurizer start (shaded: replay at ~400 msg/s)"); ax[0].set_ylabel("Consumer-group LAG (messages)")
ax[0].legend(frameon=False, fontsize=7, loc="upper right"); ax[0].set_title("a. Lag over time, same workload", fontsize=9, loc="left")
fc = pd.read_csv("evidence/b1/flush_cost_vs_size.csv")
ax[1].plot(fc.stored_rows / 1e6, fc.rewrite_ms, "-o", color=CORAL, ms=3, label="Original: read + rewrite file")
ax[1].plot(fc.stored_rows / 1e6, fc.append_ms, "-o", color=TEAL, ms=3, label="Append-only part file")
ax[1].set_xlabel("Rows already stored (millions)"); ax[1].set_ylabel("ms per 25-row save (median of 5)")
ax[1].legend(frameon=False, fontsize=7); ax[1].set_title("b. Cost of one save vs stored history", fontsize=9, loc="left")
fig.tight_layout(); fig.savefig("evidence/figures/fig1_b1.png", dpi=200)

r = pd.read_csv("data/challenges/b3_reference_features.csv"); c = pd.read_csv("data/challenges/b3_current_features.csv")
bins = 10 ** np.arange(-7.5, -3.49, 0.5) * 101650
fig, ax = plt.subplots(figsize=(7.2, 2.3))
w = 0.38; idx = np.arange(len(bins) - 1)
hr, _ = np.histogram(r.spread_normalized * r.midprice, bins); hc, _ = np.histogram(c.spread_normalized * c.midprice, bins)
ax.bar(idx - w / 2, hr, w, color=GRAY, label="Reference"); ax.bar(idx + w / 2, hc, w, color=CORAL, label="Current")
ax.set_xticks(idx, ["≤1¢", "1–3¢", "3–10¢", "10–32¢", "32¢–$1", "$1–3", "$3–10", "$10–32"])
ax.set_xlabel("Bid–ask spread in dollars (spread_normalized × midprice)"); ax.set_ylabel("Rows (of 653)")
ax.legend(frameon=False); ax.set_title("Figure 2. B3: spread distribution, reference vs current (current = exactly 4× reference on every row)", fontsize=9, loc="left")
fig.tight_layout(); fig.savefig("evidence/figures/fig2_b3.png", dpi=200)
print("figures written")
