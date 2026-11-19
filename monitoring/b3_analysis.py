"""monitoring/b3_analysis.py  (team addition for Challenge B3)

Turns the reference-vs-current comparison into text evidence:
  1. Evidently per-feature drift results (method, score, drifted?)
  2. Summary statistics per feature, reference vs current
  3. Row-by-row check: is the change a uniform rescaling or a market-like change?
  4. What the drift does to the model's OUTPUT (score distribution, spike rate).
     This is NOT model accuracy: there are no current outcome labels.

Usage:
  python monitoring/b3_analysis.py --reference data/challenges/b3_reference_features.csv \
      --current data/challenges/b3_current_features.csv
"""
import argparse
import pickle

import numpy as np
import pandas as pd
from evidently import Report
from evidently.presets import DataDriftPreset

FEATURES = ["midprice_returns", "spread_normalized", "order_book_imbalance", "trade_intensity"]


def evidently_drift(ref, cur):
    res = Report(metrics=[DataDriftPreset()]).run(reference_data=ref[FEATURES], current_data=cur[FEATURES])
    rows = []
    for m in res.dict()["metrics"]:
        name = m.get("metric_name", "")
        if name.startswith("ValueDrift"):
            col = m["config"]["column"]
            method = m["config"].get("method", "")
            thr = m["config"].get("threshold")
            val = m["value"]
            rows.append((col, method, val, thr))
        elif name.startswith("DriftedColumnsCount"):
            print(f"Evidently dataset summary: {m['value']}")
    print(f"{'feature':22s} {'method':28s} {'score':>12s} {'threshold':>9s}")
    for col, method, val, thr in rows:
        print(f"{col:22s} {method:28s} {val:12.4g} {str(thr):>9s}")


def summary(ref, cur):
    print(f"{'feature':22s} {'stat':6s} {'reference':>12s} {'current':>12s} {'cur/ref':>8s}")
    for c in FEATURES:
        for stat, f in [("mean", np.mean), ("median", np.median), ("p95", lambda v: np.percentile(v, 95)), ("sd", np.std)]:
            r, k = f(ref[c]), f(cur[c])
            ratio = k / r if r not in (0, 0.0) else float("nan")
            print(f"{c:22s} {stat:6s} {r:12.4g} {k:12.4g} {ratio:8.3f}")


def rowwise(ref, cur):
    same_ts = (ref["timestamp"].values == cur["timestamp"].values).all()
    print(f"timestamps identical row-for-row: {same_ts}")
    for c in FEATURES:
        identical = np.allclose(ref[c].values, cur[c].values)
        print(f"{c:22s} identical to reference: {identical}")
    mask = ref["spread_normalized"] > 0
    ratio = cur.loc[mask, "spread_normalized"] / ref.loc[mask, "spread_normalized"]
    print(f"spread_normalized cur/ref ratio over {mask.sum()} rows: "
          f"min={ratio.min():.4f} median={ratio.median():.4f} max={ratio.max():.4f} sd={ratio.std():.4f}")
    for col in ["price", "midprice"]:
        if col in ref:
            print(f"{col:22s} identical to reference: {np.allclose(ref[col], cur[col])}")


def score_impact(ref, cur, model_path):
    with open(model_path, "rb") as f:
        b = pickle.load(f)
    out = {}
    for name, df in [("reference", ref), ("current", cur)]:
        p = b["model"].predict_proba(b["scaler"].transform(df[FEATURES]))[:, 1]
        out[name] = p
        print(f"{name:9s} score mean={p.mean():.4f} median={np.median(p):.4f} p95={np.percentile(p, 95):.4f} "
              f"spike rate (p>=0.5)={(p >= 0.5).mean():.3%}")
    d = out["current"] - out["reference"]
    print(f"per-row score change: mean={d.mean():+.4f} max abs={np.abs(d).max():.4f} "
          f"rows whose spike flag flipped={( (out['current']>=0.5) != (out['reference']>=0.5) ).sum()}")
    coefs = dict(zip(FEATURES, b["model"].coef_[0]))
    print("model coefficients (on scaled features): " + ", ".join(f"{k}={v:+.3f}" for k, v in coefs.items()))
    print(f"scaler mean/sd for spread_normalized (training data): "
          f"{b['scaler'].mean_[1]:.3g} / {np.sqrt(b['scaler'].var_[1]):.3g}")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--reference", default="data/challenges/b3_reference_features.csv")
    ap.add_argument("--current", default="data/challenges/b3_current_features.csv")
    ap.add_argument("--model", default="models/artifacts/model.pkl")
    a = ap.parse_args()
    ref, cur = pd.read_csv(a.reference), pd.read_csv(a.current)
    print(f"reference={a.reference} ({len(ref)} rows)\ncurrent={a.current} ({len(cur)} rows)\n")
    print("== 1. Evidently per-feature drift =="); evidently_drift(ref, cur)
    print("\n== 2. Summary statistics =="); summary(ref, cur)
    print("\n== 3. Row-by-row comparison =="); rowwise(ref, cur)
    print("\n== 4. Effect on model OUTPUT (output only; accuracy is in section 5) =="); score_impact(ref, cur, a.model)


def outcome_check(ref, cur, model_path, horizon=20, percentile=0.90):
    """Ground-truth check. The spike label (models/train_baseline.py) depends only on
    FUTURE midprice_returns, which can be computed ~20 ticks after each prediction.
    Uses the reference-period threshold tau so both periods are judged the same way."""
    from sklearn.metrics import average_precision_score
    with open(model_path, "rb") as f:
        b = pickle.load(f)
    tau = ref["midprice_returns"].rolling(horizon).std().shift(-horizon).quantile(percentile)
    for name, df in [("reference", ref), ("current", cur)]:
        fv = df["midprice_returns"].rolling(horizon).std().shift(-horizon)
        ok = fv.notna()
        y = (fv[ok] >= tau).astype(int)
        p = b["model"].predict_proba(b["scaler"].transform(df.loc[ok, FEATURES]))[:, 1]
        flag = p >= 0.5
        prec = (y[flag].mean() if flag.sum() else float("nan"))
        rec = (flag[y.values == 1].mean() if y.sum() else float("nan"))
        print(f"{name:9s} rows={ok.sum()} positives={int(y.sum())} PR-AUC={average_precision_score(y, p):.4f} "
              f"precision@0.5={prec:.3f} recall@0.5={rec:.3f}")


if __name__ == "__main__":
    print("\n== 5. Outcome check (labels from future midprice; tau from reference) ==")
    outcome_check(ref, cur, a.model)
