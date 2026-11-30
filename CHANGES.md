# Track B: what changed and how to reproduce (Rohan Suri, Team 9)

The first commit (`55ad498`, tagged `starter-kit`) is the **unmodified** starter kit. Every later commit is a change. To see all of them at once:

```bash
git diff starter-kit..main --stat
```

The memo draft and the submitted interim checkpoint are in [`docs/`](docs/).

## Summary of results
| Challenge | Root cause | Change | Result (same test before/after) |
|---|---|---|---|
| **B1** Falling Behind | Every 25-row save re-reads and rewrites the whole Parquet file; cost grows with stored rows (≈100% of featurizer busy time at 1M rows) | `--parquet_mode append`: each flush writes a small new part file | With a 1M-row starting store: drain after replay **75 s → 11 s**, CPU **96% → 8%** |
| **B2** Green but Broken | Override sets `MODEL_PATH` to a missing file; scorer starts anyway; healthcheck only tests that `/health` answers | Repair config; new `/ready` probe runs a real score; Compose healthcheck calls `/ready` | Broken deploy now **unhealthy** (≈60 s) with a reason; repaired deploy healthy, `/score` 200 |
| **B3** Healthy but Wrong? | `spread_normalized` is exactly **4.000×** reference on every row; everything else identical, which points to an upstream units/scaling change | Analysis + operational response (no retraining) | K-S p ≈ 0 on spread only; PR-AUC **0.122 → 0.122** (no measured accuracy loss) |

## Files added or changed
| File | Change |
|---|---|
| `features/featurizer.py` | `--timing` (per-stage timers), `--parquet_mode rewrite\|append`, `--parquet_path`; new `_write_part()` (B1 fix). Default behaviour unchanged (`rewrite`) |
| `scoring/score_service.py` | `/health` = liveness only (`"status": "alive"`); new `/ready` readiness probe (B2) |
| `docker/compose.yaml` | Scorer healthcheck calls `/ready` (3 s timeout) instead of `/health` (B2) |
| `scripts/b1_run.sh` | One reproducible B1 run: fresh broker → fixed starting store → featurizer → lag sampling → replay → drain |
| `scripts/make_seed_parquet.py` | Builds the fixed N-row starting store |
| `scripts/lag_monitor.py` | Samples CURRENT-OFFSET / LOG-END-OFFSET / LAG (+ featurizer CPU) to CSV |
| `scripts/b1_flush_cost.py`, `scripts/b1_read_cost.py` | B1 mechanism and tradeoff measurements |
| `monitoring/b3_analysis.py` | B3: per-feature drift, summary stats, row-by-row ratio, score impact, outcome (PR-AUC) check |
| `scripts/demo_b2.sh` | Live demo: `break` / `show` / `repair` |
| `scripts/make_figures.py` | Memo figures from saved evidence |
| `evidence/` | All logs, CSVs and figures cited in the memo |

## Reproduce (macOS/Linux, Python 3.11 or 3.12, Docker running)
```bash
cp .env.example .env && python3.11 -m venv venv && source venv/bin/activate && pip install -r requirements.txt
docker compose -f docker/compose.yaml up -d --build
python scripts/replay.py --rate 20 && python features/featurizer.py --max_messages 400 && python models/train_baseline.py
docker compose -f docker/compose.yaml up -d --build scorer
```
- **B1:** `scripts/b1_run.sh rewrite 0 run1_clean_rewrite`, then `scripts/b1_run.sh rewrite 1000000 run2_seed1M_rewrite`, then `scripts/b1_run.sh append 1000000 run3_seed1M_append`. Outputs go to `evidence/b1/`. Each run takes 1–2 min.
- **B2:** `scripts/demo_b2.sh break` → wait about 60–90 s → `scripts/demo_b2.sh show` (unhealthy, 503) → `scripts/demo_b2.sh repair` (healthy, 200).
- **B3:** `python monitoring/drift_report.py --reference data/challenges/b3_reference_features.csv --current data/challenges/b3_current_features.csv` then `python monitoring/b3_analysis.py`.

Results were produced on one Apple Silicon Mac (Docker 29.5, Python 3.11.12); absolute timings will differ by machine, but the before/after comparisons should hold.

## AI use
Generative AI (Claude, Anthropic) was used to read the starter kit, propose hypotheses and instrumentation, write helper scripts and draft the memo. Every experiment was run and checked; see memo §6.
