#!/usr/bin/env bash
# B1 (team addition): one reproducible experiment run.
#   usage: scripts/b1_run.sh <rewrite|append> <seed_rows> <label> [rate]
# Same steps every time: fresh Kafka broker (empty topic, no old offsets),
# fixed starting features store, featurizer started first, lag sampled every
# ~2 s through the run and the drain, then everything stopped.
set -euo pipefail
MODE=$1; SEED=$2; LABEL=$3; RATE=${4:-500}
OUT=evidence/b1; mkdir -p "$OUT"
source venv/bin/activate
echo "[b1] $LABEL: mode=$MODE seed_rows=$SEED rate=$RATE"
docker compose -f docker/compose.yaml up -d --force-recreate --wait broker >/dev/null 2>&1
rm -rf data/processed/features.parquet data/processed/features
if [ "$SEED" -gt 0 ]; then python scripts/make_seed_parquet.py --rows "$SEED" --mode "$MODE"; fi
rm -f "$OUT/.stop"
python -u features/featurizer.py --parquet_mode "$MODE" --timing > "$OUT/${LABEL}_featurizer.log" 2>&1 &
FPID=$!
sleep 4
python scripts/lag_monitor.py --out "$OUT/${LABEL}_lag.csv" --pid $FPID --stop_file "$OUT/.stop" &
MPID=$!
T0=$(date +%s)
python scripts/replay.py --file data/challenges/b1_long_ticks.jsonl --rate "$RATE" > "$OUT/${LABEL}_replay.log" 2>&1
T1=$(date +%s)
echo "[b1] replay finished in $((T1-T0)) s ($(tail -1 "$OUT/${LABEL}_replay.log"))"
# drain: wait until lag is 0 twice in a row, or 600 s
zeros=0
for i in $(seq 1 300); do
  sleep 2
  last=$(tail -1 "$OUT/${LABEL}_lag.csv" | cut -d, -f4)
  if [ "$last" = "0" ]; then zeros=$((zeros+1)); else zeros=0; fi
  [ $zeros -ge 2 ] && break
done
T2=$(date +%s)
touch "$OUT/.stop"; sleep 3; kill $FPID 2>/dev/null || true; wait $FPID 2>/dev/null || true
echo "[b1] drained $((T2-T1)) s after replay ended; total $((T2-T0)) s; replay_seconds=$((T1-T0)) drain_seconds=$((T2-T1))" | tee "$OUT/${LABEL}_summary.txt"
