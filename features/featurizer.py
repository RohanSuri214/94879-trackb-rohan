"""
features/featurizer.py

Kafka consumer/producer that turns raw Coinbase ticker messages (ticks.raw)
into a small set of predictive features (ticks.features).

Kept deliberately small: parse -> compute_features() -> produce. The pure
functions at the top have no Kafka dependency, so scripts/replay.py can
import them directly and guarantee replay == live processing.
"""
import argparse
import glob
import json
import os
import time
from collections import deque
from datetime import datetime, timedelta, timezone

import pandas as pd

WINDOW_SIZE_SECONDS = 60
FEATURE_COLUMNS = [
    "midprice_returns",
    "spread_normalized",
    "order_book_imbalance",
    "trade_intensity",
]


def parse_ticker_message(raw_value):
    """Extract the fields we need from one Coinbase ticker JSON message."""
    try:
        data = json.loads(raw_value)
        for event in data.get("events", []):
            if event.get("type") in ("update", "snapshot") and "tickers" in event:
                t = event["tickers"][0]
                return {
                    "timestamp": data.get("timestamp"),
                    "price": float(t.get("price", 0)),
                    "best_bid": float(t.get("best_bid", 0)),
                    "best_ask": float(t.get("best_ask", 0)),
                    "best_bid_quantity": float(t.get("best_bid_quantity", 0)),
                    "best_ask_quantity": float(t.get("best_ask_quantity", 0)),
                }
    except (json.JSONDecodeError, KeyError, IndexError, TypeError):
        return None
    return None


def compute_features(tick, previous_midprice=None):
    """Turn one parsed tick into a feature row (no windowing yet)."""
    if tick is None:
        return None
    midprice = (tick["best_bid"] + tick["best_ask"]) / 2
    if previous_midprice and previous_midprice > 0:
        midprice_returns = (midprice - previous_midprice) / previous_midprice
    else:
        midprice_returns = 0.0

    spread = tick["best_ask"] - tick["best_bid"]
    spread_normalized = spread / midprice if midprice > 0 else 0.0

    total_qty = tick["best_bid_quantity"] + tick["best_ask_quantity"]
    imbalance = (
        (tick["best_bid_quantity"] - tick["best_ask_quantity"]) / total_qty
        if total_qty > 0
        else 0.0
    )

    return {
        "timestamp": tick["timestamp"],
        "price": tick["price"],
        "midprice": midprice,
        "midprice_returns": midprice_returns,
        "spread_normalized": spread_normalized,
        "order_book_imbalance": imbalance,
    }


def parse_timestamp(ts_str):
    if ts_str.endswith("Z"):
        ts_str = ts_str[:-1] + "+00:00"
    ts = datetime.fromisoformat(ts_str)
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=timezone.utc)
    return ts


class TradeIntensityWindow:
    """Rolling count of ticks in the last WINDOW_SIZE_SECONDS. Shared by
    the live consumer and replay so both compute trade_intensity the same way."""

    def __init__(self, window_seconds=WINDOW_SIZE_SECONDS):
        self._timestamps = deque()
        self._delta = timedelta(seconds=window_seconds)

    def update(self, current_ts):
        window_start = current_ts - self._delta
        while self._timestamps and self._timestamps[0] < window_start:
            self._timestamps.popleft()
        self._timestamps.append(current_ts)
        return len(self._timestamps)


def run_featurizer(broker, topic_in, topic_out, max_messages=None,
                    parquet_path="data/processed/features.parquet", flush_every=25,
                    parquet_mode="rewrite", timing=False):
    """Live mode: consume ticks.raw, produce ticks.features, and periodically
    append the same rows to a Parquet file (used by training + drift report)."""
    from quixstreams import Application

    app = Application(
        broker_address=broker,
        consumer_group="featurizer_group",
        auto_offset_reset="earliest",
    )
    producer = app.get_producer()
    window = TradeIntensityWindow()
    previous_midprice = None
    processed = 0
    buffer = []
    os.makedirs(os.path.dirname(parquet_path.rstrip("/")) or ".", exist_ok=True)
    # B1 instrumentation (team addition): seconds spent in each stage.
    t_stage = {"poll": 0.0, "parse": 0.0, "features": 0.0, "produce": 0.0, "parquet": 0.0}
    t_start = time.perf_counter()
    raw_seen = 0
    save = _append_parquet if parquet_mode == "rewrite" else _write_part
    print(f"[featurizer] parquet_mode={parquet_mode} path={parquet_path}")

    with app.get_consumer() as consumer:
        consumer.subscribe([topic_in])
        print(f"[featurizer] listening on {topic_in} -> {topic_out}")
        while True:
            t0 = time.perf_counter()
            msg = consumer.poll(1.0)
            t_stage["poll"] += time.perf_counter() - t0
            if msg is None:
                continue
            raw_seen += 1
            if msg.error() is not None:
                print(f"[featurizer] consumer error: {msg.error()}")
                continue

            t0 = time.perf_counter()
            tick = parse_ticker_message(msg.value())
            t_stage["parse"] += time.perf_counter() - t0
            if tick is None or not tick.get("timestamp"):
                # This message was intentionally inspected and skipped. Store its
                # offset so Kafka can still report meaningful consumer-group lag.
                consumer.store_offsets(msg)
                continue

            t0 = time.perf_counter()
            features = compute_features(tick, previous_midprice)
            if features is None:
                continue
            features["trade_intensity"] = window.update(parse_timestamp(tick["timestamp"]))
            previous_midprice = features["midprice"]
            t_stage["features"] += time.perf_counter() - t0

            t0 = time.perf_counter()
            producer.produce(topic=topic_out, key="BTC-USD", value=json.dumps(features))
            t_stage["produce"] += time.perf_counter() - t0
            buffer.append(features)
            processed += 1

            if len(buffer) >= flush_every:
                t0 = time.perf_counter()
                save(buffer, parquet_path)
                dt = time.perf_counter() - t0
                t_stage["parquet"] += dt
                if timing:
                    if processed % 500 == 0:
                        busy = sum(v for k, v in t_stage.items() if k != "poll")
                        shares = " ".join(f"{k}={v / busy:.0%}" for k, v in t_stage.items() if k != "poll") if busy else ""
                        print(f"[timing] t={time.perf_counter() - t_start:7.1f}s raw={raw_seen} rows={processed} "
                              f"last_flush_ms={dt * 1000:.1f} busy_s={busy:.2f} {shares}", flush=True)
                else:
                    print(f"[featurizer] produced {processed} feature rows (flushed {len(buffer)} to parquet)")
                buffer = []

            # get_consumer() does not automatically store consumed offsets.
            # Store only after this message has been handled successfully; the
            # consumer's normal auto-commit interval then publishes group progress.
            consumer.store_offsets(msg)

            if max_messages and processed >= max_messages:
                if buffer:
                    save(buffer, parquet_path)
                print(f"[featurizer] reached max_messages={max_messages}, exiting")
                break


def _write_part(rows, path):
    """B1 fix (team change): append-only. Each flush writes a NEW small part file
    into the dataset directory `path`, instead of re-reading and rewriting one
    ever-growing file. Cost per flush no longer depends on how much is stored.
    Readers use pd.read_parquet(path) on the directory to get all rows."""
    os.makedirs(path, exist_ok=True)
    n = len(glob.glob(os.path.join(path, "part-*.parquet")))
    pd.DataFrame(rows).to_parquet(os.path.join(path, f"part-{n:07d}.parquet"), engine="pyarrow", index=False)


def _append_parquet(rows, path):
    new_df = pd.DataFrame(rows)
    if os.path.exists(path):
        existing = pd.read_parquet(path)
        new_df = pd.concat([existing, new_df], ignore_index=True)
    new_df.to_parquet(path, engine="pyarrow", index=False)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Kafka consumer that computes features")
    parser.add_argument("--broker", default=os.environ.get("KAFKA_BROKER", "localhost:9092"))
    parser.add_argument("--topic_in", default="ticks.raw")
    parser.add_argument("--topic_out", default="ticks.features")
    parser.add_argument("--max_messages", type=int, default=None,
                         help="Optional: exit after N messages (handy for smoke tests / grading)")
    parser.add_argument("--parquet_mode", choices=["rewrite", "append"], default="rewrite",
                         help="rewrite = original (read+rewrite whole file each flush); append = B1 fix (new part file per flush)")
    parser.add_argument("--parquet_path", default=None,
                         help="default: data/processed/features.parquet (rewrite) or data/processed/features/ (append)")
    parser.add_argument("--timing", action="store_true", help="B1: print per-stage timing every 500 rows")
    args = parser.parse_args()
    path = args.parquet_path or ("data/processed/features.parquet" if args.parquet_mode == "rewrite" else "data/processed/features")
    run_featurizer(args.broker, args.topic_in, args.topic_out, args.max_messages,
                   parquet_path=path, parquet_mode=args.parquet_mode, timing=args.timing)
