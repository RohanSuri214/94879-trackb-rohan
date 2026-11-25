"""B1 (team addition): sample Kafka consumer-group lag over time into a CSV.

Every --interval seconds runs kafka-consumer-groups.sh --describe inside the
broker container and records CURRENT-OFFSET, LOG-END-OFFSET and LAG, plus the
featurizer's CPU% if --pid is given. Stops when --stop_file appears.
"""
import argparse, csv, os, subprocess, time

ap = argparse.ArgumentParser()
ap.add_argument("--group", default="featurizer_group")
ap.add_argument("--out", required=True)
ap.add_argument("--interval", type=float, default=2.0)
ap.add_argument("--pid", type=int, default=None)
ap.add_argument("--stop_file", required=True)
a = ap.parse_args()
cmd = ["docker", "exec", "broker", "/opt/kafka/bin/kafka-consumer-groups.sh",
       "--bootstrap-server", "localhost:9092", "--describe", "--group", a.group]
t0 = time.time()
with open(a.out, "w", newline="") as f:
    w = csv.writer(f)
    w.writerow(["t_s", "current_offset", "log_end_offset", "lag", "featurizer_cpu_pct"])
    while not os.path.exists(a.stop_file):
        out = subprocess.run(cmd, capture_output=True, text=True).stdout
        cur = end = lag = None
        for line in out.splitlines():
            parts = line.split()
            if len(parts) >= 6 and parts[1] == "ticks.raw":
                c, e, l = parts[3], parts[4], parts[5]
                end = int(e) if e != "-" else None
                cur = int(c) if c != "-" else None
                lag = int(l) if l != "-" else None
        cpu = ""
        if a.pid:
            cpu = subprocess.run(["ps", "-p", str(a.pid), "-o", "%cpu="], capture_output=True, text=True).stdout.strip()
        w.writerow([round(time.time() - t0, 1), cur, end, lag, cpu]); f.flush()
        time.sleep(a.interval)
