"""Simulator: replays orders as small JSON files to imitate a live order stream."""
import argparse
import glob
import json
import os
import time
from datetime import date, datetime

from pyspark.sql import SparkSession, functions as F

parser = argparse.ArgumentParser()
parser.add_argument("--batches", type=int, default=12, help="how many files to send")
parser.add_argument("--batch-size", type=int, default=40, help="orders per file")
parser.add_argument("--interval", type=float, default=5.0, help="seconds between files")
args = parser.parse_args()

DATA_DIR = os.environ.get("DATA_DIR", "/opt/airflow/data")
CLEAN_PATH = f"{DATA_DIR}/clean"
INPUT_DIR = f"{DATA_DIR}/stream_input"
os.makedirs(INPUT_DIR, exist_ok=True)

# Remove files from any previous run
for old in glob.glob(f"{INPUT_DIR}/*.json"):
    os.remove(old)

# Read a random sample of the clean orders (small job, so no Spark UI here)
spark = (
    SparkSession.builder.appName("order_simulator")
    .master("local[2]")
    .config("spark.ui.enabled", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")
total = args.batches * args.batch_size
rows = (
    spark.read.parquet(CLEAN_PATH)
    .orderBy(F.rand(seed=7))
    .limit(total)
    .collect()
)
spark.stop()


def to_json_value(v):
    if isinstance(v, datetime):
        return v.strftime("%Y-%m-%d %H:%M:%S")
    if isinstance(v, date):
        return v.strftime("%Y-%m-%d")
    return v


print(f"Simulator: sending {len(rows)} orders in {args.batches} files "
      f"every {args.interval}s -> {INPUT_DIR}", flush=True)

for i in range(args.batches):
    chunk = rows[i * args.batch_size:(i + 1) * args.batch_size]
    lines = []
    for r in chunk:
        event = {k: to_json_value(v) for k, v in r.asDict().items()}
        event["emitted_at"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        lines.append(json.dumps(event))
    # write to a hidden temp name first, then rename (Spark ignores files starting with '.')
    tmp_path = f"{INPUT_DIR}/.tmp_orders_{i:03d}.json"
    final_path = f"{INPUT_DIR}/orders_{i:03d}.json"
    with open(tmp_path, "w") as f:
        f.write("\n".join(lines) + "\n")
    os.replace(tmp_path, final_path)
    print(f"Simulator: sent file {i + 1}/{args.batches} ({len(lines)} orders)", flush=True)
    time.sleep(args.interval)

print("Simulator: done", flush=True)