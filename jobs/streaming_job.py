"""Streaming step: read live orders, predict the delivery time, raise late alerts."""
import argparse
import os
import shutil
import time

from pyspark.ml import PipelineModel
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (
    DoubleType, IntegerType, StringType, StructField, StructType,
)

parser = argparse.ArgumentParser()
parser.add_argument("--run-seconds", type=int, default=90, help="how long to keep streaming")
parser.add_argument("--late-threshold", type=float, default=30.0, help="alert above this many minutes")
args = parser.parse_args()

DATA_DIR = os.environ.get("DATA_DIR", "/opt/airflow/data")
MODEL_DIR = os.environ.get("MODEL_DIR", "/opt/airflow/models")
INPUT_DIR = f"{DATA_DIR}/stream_input"
OUT_DIR = f"{DATA_DIR}/stream_output"
MODEL_PATH = f"{MODEL_DIR}/delay_model"
CHECKPOINT = f"{OUT_DIR}/_checkpoints"
PRED_PATH = f"{OUT_DIR}/predictions"

# Fresh start for every run so the demo is repeatable
for p in [CHECKPOINT, PRED_PATH]:
    shutil.rmtree(p, ignore_errors=True)
os.makedirs(INPUT_DIR, exist_ok=True)
os.makedirs(OUT_DIR, exist_ok=True)

spark = (
    SparkSession.builder.appName("streaming_late_alerts")
    .master("local[*]")
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

model = PipelineModel.load(MODEL_PATH)

schema = StructType([
    StructField("order_id", StringType()),
    StructField("delivery_person_id", StringType()),
    StructField("age", IntegerType()),
    StructField("rating", DoubleType()),
    StructField("rest_lat", DoubleType()),
    StructField("rest_lon", DoubleType()),
    StructField("dest_lat", DoubleType()),
    StructField("dest_lon", DoubleType()),
    StructField("order_date", StringType()),
    StructField("order_ts", StringType()),
    StructField("pickup_ts", StringType()),
    StructField("weather", StringType()),
    StructField("traffic", StringType()),
    StructField("vehicle_condition", IntegerType()),
    StructField("order_type", StringType()),
    StructField("vehicle_type", StringType()),
    StructField("multiple_deliveries", IntegerType()),
    StructField("festival", StringType()),
    StructField("city", StringType()),
    StructField("distance_km", DoubleType()),
    StructField("order_hour", IntegerType()),
    StructField("day_of_week", IntegerType()),
    StructField("prep_minutes", IntegerType()),
    StructField("time_taken_min", IntegerType()),   # real value, only used to check the model
    StructField("is_late", IntegerType()),
    StructField("emitted_at", StringType()),
])

# 1) Live source: every new JSON file in the folder is a new batch of orders
orders = (
    spark.readStream.schema(schema)
    .option("maxFilesPerTrigger", 1)
    .json(INPUT_DIR)
    .withColumn("event_time", F.to_timestamp("emitted_at"))
)

# 2) Use the trained Spark ML model on the live orders
scored = (
    model.transform(orders)
    .withColumn("predicted_min", F.round("prediction", 1))
    .withColumn(
        "alert",
        F.when(F.col("predicted_min") > args.late_threshold, "LATE_RISK").otherwise("OK"),
    )
    .select(
        "order_id", "city", "traffic", "weather", "distance_km",
        "predicted_min", "time_taken_min", "alert", "event_time",
    )
)


# 3) Output A: every micro-batch -> print the alerts and save all predictions
def handle_batch(batch_df, batch_id):
    batch_df.persist()
    total = batch_df.count()
    if total > 0:
        late = batch_df.filter(F.col("alert") == "LATE_RISK")
        print(f"\n[batch {batch_id}] orders={total} | late alerts={late.count()}", flush=True)
        late.select("order_id", "city", "traffic", "weather", "predicted_min", "alert").show(5, False)
        batch_df.write.mode("append").parquet(PRED_PATH)
    batch_df.unpersist()


q_alerts = (
    scored.writeStream.foreachBatch(handle_batch)
    .option("checkpointLocation", f"{CHECKPOINT}/alerts")
    .trigger(processingTime="5 seconds")
    .start()
)

# 4) Output B: live statistics per 1-minute window and city
stats = (
    scored.withWatermark("event_time", "1 minute")
    .groupBy(F.window("event_time", "1 minute"), "city")
    .agg(
        F.count("*").alias("orders"),
        F.round(F.avg("predicted_min"), 1).alias("avg_predicted_min"),
        F.sum(F.when(F.col("alert") == "LATE_RISK", 1).otherwise(0)).alias("late_alerts"),
    )
)
q_stats = (
    stats.writeStream.outputMode("update")
    .format("console")
    .option("truncate", False)
    .option("checkpointLocation", f"{CHECKPOINT}/stats")
    .trigger(processingTime="5 seconds")
    .start()
)

print(f"Streaming started, will run for {args.run_seconds} seconds ...", flush=True)
time.sleep(args.run_seconds)
for q in spark.streams.active:
    q.stop()
print("Streaming stopped.", flush=True)

# Quick quality check of the model on the streamed orders
done = spark.read.parquet(PRED_PATH)
done.agg(
    F.count("*").alias("orders_scored"),
    F.round(F.avg(F.abs(F.col("predicted_min") - F.col("time_taken_min"))), 2).alias("mean_abs_error_min"),
    F.sum(F.when(F.col("alert") == "LATE_RISK", 1).otherwise(0)).alias("late_alerts"),
).show(truncate=False)
spark.stop()