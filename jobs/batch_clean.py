"""Batch step 1: clean the raw food delivery data and save it as Parquet."""
import os

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import IntegerType, DoubleType

DATA_DIR = os.environ.get("DATA_DIR", "/opt/airflow/data")
RAW_PATH = f"{DATA_DIR}/raw/train.csv"
CLEAN_PATH = f"{DATA_DIR}/clean"

spark = (
    SparkSession.builder.appName("batch_clean")
    .master("local[*]")
    .config("spark.sql.shuffle.partitions", "8")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

# 1) Read everything as text first (the raw file has "NaN " strings, "(min) 24", ...)
raw = spark.read.option("header", True).option("inferSchema", False).csv(RAW_PATH)
print(f"Raw rows: {raw.count()}")

# 2) Trim spaces in every column, and turn the text "NaN" into a real null
df = raw
for c in df.columns:
    df = df.withColumn(c, F.trim(F.col(c)))
    df = df.withColumn(c, F.when(F.upper(F.col(c)) == "NAN", None).otherwise(F.col(c)))

# 3) Rename columns to simple snake_case names
df = (
    df.withColumnRenamed("ID", "order_id")
    .withColumnRenamed("Delivery_person_ID", "delivery_person_id")
    .withColumnRenamed("Delivery_person_Age", "age")
    .withColumnRenamed("Delivery_person_Ratings", "rating")
    .withColumnRenamed("Restaurant_latitude", "rest_lat")
    .withColumnRenamed("Restaurant_longitude", "rest_lon")
    .withColumnRenamed("Delivery_location_latitude", "dest_lat")
    .withColumnRenamed("Delivery_location_longitude", "dest_lon")
    .withColumnRenamed("Order_Date", "order_date")
    .withColumnRenamed("Time_Orderd", "order_time")
    .withColumnRenamed("Time_Order_picked", "pickup_time")
    .withColumnRenamed("Weatherconditions", "weather")
    .withColumnRenamed("Road_traffic_density", "traffic")
    .withColumnRenamed("Vehicle_condition", "vehicle_condition")
    .withColumnRenamed("Type_of_order", "order_type")
    .withColumnRenamed("Type_of_vehicle", "vehicle_type")
    .withColumnRenamed("Festival", "festival")
    .withColumnRenamed("City", "city")
    .withColumnRenamed("Time_taken(min)", "time_taken_min")
)

# 4) Fix text values
df = df.withColumn("weather", F.regexp_replace("weather", "^conditions\\s*", ""))
df = df.withColumn("city", F.when(F.col("city") == "Metropolitian", "Metropolitan").otherwise(F.col("city")))
df = df.withColumn("time_taken_min", F.regexp_replace("time_taken_min", "\\(min\\)\\s*", ""))

# 5) Fix data types
df = (
    df.withColumn("age", F.col("age").cast(IntegerType()))
    .withColumn("rating", F.col("rating").cast(DoubleType()))
    .withColumn("vehicle_condition", F.col("vehicle_condition").cast(IntegerType()))
    .withColumn("multiple_deliveries", F.col("multiple_deliveries").cast(IntegerType()))
    .withColumn("time_taken_min", F.col("time_taken_min").cast(IntegerType()))
    .withColumn("rest_lat", F.col("rest_lat").cast(DoubleType()))
    .withColumn("rest_lon", F.col("rest_lon").cast(DoubleType()))
    .withColumn("dest_lat", F.col("dest_lat").cast(DoubleType()))
    .withColumn("dest_lon", F.col("dest_lon").cast(DoubleType()))
    .withColumn("order_date", F.to_date("order_date", "dd-MM-yyyy"))
)

# 6) Build timestamps (pickup after midnight belongs to the next day)
order_ts = F.to_timestamp(
    F.concat_ws(" ", F.date_format("order_date", "yyyy-MM-dd"), F.col("order_time")),
    "yyyy-MM-dd HH:mm:ss",
)
pickup_ts = F.to_timestamp(
    F.concat_ws(" ", F.date_format("order_date", "yyyy-MM-dd"), F.col("pickup_time")),
    "yyyy-MM-dd HH:mm:ss",
)
df = df.withColumn("order_ts", order_ts).withColumn("pickup_ts", pickup_ts)
df = df.withColumn(
    "pickup_ts",
    F.when(F.col("pickup_ts") < F.col("order_ts"), F.col("pickup_ts") + F.expr("INTERVAL 1 DAY"))
    .otherwise(F.col("pickup_ts")),
)

# 7) Drop rows we cannot use: missing key values, duplicates, impossible values
required = [
    "age", "rating", "order_ts", "pickup_ts", "weather", "traffic",
    "multiple_deliveries", "festival", "city", "time_taken_min",
    "rest_lat", "rest_lon", "dest_lat", "dest_lon",
]
before = df.count()
df = df.dropna(subset=required).dropDuplicates(["order_id"])
df = df.filter((F.col("rest_lat") != 0) & (F.col("rest_lon") != 0))
df = df.filter(F.col("age").between(15, 70) & F.col("rating").between(1, 5))
print(f"Rows removed by cleaning: {before - df.count()}")

# 8) New useful columns
# distance in km between restaurant and delivery location (haversine formula)
lat1, lon1 = F.radians("rest_lat"), F.radians("rest_lon")
lat2, lon2 = F.radians("dest_lat"), F.radians("dest_lon")
a = (
    F.pow(F.sin((lat2 - lat1) / 2), 2)
    + F.cos(lat1) * F.cos(lat2) * F.pow(F.sin((lon2 - lon1) / 2), 2)
)
df = df.withColumn("distance_km", F.round(2 * 6371 * F.asin(F.sqrt(a)), 2))
df = df.withColumn("order_hour", F.hour("order_ts"))
df = df.withColumn("day_of_week", F.dayofweek("order_date"))
df = df.withColumn(
    "prep_minutes",
    ((F.unix_timestamp("pickup_ts") - F.unix_timestamp("order_ts")) / 60).cast(IntegerType()),
)
df = df.withColumn("is_late", (F.col("time_taken_min") > 30).cast(IntegerType()))

final_cols = [
    "order_id", "delivery_person_id", "age", "rating", "rest_lat", "rest_lon",
    "dest_lat", "dest_lon", "order_date", "order_ts", "pickup_ts", "weather",
    "traffic", "vehicle_condition", "order_type", "vehicle_type",
    "multiple_deliveries", "festival", "city", "distance_km", "order_hour",
    "day_of_week", "prep_minutes", "time_taken_min", "is_late",
]
df = df.select(*final_cols)

# 9) Save
df.write.mode("overwrite").parquet(CLEAN_PATH)
print(f"Clean rows saved: {df.count()} -> {CLEAN_PATH}")
df.printSchema()
df.show(5, truncate=False)

spark.stop()