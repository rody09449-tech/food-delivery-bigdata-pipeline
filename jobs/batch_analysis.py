"""Batch step 2: answer business questions on the clean data with Spark SQL."""
import os

from pyspark.sql import SparkSession

DATA_DIR = os.environ.get("DATA_DIR", "/opt/airflow/data")
CLEAN_PATH = f"{DATA_DIR}/clean"
OUT_PATH = f"{DATA_DIR}/analysis"

spark = (
    SparkSession.builder.appName("batch_analysis")
    .master("local[*]")
    .config("spark.sql.shuffle.partitions", "8")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

spark.read.parquet(CLEAN_PATH).createOrReplaceTempView("orders")

queries = {
    "q1_city_type": (
        "Q1: Which city type has the slowest deliveries?",
        """
        SELECT city,
               COUNT(*)                          AS orders,
               ROUND(AVG(time_taken_min), 1)     AS avg_delivery_min,
               ROUND(AVG(distance_km), 1)        AS avg_distance_km,
               ROUND(100 * AVG(is_late), 1)      AS late_pct
        FROM orders
        GROUP BY city
        ORDER BY avg_delivery_min DESC
        """,
    ),
    "q2_traffic": (
        "Q2: How much does road traffic delay the delivery?",
        """
        SELECT traffic,
               COUNT(*)                          AS orders,
               ROUND(AVG(time_taken_min), 1)     AS avg_delivery_min,
               ROUND(100 * AVG(is_late), 1)      AS late_pct
        FROM orders
        GROUP BY traffic
        ORDER BY avg_delivery_min DESC
        """,
    ),
    "q3_weather": (
        "Q3: Which weather conditions are the worst for delivery time?",
        """
        SELECT weather,
               COUNT(*)                          AS orders,
               ROUND(AVG(time_taken_min), 1)     AS avg_delivery_min,
               ROUND(100 * AVG(is_late), 1)      AS late_pct
        FROM orders
        GROUP BY weather
        ORDER BY avg_delivery_min DESC
        """,
    ),
    "q4_peak_hours": (
        "Q4: What are the peak order hours and how slow are they?",
        """
        SELECT order_hour,
               COUNT(*)                          AS orders,
               ROUND(AVG(time_taken_min), 1)     AS avg_delivery_min,
               RANK() OVER (ORDER BY COUNT(*) DESC) AS busiest_rank
        FROM orders
        GROUP BY order_hour
        ORDER BY order_hour
        """,
    ),
    "q5_vehicle_multi": (
        "Q5: Which vehicle type and number of parallel deliveries is the best/worst?",
        """
        SELECT vehicle_type,
               multiple_deliveries,
               COUNT(*)                          AS orders,
               ROUND(AVG(time_taken_min), 1)     AS avg_delivery_min,
               ROUND(AVG(rating), 2)             AS avg_rating
        FROM orders
        GROUP BY vehicle_type, multiple_deliveries
        ORDER BY avg_delivery_min DESC
        """,
    ),
    "q6_festival_type": (
        "Q6: Do festivals and order types change the delivery time?",
        """
        SELECT festival,
               order_type,
               COUNT(*)                          AS orders,
               ROUND(AVG(time_taken_min), 1)     AS avg_delivery_min
        FROM orders
        GROUP BY festival, order_type
        ORDER BY festival, avg_delivery_min DESC
        """,
    ),
}

for name, (title, sql) in queries.items():
    print("\n" + title)
    result = spark.sql(sql)
    result.show(30, truncate=False)
    result.coalesce(1).write.mode("overwrite").option("header", True).csv(f"{OUT_PATH}/{name}")

spark.stop()