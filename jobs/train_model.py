"""ML step: train a model that predicts the delivery time (minutes) and save it."""
import os

from pyspark.sql import SparkSession, functions as F
from pyspark.ml import Pipeline
from pyspark.ml.feature import StringIndexer, OneHotEncoder, VectorAssembler
from pyspark.ml.regression import LinearRegression, RandomForestRegressor
from pyspark.ml.evaluation import RegressionEvaluator

DATA_DIR = os.environ.get("DATA_DIR", "/opt/airflow/data")
MODEL_DIR = os.environ.get("MODEL_DIR", "/opt/airflow/models")
CLEAN_PATH = f"{DATA_DIR}/clean"
MODEL_PATH = f"{MODEL_DIR}/delay_model"

spark = (
    SparkSession.builder.appName("train_model")
    .master("local[*]")
    .config("spark.sql.shuffle.partitions", "8")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

df = spark.read.parquet(CLEAN_PATH)
LABEL = "time_taken_min"

numeric_cols = [
    "age", "rating", "vehicle_condition", "multiple_deliveries",
    "distance_km", "order_hour", "day_of_week", "prep_minutes",
]
categorical_cols = ["weather", "traffic", "order_type", "vehicle_type", "festival", "city"]

# Feature preparation: text columns -> numbers -> one feature vector
indexers = [
    StringIndexer(inputCol=c, outputCol=f"{c}_idx", handleInvalid="keep")
    for c in categorical_cols
]
encoder = OneHotEncoder(
    inputCols=[f"{c}_idx" for c in categorical_cols],
    outputCols=[f"{c}_vec" for c in categorical_cols],
    handleInvalid="keep",
)
assembler = VectorAssembler(
    inputCols=numeric_cols + [f"{c}_vec" for c in categorical_cols],
    outputCol="features",
    handleInvalid="skip",
)
prep_stages = indexers + [encoder, assembler]

# Train / test split
train, test = df.randomSplit([0.8, 0.2], seed=42)
print(f"Train rows: {train.count()} | Test rows: {test.count()}")

# Two models to compare
lr = LinearRegression(featuresCol="features", labelCol=LABEL, predictionCol="prediction")
rf = RandomForestRegressor(
    featuresCol="features", labelCol=LABEL, predictionCol="prediction",
    numTrees=60, maxDepth=10, seed=42,
)

def evaluate(model, data):
    preds = model.transform(data)
    out = {}
    for metric in ["rmse", "mae", "r2"]:
        out[metric] = RegressionEvaluator(
            labelCol=LABEL, predictionCol="prediction", metricName=metric
        ).evaluate(preds)
    return out

# Baseline: always predict the average delivery time of the training data
mean_value = train.agg(F.avg(LABEL)).first()[0]
baseline_rmse = RegressionEvaluator(
    labelCol=LABEL, predictionCol="prediction", metricName="rmse"
).evaluate(test.withColumn("prediction", F.lit(mean_value)))
print(f"Baseline (always the average = {mean_value:.1f} min) RMSE: {baseline_rmse:.2f}")

results = {}
fitted = {}
for name, algo in [("LinearRegression", lr), ("RandomForest", rf)]:
    model = Pipeline(stages=prep_stages + [algo]).fit(train)
    fitted[name] = model
    results[name] = evaluate(model, test)
    r = results[name]
    print(f"{name}: RMSE={r['rmse']:.2f} min | MAE={r['mae']:.2f} min | R2={r['r2']:.3f}")

best_name = min(results, key=lambda k: results[k]["rmse"])
print(f"Best model: {best_name}")
fitted[best_name].write().overwrite().save(MODEL_PATH)
print(f"Model saved to {MODEL_PATH}")

# Show a few predictions from the best model
fitted[best_name].transform(test).select(
    "order_id", "city", "traffic", "weather", "distance_km",
    LABEL, F.round("prediction", 1).alias("predicted_min"),
).show(10, truncate=False)

spark.stop()