# Smart Food Delivery Monitoring System

End-to-end big data pipeline built with **Spark SQL**, **Spark Structured Streaming**, **Spark ML** and **Apache Airflow**, all running in Docker.

## 1. Dataset

**Food Delivery Dataset** (Kaggle, by Gaurav Malik):
https://www.kaggle.com/datasets/gauravmalik26/food-delivery-dataset

- File used: `train.csv` (45,593 food delivery orders from Indian cities, 20 columns). It is included at `data/raw/train.csv`.
- Columns: delivery person id/age/rating, restaurant and delivery coordinates, order date and times, weather, road traffic, vehicle type and condition, order type, number of parallel deliveries, festival, city, and the target `Time_taken(min)`.
- The raw file is messy: missing values written as the text `NaN `, extra spaces, `(min) 24` and `conditions Sunny` as text, numbers stored as text, and a typo (`Metropolitian`). Cleaning these is part of Task 1.

## 2. Architecture
PS C:\food_delivery_project>
$code = @'
# Smart Food Delivery Monitoring System

End-to-end big data pipeline built with **Spark SQL**, **Spark Structured Streaming**, **Spark ML** and **Apache Airflow**, all running in Docker.

## 1. Dataset

**Food Delivery Dataset** (Kaggle, by Gaurav Malik):
https://www.kaggle.com/datasets/gauravmalik26/food-delivery-dataset

- File used: `train.csv` (45,593 food delivery orders from Indian cities, 20 columns). It is included at `data/raw/train.csv`.
- Columns: delivery person id/age/rating, restaurant and delivery coordinates, order date and times, weather, road traffic, vehicle type and condition, order type, number of parallel deliveries, festival, city, and the target `Time_taken(min)`.
- The raw file is messy: missing values written as the text `NaN `, extra spaces, `(min) 24` and `conditions Sunny` as text, numbers stored as text, and a typo (`Metropolitian`). Cleaning these is part of Task 1.

## 2. Architecture

    data/raw/train.csv
            |
            v
    Airflow DAG "food_delivery_pipeline" (@daily, retries=2)

    check_raw_data -> batch_clean -> batch_analysis -> train_model -> streaming_alerts
                          |               |                |                |
                      data/clean     data/analysis   models/delay_model   data/stream_output
                      (Parquet)      (CSV results)   (Spark ML pipeline)  (predictions + alerts)

The tasks are connected: the clean data feeds the analysis and the model, and the saved model is used by the streaming job on live orders.

## 3. The four tasks

| Task | File | What it does |
|---|---|---|
| 1. Batch (Spark SQL) | `jobs/batch_clean.py` | Trims text, turns `NaN ` into nulls, fixes types and dates, builds timestamps, removes duplicates and impossible rows (45,593 -> 38,064 rows), adds `distance_km` (haversine), `order_hour`, `day_of_week`, `prep_minutes`, `is_late` (> 30 min). Saves Parquet. |
| 1. Batch (Spark SQL) | `jobs/batch_analysis.py` | 6 SQL queries: delivery time by city type, traffic, weather, peak hours (with `RANK()`), vehicle and parallel deliveries, festivals and order types. |
| 2. Streaming | `simulator/produce_orders.py` and `jobs/streaming_job.py` | The simulator drops small JSON files with live orders. Spark Structured Streaming reads them, predicts the delivery time with the saved model, raises a `LATE_RISK` alert when the prediction is above 30 minutes, and computes 1-minute window statistics per city. |
| 3. ML (Spark ML) | `jobs/train_model.py` | Pipeline (StringIndexer, OneHotEncoder, VectorAssembler) with LinearRegression vs RandomForest, 80/20 split, evaluation with RMSE/MAE/R2, best model saved to `models/delay_model`. |
| 4. Orchestration (Airflow) | `dags/food_delivery_pipeline.py` | 5 ordered tasks, daily schedule, 2 retries, execution timeouts. |

## 4. Results

- **Model:** the baseline (always predict the average, about 26.6 min) has RMSE about 9.4 min. RandomForest reaches RMSE about 4.0 min, MAE about 3.2 min and R2 about 0.82.
- **Streaming run:** 480 orders scored, mean absolute error 3.04 min, 150 late-risk alerts.
- **Findings from Spark SQL:**
  - Traffic jams are the slowest (about 31 min on average) vs low traffic (about 21.5 min).
  - Sunny weather is the fastest (about 22 min); fog and cloudy are the slowest (about 29 min).
  - Peak order hours are 19:00 to 21:00, and they are also slower (about 31 min).
  - Festival days are much slower (about 45 min vs about 26 min).
  - Every extra parallel delivery adds a lot of time (3 parallel deliveries is about 45 to 48 min).

## 5. How to run

Requirements: Docker Desktop (with WSL 2 on Windows) and about 8 GB of free RAM.

1. Clone the repository and open a terminal in its folder.
2. Download PySpark once (the Dockerfile installs it from this local file, because it is a large download). On Windows PowerShell:

        mkdir pkgs
        curl.exe -L -C - --retry 200 --retry-all-errors -o pkgs\pyspark-3.5.3.tar.gz https://files.pythonhosted.org/packages/9a/90/cb80c8cf194958ab9a3242851c62fa5aef1a0b42f2d9642f1e2eca098005/pyspark-3.5.3.tar.gz

   On Linux / macOS:

        mkdir -p pkgs
        curl -L -C - -o pkgs/pyspark-3.5.3.tar.gz https://files.pythonhosted.org/packages/9a/90/cb80c8cf194958ab9a3242851c62fa5aef1a0b42f2d9642f1e2eca098005/pyspark-3.5.3.tar.gz

3. Build and start the environment (Airflow + Spark + Java):

        docker compose up -d --build

4. Open Airflow at http://localhost:8080 (user `admin`, password `admin`), switch the DAG `food_delivery_pipeline` on and press Trigger. The full run takes about 10 minutes.
5. While a job runs, open the Spark UI at http://localhost:4040.

To run the steps manually instead of Airflow:

    docker compose exec airflow python /opt/airflow/jobs/batch_clean.py
    docker compose exec airflow python /opt/airflow/jobs/batch_analysis.py
    docker compose exec airflow python /opt/airflow/jobs/train_model.py
    docker compose exec airflow bash -c "python /opt/airflow/simulator/produce_orders.py --batches 12 --interval 5 & sleep 25; python /opt/airflow/jobs/streaming_job.py --run-seconds 90; wait"

Outputs: `data/clean/` (clean Parquet), `data/analysis/` (SQL results as CSV), `models/delay_model/` (Spark ML model), `data/stream_output/predictions/` (streaming predictions and alerts).

## 6. Monitoring with the Spark UI

Open http://localhost:4040 while a job is running:

- **Jobs / Stages**: every Spark action and how long each stage and task took.
- **SQL**: the query plans of the Spark SQL queries.
- **Executors**: memory and CPU used by Spark (local mode).
- **Structured Streaming**: input rate and batch duration of the live stream.

## 7. Project structure

    food_delivery_project/
      dags/food_delivery_pipeline.py     Airflow DAG
      jobs/batch_clean.py                Task 1: cleaning
      jobs/batch_analysis.py             Task 1: Spark SQL analysis
      jobs/train_model.py                Task 3: Spark ML
      jobs/streaming_job.py              Task 2: Structured Streaming
      simulator/produce_orders.py        live order simulator
      data/raw/train.csv                 raw dataset
      Dockerfile, docker-compose.yml     Airflow + Spark + Java environment

## 8. Team

- Member 1: <Rodina Mohamed>
- Member 2: <Rahma Waheed>
- Member 3: <Nada Emad>