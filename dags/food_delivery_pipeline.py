"""Airflow DAG: Smart Food Delivery Monitoring System (end-to-end pipeline).

check_raw_data -> batch_clean -> batch_analysis -> train_model -> streaming_alerts
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

JOBS = "/opt/airflow/jobs"
SIM = "/opt/airflow/simulator"

default_args = {
    "owner": "food-delivery-team",
    "retries": 2,                         # try again if a task fails
    "retry_delay": timedelta(minutes=1),
}

with DAG(
    dag_id="food_delivery_pipeline",
    description="Batch (Spark SQL) -> ML (Spark ML) -> Streaming alerts (Structured Streaming)",
    default_args=default_args,
    start_date=datetime(2026, 12, 1),
    schedule="@daily",                    # runs every day
    catchup=False,
    max_active_runs=1,
    tags=["big-data", "spark", "food-delivery"],
) as dag:

    # 0) Make sure the raw data exists before doing anything
    check_raw_data = BashOperator(
        task_id="check_raw_data",
        bash_command="test -s /opt/airflow/data/raw/train.csv",
    )

    # 1) Spark SQL batch: clean the historical data
    batch_clean = BashOperator(
        task_id="batch_clean",
        bash_command=f"python {JOBS}/batch_clean.py",
        execution_timeout=timedelta(minutes=20),
    )

    # 2) Spark SQL batch: business analysis
    batch_analysis = BashOperator(
        task_id="batch_analysis",
        bash_command=f"python {JOBS}/batch_analysis.py",
        execution_timeout=timedelta(minutes=20),
    )

    # 3) Spark ML: (re)train the delivery time model on the clean data
    train_model = BashOperator(
        task_id="train_model",
        bash_command=f"python {JOBS}/train_model.py",
        execution_timeout=timedelta(minutes=30),
    )

    # 4) Structured Streaming: simulator sends live orders, Spark scores them with the model
    streaming_alerts = BashOperator(
        task_id="streaming_alerts",
        bash_command=f"""
        set -e
        python {SIM}/produce_orders.py --batches 12 --interval 5 &
        SIM_PID=$!
        sleep 25
        python {JOBS}/streaming_job.py --run-seconds 90
        wait $SIM_PID
        """,
        execution_timeout=timedelta(minutes=15),
    )

    check_raw_data >> batch_clean >> batch_analysis >> train_model >> streaming_alerts