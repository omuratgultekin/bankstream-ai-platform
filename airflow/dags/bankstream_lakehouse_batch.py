from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.python import PythonSensor


def wait_for_bronze():
    from lakehouse.bronze_ready import bronze_ready

    return bronze_ready()


def run_lakehouse_batch():
    from lakehouse.transform import run_batch

    result = run_batch()
    print(f"M2_BATCH_RESULT {result}", flush=True)


with DAG(
    dag_id="bankstream_lakehouse_batch",
    description="Validate Bronze Parquet and refresh Silver/Gold Iceberg tables",
    start_date=datetime(2025, 1, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=1)},
    tags=["bankstream", "m2", "lakehouse"],
) as dag:
    bronze = PythonSensor(
        task_id="wait_for_committed_bronze",
        python_callable=wait_for_bronze,
        mode="reschedule",
        poke_interval=30,
        timeout=1800,
    )
    transform = PythonOperator(
        task_id="quality_checked_bronze_to_silver_gold",
        python_callable=run_lakehouse_batch,
    )
    bronze >> transform
