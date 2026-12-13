from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator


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
    default_args={"retries": 1, "retry_delay": timedelta(minutes=1)},
    tags=["bankstream", "m2", "lakehouse"],
) as dag:
    transform = PythonOperator(
        task_id="quality_checked_bronze_to_silver_gold",
        python_callable=run_lakehouse_batch,
    )
