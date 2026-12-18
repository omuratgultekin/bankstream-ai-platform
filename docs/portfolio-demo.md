# BankStream AI portfolio walkthrough

## Five to ten minutes

1. Open the [local console](http://localhost:8000/) and explain the path from synthetic events through Kafka, Spark, MinIO and Iceberg.
2. In **Data engineering**, show country/category breakdowns and the Silver quality checks. Open [Superset](http://localhost:8082) for the BI dashboard.
3. In **Fraud monitoring**, review the recent sample sorted by model score. Select a row to reproduce the score through FastAPI. The queue is refreshed on demand and is not a continuous Kafka scoring consumer.
4. In **Model lab**, explain the chronological split, validation threshold, holdout metrics and feature exclusions. Open [MLflow](http://127.0.0.1:5000) for the tracked run.
5. Close with limitations and the proposed cloud architecture. The data and labels are synthetic, and no production fraud performance or cloud deployment is claimed.

## Start locally

With OrbStack running and a populated Silver table, run `./scripts/demo-local.sh`. It starts the Compose services used by the console. For a fresh environment, start `./scripts/start-m2.sh`, wait for Spark, Airflow and Trino, publish data using the command below, then trigger the `bankstream_lakehouse_batch` DAG in [Airflow](http://localhost:8080). Wait for the DAG to succeed before starting M4.

```bash
PYTHONPATH=src .venv/bin/python -m bankstream.producer --profile behavioral --count 10000 --seed 73
./scripts/demo-local.sh
```

The producer requires the root Python dependencies and an available Kafka endpoint. Reusing a seed and index recreates the same IDs. Silver deduplicates identical replays. For a new batch use a different seed or an unused index range. Check the existing [README](../README.md) for environment setup and service credentials.

To train on the newly curated data, run `./scripts/train-m4.sh` after the DAG succeeds. Existing models are reused on ordinary restarts. Training uses all Silver rows, so older baseline data can influence results. For a clean behavioral-only evaluation without changing the active model, install the ML dependencies in a separate environment and run

```bash
python -m pip install -r ml/requirements.txt
PYTHONPATH=src:ml python scripts/evaluate-behavioral.py --count 10000 --seed 42
```

## Evidence to capture

- A console screenshot showing the selected data source and sample size
- A model review row and the corresponding API score
- The MLflow run ID, time split and actual holdout metrics
- A CI run URL and the date of the demonstration

Do not publish local credentials or claim the synthetic labels are verified fraud. The historical baseline's perfect metrics reflect an easily separable generator. The behavioral profile uses overlapping amounts and noisy labels, but remains a simulation.
