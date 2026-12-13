# BankStream AI architecture

```mermaid
flowchart LR
  GEN[Event generator] --> KAFKA[Kafka transactions topic]
  KAFKA --> STREAM[Spark streaming]
  STREAM --> BRONZE[MinIO Bronze Parquet]
  BRONZE --> BATCH[Spark batch transformation]
  AIRFLOW[Airflow scheduler] --> BATCH
  BATCH --> SILVER[Iceberg Silver]
  BATCH --> GOLD[Iceberg Gold]
  CATALOG[PostgreSQL Iceberg catalog] --> SILVER
  CATALOG --> GOLD
  SILVER --> TRINO[Trino SQL]
  GOLD --> TRINO
  TRINO --> SUPERSET[Superset dashboard]
  TRINO --> TRAIN[scikit-learn training]
  TRAIN --> MLFLOW[MLflow tracking and artifacts]
  MLFLOW --> API[FastAPI scoring API]
  COLAB[Optional Google Colab training] -. optional .-> TRAIN
  K8S[Future Kubernetes AWS Azure] -. later deployment .-> API
  K8S -. later deployment .-> SUPERSET
```
