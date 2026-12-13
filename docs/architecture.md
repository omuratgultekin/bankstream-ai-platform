# BankStream AI architecture

```mermaid
flowchart LR
  subgraph M1["M1 Streaming"]
    direction TB
    GEN[Event generator] --> KAFKA[Kafka topic]
    KAFKA --> SPARK[Spark streaming]
    SPARK --> BRONZE[MinIO Bronze]
  end

  subgraph M2["M2 Lakehouse"]
    direction TB
    AIRFLOW[Airflow scheduler] --> BATCH[Spark batch]
    BATCH --> SILVER[Iceberg Silver]
    BATCH --> GOLD[Iceberg Gold]
    POSTGRES[PostgreSQL catalog] --> SILVER
    POSTGRES --> GOLD
  end

  subgraph M3["M3 Analytics"]
    direction TB
    TRINO[Trino SQL] --> SUPERSET[Superset dashboard]
  end

  subgraph M4["M4 Local ML"]
    direction TB
    TRAIN[scikit-learn training] --> MLFLOW[MLflow tracking]
    MLFLOW --> API[FastAPI scoring]
  end

  BRONZE --> BATCH
  SILVER --> TRINO
  GOLD --> TRINO
  TRINO --> TRAIN

  subgraph FUTURE["Optional and later"]
    direction TB
    COLAB[Google Colab] -. optional training .-> TRAIN
    CLOUD[Kubernetes AWS Azure] -. later deployment .-> API
  end
```
