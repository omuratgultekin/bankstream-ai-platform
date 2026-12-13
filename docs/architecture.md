# BankStream AI architecture

```mermaid
flowchart LR
  subgraph M1["M1 · Streaming"]
    GEN["Python transaction generator"] -->|transactions| KAFKA[("Kafka · transactions topic")]
    KAFKA -->|event stream| SPARK_STREAM["Spark Structured Streaming"]
    SPARK_STREAM -->|validated Parquet + checkpoint| BRONZE[("MinIO · Bronze")]
  end

  subgraph M2["M2 · Lakehouse and orchestration"]
    AIRFLOW["Airflow DAG"] -->|schedule and quality gates| SPARK_BATCH["Spark batch transformation"]
    BRONZE --> SPARK_BATCH
    SPARK_BATCH -->|Iceberg tables| SILVER[("MinIO · Silver")]
    SPARK_BATCH -->|Iceberg aggregates| GOLD[("MinIO · Gold")]
    PG[("PostgreSQL · Iceberg catalog metadata")] -. catalog .-> SILVER
    PG -. catalog .-> GOLD
    TRINO["Trino · SQL"] -->|read Iceberg| SILVER
    TRINO -->|read Iceberg| GOLD
  end

  subgraph M3["M3 · Analytics"]
    SUPERSET["Superset dashboard"] -->|SQL queries| TRINO
  end

  subgraph M4["M4 · Local ML and serving"]
    TRAIN["scikit-learn training job"] -->|experiment, metrics, model| MLFLOW[("MLflow · run store + artifacts")]
    TRINO -->|Silver training data| TRAIN
    MLFLOW -->|load selected model| MODEL_API["FastAPI scoring API"]
  end

  COLAB["Google Colab · optional training"] -. optional .-> TRAIN
  M5["M5 later · Kubernetes / Helm"] -. later deployment .-> MODEL_API
  M5 -. later deployment .-> SUPERSET
```
