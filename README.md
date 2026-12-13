# BankStream AI

**A local, end-to-end streaming and lakehouse portfolio project for transaction analytics.** It connects synthetic event generation, Kafka, Spark, MinIO, Iceberg, Trino, Airflow, and Superset with Docker Compose on Apple Silicon.

> This is an independent portfolio implementation using deterministic synthetic data. It is not a production banking system. Scenario flags are not verified fraud, and no bank deployment or fraud reduction is claimed.

## Architecture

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

**Data path:** the event generator publishes transactions to Kafka. Spark writes valid stream events to MinIO Bronze. Airflow schedules a separate Spark batch job that builds Iceberg Silver and Gold tables; PostgreSQL stores the Iceberg catalog metadata. Trino reads those tables for Superset and for M4 model training. MLflow tracks the model run and stores its artifacts; FastAPI loads the trained model and serves local scores. Google Colab is optional, and Kubernetes/AWS/Azure are later phases.

## What works today

| Milestone | Implemented |
|---|---|
| **M1 · Streaming foundation** | Python event generator → Kafka → Spark Structured Streaming → validated Parquet in MinIO Bronze; malformed records are quarantined. |
| **M2 · Lakehouse and orchestration** | Airflow runs Spark batch transformations and quality gates; Silver and Gold are Iceberg tables in MinIO, catalogued in PostgreSQL and queried with Trino. |
| **M3 · Analytics** | Superset connects to Trino and provisions two datasets and an eight-chart transaction monitoring dashboard. |
| **M4 · Local ML baseline** | Silver → chronological 60/20/20 evaluation → leakage-checked scikit-learn pipeline → MLflow tracking/artifacts → FastAPI scoring. |
| **Next · M5** | Local Kubernetes/Helm, then cloud deployment planning for AWS and Azure. |

## Services and connections

| Component | Purpose | Connects to | Mac access |
|---|---|---|---|
| Python generator | Creates deterministic synthetic transactions | Kafka advertised host listener | Run from the repo with `make producer`; Kafka at `localhost:29092` |
| Kafka | Buffers the `transactions` event stream | Spark consumer | `localhost:29092` (host), `kafka:9092` (Compose network) |
| Spark Structured Streaming | Validates events and writes Bronze Parquet/checkpoints | Kafka, MinIO S3 API | Compose job; no browser UI |
| MinIO | Stores Bronze, Silver, Gold, checkpoints, and Iceberg data files | Spark, Airflow, Trino | [Console](http://localhost:9001) · S3 API `localhost:9000` |
| Airflow | Schedules batch transformations and quality gates | Spark job, MinIO, PostgreSQL catalog | [UI](http://localhost:8080) |
| PostgreSQL | Stores Iceberg JDBC catalog metadata | Spark/Iceberg, Trino | `localhost:5432` |
| Trino | SQL query engine over Iceberg tables | MinIO data + PostgreSQL catalog | [UI/API](http://localhost:8081) |
| Superset | Transaction monitoring dashboards | Trino SQL | [Dashboard](http://localhost:8082) |
| M4 trainer | Reads Silver, trains/evaluates the baseline | Trino, MLflow | Run with `./scripts/train-m4.sh`; no long-running UI |
| MLflow | Tracks experiments, metrics, and saved model artifacts | M4 trainer, FastAPI | [Tracking UI](http://127.0.0.1:5000) |
| FastAPI model API | Scores one transaction with the selected model | MLflow model artifacts | [API docs](http://localhost:8000/docs) · `POST /score` |

Ports published on `127.0.0.1` are local to this Mac. Kafka and MinIO use Docker’s published host ports. Inside Compose, services reach one another by service name (for example, `trino:8080` and `minio:9000`). Spark has no Compose health check; check its container state and logs with `./scripts/status.sh` and `docker compose logs spark`.

## Visual previews

These repository SVGs are illustrative previews of the architecture, dashboard, MLflow run, and API docs layouts. They are not direct runtime screenshots. The dashboard’s eight chart queries and M4 training/API checks were verified by acceptance tests.

![BankStream AI architecture preview](docs/images/bankstream-architecture.svg)

![BankStream Transaction Monitoring dashboard preview](docs/images/bankstream-dashboard-preview.svg)

![BankStream MLflow model run preview](docs/images/mlflow-runs-preview.svg)

![BankStream FastAPI scoring docs preview](docs/images/fastapi-scoring-preview.svg)

The dashboard covers event volume over time, country distribution, synthetic scenario flags, transaction totals, average amount, and merchant-category volume and rates. The timeline represents the short generated sample window, not a long-running operational trend.

## Observed M1–M3 results

The acceptance dataset contained **1,000** Silver transactions with **1,000 unique IDs** and **0** negative amounts. Gold summarized **1,000** transactions across **20** date/currency/country/category groups. It contained **75 synthetic scenario flags**. Superset’s Trino connection passed and all **8 chart queries** executed successfully. The two existing Python unit tests passed.

Detailed run logs: [M1](docs/m1-acceptance-results.md) · [M2](docs/m2-acceptance-results.md) · [M3](docs/m3-acceptance-results.md) · [M4](docs/m4-acceptance-results.md).

M4 uses the 1,000-row Silver sample. The saved model's test metrics were precision **1.00**, recall **1.00**, average precision **1.00**, and false-positive rate **0.00** on a 200-row chronological holdout. These unusually clean scores reflect the generator's amount-based label rules and are **not evidence of real-world fraud detection**. The model/API timing and full acceptance output are in the M4 results log.

## Run locally

Requirements: Apple Silicon Mac, Docker Desktop or OrbStack with Compose, Python 3.9+, and at least 15 GB of free disk space for images and persistent data. The Compose services are pinned for ARM64; Superset and other services have resource limits.

```bash
git clone https://github.com/omuratgultekin/bankstream-ai-platform.git
cd bankstream-ai-platform
cp .env.example .env
./scripts/start-m3.sh
```

On the first run, Compose builds and pulls the service images. The M3 startup script starts the M1 foundation and M2 Trino/Airflow services, creates a local Superset secret and admin password in the ignored `.env` file, then provisions the dashboard. Keep `.env` private.

Open **Superset** at http://localhost:8082 and sign in with `SUPERSET_ADMIN_USERNAME` and `SUPERSET_ADMIN_PASSWORD` from `.env`. The dashboard is **BankStream Transaction Monitoring**.

Start M4 locally with `./scripts/start-m4.sh`; it also starts the M1–M3 dependencies. The MLflow UI is at http://127.0.0.1:5000 and the FastAPI docs/scoring endpoint are at http://localhost:8000/docs. Run `./scripts/train-m4.sh` to train a new run from Silver. Stop only M4 with `./scripts/stop-m4.sh`; the model and run history stay in the `mlflow-data` volume.

Other local endpoints: Airflow http://localhost:8080 · Trino http://localhost:8081 · MinIO console http://localhost:9001. Check health with `./scripts/status.sh`.

After restarting the Mac, open OrbStack and rerun `./scripts/start-m3.sh`; named Docker volumes retain Kafka, PostgreSQL, MinIO, Airflow, and Superset state. Stop only the dashboard with `./scripts/stop-m3.sh`. `docker compose down` stops the full stack and keeps data; `docker compose down -v` also removes its named volumes.

## Run acceptance checks

```bash
./scripts/m3-acceptance.sh
./scripts/m4-acceptance.sh
PYTHONPATH=src .venv/bin/python -m pytest -q
```

The combined M3 acceptance command also checks M2 Silver/Gold reconciliation, Superset login, the Trino connection, both datasets, the dashboard, and all eight chart queries. The unit suite expects the project virtual environment; create it and install dependencies with:

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python -m pip install pytest
```

M1’s streaming-only and M2’s lakehouse-only workflows are also available through `./scripts/start.sh`, `./scripts/start-m2.sh`, `./scripts/acceptance.sh`, and `./scripts/m2-acceptance.sh`.

## Technology and roadmap

**Implemented locally:** Python · Apache Kafka · Apache Spark / PySpark · MinIO · Apache Iceberg · PostgreSQL · Apache Airflow · Trino · Apache Superset · Docker Compose.

Google Colab remains optional for later or heavier ML training; the current scikit-learn baseline runs locally and needs no GPU. Kubernetes is the next milestone; AWS and Azure are reserved for later deployment phases. See [PROJECT_CONTEXT.md](PROJECT_CONTEXT.md) for design decisions, milestone gates, and handoff notes.

## Image provenance note

The local MinIO service uses the `tobi312/minio` Docker Hub mirror built from upstream MinIO because the upstream Docker Hub image was unavailable and Quay.io pulls returned unauthorized in this environment. MinIO client initialization uses `heyvaldemar/minio-client`. These are third-party distribution images; review their provenance before using them outside this local demo.
