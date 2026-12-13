# BankStream AI

**A local, end-to-end streaming and lakehouse portfolio project for transaction analytics.** It connects synthetic event generation, Kafka, Spark, MinIO, Iceberg, Trino, Airflow, and Superset with Docker Compose on Apple Silicon.

> This is an independent portfolio implementation using deterministic synthetic data. It is not a production banking system. Scenario flags are not verified fraud, and no bank deployment or fraud reduction is claimed.

![BankStream AI architecture](docs/images/bankstream-architecture.svg)

## What works today

| Milestone | Implemented |
|---|---|
| **M1 · Streaming foundation** | Python event generator → Kafka → Spark Structured Streaming → validated Parquet in MinIO Bronze; malformed records are quarantined. |
| **M2 · Lakehouse and orchestration** | Airflow runs Spark batch transformations and quality gates; Silver and Gold are Iceberg tables in MinIO, catalogued in PostgreSQL and queried with Trino. |
| **M3 · Analytics** | Superset connects to Trino and provisions two datasets and an eight-chart transaction monitoring dashboard. |
| **M4 · Local ML baseline** | Silver → chronological 60/20/20 evaluation → leakage-checked scikit-learn pipeline → MLflow tracking/artifacts → FastAPI scoring. |
| **Next · M5** | Local Kubernetes/Helm, then cloud deployment planning for AWS and Azure. |

![BankStream Transaction Monitoring dashboard preview](docs/images/bankstream-dashboard-preview.svg)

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
