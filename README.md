# BankStream AI

**A local, end-to-end streaming and lakehouse portfolio project for transaction analytics.** It connects synthetic event generation, Kafka, Spark, MinIO, Iceberg, Trino, Airflow, and Superset with Docker Compose and OrbStack Kubernetes on Apple Silicon.

> This is an independent portfolio implementation using deterministic synthetic data. It is not a production banking system. Scenario flags are not verified fraud, and no bank deployment or fraud reduction is claimed.

## Live risk streaming

![Live risk architecture](docs/images/live-risk-architecture.svg)

Kafka scoring, durable local scores and PSI monitoring are available through the optional risk-stream profile. See the [run guide](docs/live-risk-stream.md), [demo video](docs/videos/bankstream-live-risk-demo.mp4) and [live console screenshot](docs/images/demo/stream.png).

## 35-second demo

[Watch the local demo](docs/videos/bankstream-live-risk-demo.mp4) for the pipeline, scoring console and live stream. In a running local stack, open the Live Stream view and select **Details** for a flagged transaction to see its event time, stored score time, latest review and SHAP contributions.

![Synthetic transaction detail with model score, event timeline and SHAP contributions](docs/images/demo/transaction-detail.jpg)

## Risk operations and observability

The local review queue supports auditable status changes and linear SHAP explanations. Optional Prometheus and Grafana monitoring and a replay recovery check are available. See the [operations guide](docs/security-observability-operations.md) for setup and security boundaries.

See the [local performance and recovery report](docs/risk-stream-performance.md) for Kafka-to-score latency and restart evidence.

The [offline AWS rollout plan](docs/aws-offline-plan.md) describes the existing Terraform scope and remaining deployment work. No AWS resources are deployed by these checks.

## Model acceptance

A candidate replaces the active model only when precision and recall both meet or exceed the active model on the same chronological evaluation rows. Each model uses its saved threshold. The decision is recorded in MLflow.

| Local comparison on 2,410 synthetic transactions | Precision | Recall |
|---|---:|---:|
| Active history model | 18.26% | 26.64% |
| Retrained history candidate | 18.26% | 26.64% |

The candidate met the gate on a temporary copy of the active manifest. The comparison produced equal scores on synthetic scenario labels and kept the serving run in place. See the [acceptance policy](docs/security-observability-operations.md#model-acceptance).

## Customer history features

The optional history model uses strictly prior customer activity. See the [feature definitions, comparison and local workflow](docs/customer-history.md).

## Portfolio walkthrough

See the [model improvement comparison](docs/model-improvement.md) for current results. See the [local deployment results](docs/local-behavioral-run.md) and [behavioral evaluation results](docs/behavioral-evaluation.md) for the more difficult synthetic profile. Explore the [five-to-ten-minute demo](docs/portfolio-demo.md), [improvement plan](docs/improvement-plan.md) and [message reliability notes](docs/reliability.md). With a populated Silver table, start the console with `./scripts/demo-local.sh`.

## Architecture

![BankStream AI end-to-end architecture](docs/images/bankstream-architecture.svg)

The diagram is a static, colourful SVG so GitHub displays it directly without waiting for Mermaid rendering. Editable Mermaid source: [`docs/architecture.mmd`](docs/architecture.mmd). [Architecture notes](docs/architecture.md).

### Proposed AWS architecture (not deployed)

![BankStream AI proposed AWS architecture using official AWS service icons](docs/aws-architecture.svg)

[Editable Mermaid source](docs/aws-architecture.mmd) · [AWS service map and monthly cost model](docs/aws-architecture-and-costs.md).

The service symbols are from the [official AWS Architecture Icons package](https://aws.amazon.com/architecture/icons/) and are embedded as vectors in the diagram. AWS icons © Amazon Web Services, Inc.; used to depict the proposed architecture.

**Data path:** the event generator publishes transactions to Kafka. Kubernetes Spark writes valid stream events to Kubernetes MinIO Bronze. Airflow schedules a separate Spark batch job that builds Iceberg Silver and Gold tables; PostgreSQL stores the Iceberg catalog metadata. Trino reads those tables for Superset and for M4 model training. MLflow tracks the model run and stores its artifacts; FastAPI loads the trained model and serves local scores. In M5, Kafka, streaming Spark, PostgreSQL, MinIO, MLflow, and FastAPI run on local Kubernetes; Airflow, Trino, Superset, and the batch job stay on Compose. Google Colab is optional, and AWS/Azure are later phases.

## What works today

| Milestone | Implemented |
|---|---|
| **M1 · Streaming foundation** | Python event generator → Kafka → Spark Structured Streaming → validated Parquet in MinIO Bronze; malformed records are quarantined. |
| **M2 · Lakehouse and orchestration** | Airflow runs Spark batch transformations and quality gates; Silver and Gold are Iceberg tables in MinIO, catalogued in PostgreSQL and queried with Trino. Identical replayed transaction IDs are deduplicated in Silver; conflicting payloads fail the quality gate. |
| **M3 · Analytics** | Superset connects to Trino and provisions two datasets and an eight-chart transaction monitoring dashboard. |
| **M4 · Local ML baseline** | Silver → chronological 60/20/20 evaluation → leakage-checked scikit-learn pipeline → MLflow tracking/artifacts → FastAPI scoring. |
| **M5 · Local Kubernetes foundation** | Helm deploys single-node Kafka, Spark streaming, MLflow, FastAPI scoring, PostgreSQL, and MinIO on OrbStack Kubernetes. Airflow, Trino, Superset, and Spark batch jobs remain on Compose. |

## Services and connections

| Component | Purpose | Connects to | Mac access |
|---|---|---|---|
| Python generator | Creates deterministic synthetic transactions | Compose Kafka by default; M5 Kubernetes Kafka with `make producer-m5` | `make producer` uses `localhost:29092`; M5 uses the OrbStack NodePort |
| Kafka | Buffers the `transactions` event stream | Spark consumer | `localhost:29092` (host), `kafka:9092` (Compose network) |
| Spark Structured Streaming | Validates events and writes Bronze Parquet/checkpoints | Kafka, MinIO S3 API | Kubernetes pod in M5; Compose job for fallback |
| MinIO | Stores Bronze, Silver, Gold, checkpoints, and Iceberg data files | Spark, Airflow, Trino | [Console](http://localhost:9001) · S3 API `localhost:9000` |
| Airflow | Schedules batch transformations and quality gates | Spark job, MinIO, PostgreSQL catalog | [UI](http://localhost:8080) |
| PostgreSQL | Stores Iceberg JDBC catalog metadata | Spark/Iceberg, Trino | `localhost:5432` |
| Trino | SQL query engine over Iceberg tables | MinIO data + PostgreSQL catalog | [UI/API](http://localhost:8081) |
| Superset | Transaction monitoring dashboards | Trino SQL | [Dashboard](http://localhost:8082) |
| M4 trainer | Reads Silver, trains/evaluates the baseline | Trino, MLflow | Run with `./scripts/train-m4.sh`; no long-running UI |
| MLflow | Tracks experiments, metrics, and saved model artifacts | M4 trainer, FastAPI | [Tracking UI](http://127.0.0.1:5000) |
| BankStream local console | Data engineering, transaction analytics, scenario review, and model metrics | Trino Silver, FastAPI model | [Dashboard](http://localhost:8000/) |
| FastAPI model API | Scores one transaction with the selected model | MLflow model artifacts | [API docs](http://localhost:8000/docs) · `POST /score` |

Ports published on `127.0.0.1` are local to this Mac. Kafka and MinIO use Docker’s published host ports in Compose mode. Inside Compose, services reach one another by service name (for example, `trino:8080` and `minio:9000`). In M5, check Spark with `kubectl rollout status deployment/bankstream-spark-streaming -n bankstream` and `kubectl logs deployment/bankstream-spark-streaming -n bankstream`.

## Local console gallery

These local console views show synthetic data. Select a view to open the full image. Counts and model metrics reflect the capture and can change between runs.

| Overview | Fraud monitoring |
|---|---|
| [![Risk and data overview](docs/images/demo/overview.png)](docs/images/demo/overview.png) | [![Model risk review and scoring form](docs/images/demo/fraud.png)](docs/images/demo/fraud.png) |
| **Overview** shows Silver counts and analytics. | **Fraud monitoring** shows model scores for a recent sample. |

| Live risk stream | Model lab |
|---|---|
| [![Live risk stream and drift](docs/images/demo/stream.png)](docs/images/demo/stream.png) | [![Model lab evaluation and serving status](docs/images/demo/model.png)](docs/images/demo/model.png) |
| **Live risk stream** shows stored scores and distribution drift. | **Model lab** shows the time split and holdout metrics. |

[Transaction detail and SHAP contributions](docs/images/demo/transaction-detail.jpg) · [OrbStack containers](docs/images/demo/orbstack-containers.png)

### Service screenshots

These are browser captures of local services. Superset shows the isolated clean-install sample. MLflow and Grafana show the existing local deployment. Floci Explorer shows the bucket created by the local demo. Floci emulates AWS APIs on the Mac.

| Superset analytics | Grafana operations |
|---|---|
| [![Superset transaction dashboard](docs/images/demo/superset-runtime.png)](docs/images/demo/superset-runtime.png) | [![Grafana operations dashboard](docs/images/demo/grafana-runtime.png)](docs/images/demo/grafana-runtime.png) |
| Silver and Gold transaction summaries. | Local API and stream metrics. |

| MLflow experiment | Floci storage |
|---|---|
| [![MLflow run](docs/images/demo/mlflow-runtime.png)](docs/images/demo/mlflow-runtime.png) | [![Floci storage explorer](docs/images/demo/floci-runtime.png)](docs/images/demo/floci-runtime.png) |
| Recorded training run and metrics. | Local S3 demo bucket. |

See the [clean-install rehearsal](docs/clean-install-rehearsal.md) for measured results and startup fixes.

## Visual previews

The following repository SVGs are illustrative previews of the dashboard, MLflow run, and API docs layouts. They are not direct runtime screenshots. The dashboard’s eight chart queries and M4 training/API checks were verified by acceptance tests.

![BankStream Transaction Monitoring dashboard preview](docs/images/bankstream-dashboard-preview.svg)

![BankStream MLflow model run preview](docs/images/mlflow-runs-preview.svg)

![BankStream FastAPI scoring docs preview](docs/images/fastapi-scoring-preview.svg)

The dashboard covers event volume over time, country distribution, synthetic scenario flags, transaction totals, average amount, and merchant-category volume and rates. The timeline represents the short generated sample window, not a long-running operational trend.

## Observed M1–M3 results

The acceptance dataset contained **1,000** Silver transactions with **1,000 unique IDs** and **0** negative amounts. Gold summarized **1,000** transactions across **20** date/currency/country/category groups. It contained **75 synthetic scenario flags**. Superset’s Trino connection passed and all **8 chart queries** executed successfully. The two existing Python unit tests passed.

Detailed run logs: [M1](docs/m1-acceptance-results.md) · [M2](docs/m2-acceptance-results.md) · [M3](docs/m3-acceptance-results.md) · [M4](docs/m4-acceptance-results.md).

The historical M4 baseline used the 1,000-row Silver sample. The saved model's test metrics were precision **1.00**, recall **1.00**, average precision **1.00**, and false-positive rate **0.00** on a 200-row chronological holdout. These unusually clean scores reflect the generator's amount-based label rules and are **not evidence of real-world fraud detection**. The model/API timing and full acceptance output are in the M4 results log.

## Engineering decisions and lessons

This project is designed to show the reasoning behind a data platform, as well as its components:

| Challenge or decision | What the implementation demonstrates |
|---|---|
| Keep local development affordable and repeatable | Docker Compose is the default full-stack path; OrbStack Kubernetes is a second, hybrid deployment demonstration. Google Colab stays optional, while AWS and Azure remain later deployment targets. |
| Preserve data quality through streaming and batch | Spark validates and quarantines malformed events; Silver removes identical replays and fails on conflicting transaction IDs; quality gates reconcile Silver and Gold. |
| Make recovery observable | Spark checkpoints live in persistent storage. M5 acceptance checks include a controlled mid-batch pod loss and verify that recovery resumes without losing committed records. |
| Avoid claiming more than the evidence supports | The dataset is deterministic and synthetic. Scenario flags are generator labels, and the baseline model's perfect holdout results expose a simple label rule rather than proven fraud-detection performance. |
| Make architecture diagrams reliable on GitHub | Mermaid remains editable source, and a checked-in SVG provides a fast, colourful preview when GitHub's Mermaid renderer is delayed or unavailable. |
| Prepare for cloud without implying deployment | AWS Terraform, IAM configuration, cost assumptions, and the EMR Kafka connector bundle are local groundwork. There has been no AWS provisioning or cloud acceptance run. |

During setup, upstream image pulls were unavailable in this environment, so the local MinIO service uses documented third-party distribution images; review their provenance before reusing them. The EMR dependency bundle was built and checksummed locally to avoid relying on runtime Maven downloads in a private subnet. Python/configuration checks, JAR checksums, Terraform formatting, and Helm lint passed. `terraform validate` remains blocked because the local AWS provider plugin fails to start and this environment cannot reach Terraform Registry to refresh it, so the combined offline preflight exits at that step. These limitations are recorded instead of being presented as successful cloud validation.

For a portfolio walkthrough, start with the [architecture diagram](docs/images/bankstream-architecture.svg), then show the live Compose dashboard and M4 API, followed by the acceptance reports. Explain one data-quality decision (replay deduplication versus conflicting IDs), one recovery check (checkpoint restart), and one limitation (synthetic labels). This gives interviewers concrete implementation evidence and a clear account of trade-offs without suggesting that the project is a production banking system.

## Choose a runtime

### BankStream containers in OrbStack

![Actual OrbStack Containers view showing BankStream services](docs/images/demo/orbstack-containers.png)

Captured on the local Mac. Green indicators show running containers; one-time initialization jobs can stop after completion. Container status alone does not verify the data pipeline. Use the acceptance checks below to verify the flow.

BankStream has two local run modes. **Use Docker Compose for the default, simplest end-to-end development flow.** Use **OrbStack Kubernetes for the M5 deployment demonstration**. M5 is intentionally hybrid: Kafka, streaming Spark, PostgreSQL, MinIO, MLflow, and the M5 scoring API run in Kubernetes, while Airflow, Trino, Superset, and Spark batch run in Compose and connect to Kubernetes storage. The two modes share the same codebase; they are not two fully independent deployments of every service.

| Mode | Best for | Where services run | Start command |
|---|---|---|---|
| Docker Compose (default) | Local development, analytics, and the M1–M4 demo | Compose runs the core stack | `./scripts/start-demo.sh` |
| OrbStack Kubernetes (M5) | Helm/Kubernetes and Kafka → Spark → MinIO demo | M5 core services in Kubernetes; Airflow/Trino/Superset and batch Spark in Compose | `./scripts/start-m5-integrated.sh` |

## One-command local demo

```bash
./scripts/start-demo.sh              # Console, MLflow, API and risk stream
./scripts/start-demo.sh --bi         # Include Superset
./scripts/start-demo.sh --ops        # Include Prometheus and Grafana
./scripts/start-demo.sh --bi --ops   # Include both
./scripts/stop-demo.sh               # Stop Compose services, keep volumes
```

The demo command initializes local credentials when needed, publishes 1,000 synthetic events if Bronze is empty, and triggers the Airflow batch if Silver is missing. It reuses existing data and the active model on subsequent starts. First startup can take several minutes. Optional services already running are left running. The command is for Compose and stops if the OrbStack M5 Spark deployment is active.

Open [BankStream Console](http://localhost:8000/). Use the local `BANKSTREAM_API_TOKEN` in Access settings. Superset is at [localhost:8082](http://localhost:8082) with `--bi` and Grafana at [localhost:3000](http://localhost:3000) with `--ops`. Credentials remain in the private `.env` file.

For an active M5 deployment, use `./scripts/start-m5-integrated.sh`. Set `BANKSTREAM_ENABLE_BI=1` before that command to include Superset. The Compose demo refuses to start while M5 Spark is active to avoid competing consumers. Its stop command also refuses while M5 is active because M5 shares Compose services.

Capture a local resource and scoring snapshot while the demo is running with `python3 scripts/report-local-performance.py --output docs/local-performance-report.md`. See the [measured snapshot](docs/local-performance-report.md), [stream performance](docs/risk-stream-performance.md) and [architecture decisions](docs/architecture-decisions.md).

## Run locally with Docker Compose

Requirements: Apple Silicon Mac, Docker Desktop or OrbStack with Compose, Python 3.9+, and at least 15 GB of free disk space for images and persistent data. The Compose services are pinned for ARM64; Superset and other services have resource limits.

```bash
git clone https://github.com/omuratgultekin/bankstream-ai-platform.git
cd bankstream-ai-platform
cp .env.example .env
./scripts/init-local-security.sh
export BANKSTREAM_FORCE_COMPOSE_SPARK=1
./scripts/start-m2.sh
```

On a fresh install, publish a synthetic sample before starting the model. The producer runs inside Compose.

```bash
PYTHONPATH=src python3 -c 'import json; from bankstream.events import generate_transactions; [print(json.dumps(event)) for event in generate_transactions(1000, 42)]' |
  docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9092 --topic transactions
```

Wait for Spark to write Bronze and for Airflow to become healthy. Check the stream with `docker compose --profile jobs logs --tail=40 spark`. Then run the batch and start the panel.

```bash
docker compose --profile m2 exec -T airflow python -c 'from lakehouse.transform import run_batch; print(run_batch())'
./scripts/start-m4.sh
docker compose --profile m2 --profile m4 --profile risk-stream up -d --build risk-stream
```

If the batch reports that Bronze is missing, wait for Spark to process the events and retry. Enter `BANKSTREAM_API_TOKEN` from your private `.env` in **Access settings**. Open **Live risk stream** and select **Details** on a flagged transaction. On later starts, reuse the persisted Silver data and model with `./scripts/start-m4.sh`.

For optional BI, run `./scripts/start-m3.sh`. Open **Superset** at http://localhost:8082 and sign in with `SUPERSET_ADMIN_USERNAME` and `SUPERSET_ADMIN_PASSWORD` from `.env`. The dashboard is **BankStream Transaction Monitoring**.

Start M4 locally with `./scripts/start-m4.sh`; it starts the M1–M2 dependencies. Silver must already contain data. Use `./scripts/start-demo.sh` for automatic sample setup. Open the integrated local console at http://localhost:8000/, MLflow at http://127.0.0.1:5000, and the FastAPI docs at http://localhost:8000/docs. The console has Overview, Data Engineering, Fraud Monitoring, and Model Lab screens. Run `./scripts/train-m4.sh` to train a new run from Silver. Stop only M4 with `./scripts/stop-m4.sh`; the model and run history stay in the `mlflow-data` volume.

Other local endpoints: Airflow http://localhost:8080 · Trino http://localhost:8081 · MinIO console http://localhost:9001. Check health with `./scripts/status.sh`.

After restarting the Mac, open Docker Desktop or OrbStack and rerun `./scripts/start-m4.sh`; named Docker volumes retain Kafka, PostgreSQL, MinIO, Airflow, Superset, and MLflow state. Check health with `./scripts/status.sh`. Stop only M4 with `./scripts/stop-m4.sh`; `docker compose down` stops the full stack and keeps data, while `docker compose down -v` also removes its named volumes.

## Run acceptance checks

See the [clean install rehearsal](docs/clean-install-rehearsal.md) for observed results, startup limitations and the authenticated API check.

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

## Run the M5 hybrid mode with OrbStack Kubernetes

Choose this mode when you want to demonstrate the local Kubernetes deployment. Requirements: OrbStack with Kubernetes enabled, Docker context set to `orbstack`, Helm (`brew install helm`), and Docker Compose. Start M5 from a clean Compose-based install or an existing M4 setup:

```bash
./scripts/start-m4.sh
./scripts/start-m5-integrated.sh
```

The script builds and loads the ARM64 Spark image into OrbStack's image store, deploys/upgrades Kubernetes services and storage, enables Kubernetes Spark streaming, and reconnects Compose analytics/orchestration to Kubernetes PostgreSQL and MinIO. It resolves the node IPv4 address at runtime for Kafka's external listener. Expected placement:

| Kubernetes (OrbStack) | Docker Compose |
|---|---|
| Kafka, Spark streaming, PostgreSQL catalog, MinIO, MLflow, FastAPI scoring | Airflow, Trino, Superset, M4 API, Spark batch jobs |

### Environment configuration and cloud preparation

The Helm chart's shared `values.yaml` no longer pins Kubernetes `clusterIP` addresses. Service exposure, Kafka's advertised address, storage classes, image references, credentials Secret name, Spark Kafka/S3 endpoints, and model API's Trino endpoint are chart values. Local network overrides live in [`values-orbstack.yaml`](infrastructure/kubernetes/bankstream/values-orbstack.yaml); the M5 scripts discover the current OrbStack IPv4 address and inject it at deploy time. Compose service endpoints remain configurable through `BANKSTREAM_POSTGRES_HOST`, `BANKSTREAM_S3_ENDPOINT`, and `BANKSTREAM_KAFKA_BOOTSTRAP_SERVERS`, with Compose-network defaults.

### AWS groundwork (not deployed)

The AWS starter includes opt-in MSK IAM producer/Spark configuration and Terraform for private MSK Serverless, S3, Glue, and EMR Serverless. Local Kafka remains plaintext by default. EMR Serverless 7.10.0 matches local Spark 3.5.5; `./scripts/package-emr-dependencies.sh` resolves and checks the Kafka connector bundle for private subnets without NAT. It prints a later S3 upload command but does not upload. Review [`infrastructure/terraform/aws/README.md`](infrastructure/terraform/aws/README.md) and run `./scripts/aws-preflight.sh` for checks that do not contact AWS. No AWS resources have been created. Keep Google Colab optional for ML training; AWS and Azure remain later deployment environments.

This is configuration groundwork, not a cloud deployment. Spark storage authentication now has `S3_AUTH_MODE=minio` (default for local work) and `S3_AUTH_MODE=aws` (Hadoop S3A role-based credentials; do not provide MinIO keys or endpoint in AWS mode). AWS/Azure still need provider-specific storage and identity integration, registered container images, external Kafka endpoint configuration, query integration, and cloud acceptance runs. AWS batch code now has a Glue Catalog configuration path, but it has not been exercised on EMR Serverless. Use a separate values override for those settings; do not apply the OrbStack profile to a cloud cluster. See the [AWS implementation and cost notes](docs/aws-architecture-and-costs.md).

### Optional local AWS API emulator: Floci

Start OrbStack and run the extended demo from the repository root.

```bash
./scripts/floci-demo.sh --extended
```

The extended demo uses the local Floci endpoint. It needs the BankStream Compose network and a built Spark image. The first EMR run may download several gigabytes. See the [Floci setup guide](docs/floci-local-development.md) for prerequisites.

| Local check | Verified result |
|---|---|
| Floci S3 | Uploaded 25 synthetic transactions and downloaded identical bytes. The demo object stays available in Explorer. |
| Floci MSK → Spark → S3 | Wrote 25 unique Bronze transactions and quarantined 3 malformed records. |
| Floci EMR → Iceberg | Both jobs succeeded on the EMR 7.10.0 ARM64 runtime in Docker. Produced 25 Bronze rows, 25 Silver rows and 16 Gold rows. |

The MSK and EMR checks use separate disposable environments. The retained S3 sample is in the bucket printed by the command, under `demo/transactions.json` in `us-east-1`.


Floci is available as a separate local development tool at `http://127.0.0.1:4566`; it does not replace AWS deployment or the default MinIO/Kafka runtime. Start it after opening OrbStack with `./scripts/floci-up.sh`, then run `./scripts/floci-smoke.sh` to test the local S3 API. For a selectable Compose S3 backend, use `./scripts/floci-compose.sh up -d spark` or `./scripts/floci-compose.sh up -d airflow trino`; this keeps Compose Kafka, routes S3 to Floci, and excludes MinIO. `./scripts/floci-acceptance.sh` verifies Kafka → Spark → Floci Bronze/quarantine write and read; `./scripts/floci-replay-acceptance.sh` interrupts after a Bronze write but before Spark checkpoint commit, then checks replay idempotency and a later appended batch; and `./scripts/floci-lakehouse-acceptance.sh` runs the Airflow DAG through Spark Iceberg Silver/Gold writes and Trino queries. `./scripts/floci-msk-acceptance.sh` verifies host producer → Floci MSK/Redpanda → Spark → Floci S3. `./scripts/floci-emr-acceptance.sh` runs the project's batch transform in Floci's Docker-backed EMR Serverless runner on the AWS EMR 7.10 runtime image. `./scripts/floci-messaging-acceptance.sh` checks optional producer fan-out to SQS, native SQS DLQ redrive, EventBridge → SQS routing, and Secrets Manager secret versioning. Results: [streaming](docs/floci-acceptance-results.md), [replay](docs/floci-replay-acceptance-results.md), [lakehouse](docs/floci-lakehouse-acceptance-results.md), [MSK](docs/floci-msk-acceptance-results.md), [EMR](docs/floci-emr-acceptance-results.md), and [messaging](docs/floci-messaging-acceptance-results.md). Floci's EMR runner uses local Docker Spark execution; these emulator tests do not prove AWS deployment, IAM behavior, serverless billing, or cloud scale. Stop the persistent Floci instance without deleting its retained data with `./scripts/floci-down.sh`. The Explorer from the existing Mac setup is at <http://localhost:4500/cloud-explorer/aws/registry>. See [Floci local development](docs/floci-local-development.md) for details.

Publish test events to Kubernetes Kafka with `./scripts/produce-m5.sh --count 1000` (`make producer-m5`). Verify the streaming path and analytics with:

```bash
./scripts/m5-kafka-acceptance.sh
./scripts/m5-spark-crash-acceptance.sh
./scripts/m2-acceptance.sh
./scripts/m3-acceptance.sh
./scripts/m5-acceptance.sh
```

`./scripts/m5-spark-crash-acceptance.sh` injects a test-only pause inside a non-empty Spark batch, forcibly deletes its isolated Kubernetes Job, then starts a recovery pod with the same MinIO checkpoint and verifies counts. It does not interrupt the production streaming Deployment. To return streaming and analytics clients to Compose Kafka/storage, run `./scripts/use-compose-storage.sh`. It scales the Kubernetes Spark consumer to zero, then recreates the Compose clients using Compose endpoints. To restart the M5 mode after a Mac reboot, open OrbStack and rerun `./scripts/start-m5-integrated.sh`. Kafka and Spark are single-node local workloads without high availability. Kubernetes persistent volumes are retained on Helm uninstall. OrbStack service addresses are local-only; AWS/Azure need environment-specific configuration. Google Colab remains optional.

## Technology and roadmap

**Implemented locally:** Python · Apache Kafka · Apache Spark / PySpark · Kubernetes / Helm · MinIO · Apache Iceberg · PostgreSQL · Apache Airflow · Trino · Apache Superset · Docker Compose.

Google Colab remains optional for later or heavier ML training; the current scikit-learn baseline runs locally and needs no GPU. M5 local Kubernetes streaming, storage, tracking, and scoring are implemented; AWS and Azure are reserved for later deployment phases. See [PROJECT_CONTEXT.md](PROJECT_CONTEXT.md) for design decisions, milestone gates, and handoff notes.

## Image provenance note

The local MinIO service uses the `tobi312/minio` Docker Hub mirror built from upstream MinIO because the upstream Docker Hub image was unavailable and Quay.io pulls returned unauthorized in this environment. MinIO client initialization uses `heyvaldemar/minio-client`. These are third-party distribution images; review their provenance before using them outside this local demo.
