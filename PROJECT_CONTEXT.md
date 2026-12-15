# BankStream AI — Project Context & Handoff

**Status:** M1–M4 implemented locally and acceptance-tested; M5 local Kubernetes Kafka/Spark/storage/model services with Compose analytics integration implemented and acceptance-tested.
**Purpose:** Portable, demonstrable banking data engineering + AI/ML portfolio project.  
**Last updated:** 2026-12-15.

## Current implementation status

- M1 Compose stack and Kafka → Spark Structured Streaming → MinIO Bronze pipeline are implemented and documented in `docs/m1-acceptance-results.md`.
- M2 Airflow-scheduled Spark batch transformations, quality gates, Iceberg JDBC catalog backed by PostgreSQL, and Trino access over MinIO are implemented and acceptance-tested; observed results are in `docs/m2-acceptance-results.md`.
- M2 Silver removes identical Kafka replays by `transaction_id` while rejecting conflicting payloads; Bronze remains append-only for auditability.
- M3 Superset on the optional Compose profile is connected to Trino and provisions two datasets, eight charts, and the `BankStream Transaction Monitoring` dashboard; all eight chart queries and combined M2/M3 acceptance checks passed. Results are in `docs/m3-acceptance-results.md`.
- M4 trains a leakage-checked LogisticRegression pipeline from Silver using chronological 60/20/20 partitions, logs model/metrics/artifacts to local MLflow, and serves scores through FastAPI. Acceptance evidence and synthetic-label caveats are in `docs/m4-acceptance-results.md`.
- M5 local integration: Helm deploys single-node Kafka, Spark streaming, MLflow, FastAPI, PostgreSQL Iceberg catalog, and MinIO on OrbStack Kubernetes with persistent volumes. Airflow batch, Trino, Superset, and M4 API remain on Compose and connect to Kubernetes services. The shared chart values no longer pin ClusterIPs; OrbStack-only network settings are in `values-orbstack.yaml`, and scripts inject the node IPv4 address. M5 scripts require the OrbStack Docker context and build/load the ARM64 Spark image explicitly into its image store. Compose endpoints are configurable through `BANKSTREAM_*` variables. M2/M3 and Spark recovery acceptance passed. Start with `./scripts/start-m5-integrated.sh`; run `./scripts/use-compose-storage.sh` to revert Spark and clients to Compose services. Cloud deployment is not implemented; it still needs provider storage/identity, image registry, networking, Athena/query integration, MSK authentication, and acceptance work. Spark batch now selects PostgreSQL JDBC for local MinIO or Glue Catalog plus role-based S3 access for AWS mode; this has not yet been exercised in AWS. See `docs/m5-acceptance-results.md` and `docs/aws-architecture-and-costs.md`.
- Google Colab remains optional for heavier or exploratory ML training. Local M4 does not need Colab or a GPU. AWS and Azure remain later deployment phases.
- AWS design documentation is a proposal only: MSK Serverless, EMR Serverless, S3/Iceberg + Glue Catalog, EventBridge/Step Functions, Athena, and ECS/Fargate for Superset/MLflow/FastAPI. It includes a region-scoped estimate and explicit run-time assumptions. No AWS infrastructure has been provisioned; see `docs/aws-architecture-and-costs.md` and the static diagram `docs/aws-architecture.svg`.
- Optional Floci experiments now cover S3, checkpoint replay after sink write, Airflow/Iceberg/Trino, MSK/Redpanda, EMR local runner, SQS native DLQ, EventBridge-to-SQS, and Secrets Manager secret lifecycle. `bankstream.producer` can optionally publish a second copy of events to SQS; Kafka-only behavior remains the default. See `docs/floci-local-development.md` and all Floci acceptance reports. These are emulator checks, not AWS deployment evidence.

## 1. Background and portfolio integrity

The inspiration is an architecture proposal prepared in response to an RFP for a major bank. The original work was **solution architecture and proposal design**, not a claim that the bank deployed this solution. BankStream AI is a **new, independent, synthetic-data implementation** intended to demonstrate the architecture hands-on. Do not claim production banking deployment, measured performance improvements, or fraud reduction unless independently tested and evidenced.

## 2. Objectives

- Build a reproducible end-to-end local demo, then migrate to Kubernetes, AWS, and Azure.
- Cover batch and real-time ingestion, data lakehouse, SQL analytics, BI, model training, experiment tracking, and model serving.
- Produce documented code, tests, architecture diagrams, and a 5–10-minute interview demo.
- Learn and publish reusable technical explanations, with a credible GitHub portfolio.

## 3. Environment and priorities

1. **First:** macOS Apple Silicon (previously discussed M1 Max), Docker Compose. Actual Docker installation, RAM, disk space, and ARM64 image compatibility must be checked before starting.
2. **Optional:** Google Colab for heavier model training or GPUs. User has a Google AI/One subscription; Colab compute-unit entitlement and any claimed credits are **unverified**. GPU is unnecessary for initial scikit-learn models.
3. **Now:** Finish cloud-portability preparation by separating local Helm overrides, storage/network endpoints, container image references, and secret configuration; keep Colab optional.
4. **Later:** AWS EKS/S3 and Azure AKS/Blob or ADLS Gen2; prepare reusable Terraform/Helm configuration. Cloud costs and clean-up must be controlled.

## 4. Target logical architecture

Synthetic transaction generator -> Apache Kafka -> Spark Structured Streaming -> S3-compatible MinIO object store -> Parquet/Iceberg Bronze/Silver/Gold tables -> Trino -> Apache Superset.

Parallel/batch source: PostgreSQL -> (later) Debezium CDC -> Kafka; Airflow orchestrates scheduled batch ETL, validation, and ML retraining, **not** continuous Spark streaming execution.

ML path: curated lakehouse data -> Jupyter/PySpark as appropriate -> scikit-learn baseline fraud classifier -> MLflow tracking/model registry -> FastAPI inference endpoint; later Kubeflow/KServe/Feast if justified. Stream inference integration is a later enhancement.

## 5. Technology decisions

| Capability | Initial choice | Later / rationale |
|---|---|---|
| Event streaming | Apache Kafka | Real-time financial events |
| Operational source | PostgreSQL | Debezium CDC after baseline |
| Stream/batch compute | Apache Spark / PySpark | Structured Streaming and ETL |
| Scheduling | Apache Airflow | Add after initial data path |
| Object storage | MinIO | AWS S3; Azure adapter / ADLS |
| Data format/table layer | Parquet, then Apache Iceberg | Start simple; add Iceberg when SQL table integration is ready |
| Query | Trino | Interactive analytics |
| BI | Apache Superset | Fraud/transaction dashboards |
| ML | scikit-learn | Baselines before heavier models |
| Experiments | MLflow | Reproducible tracking |
| Serving | FastAPI | Later KServe on Kubernetes |
| Deployment | Docker Compose | Later Kubernetes/Helm/Terraform |

Do **not** add Hive, Drill, Delta, Feast, Kubeflow, KServe, and other components all at once. They are possible later extensions, not initial dependencies.

## 6. Milestones and gates

### M1 — Local foundation / first working vertical slice
- Compose services: Kafka, PostgreSQL, MinIO; Spark job environment.
- Python synthetic transaction generator, including normal/suspicious scenarios.
- Producer and consumer; Kafka topic/schema with stable transaction IDs.
- Spark Structured Streaming reads Kafka and writes validated Parquet to MinIO; checkpointing and replay/idempotency strategy.
- Health checks, setup scripts, tests, concise README.
- **Acceptance:** Generate 1,000 synthetic events; ingest via Kafka, process with Spark, write to MinIO, verify unique IDs and counts. Test restart/replay and malformed events; record actual results.
- Optional local AWS API emulator experiment: `S3_AUTH_MODE=floci` configures Spark S3A and Iceberg S3FileIO for Floci. `scripts/floci-acceptance.sh` passed for M1 streaming (25 valid rows, 3 quarantined); `scripts/floci-replay-acceptance.sh` passed Spark recovery from a Floci S3 checkpoint and later appended offsets (1,500 unique rows, 5 quarantined); `scripts/floci-lakehouse-acceptance.sh` passed through the actual Airflow DAG, Iceberg Silver/Gold and Trino (25 Silver rows, 15 Gold groups); `scripts/floci-msk-acceptance.sh` passed producer → Floci MSK/Redpanda → Spark → Floci S3; and `scripts/floci-emr-acceptance.sh` ran the real BankStream batch transform in Floci's Docker-backed EMR 7.10.0 ARM64 runtime (25 Silver rows, 16 Gold groups). These use isolated resources and do not replace the default MinIO/Kafka mode. See all five Floci result reports. Emulator results do not prove AWS deployment compatibility.

### M2 — Lakehouse and orchestration
- Bronze/Silver/Gold transformations, schema and quality checks.
- Airflow DAGs for batch ingestion and scheduled transformations.
- Introduce Iceberg and Trino with tested compatibility.
- Add PostgreSQL CDC via Debezium only after the baseline is stable.

### M3 — Analytics
- Superset dashboards: volume, time, geography, suspicious transactions, segment breakdown.
- SQL queries and repeatable demo data.

### M4 — AI/ML and serving
- Synthetic fraud labels with documented assumptions and limitations.
- Feature engineering, temporal train/validation/test splits, leakage checks.
- scikit-learn baseline(s), MLflow experiment tracking and model selection.
- Metrics: precision, recall, PR-AUC, false-positive rate, latency.
- FastAPI scoring endpoint, tests, reproducible training.
- **Status:** Implemented and acceptance-tested locally; see `docs/m4-acceptance-results.md`.

### M5 — Kubernetes and multi-cloud
- **Local streaming, serving, and storage integration implemented and acceptance-tested:** OrbStack Kubernetes + Helm runs single-node Kafka, Spark streaming, MLflow, FastAPI, PostgreSQL Iceberg catalog, and MinIO with PVCs. Kubernetes Spark streams records from Kubernetes Kafka to Kubernetes MinIO and quarantines malformed records. M2 Silver/Gold reconciliation and all 8 Superset chart queries passed against Kubernetes storage. Fresh-pod checkpoint reuse and controlled mid-batch pod deletion both recovered with 1,000 unique Bronze rows and exactly 3 quarantine records; the always-on Spark Deployment was not interrupted. See `docs/m5-acceptance-results.md`.
- **Still on Compose:** Airflow orchestration, Trino, Superset, M4 scoring API, and Spark batch transformations launched by Airflow. Assess whether remaining analytics services benefit from Kubernetes. Cloud portability groundwork includes opt-in S3 IAM and MSK IAM settings plus an initial AWS Terraform stack for private MSK Serverless, S3, Glue, and EMR Serverless. It has not been validated with Terraform or deployed; AWS/Azure acceptance work remains later.
- AWS EKS/S3, then Azure AKS/Blob/ADLS; Terraform modules remain later work.
- Cost controls, teardown instructions, CI/CD, portability checks.

### M6 — Portfolio and demo
- Architecture and data-flow diagrams, ADRs, GitHub README.
- Honest benchmark and operational evidence.
- 5–10-minute scripted live demo and short portfolio case study.

## 7. Repository proposal

```text
bankstream-ai-platform/
├── README.md
├── PROJECT_CONTEXT.md
├── docs/
├── infrastructure/
│   ├── docker/
│   ├── kubernetes/
│   └── terraform/{aws,azure}/
├── data-generator/
├── ingestion/
├── spark-jobs/
├── airflow/dags/
├── lakehouse/
├── analytics/
├── ml/{notebooks,training,evaluation}/
├── serving/
├── tests/
└── demo/
```

## 8. Engineering and documentation principles

- Synthetic, non-sensitive data only. Document synthetic-label limitations; do not represent model predictions as bank-grade fraud prevention.
- Every milestone requires real commands, observed results, and automated acceptance tests. Do not mark complete on code generation alone.
- Favor ARM64-compatible pinned container images, persistent volumes, deterministic seeds, environment templates, and resource limits.
- No hard-coded credentials; use `.env.example`, secrets handling, and `.gitignore`.
- Track data lineage, duplicate handling, event-time vs processing-time, replay behavior, and dead-letter/error handling.
- Keep cloud resources off when not needed; provide explicit teardown.
- Maintain a clear distinction between **proposed**, **implemented**, and **tested** components.

## 9. Current milestone and next steps

M1–M4 are complete and acceptance-tested locally. M5 runs single-node Kafka, Spark streaming, MLflow, FastAPI, PostgreSQL, and MinIO in OrbStack Kubernetes; Airflow, Trino, and Superset remain on Compose. AWS groundwork is prepared but not deployed. Terraform formatting passed, but `terraform validate` and `./scripts/aws-preflight.sh` currently stop because the local AWS provider plugin fails its startup handshake; no AWS API calls were made. EMR Serverless 7.10.0 (Spark 3.5.5) has a verified local Kafka connector dependency bundle in ignored `.artifacts/`; no S3 upload occurred. Floci optional S3 streaming, checkpoint recovery, Airflow/Iceberg/Trino, MSK/Redpanda, and EMR 7.10 runner acceptances passed with disposable resources. The EMR runner executed the BankStream Silver/Gold batch code locally (25 Silver rows, 16 Gold groups); this is not an AWS deployment. Existing Compose and M5 workloads remained running. See the five Floci acceptance reports. Verify local milestones with `./scripts/m5-kafka-acceptance.sh`, `./scripts/m2-acceptance.sh`, `./scripts/m3-acceptance.sh`, and `./scripts/m5-acceptance.sh`. Revert Spark and clients to local Compose Kafka/storage with `./scripts/use-compose-storage.sh`. Google Colab is optional; AWS/Azure are later phases. Present M4 metrics with the synthetic amount-based label limitation, not as evidence of real fraud performance.

**Suggested next-chat instruction:**

> Continue BankStream AI from the repository `PROJECT_CONTEXT.md`. M1–M4 are implemented and acceptance-tested. M5 runs single-node Kafka, Spark streaming, MLflow, FastAPI, PostgreSQL, and MinIO on OrbStack Kubernetes; Compose Airflow, Trino, Superset, and Spark batch integrate with Kubernetes services. Spark checkpoint recovery, including controlled mid-batch pod loss, is acceptance-tested. Floci S3 streaming/replay, Airflow → Iceberg → Trino, MSK → Redpanda → Spark, and the BankStream Spark batch job in the EMR 7.10.0 local runner passed isolated acceptances; see the Floci result reports and keep their AWS deployment limitations explicit. Next consider a supported optional Floci profile and assess real AWS integration separately. Keep configurable Helm values and OrbStack overrides separate; do not claim AWS/Azure deployment until provider integrations and cloud acceptance checks exist. Keep synthetic-label limitations explicit; Google Colab is optional.
