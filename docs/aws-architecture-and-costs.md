# AWS target architecture and cost model

**Status:** proposed architecture and planning estimate only. No AWS account was accessed and no cloud resources were created.

This design maps the working M1–M5 portfolio to AWS managed services while keeping one application codebase and the existing synthetic transaction contract. It is intended as a learning and portfolio deployment path, not a production banking system. Scenario labels and model outputs are not verified fraud decisions.

![BankStream AI proposed AWS architecture using official AWS service icons](aws-architecture.svg)

Editable logical diagram source: [`aws-architecture.mmd`](aws-architecture.mmd). The SVG embeds the official AWS Architecture Icons as vectors, so GitHub can render it without relying on Mermaid support or external icon files. AWS icons © Amazon Web Services, Inc.; sourced from the [official icon package](https://aws.amazon.com/architecture/icons/) and used only to depict this proposed AWS architecture.

## Architecture at a glance

| Current project capability | AWS target | Role and connection |
|---|---|---|
| Python synthetic event producer | Existing producer in ECS task or run from the developer Mac | Publishes the same transaction schema to the `transactions` topic over TLS. Use IAM/SASL authentication and private connectivity for cloud tasks. |
| Kafka | Amazon MSK Serverless | Managed Kafka topic and partitioning; preserves Kafka APIs and the current producer/consumer pattern. |
| Spark Structured Streaming | Amazon EMR Serverless 7.10.0, Spark 3.5.5 | Reads MSK, validates and quarantines malformed events, and writes Parquet to S3. Streaming checkpoints live in S3 so a restarted job can resume. This release includes S3A and MSK IAM auth libraries; the Kafka connector is staged separately. |
| MinIO Bronze / checkpoints | Amazon S3 | `bronze/`, `quarantine/`, and `checkpoints/` prefixes in separate buckets or a single bucket with strict prefix policies and lifecycle rules. |
| Airflow scheduled batch | EventBridge Scheduler + AWS Step Functions | Starts the batch workflow, records status, applies retries, and gates downstream steps. This avoids an always-running Airflow environment for a small portfolio workload. |
| Spark batch / Iceberg Silver and Gold | EMR Serverless + S3 + AWS Glue Data Catalog | Runs Spark ETL and stores Iceberg data and metadata in S3. Glue provides the shared catalog for AWS query/compute services, replacing the local PostgreSQL JDBC catalog in this AWS profile. |
| Trino SQL | Amazon Athena | Queries S3 Iceberg tables with SQL and bills query usage by data scanned. Parquet, compression, partition pruning, and bounded query windows help keep scans small. |
| Superset dashboard | Apache Superset on Amazon ECS with AWS Fargate | Connects to Athena through the Athena JDBC driver. Keep the task stopped except when demonstrating the dashboard if public availability is unnecessary. |
| M4 scikit-learn training | EMR Serverless batch job | Reads curated Silver features, preserves the chronological split and leakage checks, and logs metrics/model artifacts. Google Colab remains optional for experiments or heavier training. |
| MLflow | MLflow on ECS/Fargate + Amazon RDS for PostgreSQL + S3 artifact storage | PostgreSQL stores MLflow backend metadata; S3 stores artifacts. Keep API and tracking endpoints private or access-restricted. |
| FastAPI scoring | FastAPI on ECS/Fargate | Loads the chosen model artifact and exposes the score API. This demonstrates a score for synthetic events; it does not establish production fraud performance. |
| Cross-cutting | VPC, IAM, KMS, Secrets Manager, CloudWatch | Private data-plane services, least-privilege task/job roles, encryption at rest and in transit, managed secrets, logs, metrics, alarms, and cost alerts. |

### Why this first AWS shape

- **MSK Serverless preserves Kafka compatibility.** That minimizes changes to the producer, event schema, and Spark consumer. Its cluster-hour charge is material even at low throughput, so use it for bounded demos and delete it afterward when the stream is not needed.
- **EMR Serverless matches the existing Spark work.** AWS supports long-running Structured Streaming jobs from MSK/Kafka and S3/Iceberg sinks. The streaming job remains billable while workers are active; a streaming job is not a “run for a few minutes then stop” batch job.
- **S3 + Iceberg + Glue is the native lakehouse boundary.** MinIO and the local PostgreSQL catalog are replaced by object storage and a managed table catalog. The data layout and Spark transformations remain conceptually close to the current implementation.
- **Athena replaces an always-on Trino cluster for a small demo.** Superset remains available, but SQL costs follow scanned bytes. If Trino compatibility itself is the goal, it can be run on ECS/EC2 as a later alternative with separate compute and operations cost.
- **EventBridge + Step Functions keep batch orchestration event-driven.** Airflow remains the proven local orchestrator. AWS MWAA can be used when Airflow compatibility is a requirement, but it adds a continuously provisioned managed Airflow environment and is not included in this lean estimate.
- **EKS is a later deployment option, not a requirement to run this architecture.** EKS would preserve the M5 Kubernetes packaging more directly, while ECS/Fargate is simpler for the first AWS deployment. EKS adds a control-plane fee and worker capacity; see the comparison below.

## AWS network and security shape

Use one VPC across two Availability Zones for a portfolio deployment that needs managed Kafka and an internet-facing demo UI/API. Put MSK and EMR Serverless workers in private subnets; expose only the intended web endpoints through an HTTPS Application Load Balancer. Use an S3 Gateway VPC Endpoint to keep S3 traffic off NAT. Add interface endpoints only where needed. If private workers must fetch external images or reach public package registries, NAT Gateway egress may be needed; include it in the budget before deployment. A two-AZ NAT design improves egress availability but adds a fixed hourly cost per AZ.

Use separate IAM roles for the producer, EMR streaming job, batch job, and web/API tasks. Scope S3 access by bucket and prefix, use TLS for Kafka traffic, keep passwords/API keys in Secrets Manager, and enable encryption for S3, RDS, and logs. Configure CloudWatch retention and AWS Budgets before the first deploy. No long-lived AWS credentials should be stored in the repository or container image.

## Monthly estimate: stated assumptions

The numbers below are a **planning estimate in USD**. Most inputs use AWS public US East (N. Virginia, `us-east-1`) examples where available; MSK Serverless uses the published US East example (Ohio). Treat the MSK input as a planning proxy, not as a cross-region quote. The pricing pages are live and prices, free-tier eligibility, taxes, transfer charges, and region availability can change. Recalculate in AWS Pricing Calculator for the chosen account, region, and exact design immediately before deployment.

| Input | Demo profile | Always-on profile |
|---|---:|---:|
| Month basis | 730 hours | 730 hours |
| MSK Serverless active | 8 hours/month, then cluster deleted | 730 hours/month |
| Kafka partitions | 4 | 4 |
| Events volume assumption | 1 GB producer writes + 2 GB consumer reads/month | Same |
| Average retained Kafka data | About 0.011 GB-month (1 GB held during 8 of 730 hours) | 10 GB-month |
| Spark streaming workers | 2 workers × 1 vCPU + 4 GB each, 8 hours | Same workers, 730 hours |
| Spark batch | 4 vCPU + 16 GB, 2 hours | Same, 10 hours |
| Model training | 2 vCPU + 8 GB, 1 hour | Same, 4 hours |
| ECS tasks | Superset + MLflow + FastAPI, each 0.25 vCPU + 0.5 GB; 8 hours | Same 3 tasks, 730 hours |
| RDS for MLflow | db.t4g.micro, 730 hours + 20 GB gp3 assumed | Same |
| S3 lake data | 100 GB-month | 100 GB-month |
| Athena scan volume | 100 GB scanned | 100 GB scanned |
| Network | S3 gateway endpoint; NAT excluded in base number | Same; one/two NAT gateways shown separately |

### Estimated monthly cost by service

| Cost line | Rate or formula used | Demo: 8h activity | Always on |
|---|---|---:|---:|
| MSK cluster-hours | $0.75 × hours | $6.00 | $547.50 |
| MSK partition-hours | $0.0015 × 4 partitions × hours | $0.05 | $4.38 |
| MSK data in/out | 1 GB × $0.10 + 2 GB × $0.05 | $0.20 | $0.20 |
| MSK retained data | 0.011 GB-month × $0.10 / 10 GB-month × $0.10 | $0.00 | $1.00 |
| **MSK subtotal** | Sum of preceding lines | **$6.25** | **$553.08** |
| EMR streaming Spark | (2 vCPU × $0.052624 + 8 GB × $0.0057785) × hours | $1.21 | $110.58 |
| EMR batch Spark | (4 vCPU × $0.052624 + 16 GB × $0.0057785) × hours | $0.61 | $3.03 |
| EMR model training | (2 vCPU × $0.052624 + 8 GB × $0.0057785) × hours | $0.15 | $0.61 |
| ECS/Fargate apps | 3 × (0.25 vCPU × $0.0404784 + 0.5 GB × $0.004446) × hours | $0.30 | $27.03 |
| Application Load Balancer | $0.0225/hour base; low-traffic LCU estimate is excluded | $0.18 | $16.43 |
| RDS PostgreSQL compute | db.t4g.micro planning input $0.016/hour | $11.68 | $11.68 |
| RDS gp3 storage | 20 GB × $0.115/GB-month planning input | $2.30 | $2.30 |
| S3 Standard storage | 100 GB × approx. $0.023/GB-month | $2.30 | $2.30 |
| Athena SQL | 100 GB scanned × $5/TB (0.1 TB) | $0.50 | $0.50 |
| Glue Data Catalog | Assumed within first 1M objects and 1M requests/month | $0.00 | $0.00 |
| Step Functions / EventBridge | Low-frequency demo workflows; not itemized | $0.00* | $0.00* |
| **Estimated subtotal before NAT, logs, transfers, and tax** |  | **≈ $25.47/month** | **≈ $727.53/month** |

`*` Workflow and scheduler usage is expected to be small at the stated cadence, but it is not a guaranteed $0 service. Check the active service pricing and count it in AWS Pricing Calculator. Similarly, the subtotal is not a bill quote: it intentionally excludes CloudWatch ingestion/retention, Secrets Manager API requests, KMS request charges, public IPv4 addresses, data transfer out, interface endpoints, S3 request volume, backup growth, support, and tax. For the RDS and S3 inputs, verify live region rates in AWS Pricing Calculator; they are rounded planning values, not a commitment.

### Network sensitivity and choices

| Network choice | Approximate monthly impact at 730 hours | How to use it |
|---|---:|---|
| No NAT; S3 Gateway Endpoint only | $0 NAT hourly | Lowest-cost demo network profile. It only solves S3 access; it does not provide general outbound internet access. Validate each service's required endpoints and image/package path. |
| One NAT Gateway | +$32.85 hourly base, plus $0.045/GB processed | Simple egress path; single-AZ availability and cross-AZ routing trade-offs must be understood. |
| Two NAT Gateways (one per AZ) | +$65.70 hourly base, plus processing and internet transfer | More resilient two-AZ private-subnet egress; included only as a sensitivity, not in the totals above. |
| Public/private IPv4 and interface endpoints | Additional usage-based/ hourly charges | Count addresses and each interface endpoint/AZ in the AWS calculator. |

The published MSK Serverless cluster base alone is about **$547.50 for 730 hours** in the documented US East example. This is why the demo profile deletes MSK outside the eight active hours. A persistent MSK cluster is convenient for an always-on demo but is a substantial fixed component at portfolio scale.

### Kubernetes / Airflow alternatives

- A standard-support EKS control plane is published at **$0.10 per cluster-hour**. At 730 hours, add **$73/month** for the cluster fee alone. Worker nodes, EBS, load balancing, public IPv4, and networking are extra. EKS is a defensible next phase if the portfolio goal is specifically to demonstrate Helm/Kubernetes in cloud.
- AWS MWAA is not included. It provides managed Airflow compatibility but is a persistent environment with its own environment and worker charges. Use it only if migrating Airflow itself is a requirement; otherwise Step Functions is a simpler managed workflow for this scope.
- To reduce the fixed Kafka floor, evaluate Amazon Kinesis Data Streams as a separate architecture variant. It lowers Kafka compatibility and requires adapting the producer and Spark source connector, so it is a deliberate design fork rather than a drop-in configuration switch.

## Cost controls before deployment

1. Create a monthly AWS Budget and alerts before provisioning anything.
2. Deploy only in one chosen region and create/delete the MSK cluster for bounded demo windows.
3. Stop ECS services and the Application Load Balancer when the public UI/API is not being shown; delete ephemeral environments after a demo.
4. Set EMR Serverless maximum capacity and worker limits; set auto-stop behavior for batch applications and use Flex for retry-tolerant backfills where suitable.
5. Put S3 lifecycle rules on transient checkpoints, query results, and quarantine retention; compact Iceberg small files and partition by query usage rather than by every event field.
6. Enable Athena workgroup scan limits, set result-bucket lifecycle, and prefer compressed Parquet/Iceberg with partition pruning.
7. Set CloudWatch log retention; avoid verbose per-event logs in production-sized streams.
8. Re-run the estimate against observed M1–M5 event volumes, target region, retention, uptime, public access, and required availability before applying Terraform/CDK.

## What is not yet implemented

This is an architecture and cost planning deliverable. It does not create an AWS account, provision resources, publish container images, submit a cloud job, or pass AWS acceptance tests.

The local batch job defaults to `S3_AUTH_MODE=minio` and the PostgreSQL JDBC Iceberg catalog. AWS batch mode (`S3_AUTH_MODE=aws`) now selects the Glue Iceberg catalog by default; it omits MinIO endpoint and static-key settings, uses EMR Serverless’ release-matched Iceberg runtime, and relies on the job runtime IAM role for S3 and Glue access. The local Compose image uses Hadoop 3.3.4; the selected EMR 7.10.0 runtime uses its own Hadoop/S3A libraries. For an EMR job, set `AWS_REGION` and the S3 paths (`BANKSTREAM_BRONZE_PATH`, `BANKSTREAM_QUARANTINE_PATH`, `BANKSTREAM_STREAM_CHECKPOINT`, `BANKSTREAM_WAREHOUSE`) to the target bucket. The BankStream Bronze → Silver/Gold batch code has now run in Floci's Docker-backed EMR 7.10.0 runtime against Floci S3 and Glue. This does not validate a deployed AWS EMR Serverless application, AWS IAM, or AWS networking.

An initial Terraform starter now defines the VPC, MSK Serverless, private S3/Glue paths, EMR Serverless, and scoped producer/runtime roles. Producer and Spark source configuration also support opt-in MSK IAM while keeping local plaintext as the default. The Kafka connector dependencies have been resolved and checksummed locally for the selected EMR release. This is infrastructure groundwork only: no AWS account was accessed and no cloud resources or jobs were created. Full deployment still needs publishing the dependency bundle and entry point to S3, an in-VPC producer runtime, Athena integration for the current dashboard and trainer, image registry, secrets, teardown automation, budget review, and cloud acceptance evidence. Google Colab remains optional; AWS and Azure deployment work remain separate phases.

Run `./scripts/aws-preflight.sh` for local checks that do not call AWS. Terraform uses two private subnets; the optional NAT Gateway defaults off because its always-on hourly cost can dominate a small demo. With NAT off, stage the Spark Kafka connector and its remaining runtime dependencies under S3 `artifacts/` before submitting jobs. EMR 7.10.0 supplies MSK IAM auth and S3A libraries, so those are excluded from the bundle. MSK's bootstrap brokers are private; a laptop needs a VPN/private route, so the first cloud producer should run in the VPC.

## Pricing and technical references

Sources checked on 2026-12-15. AWS public prices vary by Region and usage; the tables above state the example inputs and exclusions rather than promising an invoice amount.

- [Hadoop 3.3.4 S3A authentication](https://hadoop.apache.org/docs/r3.3.4/hadoop-aws/tools/hadoop-aws/index.html) — S3A credential-provider chain for environment credentials and IAM roles.
- [Using Iceberg with EMR Serverless](https://docs.aws.amazon.com/emr/latest/EMR-Serverless-UserGuide/using-iceberg.html) — EMR-provided Iceberg runtime and Glue catalog configuration.
- [Amazon EMR Serverless pricing](https://aws.amazon.com/emr/pricing/) — vCPU-hour and GB-hour examples; charges follow workers while active.
- [EMR Serverless streaming jobs](https://docs.aws.amazon.com/emr/latest/EMR-Serverless-UserGuide/jobs-streaming.html) — Kafka/MSK inputs, S3/Iceberg sinks, Spark version requirement, checkpoint recovery, retries.
- [Amazon MSK pricing](https://aws.amazon.com/msk/pricing/) — Serverless cluster-hour, partition-hour, GB-in/out, and storage example for US East (Ohio).
- [AWS Fargate pricing](https://aws.amazon.com/fargate/pricing/) — US East (N. Virginia) Linux/X86 vCPU-second and memory-second example used for ECS task math.
- [Amazon ECS pricing](https://aws.amazon.com/ecs/pricing/) — ECS has no separate orchestration fee; Fargate resources are billed separately.
- [Amazon Athena pricing](https://aws.amazon.com/athena/pricing/) — $5/TB scanned example, 10 MB minimum per query, S3 charges remain separate.
- [AWS Glue pricing](https://aws.amazon.com/glue/pricing/) — first 1 million Data Catalog objects and first 1 million accesses/month free under current published terms.
- [Amazon S3 pricing](https://aws.amazon.com/s3/pricing/) and [AWS data lake cost modeling guide](https://docs.aws.amazon.com/whitepapers/latest/cost-modeling-data-lakes-for-beginners/) — storage, requests, retrieval, and data transfer vary; the estimate uses approximate S3 Standard storage as a budget input.
- [Amazon VPC pricing](https://aws.amazon.com/vpc/pricing/) — NAT Gateway hourly and per-GB processing charges.
- [Application Load Balancer pricing](https://aws.amazon.com/elasticloadbalancing/pricing/) — hourly and LCU charges.
- [Amazon RDS for PostgreSQL pricing](https://aws.amazon.com/rds/postgresql/pricing/) — compute, storage, backup, I/O, region, and availability configuration all affect total.
- [Amazon EKS pricing](https://aws.amazon.com/eks/pricing/) — control plane charge and separate worker/resource charges.
- [AWS Secrets Manager pricing](https://aws.amazon.com/secrets-manager/pricing/) — secret-month and API request pricing.
