# Floci local AWS emulator

Floci is an optional local AWS API emulator for development on this Mac. It does not deploy to AWS and its responses are not proof that a workload will work unchanged on AWS. BankStream's normal Compose and OrbStack Kubernetes data paths continue to use the services documented in the main README.

## What this project uses it for

The project now has an optional `S3_AUTH_MODE=floci` path for Spark S3A and Iceberg's S3FileIO. The standard acceptance validates Bronze and quarantine reads/writes. A larger replay acceptance interrupts Spark after its Bronze write but before its checkpoint commit, resumes from the Floci S3 checkpoint, appends another Kafka batch, and checks unique rows and quarantine counts. The lakehouse acceptance runs the actual Bronze → Silver/Gold Airflow DAG, registers temporary tables in the JDBC Iceberg catalog, and queries them through a disposable Trino coordinator. MSK acceptance uses Floci to start a real local Redpanda broker and connects the BankStream producer and Spark. These isolated checks do not change the default MinIO/Kafka setup or touch M5 Kubernetes deployments; Floci is an optional local backend, not the project's default runtime.

For a repeatable Compose backend switch, use `./scripts/floci-compose.sh` with normal Compose arguments. It starts/checks Floci, ensures the local `bankstream` bucket exists, brings up Compose Kafka and PostgreSQL when starting services, does not start MinIO services, and routes Spark/Airflow/Trino S3 access to Floci. If MinIO was already running, the helper leaves it alone:

```bash
./scripts/floci-compose.sh up -d spark
# Or the lakehouse services:
./scripts/floci-compose.sh up -d airflow trino
```

Kafka remains the project's Compose broker in this profile; use the separate MSK acceptance script to exercise Floci's MSK-compatible Redpanda service. The profile does not alter Kubernetes/M5 values. Stop selected services with `./scripts/floci-compose.sh stop spark airflow trino`. The helper rejects `down` so it cannot accidentally remove other project's Compose services.

| Floci endpoint | BankStream use | Current state |
|---|---|---|
| Compose Floci profile | `./scripts/floci-compose.sh` routes Compose S3 clients to Floci and uses separate Iceberg namespaces | Passed startup/config test: Spark endpoint verified; Airflow and Trino healthy; Trino listed `silver`/`gold`; default MinIO settings restored after test |
| S3 API `http://127.0.0.1:4566` | Spark S3A Bronze/checkpoint/quarantine paths and the Iceberg S3FileIO endpoint | Local S3 smoke test and BankStream M1 streaming acceptance passed |
| Checkpoint replay | Spark resumes an interrupted batch after Bronze write and consumes a later append through Floci S3 checkpoints | Passed: replay overwrote the same batch path; 1,500 unique Bronze rows and 5 quarantined events; see [results](floci-replay-acceptance-results.md) |
| SQS + DLQ, EventBridge, Secrets Manager | Optional producer fan-out, native redrive, event routing to SQS, ephemeral secret versioning | Passed: 3 valid messages acknowledged, malformed message reached DLQ, EventBridge target delivered, synthetic secret create/read/update succeeded; see [results](floci-messaging-acceptance-results.md) |
| Airflow + Iceberg JDBC catalog + Trino | Airflow runs Spark batch to Silver/Gold; Trino queries both | Passed: 25 Silver rows, 15 Gold groups through the actual Airflow DAG |
| MSK control plane | Isolated MSK + Spark acceptance via `./scripts/floci-msk-acceptance.sh` | Passed: 25 unique valid records, 3 quarantined; see [results](floci-msk-acceptance-results.md) |
| EMR Serverless runner | Optional Docker runner executes BankStream Spark batch in AWS's EMR release image | Passed on EMR 7.10.0 ARM64: 25 Bronze/Silver rows, 16 Gold groups; see [EMR results](floci-emr-acceptance-results.md) |

## Interview demo

With OrbStack open, run `./scripts/floci-demo.sh` from the repository root. It starts Floci, generates 25 synthetic BankStream transactions, uploads them to a new S3 bucket in `us-east-1`, and verifies the downloaded bytes. The bucket and object stay available in the emulator. In [Floci Explorer](http://localhost:4500/cloud-explorer/aws/registry), select S3 and open the printed bucket, then `demo/transactions.json`. Explorer requires the optional local UI container.

Run `./scripts/floci-demo.sh --extended` to also execute the existing isolated MSK-to-Spark-to-S3 and EMR-to-Iceberg checks. This mode needs the BankStream Compose network, the local Spark image and the dependencies listed below. The extended checks run as separate scenarios and clean up their own temporary resources. The basic S3 demo works independently of the dashboard and Compose lakehouse. All AWS API calls in the demo target Floci on loopback.

## Requirements and installation

Use OrbStack (recommended for this project) or Docker Desktop, with its Docker engine running. Docker Compose v2 and AWS CLI v2 are used by the project scripts. The existing OrbStack setup already has containers named `floci` and `floci-aws-ui`; the start script reuses them. For a new machine, the same script creates a Floci container from the official `floci/floci:latest` image, publishes only `127.0.0.1:4566`, and creates a named data volume.

```bash
brew install --cask orbstack
brew install awscli
```

If OrbStack is already installed, just open it and wait until its Docker engine is ready. The official Floci Docker installation requires Docker 23 or later. See [Floci installation](https://floci.io/floci/getting-started/installation/) and [Docker configuration](https://floci.io/floci/configuration/docker/).

The new-container path mounts `/var/run/docker.sock` so Floci can create local Redpanda containers if you later exercise MSK. Access to that socket gives Floci control over the local Docker engine. A newly created API container is bound to loopback; the existing Floci container on this Mac was created outside the repository and publishes port 4566 on all host interfaces, so this script deliberately reuses its current network settings instead of recreating it. The existing Explorer also publishes port 4500 on all host interfaces. The script does not pull a replacement image or recreate either existing container. If you need to change those bindings, first preserve the existing Floci data and recreate the containers with loopback-only port mappings.

## Start, check, and stop

From the repository root:

```bash
./scripts/floci-up.sh
curl --fail http://127.0.0.1:4566/_floci/health
./scripts/floci-smoke.sh
```

To run the BankStream Kafka → Spark → Floci S3 integration acceptance:

```bash
./scripts/floci-acceptance.sh
```

It uses a one-off topic on the Compose Kafka broker and a temporary `us-east-1` Floci bucket, then cleans them up. It expects the already-built `bankstream-ai-spark:local` image. If needed, build it first with `docker compose --profile jobs build spark`. This verifies the M1 streaming write/read path.

For the extended M1 + M2 + Trino test, run `./scripts/floci-lakehouse-acceptance.sh`. It expects the Airflow and Trino images/services plus the Spark image already available. It triggers `bankstream_lakehouse_batch` using Airflow's test-run command with per-command Floci S3 paths and isolated Iceberg table names. It then launches a temporary Trino coordinator configured for the Floci S3 endpoint and the same JDBC catalog database Airflow uses; the regular Trino service remains unchanged.

For checkpoint recovery and a larger input, run `./scripts/floci-replay-acceptance.sh`. It publishes 1,000 transactions, terminates a disposable Spark container during batch 0, resumes using the same Floci S3 checkpoint, appends another 500 transactions, and confirms 1,500 unique rows plus 5 quarantine records. Its exact failure window and remaining exactly-once limitation are documented in the [replay results](floci-replay-acceptance-results.md).

To execute the project's batch transform on an EMR release image, run `./scripts/floci-emr-acceptance.sh`. It uses a separate disposable Floci instance and the Docker-backed EMR Serverless runner, so the first run downloads the several-gigabyte AWS EMR runtime image. It runs a Spark fixture job and then `lakehouse.transform.run_batch` on EMR 7.10.0 ARM64 against Floci S3 and Glue. The script raises Floci's image pull timeout for this run and removes its temporary application, jobs, bucket, catalog resources, containers, and job history volumes. The result demonstrates Spark execution compatibility inside Floci's local runner; Floci runs Spark in local Docker mode and does not emulate AWS capacity, IAM, or billing. See [EMR results](floci-emr-acceptance-results.md).

To test Floci's MSK-compatible API and a real local Kafka broker, run `./scripts/floci-msk-acceptance.sh` while OrbStack is running. This starts a separate disposable Floci container on `bankstream-ai_default`, uses Floci to launch a Redpanda broker, sends 25 synthetic events from the host producer, and runs Spark on that Docker network to write/read Bronze and quarantine data through the disposable Floci S3 endpoint. It binds the test API to `127.0.0.1:4567`, reserves broker host ports `9400–9499`, uses a unique temporary topic and bucket, and cleans up the cluster, broker, topic, bucket, and test Floci container. The existing Floci and Kafka containers are not modified. The script mounts the Docker socket into the disposable emulator so it can create the broker. Floci documents that its container mode advertises an internal listener to peer containers and a host listener when `FLOCI_SERVICES_MSK_BOOTSTRAP_HOSTNAME` is set; the test uses each from the appropriate client. This test is not an AWS MSK deployment test.

To test SQS queues and native dead-letter redrive, run `./scripts/floci-messaging-acceptance.sh`. The producer accepts optional `--sqs-queue-url` and `--sqs-endpoint-url` arguments (or `SQS_QUEUE_URL` / `SQS_ENDPOINT_URL` environment values) and keeps its Kafka-only default when no SQS queue is configured. The consumer deletes valid transaction messages and leaves malformed messages for SQS's configured redrive policy. The acceptance also routes a matching EventBridge event to SQS and exercises Secrets Manager create/read/update. It removes its uniquely named topics, queues, event bus/rule, and test secret. Details are in [messaging results](floci-messaging-acceptance-results.md).

The optional Explorer included in the existing setup is at <http://localhost:4500/cloud-explorer/aws/registry>. The Floci API health endpoint is `/_floci/health`; see [Floci control-plane endpoints](https://floci.io/floci/configuration/endpoints/).

Stop both Floci containers without deleting local state:

```bash
./scripts/floci-down.sh
```

To start again after restarting the Mac, open OrbStack and run `./scripts/floci-up.sh`. The script does not remove the Floci data volume or MSK-created volumes. Remove local Floci data only deliberately through Docker volume management after reviewing what is stored there.

## Calling Floci from tools

AWS CLI calls must set the emulator endpoint explicitly and use dummy local credentials. Example:

```bash
AWS_ACCESS_KEY_ID=floci AWS_SECRET_ACCESS_KEY=floci AWS_DEFAULT_REGION=eu-west-2 \
  aws --endpoint-url=http://127.0.0.1:4566 sts get-caller-identity
```

Keep `--endpoint-url=http://127.0.0.1:4566` on every AWS CLI command. Do not run the project's AWS Terraform configuration against Floci as a general-purpose `apply`: emulated APIs and resource behavior differ from AWS, and the AWS Terraform stack is a later deployment phase.

For containerized BankStream clients, `127.0.0.1` refers to that client container, not the Mac. The Floci profile defaults to `http://host.docker.internal:4566` and uses explicit dummy keys. M1 streaming and M2 Iceberg/Trino reads passed acceptance in an isolated test setup. The test needed a bucket in `us-east-1`, matching Hadoop S3A and Iceberg's default; an existing bucket in `eu-west-2` returned a 301 redirect despite the region override, so other regions are not yet supported. The project’s normal Trino service remains configured through the default endpoint in `.env`; the acceptance starts a separate coordinator configured for Floci. The default MinIO configuration remains the standard local lakehouse path.

## MSK networking note

Floci's MSK service starts Redpanda containers using Docker. Kafka clients must be able to reach the broker listener Floci advertises. For containerized Floci, Floci documents `FLOCI_SERVICES_MSK_BOOTSTRAP_HOSTNAME` to return both an internal container listener and a host listener; this setting must be present when Floci starts. The existing Floci container was installed outside this repository, so this project does not change its startup configuration. See [Floci MSK service documentation](https://floci.io/floci/services/msk/) before creating an emulated cluster.

## Remaining integration boundaries

1. The Compose Floci overlay selects Floci S3 while retaining Compose Kafka; Floci MSK remains a separately tested broker path and is not yet a Compose profile option.
2. Replay after Bronze write is idempotent because the current sink overwrites a deterministic batch path. Append-only/non-idempotent sinks need their own idempotency strategy.
3. Compare the subset of AWS operations used by BankStream against a real AWS sandbox before claiming portability. Floci is a local development tool, not an AWS substitute or deployment target.
