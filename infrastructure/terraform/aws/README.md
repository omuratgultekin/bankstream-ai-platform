# AWS Terraform starter

This is the first AWS infrastructure slice for BankStream AI. It describes private MSK Serverless with IAM auth, two private subnets, S3 lake storage, a Glue database, an EMR Serverless Spark application, and scoped producer/EMR roles. It does **not** deploy the complete dashboard/API/MLflow stack or submit a Spark job.

## Current state and guardrails

- Terraform configuration only; no AWS account was accessed and no resources were created.
- AWS provider `6.75.0` is pinned in `.terraform.lock.hcl`; commit that lock file so teammates use the same provider build.
- Resource creation is billable. Do not apply until the target account, region, monthly budget, deployment window, and teardown plan are reviewed.
- MSK brokers are private. A laptop cannot connect to the MSK bootstrap addresses unless it has a private route into the VPC (for example, a configured VPN); use an in-VPC ECS task for the producer in the first cloud deployment.
- The selected EMR release is `emr-7.10.0` (Spark 3.5.5). AWS supplies MSK IAM auth 2.3.2, `commons-pool2`, and the S3A connector in that release, so do not upload duplicate copies of those libraries. Stage the Spark Kafka connector and only its remaining runtime dependencies under the bucket's `artifacts/` prefix. NAT is disabled by default; S3 uses a gateway endpoint and Glue uses a billable interface endpoint.
- The single NAT Gateway option is for simple dependency downloads and is not a highly available design. It adds hourly, public IPv4, and per-GB charges. Set `enable_nat_gateway = true` only after adding it to the cost estimate.
- The bucket refuses force deletion. Empty it deliberately before destroying the stack.
- Review the EMR release label and MSK Serverless region/AZ support against current AWS documentation before deployment.

## Offline checks

From the repository root:

```bash
./scripts/aws-preflight.sh
```

This checks local defaults, Python syntax, and formatting. It does not invoke AWS CLI, Terraform `plan`, or Terraform `apply`. If Terraform is installed, format validation runs; `terraform validate` runs only when the provider plugins already exist locally.

When you are ready to connect an AWS account, start with an explicit profile and region, then inspect caller identity and budget setup before initializing Terraform:

```bash
aws sts get-caller-identity --profile YOUR_PROFILE
cd infrastructure/terraform/aws
terraform init
terraform validate
terraform plan -out=bankstream-demo.tfplan
```

Review the full plan and cost impact. `terraform plan` contacts AWS through the provider and is not part of the offline preflight. Do not run `terraform apply` until the plan and cost guardrails are approved.

## MSK IAM client settings

For the Python producer, install the base dependencies and the optional signer:

```bash
python -m pip install -r requirements.txt -r requirements-aws.txt
KAFKA_AUTH_MODE=iam AWS_REGION=eu-west-2 \
  KAFKA_BOOTSTRAP_SERVERS="$(terraform output -raw msk_bootstrap_brokers_sasl_iam)" \
  PYTHONPATH=src python -m bankstream.producer --count 1000
```

The producer uses the AWS credential chain. Give its runtime the `producer_task_role_arn` role; do not put access keys in `.env`. The example command only works on a host connected to the VPC.

### Stage Kafka dependencies for EMR Serverless

EMR `7.10.0` uses Spark `3.5.5`, matching this repository's Spark connector version. The EMR release already includes `aws-msk-iam-auth 2.3.2`, `commons-pool2`, and the S3A connector; the bundle therefore includes the Spark Kafka connector, its Kafka client/token-provider dependencies, compression libraries, and checksums while excluding Spark/Hadoop libraries supplied by EMR.

With a JDK installed, build and verify the local bundle. The script uses `mvn` if present, otherwise the checked-in Maven Wrapper downloads its pinned Maven distribution; Maven Central access is needed during packaging:

```bash
S3_JARS_URI="s3://YOUR_BUCKET/artifacts/emr-7.10.0/jars" \
  ./scripts/package-emr-dependencies.sh
```

The script writes to `.artifacts/emr-serverless/emr-7.10.0/`, verifies the connector class, opens each JAR, creates `SHA256SUMS`, and prints an S3 upload command. **It does not run AWS CLI or upload anything.** Once an AWS deployment is approved, replace the bucket and manually run the printed command. The generated `spark-submit-parameters.txt` lists the exact `spark.jars` value to pass to EMR.

For the streaming job, use the `emr_runtime_role_arn`, `--mode STREAMING`, and these Spark properties in `sparkSubmitParameters`:

```text
--conf spark.jars=<generated S3 JAR URI list>
--conf spark.emr-serverless.driverEnv.KAFKA_AUTH_MODE=iam
--conf spark.emr-serverless.driverEnv.KAFKA_BOOTSTRAP_SERVERS=<private MSK IAM bootstrap brokers>
--conf spark.emr-serverless.driverEnv.KAFKA_TOPIC=transactions
--conf spark.emr-serverless.driverEnv.S3_AUTH_MODE=aws
--conf spark.emr-serverless.driverEnv.AWS_REGION=eu-west-2
--conf spark.emr-serverless.driverEnv.BANKSTREAM_BRONZE_PATH=s3a://<lake-bucket>/bronze/transactions-v2/
--conf spark.emr-serverless.driverEnv.BANKSTREAM_QUARANTINE_PATH=s3a://<lake-bucket>/quarantine/malformed-v2/
--conf spark.emr-serverless.driverEnv.BANKSTREAM_STREAM_CHECKPOINT=s3a://<lake-bucket>/checkpoints/transactions-v2/
```

Upload the `spark/stream_to_minio.py` entry point to S3 separately and set its S3 URI as the job `entryPoint`. EMR reads environment values from `spark.emr-serverless.driverEnv.*`; the Python driver uses them to build Kafka/S3 source and sink options. Job submission and S3 upload have not been run.

## Terraform files

- `main.tf`: VPC, endpoints, MSK Serverless, S3, Glue, EMR Serverless, and IAM roles/policies.
- `variables.tf`: region, CIDRs, EMR 7.10.0 release, and explicit optional NAT toggle.
- `outputs.tf`: private bootstrap address, storage/catalog, application, and role references.
- `versions.tf`: Terraform and AWS provider constraints.
- `dependencies/pom.xml`: pinned Spark Kafka connector and exclusions for libraries provided by EMR.
- `dependencies/mvnw` and `.mvn/wrapper/`: Maven Wrapper, so a separate Maven installation is optional.

Version references: [EMR Serverless 7.10.0 release notes](https://docs.aws.amazon.com/emr/latest/EMR-Serverless-UserGuide/release-version-7100.html) list Spark 3.5.5, S3A, and the MSK IAM authentication libraries. [EMR Serverless Spark job settings](https://docs.aws.amazon.com/emr/latest/EMR-Serverless-UserGuide/jobs-spark.html) document `spark.jars` via `sparkSubmitParameters` and the `spark.emr-serverless.driverEnv.*` properties.
