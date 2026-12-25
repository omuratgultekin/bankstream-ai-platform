# AWS deployment plan

Status: offline design and validation only. No AWS account was accessed and no resources were created.

## Existing Terraform scope

The [Terraform starter](../infrastructure/terraform/aws/README.md) describes a VPC with private subnets, MSK Serverless with IAM authentication, S3 lake storage, Glue metadata, EMR Serverless Spark and scoped IAM roles. It does not deploy the complete application, submit Spark jobs or provide a public endpoint. The [architecture diagram](aws-architecture.svg) is a proposal.

Run the offline checks from the repository root.

```bash
./scripts/aws-preflight.sh
```

Terraform validation uses the local provider cache when available. This is not a live plan and cannot verify account permissions, service quotas or regional availability.

## Evidence and deployment gates

| Check | Local evidence | Required in AWS |
|---|---|---|
| Infrastructure | Terraform formatting and validation | Review a scoped plan in the selected account |
| Streaming | [Floci MSK to S3](floci-msk-acceptance-results.md) | Verify IAM authentication and private connectivity |
| Batch | [Floci EMR and Iceberg](floci-emr-acceptance-results.md) | Verify execution roles, Glue access and job logs |
| Recovery | [Local replay](floci-replay-acceptance-results.md) | Test checkpoint recovery and retention with managed services |

Floci runs local emulations and Docker workloads. It does not validate AWS IAM, quotas or billing. Before an approved deployment, review the cost estimate, budget alerts, network routes and teardown ownership. Record the account, region and plan review in the deployment change record.

## Proposed rollout

1. Select an account and region, confirm service availability, set budgets and review estimated costs. MSK, network endpoints, storage, EMR and data transfer can incur charges.
2. Review a Terraform plan with a named owner and teardown window. Configure private connectivity and least-privilege roles before publishing events.
3. Stage the verified Spark dependencies in S3 and submit EMR jobs. Validate ingestion, checkpoints, catalog access and Silver/Gold queries.
4. Design the remaining application deployment separately. Publish images to an approved registry, deploy the risk worker and API in private networking, and add authenticated access, TLS, secret rotation and persistent review storage. The local SQLite volume should be replaced with a managed database for multi-instance operation.
5. Add cloud monitoring, alert routing and recovery exercises. Validate access policies and cost limits before exposing any endpoint.
6. Remove billable resources after the demo. Review retained data and backups before deleting buckets or state.

The current Terraform uses eu-west-2 defaults. Check the selected region, AZ support, quotas and current prices before any live plan. No apply or cloud deployment is authorized by this local plan.
