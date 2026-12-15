output "msk_bootstrap_brokers_sasl_iam" {
  value       = aws_msk_serverless_cluster.main.bootstrap_brokers_sasl_iam
  description = "Private MSK IAM bootstrap brokers. Reachable only from the VPC or connected network."
}

output "lake_bucket" {
  value = aws_s3_bucket.lake.bucket
}

output "glue_database" {
  value = aws_glue_catalog_database.lake.name
}

output "emr_serverless_application_id" {
  value = aws_emrserverless_application.spark.id
}

output "emr_runtime_role_arn" {
  value = aws_iam_role.emr_runtime.arn
}

output "producer_task_role_arn" {
  value = aws_iam_role.producer.arn
}

output "nat_gateway_enabled" {
  value = var.enable_nat_gateway
}
