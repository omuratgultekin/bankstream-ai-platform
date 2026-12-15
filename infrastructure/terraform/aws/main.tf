data "aws_caller_identity" "current" {}
data "aws_partition" "current" {}

locals {
  name = "${var.project_name}-${var.environment}"
  az_count = min(
    length(var.availability_zones),
    length(var.private_subnet_cidrs)
  )
  account_id = data.aws_caller_identity.current.account_id
  partition  = data.aws_partition.current.partition
  region     = var.aws_region
}

resource "aws_vpc" "main" {
  cidr_block           = var.vpc_cidr
  enable_dns_support   = true
  enable_dns_hostnames = true
  tags                 = { Name = local.name }
}

resource "aws_subnet" "private" {
  count             = local.az_count
  vpc_id            = aws_vpc.main.id
  cidr_block        = var.private_subnet_cidrs[count.index]
  availability_zone = var.availability_zones[count.index]
  tags              = { Name = "${local.name}-private-${count.index + 1}" }
}

resource "aws_route_table" "private" {
  vpc_id = aws_vpc.main.id
  tags   = { Name = "${local.name}-private" }
}

resource "aws_route_table_association" "private" {
  count          = local.az_count
  subnet_id      = aws_subnet.private[count.index].id
  route_table_id = aws_route_table.private.id
}

resource "aws_eip" "nat" {
  count  = var.enable_nat_gateway ? 1 : 0
  domain = "vpc"
  tags   = { Name = "${local.name}-nat" }
}

resource "aws_internet_gateway" "nat" {
  count  = var.enable_nat_gateway ? 1 : 0
  vpc_id = aws_vpc.main.id
  tags   = { Name = "${local.name}-nat" }
}

resource "aws_subnet" "public_nat" {
  count                   = var.enable_nat_gateway ? 1 : 0
  vpc_id                  = aws_vpc.main.id
  cidr_block              = "10.42.250.0/24"
  availability_zone       = var.availability_zones[0]
  map_public_ip_on_launch = true
  tags                    = { Name = "${local.name}-public-nat" }
}

resource "aws_route_table" "public_nat" {
  count  = var.enable_nat_gateway ? 1 : 0
  vpc_id = aws_vpc.main.id
  tags   = { Name = "${local.name}-public-nat" }
}

resource "aws_route" "public_internet" {
  count                  = var.enable_nat_gateway ? 1 : 0
  route_table_id         = aws_route_table.public_nat[0].id
  destination_cidr_block = "0.0.0.0/0"
  gateway_id             = aws_internet_gateway.nat[0].id
}

resource "aws_route_table_association" "public_nat" {
  count          = var.enable_nat_gateway ? 1 : 0
  subnet_id      = aws_subnet.public_nat[0].id
  route_table_id = aws_route_table.public_nat[0].id
}

resource "aws_nat_gateway" "main" {
  count         = var.enable_nat_gateway ? 1 : 0
  allocation_id = aws_eip.nat[0].id
  subnet_id     = aws_subnet.public_nat[0].id
  depends_on    = [aws_internet_gateway.nat]
  tags          = { Name = "${local.name}-nat" }
}

resource "aws_route" "private_nat" {
  count                  = var.enable_nat_gateway ? 1 : 0
  route_table_id         = aws_route_table.private.id
  destination_cidr_block = "0.0.0.0/0"
  nat_gateway_id         = aws_nat_gateway.main[0].id
}

resource "aws_vpc_endpoint" "s3" {
  vpc_id            = aws_vpc.main.id
  service_name      = "com.amazonaws.${var.aws_region}.s3"
  vpc_endpoint_type = "Gateway"
  route_table_ids   = [aws_route_table.private.id]
  tags              = { Name = "${local.name}-s3" }
}

resource "aws_security_group" "clients" {
  name_prefix = "${local.name}-clients-"
  description = "Private BankStream demo clients and MSK Serverless access."
  vpc_id      = aws_vpc.main.id

  ingress {
    description = "MSK Serverless IAM TLS listener from clients in this group"
    from_port   = 9098
    to_port     = 9098
    protocol    = "tcp"
    self        = true
  }

  egress {
    description = "Outbound to private AWS endpoints and configured dependencies"
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }

  tags = { Name = "${local.name}-clients" }
}

resource "aws_security_group" "glue_endpoint" {
  name_prefix = "${local.name}-glue-endpoint-"
  description = "HTTPS access to the Glue Data Catalog VPC endpoint."
  vpc_id      = aws_vpc.main.id

  ingress {
    from_port       = 443
    to_port         = 443
    protocol        = "tcp"
    security_groups = [aws_security_group.clients.id]
  }

  tags = { Name = "${local.name}-glue-endpoint" }
}

resource "aws_vpc_endpoint" "glue" {
  vpc_id              = aws_vpc.main.id
  service_name        = "com.amazonaws.${var.aws_region}.glue"
  vpc_endpoint_type   = "Interface"
  subnet_ids          = aws_subnet.private[*].id
  security_group_ids  = [aws_security_group.glue_endpoint.id]
  private_dns_enabled = true
  tags                = { Name = "${local.name}-glue" }
}

resource "aws_s3_bucket" "lake" {
  bucket_prefix = "${local.name}-lake-"
  force_destroy = false
  tags          = { Name = "${local.name}-lake" }
}

resource "aws_s3_bucket_public_access_block" "lake" {
  bucket                  = aws_s3_bucket.lake.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_server_side_encryption_configuration" "lake" {
  bucket = aws_s3_bucket.lake.id
  rule {
    apply_server_side_encryption_by_default { sse_algorithm = "AES256" }
  }
}

resource "aws_glue_catalog_database" "lake" {
  name         = replace(local.name, "-", "_")
  description  = "BankStream demo Iceberg catalog; synthetic data only."
  location_uri = "s3://${aws_s3_bucket.lake.bucket}/warehouse/"
}

resource "aws_msk_serverless_cluster" "main" {
  cluster_name = local.name

  vpc_config {
    subnet_ids         = aws_subnet.private[*].id
    security_group_ids = [aws_security_group.clients.id]
  }

  client_authentication {
    sasl {
      iam { enabled = true }
    }
  }
}

resource "aws_emrserverless_application" "spark" {
  name          = "${local.name}-spark"
  release_label = var.emr_release_label
  type          = "spark"
  architecture  = "X86_64"

  auto_start_configuration { enabled = true }
  auto_stop_configuration {
    enabled              = true
    idle_timeout_minutes = 15
  }

  maximum_capacity {
    cpu    = "4 vCPU"
    memory = "16 GB"
  }

  network_configuration {
    subnet_ids         = aws_subnet.private[*].id
    security_group_ids = [aws_security_group.clients.id]
  }

  tags = { Name = "${local.name}-spark" }
}

resource "aws_iam_role" "emr_runtime" {
  name = "${local.name}-emr-runtime"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "emr-serverless.amazonaws.com" }
      Action    = "sts:AssumeRole"
      Condition = {
        StringEquals = { "aws:SourceAccount" = local.account_id }
        ArnLike      = { "aws:SourceArn" = "arn:${local.partition}:emr-serverless:${local.region}:${local.account_id}:/applications/*" }
      }
    }]
  })
}

resource "aws_iam_role_policy" "emr_runtime" {
  name = "${local.name}-emr-runtime"
  role = aws_iam_role.emr_runtime.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid      = "ReadWriteLake"
        Effect   = "Allow"
        Action   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"]
        Resource = ["${aws_s3_bucket.lake.arn}/bronze/*", "${aws_s3_bucket.lake.arn}/quarantine/*", "${aws_s3_bucket.lake.arn}/checkpoints/*", "${aws_s3_bucket.lake.arn}/warehouse/*", "${aws_s3_bucket.lake.arn}/logs/*"]
      },
      {
        Sid      = "ReadStagedSparkDependencies"
        Effect   = "Allow"
        Action   = ["s3:GetObject"]
        Resource = ["${aws_s3_bucket.lake.arn}/artifacts/*"]
      },
      {
        Sid      = "ListLake"
        Effect   = "Allow"
        Action   = ["s3:ListBucket", "s3:GetBucketLocation"]
        Resource = [aws_s3_bucket.lake.arn]
      },
      {
        Sid      = "GlueIcebergCatalog"
        Effect   = "Allow"
        Action   = ["glue:GetDatabase", "glue:GetDatabases", "glue:CreateTable", "glue:GetTable", "glue:GetTables", "glue:UpdateTable", "glue:DeleteTable", "glue:GetPartition", "glue:GetPartitions", "glue:BatchCreatePartition", "glue:BatchGetPartition", "glue:BatchDeletePartition"]
        Resource = ["arn:${local.partition}:glue:${local.region}:${local.account_id}:catalog", "arn:${local.partition}:glue:${local.region}:${local.account_id}:database/${aws_glue_catalog_database.lake.name}", "arn:${local.partition}:glue:${local.region}:${local.account_id}:table/${aws_glue_catalog_database.lake.name}/*"]
      },
      {
        Sid    = "ConnectReadAndWriteKafka"
        Effect = "Allow"
        Action = ["kafka-cluster:Connect", "kafka-cluster:DescribeCluster", "kafka-cluster:DescribeTopic", "kafka-cluster:ReadData", "kafka-cluster:DescribeGroup", "kafka-cluster:AlterGroup"]
        Resource = [
          aws_msk_serverless_cluster.main.arn,
          "arn:${local.partition}:kafka:${local.region}:${local.account_id}:topic/${local.name}/${aws_msk_serverless_cluster.main.cluster_uuid}/*",
          "arn:${local.partition}:kafka:${local.region}:${local.account_id}:group/${local.name}/${aws_msk_serverless_cluster.main.cluster_uuid}/*"
        ]
      }
    ]
  })
}

resource "aws_iam_role" "producer" {
  name = "${local.name}-producer"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "ecs-tasks.amazonaws.com" }
      Action    = "sts:AssumeRole"
      Condition = { StringEquals = { "aws:SourceAccount" = local.account_id } }
    }]
  })
}

resource "aws_iam_role_policy" "producer" {
  name = "${local.name}-producer"
  role = aws_iam_role.producer.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect   = "Allow"
      Action   = ["kafka-cluster:Connect", "kafka-cluster:DescribeCluster", "kafka-cluster:DescribeTopic", "kafka-cluster:CreateTopic", "kafka-cluster:WriteData"]
      Resource = [aws_msk_serverless_cluster.main.arn, "arn:${local.partition}:kafka:${local.region}:${local.account_id}:topic/${local.name}/${aws_msk_serverless_cluster.main.cluster_uuid}/transactions"]
    }]
  })
}
