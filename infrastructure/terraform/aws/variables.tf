variable "aws_region" {
  description = "AWS region for this isolated demo environment."
  type        = string
  default     = "eu-west-2"
}

variable "project_name" {
  type    = string
  default = "bankstream-ai"
}

variable "environment" {
  type    = string
  default = "demo"
}

variable "vpc_cidr" {
  type    = string
  default = "10.42.0.0/16"
}

variable "availability_zones" {
  description = "Use two AZs supported by MSK Serverless in the selected region."
  type        = list(string)
  default     = ["eu-west-2a", "eu-west-2b"]

  validation {
    condition     = length(var.availability_zones) >= 2
    error_message = "MSK Serverless needs subnets in at least two Availability Zones."
  }
}

variable "private_subnet_cidrs" {
  type    = list(string)
  default = ["10.42.1.0/24", "10.42.2.0/24"]

  validation {
    condition     = length(var.private_subnet_cidrs) >= 2
    error_message = "Provide at least two private subnet CIDRs for MSK Serverless."
  }
}

variable "emr_release_label" {
  description = "Pin and verify an EMR Serverless release before deployment."
  type        = string
  default     = "emr-7.10.0"
}

variable "enable_nat_gateway" {
  description = "Adds a billable single-AZ NAT Gateway for public dependency downloads."
  type        = bool
  default     = false
}
