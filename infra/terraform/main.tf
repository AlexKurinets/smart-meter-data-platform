# Production shape of the platform on AWS. Validated in CI (terraform fmt, validate); not applied
# from this repository. State lives in an S3 backend configured per environment.

terraform {
  required_version = ">= 1.6"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.80"
    }
  }
}

provider "aws" {
  region = var.region
  default_tags {
    tags = {
      system      = "meter-data-platform"
      environment = var.environment
      managed_by  = "terraform"
    }
  }
}

data "aws_availability_zones" "available" {
  state = "available"
}

locals {
  name = "meters-${var.environment}"
  azs  = slice(data.aws_availability_zones.available.names, 0, 3)
}

# ------------------------------------------------------------------ network: private subnets only

resource "aws_vpc" "main" {
  cidr_block           = var.vpc_cidr
  enable_dns_hostnames = true
  enable_dns_support   = true
  tags                 = { Name = local.name }
}

resource "aws_subnet" "private" {
  count             = length(local.azs)
  vpc_id            = aws_vpc.main.id
  availability_zone = local.azs[count.index]
  cidr_block        = cidrsubnet(var.vpc_cidr, 4, count.index)
  tags = {
    Name                              = "${local.name}-private-${count.index}"
    "kubernetes.io/role/internal-elb" = "1"
  }
}

resource "aws_route_table" "private" {
  vpc_id = aws_vpc.main.id
  tags   = { Name = "${local.name}-private" }
}

resource "aws_route_table_association" "private" {
  count          = length(aws_subnet.private)
  subnet_id      = aws_subnet.private[count.index].id
  route_table_id = aws_route_table.private.id
}

# S3 traffic stays on the AWS network; no NAT or internet gateway is needed for the lake.
resource "aws_vpc_endpoint" "s3" {
  vpc_id            = aws_vpc.main.id
  service_name      = "com.amazonaws.${var.region}.s3"
  vpc_endpoint_type = "Gateway"
  route_table_ids   = [aws_route_table.private.id]
}

resource "aws_security_group" "workloads" {
  name        = "${local.name}-workloads"
  description = "EKS nodes running the consumers, jobs and API"
  vpc_id      = aws_vpc.main.id
}

resource "aws_security_group" "database" {
  name        = "${local.name}-database"
  description = "Postgres, reachable only from the workloads"
  vpc_id      = aws_vpc.main.id
}

resource "aws_vpc_security_group_ingress_rule" "db_from_workloads" {
  security_group_id            = aws_security_group.database.id
  referenced_security_group_id = aws_security_group.workloads.id
  ip_protocol                  = "tcp"
  from_port                    = 5432
  to_port                      = 5432
}

resource "aws_security_group" "kafka" {
  name        = "${local.name}-kafka"
  description = "MSK brokers, TLS listener only, reachable from the workloads"
  vpc_id      = aws_vpc.main.id
}

resource "aws_vpc_security_group_ingress_rule" "kafka_from_workloads" {
  security_group_id            = aws_security_group.kafka.id
  referenced_security_group_id = aws_security_group.workloads.id
  ip_protocol                  = "tcp"
  from_port                    = 9094
  to_port                      = 9094
}

resource "aws_vpc_security_group_egress_rule" "workloads_out" {
  security_group_id = aws_security_group.workloads.id
  cidr_ipv4         = var.vpc_cidr
  ip_protocol       = "-1"
}

# ------------------------------------------------------------------ encryption key

resource "aws_kms_key" "data" {
  description             = "${local.name}: RDS, MSK, S3 lake and secrets"
  enable_key_rotation     = true
  deletion_window_in_days = 30
}
