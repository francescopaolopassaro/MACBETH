# Redis on AWS ElastiCache. Usage: cd deploy/cloud/aws && terraform init && terraform apply
terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = ">= 5.0" }
  }
}

variable "region" { default = "eu-south-1" }
variable "subnet_ids" { type = list(string) }
variable "vpc_id" { type = string }

provider "aws" { region = var.region }

resource "aws_elasticache_subnet_group" "macbeth" {
  name       = "macbeth-redis"
  subnet_ids = var.subnet_ids
}

resource "aws_security_group" "redis" {
  name   = "macbeth-redis"
  vpc_id = var.vpc_id
  ingress {
    from_port   = 6379
    to_port     = 6379
    protocol    = "tcp"
    cidr_blocks = ["10.0.0.0/8"]
  }
}

resource "aws_elasticache_replication_group" "macbeth" {
  replication_group_id       = "macbeth-redis"
  description                = "MACBETH state store"
  engine                     = "redis"
  engine_version             = "7.1"
  node_type                  = "cache.t4g.micro"
  num_cache_clusters         = 1
  port                       = 6379
  subnet_group_name          = aws_elasticache_subnet_group.macbeth.name
  security_group_ids         = [aws_security_group.redis.id]
  transit_encryption_enabled = false  # set true and use rediss:// once the app is configured for TLS
}

output "redis_connection" {
  value = "${aws_elasticache_replication_group.macbeth.primary_endpoint_address}:6379"
}
