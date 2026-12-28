# Redis on Google Memorystore. Usage: cd deploy/cloud/gcp && terraform init && terraform apply
terraform {
  required_providers {
    google = { source = "hashicorp/google", version = ">= 5.0" }
  }
}

variable "project" { type = string }
variable "region" { default = "europe-west1" }

provider "google" {
  project = var.project
  region  = var.region
}

resource "google_redis_instance" "macbeth" {
  name           = "macbeth-redis"
  tier           = "BASIC"
  memory_size_gb = 1
  region         = var.region
  redis_version  = "REDIS_7_2"
  display_name   = "MACBETH state store"
}

output "redis_connection" {
  value = "${google_redis_instance.macbeth.host}:${google_redis_instance.macbeth.port}"
}
