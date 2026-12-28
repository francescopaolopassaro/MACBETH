# Redis on Azure Cache for Redis. Usage: cd deploy/cloud/azure && terraform init && terraform apply
terraform {
  required_providers {
    azurerm = { source = "hashicorp/azurerm", version = ">= 4.0" }
  }
}

variable "location" { default = "westeurope" }
variable "resource_group" { default = "rg-macbeth" }

provider "azurerm" {
  features {}
}

resource "azurerm_resource_group" "macbeth" {
  name     = var.resource_group
  location = var.location
}

resource "azurerm_redis_cache" "macbeth" {
  name                = "macbeth-redis-${random_string.suffix.result}"
  location            = azurerm_resource_group.macbeth.location
  resource_group_name = azurerm_resource_group.macbeth.name
  capacity            = 0
  family              = "C"
  sku_name            = "Basic"
  minimum_tls_version = "1.2"
  non_ssl_port_enabled = false
}

resource "random_string" "suffix" {
  length  = 6
  special = false
  upper   = false
}

output "redis_connection" {
  value     = "${azurerm_redis_cache.macbeth.hostname}:${azurerm_redis_cache.macbeth.ssl_port}"
  sensitive = false
}

output "redis_primary_key" {
  value     = azurerm_redis_cache.macbeth.primary_access_key
  sensitive = true
}
