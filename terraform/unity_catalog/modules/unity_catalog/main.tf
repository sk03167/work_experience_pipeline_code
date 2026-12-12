# Databricks Unity Catalog Governance Module
# Manages: Storage Credential, External Locations, Catalog, Schemas, Runner SP, and RBAC Grants
terraform {
  required_providers {
    databricks = {
      source  = "databricks/databricks"
      version = "~> 1.50"
    }
  }
}

variable "environment" {
  type        = string
  description = "Deployment environment (dev, staging, prod)"
}

variable "storage_account_name" {
  type        = string
  description = "ADLS Gen2 storage account name (from platform infra remote state)"
}

variable "access_connector_id" {
  type        = string
  description = "Azure Resource ID of the Databricks Access Connector (from platform infra remote state)"
}

variable "catalog_name" {
  type        = string
  description = "Unity Catalog name (e.g., adb_ratecard_dev_001)"
}

variable "schemas" {
  type        = list(string)
  default     = ["silver", "gold", "control"]
  description = "Medallion and governance schemas to create inside the catalog"
}

variable "schema_comments" {
  type = map(string)
  default = {
    silver  = "Silver Layer: Curated, structured, and exploded tier tables"
    gold    = "Gold Layer: Business dimensional model, star schema, and aggregated metrics"
    control = "Control Layer: Pipeline execution logs, ACID watermarks, and data quality metrics"
  }
  description = "Optional descriptions for each Unity Catalog schema"
}

variable "external_location_containers" {
  type        = list(string)
  default     = ["bronze", "silver", "gold", "checkpoints"]
  description = "ADLS Gen2 containers to register as Unity Catalog External Locations"
}

variable "external_location_comments" {
  type = map(string)
  default = {
    bronze      = "External location for Bronze raw landing zone"
    silver      = "External location for Silver cleansed and exploded tier rules"
    gold        = "External location for Gold star schema dimensional tables"
    checkpoints = "External location for pipeline checkpoints and watermark files"
  }
  description = "Optional descriptions for each External Location"
}

variable "runner_sp_application_id" {
  type        = string
  default     = ""
  description = "Entra ID Application (Client) ID of the Databricks pipeline runner Service Principal (optional)"
}

variable "runner_sp_display_name" {
  type        = string
  default     = "sp-ratecard-runner"
  description = "Display name for the registered Databricks runner Service Principal"
}

variable "storage_principals" {
  type        = list(string)
  default     = ["account users"]
  description = "Principals granted READ_FILES and WRITE_FILES on External Locations"
}

variable "catalog_principals" {
  type        = list(string)
  default     = ["account users"]
  description = "Principals granted USE_CATALOG on the catalog"
}

variable "schema_writer_principals" {
  type        = list(string)
  default     = ["account users"]
  description = "Principals granted write privileges (USE_SCHEMA, SELECT, MODIFY, CREATE_TABLE, CREATE_VIEW) on schemas"
}

variable "schema_reader_principals" {
  type        = list(string)
  default     = []
  description = "Principals granted read-only privileges (USE_SCHEMA, SELECT) on schemas"
}

variable "force_destroy" {
  type        = bool
  default     = false
  description = "Allow Terraform destroy to delete non-empty catalogs, schemas, or external locations"
}

# 1. Optional Pipeline Runner Service Principal Registration
resource "databricks_service_principal" "runner" {
  count                = var.runner_sp_application_id != "" ? 1 : 0
  application_id       = var.runner_sp_application_id
  display_name         = var.runner_sp_display_name
  allow_cluster_create = true
}

locals {
  runner_principals = var.runner_sp_application_id != "" ? [databricks_service_principal.runner[0].application_id] : []

  effective_storage_principals = distinct(concat(
    var.storage_principals,
    local.runner_principals,
  ))

  effective_catalog_principals = distinct(concat(
    var.catalog_principals,
    local.runner_principals,
  ))

  effective_schema_writer_principals = distinct(concat(
    var.schema_writer_principals,
    local.runner_principals,
  ))

  # Exclude principals that already have writer access to avoid duplicate grant blocks
  effective_schema_reader_principals = distinct([
    for p in var.schema_reader_principals : p
    if !contains(local.effective_schema_writer_principals, p)
  ])
}

# 2. Storage Credential (Managed Identity via Azure Databricks Access Connector)
resource "databricks_storage_credential" "adls" {
  name = "cred_adls_lakehouse_${var.environment}"

  azure_managed_identity {
    access_connector_id = var.access_connector_id
  }

  comment       = "Managed identity storage credential for ADLS Gen2 lakehouse (${var.environment})"
  force_destroy = var.force_destroy
}

# 3. External Locations & Storage Grants
resource "databricks_external_location" "lakehouse" {
  for_each        = toset(var.external_location_containers)
  name            = "loc_${each.key}_lakehouse"
  url             = "abfss://${each.key}@${var.storage_account_name}.dfs.core.windows.net/"
  credential_name = databricks_storage_credential.adls.id
  comment         = lookup(var.external_location_comments, each.key, "External location for ${each.key} container")
  force_destroy   = var.force_destroy
}

resource "databricks_grants" "external_locations" {
  for_each          = length(local.effective_storage_principals) > 0 ? databricks_external_location.lakehouse : {}
  external_location = each.value.id

  dynamic "grant" {
    for_each = toset(local.effective_storage_principals)
    content {
      principal  = grant.value
      privileges = ["READ_FILES", "WRITE_FILES"]
    }
  }
}

# 4. Catalog & Catalog Grants
resource "databricks_catalog" "lakehouse" {
  name          = var.catalog_name
  comment       = "Enterprise Lakehouse Catalog for Subscription Ratecard Pipeline (${var.environment})"
  force_destroy = var.force_destroy
}

resource "databricks_grants" "catalog" {
  catalog = databricks_catalog.lakehouse.name

  dynamic "grant" {
    for_each = toset(local.effective_catalog_principals)
    content {
      principal  = grant.value
      privileges = ["USE_CATALOG"]
    }
  }
}

# 5. Schemas & Schema Grants
resource "databricks_schema" "layers" {
  for_each      = toset(var.schemas)
  catalog_name  = databricks_catalog.lakehouse.id
  name          = each.key
  comment       = lookup(var.schema_comments, each.key, "${title(each.key)} Layer")
  force_destroy = var.force_destroy
}

resource "databricks_grants" "schemas" {
  for_each = databricks_schema.layers
  schema   = each.value.id

  dynamic "grant" {
    for_each = toset(local.effective_schema_writer_principals)
    content {
      principal  = grant.value
      privileges = ["USE_SCHEMA", "SELECT", "MODIFY", "CREATE_TABLE", "CREATE_VIEW"]
    }
  }

  dynamic "grant" {
    for_each = toset(local.effective_schema_reader_principals)
    content {
      principal  = grant.value
      privileges = ["USE_SCHEMA", "SELECT"]
    }
  }
}

output "storage_credential_name" {
  value = databricks_storage_credential.adls.name
}

output "external_locations" {
  value = {
    for k, v in databricks_external_location.lakehouse : k => v.url
  }
}

output "catalog_name" {
  value = databricks_catalog.lakehouse.name
}

output "schemas" {
  value = [for s in databricks_schema.layers : s.id]
}

output "runner_sp_application_id" {
  value = var.runner_sp_application_id != "" ? databricks_service_principal.runner[0].application_id : null
}
