terraform {
  required_version = ">= 1.5.0"
  required_providers {
    databricks = {
      source  = "databricks/databricks"
      version = "~> 1.50"
    }
  }
}

# Read-only reference to Layer 1 (ratecard_platform_infra) outputs.
# Zero hardcoded workspace URLs, resource IDs, or storage account names.
data "terraform_remote_state" "platform" {
  backend = "azurerm"
  config = {
    resource_group_name  = var.platform_state_resource_group
    storage_account_name = var.platform_state_storage_account
    container_name       = var.platform_state_container
    key                  = var.platform_state_key
  }
}

# Authenticates via ARM_CLIENT_ID / ARM_CLIENT_SECRET / ARM_TENANT_ID (or OIDC)
provider "databricks" {
  host                        = "https://${data.terraform_remote_state.platform.outputs.databricks_workspace_url}"
  azure_workspace_resource_id = data.terraform_remote_state.platform.outputs.databricks_workspace_id
}

module "unity_catalog" {
  source = "../../modules/unity_catalog"

  environment                  = var.environment
  storage_account_name         = data.terraform_remote_state.platform.outputs.storage_account_name
  access_connector_id          = data.terraform_remote_state.platform.outputs.databricks_access_connector_id
  catalog_name                 = var.catalog_name
  schemas                      = var.schemas
  external_location_containers = var.external_location_containers

  runner_sp_application_id = var.runner_sp_application_id
  runner_sp_display_name   = var.runner_sp_display_name

  storage_principals       = var.account_users_write_enabled ? ["account users"] : []
  catalog_principals       = ["account users"]
  schema_writer_principals = var.account_users_write_enabled ? ["account users"] : []
  schema_reader_principals = var.account_users_write_enabled ? [] : ["account users"]

  force_destroy = var.force_destroy
}
