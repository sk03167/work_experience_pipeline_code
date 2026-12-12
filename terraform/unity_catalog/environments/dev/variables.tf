variable "environment" {
  type    = string
  default = "dev"
}

variable "catalog_name" {
  type        = string
  description = "Unity Catalog name for this environment"
  default     = "adb_ratecard_dev_001"
}

variable "schemas" {
  type        = list(string)
  description = "Schemas to provision inside the Unity Catalog (watermarks/audits live in Azure SQL)"
  default     = ["silver", "gold"]
}

variable "external_location_containers" {
  type        = list(string)
  description = "ADLS Gen2 containers to register as External Locations"
  default     = ["bronze", "silver", "gold"]
}

variable "runner_sp_application_id" {
  type        = string
  description = "Optional Entra ID Application ID of the pipeline runner Service Principal (for SP-owned DAB jobs)"
  default     = ""
}

variable "runner_sp_display_name" {
  type        = string
  description = "Display name of the pipeline runner Service Principal in Databricks"
  default     = "sp-ratecard-runner-dev"
}

variable "account_users_write_enabled" {
  type        = bool
  description = "If true, grants write permissions to 'account users' in dev. Set false (with runner_sp_application_id) to test strict SP-only writes."
  default     = true
}

variable "force_destroy" {
  type        = bool
  description = "Allow terraform destroy to delete non-empty catalogs/schemas/external locations"
  default     = false
}

# Remote state coordinates for Layer 1 (ratecard_platform_infra)
variable "platform_state_resource_group" {
  type    = string
  default = "rg-platform-tfstate"
}

variable "platform_state_storage_account" {
  type    = string
  default = "stplatformtfstate11307"
}

variable "platform_state_container" {
  type    = string
  default = "tfstate"
}

variable "platform_state_key" {
  type    = string
  default = "ratecard-dev.terraform.tfstate"
}
