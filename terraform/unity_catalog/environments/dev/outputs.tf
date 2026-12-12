output "storage_credential_name" {
  value       = module.unity_catalog.storage_credential_name
  description = "Unity Catalog Managed Identity storage credential name"
}

output "external_locations" {
  value       = module.unity_catalog.external_locations
  description = "Map of registered Unity Catalog external locations"
}

output "catalog_name" {
  value       = module.unity_catalog.catalog_name
  description = "Provisioned Unity Catalog name"
}

output "schemas" {
  value       = module.unity_catalog.schemas
  description = "Provisioned Unity Catalog schema full names"
}

output "runner_sp_application_id" {
  value       = module.unity_catalog.runner_sp_application_id
  description = "Registered Databricks pipeline runner Service Principal Application ID (if configured)"
}
