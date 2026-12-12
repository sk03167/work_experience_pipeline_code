# Separate Terraform state key in the shared platform state store.
# Running destroy here ONLY affects Unity Catalog objects — never Layer 1 Azure infra.
terraform {
  backend "azurerm" {
    resource_group_name  = "rg-platform-tfstate"
    storage_account_name = "stplatformtfstate11307"
    container_name       = "tfstate"
    key                  = "ratecard-dev-uc.terraform.tfstate"
  }
}
