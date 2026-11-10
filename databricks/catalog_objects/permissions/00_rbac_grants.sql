-- ==============================================================================
-- Unity Catalog Role-Based Access Control (RBAC) & Governance Grants
-- Engine: Databricks Unity Catalog
-- Hierarchy: ${catalog_name} -> [silver, gold, control]
-- ==============================================================================

-- 1. Catalog Level Access
GRANT USE CATALOG ON CATALOG ${catalog_name} TO `account users`;

-- 2. Schema Level Access (DML Read/Write for Workspace Users & Pipelines)
GRANT USE SCHEMA, SELECT, MODIFY ON SCHEMA ${catalog_name}.silver TO `account users`;
GRANT USE SCHEMA, SELECT, MODIFY ON SCHEMA ${catalog_name}.gold TO `account users`;
GRANT USE SCHEMA, SELECT, MODIFY ON SCHEMA ${catalog_name}.control TO `account users`;
