-- ==============================================================================
-- Control & Metadata Table Definitions (Audits & State Journaling Ledger)
-- Engine: Databricks Unity Catalog / Delta Lake
-- Target: ${catalog_name}.control.<table>
-- ==============================================================================

-- 1. Pipeline Incremental Watermark & Execution Control Ledger
-- Pattern: State Journaling with Sliding Windows & Pending Seed (-1)
CREATE TABLE IF NOT EXISTS ${catalog_name}.control.pipeline_watermark_control (
    audit_id BIGINT GENERATED ALWAYS AS IDENTITY COMMENT 'Monotonically increasing audit run sequence',
    pipeline_id STRING NOT NULL COMMENT 'ADF/Workflow Run ID (or -1 for pending window seed)',
    pipeline_name STRING NOT NULL COMMENT 'Unique identifier of the ADF or Databricks pipeline',
    source_system STRING NOT NULL COMMENT 'Source platform / system name (e.g., billing_oltp, salesforce)',
    source_schema STRING NOT NULL COMMENT 'Source relational schema name (e.g., billing_oltp)',
    source_table STRING NOT NULL COMMENT 'Source table or entity name',
    source_path STRING COMMENT 'ADLS container or relative staging path',
    source_url STRING COMMENT 'Source connection endpoint or host',
    target_table STRING NOT NULL COMMENT 'Target 3-level Unity Catalog table (<catalog>.<schema>.<table>)',
    watermark_column STRING NOT NULL COMMENT 'Column monitored for delta changes (e.g., updated_at)',
    watermark_start_date TIMESTAMP NOT NULL COMMENT 'Start boundary of extraction window (inclusive/exclusive)',
    watermark_end_date TIMESTAMP COMMENT 'End boundary of extraction window (NULL while pending -1 seed)',
    run_status STRING NOT NULL DEFAULT 'PENDING' COMMENT 'Execution status: PENDING, RUNNING, SUCCESS, FAILED',
    rows_extracted BIGINT DEFAULT 0 COMMENT 'Count of records extracted from source',
    rows_loaded BIGINT DEFAULT 0 COMMENT 'Count of records successfully merged into Lakehouse target',
    error_message STRING COMMENT 'Detailed error stack trace on failure',
    inserted_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP COMMENT 'Timestamp when ledger record was created',
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP COMMENT 'Timestamp when record was last updated'
)
USING DELTA
COMMENT 'Control Layer: Sliding window state journaling ledger and audit history';

-- ==============================================================================
-- 2. Schema Migration Helper (Safe Alter Table)
-- Note: If the table was already created in Databricks earlier, CREATE TABLE IF NOT EXISTS
-- will NOT automatically add new columns. The statements below ensure backward compatibility
-- by adding any missing columns to pre-existing tables.
-- ==============================================================================

ALTER TABLE ${catalog_name}.control.pipeline_watermark_control ADD COLUMNS (
    source_system STRING COMMENT 'Source platform / system name' AFTER pipeline_name,
    source_schema STRING COMMENT 'Source relational schema name' AFTER source_system,
    source_path STRING COMMENT 'ADLS container or relative staging path' AFTER source_table,
    source_url STRING COMMENT 'Source connection endpoint or host' AFTER source_path,
    target_table STRING COMMENT 'Target 3-level Unity Catalog table' AFTER source_url,
    watermark_start_date TIMESTAMP COMMENT 'Start boundary of extraction window' AFTER watermark_column,
    watermark_end_date TIMESTAMP COMMENT 'End boundary of extraction window' AFTER watermark_start_date,
    rows_extracted BIGINT COMMENT 'Count of records extracted from source' AFTER last_run_status,
    rows_loaded BIGINT COMMENT 'Count of records merged into target' AFTER rows_extracted,
    error_message STRING COMMENT 'Detailed error stack trace on failure' AFTER rows_loaded,
    inserted_at TIMESTAMP COMMENT 'Record creation timestamp' AFTER error_message
);
