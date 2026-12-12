-- ==============================================================================
-- Azure SQL Control Database Schema: Watermark Registry & Pipeline Run Audit
-- Engine: Azure SQL Database (T-SQL)
-- Purpose: ACID row-level watermark state & run lifecycle tracking for ADF/Databricks
-- ==============================================================================

IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = N'ctrl')
BEGIN
    EXEC(N'CREATE SCHEMA [ctrl]');
END
GO

-- 1. Pipeline Watermark Registry (1 active row per pipeline; drives incremental extraction)
IF OBJECT_ID(N'ctrl.pipeline_watermark_control', N'U') IS NULL
BEGIN
    CREATE TABLE ctrl.pipeline_watermark_control (
        pipeline_name       NVARCHAR(128)  NOT NULL,
        domain_name         NVARCHAR(64)   NOT NULL CONSTRAINT df_pwc_domain DEFAULT (N'ratecard'),
        source_system       NVARCHAR(64)   NOT NULL,
        source_schema       NVARCHAR(64)   NOT NULL,
        source_table        NVARCHAR(128)  NOT NULL,
        target_table        NVARCHAR(256)  NOT NULL,
        watermark_column    NVARCHAR(64)   NOT NULL CONSTRAINT df_pwc_wm_col DEFAULT (N'updated_at'),
        last_watermark_utc  DATETIME2(6)   NOT NULL CONSTRAINT df_pwc_wm DEFAULT ('1970-01-01T00:00:00.000000'),
        last_run_status     NVARCHAR(20)   NOT NULL CONSTRAINT df_pwc_status DEFAULT (N'PENDING'),
        last_audit_id       BIGINT         NULL,
        is_active           BIT            NOT NULL CONSTRAINT df_pwc_active DEFAULT (1),
        created_at_utc      DATETIME2(6)   NOT NULL CONSTRAINT df_pwc_created DEFAULT (SYSUTCDATETIME()),
        updated_at_utc      DATETIME2(6)   NOT NULL CONSTRAINT df_pwc_updated DEFAULT (SYSUTCDATETIME()),

        CONSTRAINT pk_pipeline_watermark_control PRIMARY KEY CLUSTERED (pipeline_name),
        CONSTRAINT ck_pwc_status CHECK (last_run_status IN (N'PENDING', N'RUNNING', N'SUCCESS', N'FAILED'))
    );
END
GO

-- 2. Pipeline Execution Audit Ledger (1 row per pipeline execution; updated ACID-in-place)
IF OBJECT_ID(N'ctrl.pipeline_run_audit', N'U') IS NULL
BEGIN
    CREATE TABLE ctrl.pipeline_run_audit (
        audit_id            BIGINT         IDENTITY(1, 1) NOT NULL,
        pipeline_name       NVARCHAR(128)  NOT NULL,
        adf_run_id          NVARCHAR(128)  NOT NULL,
        databricks_run_id   NVARCHAR(128)  NULL,
        watermark_start_utc DATETIME2(6)   NOT NULL,
        watermark_end_utc   DATETIME2(6)   NOT NULL,
        run_status          NVARCHAR(20)   NOT NULL,
        rows_extracted      BIGINT         NULL,
        rows_loaded         BIGINT         NULL,
        error_message       NVARCHAR(MAX)  NULL,
        started_at_utc      DATETIME2(6)   NOT NULL CONSTRAINT df_pra_started DEFAULT (SYSUTCDATETIME()),
        completed_at_utc    DATETIME2(6)   NULL,

        CONSTRAINT pk_pipeline_run_audit PRIMARY KEY CLUSTERED (audit_id),
        CONSTRAINT fk_pra_pipeline FOREIGN KEY (pipeline_name)
            REFERENCES ctrl.pipeline_watermark_control (pipeline_name),
        CONSTRAINT ck_pra_status CHECK (run_status IN (N'RUNNING', N'SUCCESS', N'FAILED'))
    );

    CREATE NONCLUSTERED INDEX ix_pra_pipeline_started
        ON ctrl.pipeline_run_audit (pipeline_name, started_at_utc DESC)
        INCLUDE (run_status, watermark_end_utc, rows_extracted, rows_loaded);
END
GO

-- 3. Seed Baseline Pipeline Metadata & Watermarks (Idempotent)
MERGE ctrl.pipeline_watermark_control AS t
USING (
    VALUES
        (N'pl_customer_dimension_orchestrator', N'ratecard', N'neon_oltp', N'master_data',  N'customers',                   N'silver.silver_customers',      N'updated_at'),
        (N'pl_part_dimension_orchestrator',     N'ratecard', N'neon_oltp', N'master_data',  N'products',                    N'silver.silver_products',       N'updated_at'),
        (N'pl_ratecard_master_orchestrator',    N'ratecard', N'neon_oltp', N'billing_oltp', N'subscription_ratecard_rules', N'gold.dim_pricing_rule',        N'updated_at')
) AS s (pipeline_name, domain_name, source_system, source_schema, source_table, target_table, watermark_column)
ON t.pipeline_name = s.pipeline_name
WHEN NOT MATCHED THEN
    INSERT (pipeline_name, domain_name, source_system, source_schema, source_table, target_table, watermark_column)
    VALUES (s.pipeline_name, s.domain_name, s.source_system, s.source_schema, s.source_table, s.target_table, s.watermark_column);
GO
