-- ==============================================================================
-- Azure SQL Control Database Stored Procedures & Monitoring View
-- Engine: Azure SQL Database (T-SQL)
-- Called natively by ADF Lookup / Stored Procedure activities with ACID guarantees
-- ==============================================================================

-- 1. Start Pipeline Run: Atomically logs RUNNING audit row & returns sliding watermark window
CREATE OR ALTER PROCEDURE ctrl.sp_start_pipeline_run
    @pipeline_name      NVARCHAR(128),
    @adf_run_id         NVARCHAR(128),
    @window_end_utc     DATETIME2(6) = NULL
AS
BEGIN
    SET NOCOUNT ON;
    SET XACT_ABORT ON;

    DECLARE @wm_start DATETIME2(6);
    DECLARE @wm_end   DATETIME2(6) = COALESCE(@window_end_utc, SYSUTCDATETIME());
    DECLARE @audit_id BIGINT;

    BEGIN TRANSACTION;

    SELECT @wm_start = last_watermark_utc
    FROM ctrl.pipeline_watermark_control WITH (UPDLOCK, ROWLOCK)
    WHERE pipeline_name = @pipeline_name
      AND is_active = 1;

    IF @wm_start IS NULL
    BEGIN
        ROLLBACK TRANSACTION;
        THROW 50001, 'Pipeline not found or inactive in ctrl.pipeline_watermark_control.', 1;
    END

    INSERT INTO ctrl.pipeline_run_audit (
        pipeline_name,
        adf_run_id,
        watermark_start_utc,
        watermark_end_utc,
        run_status,
        started_at_utc
    )
    VALUES (
        @pipeline_name,
        @adf_run_id,
        @wm_start,
        @wm_end,
        N'RUNNING',
        SYSUTCDATETIME()
    );

    SET @audit_id = SCOPE_IDENTITY();

    UPDATE ctrl.pipeline_watermark_control
    SET last_run_status = N'RUNNING',
        last_audit_id   = @audit_id,
        updated_at_utc  = SYSUTCDATETIME()
    WHERE pipeline_name = @pipeline_name;

    COMMIT TRANSACTION;

    -- Single-row result set consumed directly by ADF Lookup activity
    SELECT
        @audit_id AS audit_id,
        CONVERT(VARCHAR(26), @wm_start, 121) AS watermark_start_utc,
        CONVERT(VARCHAR(26), @wm_end,   121) AS watermark_end_utc;
END
GO

-- 2. Complete Pipeline Run: Marks audit row SUCCESS & commits high-watermark atomically
CREATE OR ALTER PROCEDURE ctrl.sp_complete_pipeline_run
    @audit_id           BIGINT,
    @pipeline_name      NVARCHAR(128),
    @watermark_end_utc  DATETIME2(6),
    @rows_extracted     BIGINT        = NULL,
    @rows_loaded        BIGINT        = NULL,
    @databricks_run_id  NVARCHAR(128) = NULL
AS
BEGIN
    SET NOCOUNT ON;
    SET XACT_ABORT ON;

    BEGIN TRANSACTION;

    UPDATE ctrl.pipeline_run_audit
    SET run_status        = N'SUCCESS',
        rows_extracted    = @rows_extracted,
        rows_loaded       = COALESCE(@rows_loaded, @rows_extracted),
        databricks_run_id = @databricks_run_id,
        error_message     = NULL,
        completed_at_utc  = SYSUTCDATETIME()
    WHERE audit_id = @audit_id
      AND pipeline_name = @pipeline_name;

    UPDATE ctrl.pipeline_watermark_control
    SET last_watermark_utc = CASE
                                WHEN @watermark_end_utc > last_watermark_utc THEN @watermark_end_utc
                                ELSE last_watermark_utc
                             END,
        last_run_status    = N'SUCCESS',
        last_audit_id      = @audit_id,
        updated_at_utc     = SYSUTCDATETIME()
    WHERE pipeline_name = @pipeline_name;

    COMMIT TRANSACTION;
END
GO

-- 3. Fail Pipeline Run: Marks audit row FAILED without advancing watermark (safe retry)
CREATE OR ALTER PROCEDURE ctrl.sp_fail_pipeline_run
    @audit_id           BIGINT,
    @pipeline_name      NVARCHAR(128),
    @error_message      NVARCHAR(MAX) = NULL,
    @databricks_run_id  NVARCHAR(128) = NULL
AS
BEGIN
    SET NOCOUNT ON;
    SET XACT_ABORT ON;

    BEGIN TRANSACTION;

    UPDATE ctrl.pipeline_run_audit
    SET run_status        = N'FAILED',
        databricks_run_id = COALESCE(@databricks_run_id, databricks_run_id),
        error_message     = LEFT(COALESCE(@error_message, N'Pipeline failed without error details'), 4000),
        completed_at_utc  = SYSUTCDATETIME()
    WHERE audit_id = @audit_id
      AND pipeline_name = @pipeline_name;

    UPDATE ctrl.pipeline_watermark_control
    SET last_run_status = N'FAILED',
        last_audit_id   = @audit_id,
        updated_at_utc  = SYSUTCDATETIME()
    WHERE pipeline_name = @pipeline_name;

    COMMIT TRANSACTION;
END
GO

-- 4. Operational Health Monitoring View (for Power BI / Alerts / Logic Apps)
CREATE OR ALTER VIEW ctrl.vw_pipeline_health AS
SELECT
    w.pipeline_name,
    w.domain_name,
    w.source_system,
    w.source_schema + N'.' + w.source_table AS source_object,
    w.target_table,
    w.last_watermark_utc,
    w.last_run_status,
    w.is_active,
    a.audit_id            AS last_audit_id,
    a.adf_run_id          AS last_adf_run_id,
    a.databricks_run_id   AS last_databricks_run_id,
    a.rows_extracted      AS last_rows_extracted,
    a.rows_loaded         AS last_rows_loaded,
    a.started_at_utc      AS last_started_at_utc,
    a.completed_at_utc    AS last_completed_at_utc,
    DATEDIFF(SECOND, a.started_at_utc, COALESCE(a.completed_at_utc, SYSUTCDATETIME())) AS last_duration_seconds,
    a.error_message       AS last_error_message
FROM ctrl.pipeline_watermark_control AS w
LEFT JOIN ctrl.pipeline_run_audit AS a
    ON w.last_audit_id = a.audit_id;
GO
