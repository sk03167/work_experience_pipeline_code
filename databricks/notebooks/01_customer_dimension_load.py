# Databricks notebook source
# MAGIC %md
# MAGIC # 01_customer_dimension_load: Bronze -> Silver -> Gold Conformed Customer Dimension
# MAGIC
# MAGIC **Author:** Shivansh Kumar (Senior Data Engineer)  
# MAGIC **Source:** Neon PostgreSQL (`master_data.customers`) -> ADLS Gen2 Bronze (`customers`)  
# MAGIC **Targets:**  
# MAGIC - `${catalog_name}.silver.silver_customers`  
# MAGIC - `${catalog_name}.gold.dim_customer`  
# MAGIC
# MAGIC ### Overview:
# MAGIC 1. Reads raw customer records extracted from Neon PostgreSQL (`master_data.customers`) into ADLS Gen2 Bronze.
# MAGIC 2. Deduplicates by `customer_id` keeping the latest record by `updated_at`.
# MAGIC 3. Merges cleansed customer records into `${catalog_name}.silver.silver_customers`.
# MAGIC 4. Ensures the `-1 (UNKNOWN)` late-arriving dimension sentinel row exists in `${catalog_name}.gold.dim_customer`.
# MAGIC 5. Assigns deterministic integer surrogate keys (`customer_key` starting at `1001`, preserving existing keys) and merges into `${catalog_name}.gold.dim_customer`.
# MAGIC 6. Commits ACID watermark to `${catalog_name}.control.pipeline_watermark_control` and ADLS checkpoint JSON.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Cell 1: Pipeline Parameters

# COMMAND ----------

import json

from pyspark.sql import functions as F
from pyspark.sql.window import Window

try:
    dbutils.widgets.text("execution_date", "", "Execution Date")
    dbutils.widgets.text("env", "dev", "Environment")
    dbutils.widgets.text("catalog_name", "adb_ratecard_dev_001", "Unity Catalog Name")
    dbutils.widgets.text("pipeline_run_id", "-1", "ADF Pipeline Run ID")
    dbutils.widgets.text("watermark_start", "1970-01-01 00:00:00", "Watermark Start Timestamp")

    execution_date = dbutils.widgets.get("execution_date")
    env = dbutils.widgets.get("env")
    catalog_name = dbutils.widgets.get("catalog_name")
    pipeline_run_id = dbutils.widgets.get("pipeline_run_id") or "-1"
    watermark_start = dbutils.widgets.get("watermark_start") or "1970-01-01 00:00:00"
except Exception:
    execution_date = "2026-11-22"
    env = "dev"
    catalog_name = "adb_ratecard_dev_001"
    pipeline_run_id = "-1"
    watermark_start = "1970-01-01 00:00:00"

STORAGE_ACCOUNT = "stlakehousedevsk01"
bronze_path = f"abfss://bronze@{STORAGE_ACCOUNT}.dfs.core.windows.net/customers"
tbl_silver_customers = f"{catalog_name}.silver.silver_customers"
tbl_gold_dim_customer = f"{catalog_name}.gold.dim_customer"
tbl_control_watermark = f"{catalog_name}.control.pipeline_watermark_control"

print(f"Running Customer Dimension ETL | Catalog: {catalog_name} | Env: {env} | RunId: {pipeline_run_id}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Cell 2: Read Bronze Parquet & Deduplicate for Silver Merge

# COMMAND ----------

df_bronze_raw = spark.read.parquet(bronze_path)
rows_extracted = df_bronze_raw.count()
print(f"Extracted {rows_extracted} raw customer rows from Bronze: {bronze_path}")

if rows_extracted > 0:
    dedup_window = Window.partitionBy("customer_id").orderBy(
        F.coalesce(F.col("updated_at"), F.col("created_at")).desc()
    )

    df_silver_staged = (
        df_bronze_raw
        .withColumn("updated_at", F.coalesce(F.col("updated_at"), F.col("created_at"), F.current_timestamp()))
        .withColumn("_rn", F.row_number().over(dedup_window))
        .filter(F.col("_rn") == 1)
        .select(
            F.trim(F.col("customer_id")).alias("customer_id"),
            F.trim(F.col("customer_name")).alias("customer_name"),
            F.upper(F.trim(F.col("country_code"))).alias("country_code"),
            F.trim(F.col("industry_segment")).alias("industry_segment"),
            F.col("created_at").cast("timestamp").alias("created_at"),
            F.col("updated_at").cast("timestamp").alias("updated_at"),
            F.current_timestamp().alias("silver_processed_at")
        )
    )

    df_silver_staged.createOrReplaceTempView("vw_silver_customers_staged")

    spark.sql(f"""
    MERGE INTO {tbl_silver_customers} AS t
    USING vw_silver_customers_staged AS s
    ON t.customer_id = s.customer_id
    WHEN MATCHED AND s.updated_at >= COALESCE(t.updated_at, TIMESTAMP '1970-01-01 00:00:00') THEN
      UPDATE SET
        t.customer_name = s.customer_name,
        t.country_code = s.country_code,
        t.industry_segment = s.industry_segment,
        t.created_at = COALESCE(t.created_at, s.created_at),
        t.updated_at = s.updated_at,
        t.silver_processed_at = s.silver_processed_at
    WHEN NOT MATCHED THEN
      INSERT (
        customer_id, customer_name, country_code, industry_segment,
        created_at, updated_at, silver_processed_at
      )
      VALUES (
        s.customer_id, s.customer_name, s.country_code, s.industry_segment,
        s.created_at, s.updated_at, s.silver_processed_at
      )
    """)
    print(f"Successfully merged customer batch into Silver: {tbl_silver_customers}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Cell 3: Ensure `-1 (UNKNOWN)` Sentinel & Merge Silver -> Gold `dim_customer`

# COMMAND ----------

# 1. Ensure -1 UNKNOWN member exists in Gold dim_customer
spark.sql(f"""
MERGE INTO {tbl_gold_dim_customer} AS t
USING (
    SELECT
        -1 AS customer_key,
        'UNKNOWN' AS customer_id,
        'Unknown / Late Arriving Customer' AS customer_name,
        'UNK' AS country_code,
        'Unassigned' AS industry_segment,
        current_timestamp() AS gold_updated_at
) AS s
ON t.customer_id = s.customer_id
WHEN MATCHED THEN
  UPDATE SET
    t.customer_key = s.customer_key,
    t.customer_name = s.customer_name,
    t.country_code = s.country_code,
    t.industry_segment = s.industry_segment,
    t.gold_updated_at = s.gold_updated_at
WHEN NOT MATCHED THEN
  INSERT (customer_key, customer_id, customer_name, country_code, industry_segment, gold_updated_at)
  VALUES (s.customer_key, s.customer_id, s.customer_name, s.country_code, s.industry_segment, s.gold_updated_at)
""")

# 2. Assign deterministic surrogate keys (preserving existing keys, new keys start after max(customer_key, 1000))
spark.sql(f"""
CREATE OR REPLACE TEMP VIEW vw_gold_dim_customer_staged AS
WITH max_sk AS (
    SELECT COALESCE(MAX(CASE WHEN customer_key > 0 THEN customer_key END), 1000) AS base_key
    FROM {tbl_gold_dim_customer}
),
joined AS (
    SELECT
        s.customer_id,
        s.customer_name,
        s.country_code,
        s.industry_segment,
        g.customer_key AS existing_key
    FROM {tbl_silver_customers} s
    LEFT JOIN {tbl_gold_dim_customer} g
      ON s.customer_id = g.customer_id
)
SELECT
    COALESCE(
        existing_key,
        CAST((SELECT base_key FROM max_sk) + ROW_NUMBER() OVER (PARTITION BY CASE WHEN existing_key IS NULL THEN 0 ELSE 1 END ORDER BY customer_id) AS INT)
    ) AS customer_key,
    customer_id,
    customer_name,
    country_code,
    industry_segment,
    current_timestamp() AS gold_updated_at
FROM joined
""")

spark.sql(f"""
MERGE INTO {tbl_gold_dim_customer} AS t
USING vw_gold_dim_customer_staged AS s
ON t.customer_id = s.customer_id
WHEN MATCHED THEN
  UPDATE SET
    t.customer_name = s.customer_name,
    t.country_code = s.country_code,
    t.industry_segment = s.industry_segment,
    t.gold_updated_at = s.gold_updated_at
WHEN NOT MATCHED THEN
  INSERT (customer_key, customer_id, customer_name, country_code, industry_segment, gold_updated_at)
  VALUES (s.customer_key, s.customer_id, s.customer_name, s.country_code, s.industry_segment, s.gold_updated_at)
""")

rows_loaded = spark.table(tbl_gold_dim_customer).count()
print(f"Successfully merged {tbl_gold_dim_customer} (Total dimension rows: {rows_loaded})")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Cell 4: Commit ACID Watermark & Checkpoint File

# COMMAND ----------

max_wm_row = spark.table(tbl_silver_customers).select(F.max("updated_at")).collect()
new_watermark = max_wm_row[0][0] if max_wm_row and max_wm_row[0][0] else None

if new_watermark:
    spark.sql(f"""
    MERGE INTO {tbl_control_watermark} AS t
    USING (
        SELECT
            '{pipeline_run_id}' AS pipeline_id,
            'pl_customer_dimension_orchestrator' AS pipeline_name,
            'neon_oltp' AS source_system,
            'master_data' AS source_schema,
            'customers' AS source_table,
            '{bronze_path}' AS source_path,
            'ep-bold-wave-aoq3m6gy-pooler.c-2.ap-southeast-1.aws.neon.tech' AS source_url,
            '{tbl_gold_dim_customer}' AS target_table,
            'updated_at' AS watermark_column,
            TIMESTAMP '{watermark_start}' AS watermark_start_date,
            TIMESTAMP '{new_watermark}' AS watermark_end_date,
            'SUCCESS' AS run_status,
            CAST({rows_extracted} AS BIGINT) AS rows_extracted,
            CAST({rows_loaded} AS BIGINT) AS rows_loaded,
            CAST(NULL AS STRING) AS error_message,
            current_timestamp() AS inserted_at,
            current_timestamp() AS updated_at
    ) AS s
    ON t.pipeline_name = s.pipeline_name AND t.target_table = s.target_table
    WHEN MATCHED THEN
      UPDATE SET
        t.pipeline_id = s.pipeline_id,
        t.watermark_start_date = s.watermark_start_date,
        t.watermark_end_date = s.watermark_end_date,
        t.run_status = s.run_status,
        t.rows_extracted = s.rows_extracted,
        t.rows_loaded = s.rows_loaded,
        t.error_message = s.error_message,
        t.updated_at = s.updated_at
    WHEN NOT MATCHED THEN
      INSERT (
        pipeline_id, pipeline_name, source_system, source_schema, source_table,
        source_path, source_url, target_table, watermark_column,
        watermark_start_date, watermark_end_date, run_status,
        rows_extracted, rows_loaded, error_message, inserted_at, updated_at
      )
      VALUES (
        s.pipeline_id, s.pipeline_name, s.source_system, s.source_schema, s.source_table,
        s.source_path, s.source_url, s.target_table, s.watermark_column,
        s.watermark_start_date, s.watermark_end_date, s.run_status,
        s.rows_extracted, s.rows_loaded, s.error_message, s.inserted_at, s.updated_at
      )
    """)

    checkpoint_path = f"abfss://checkpoints@{STORAGE_ACCOUNT}.dfs.core.windows.net/watermarks/customer_watermark.json"
    checkpoint_payload = json.dumps({
        "last_watermark": str(new_watermark),
        "pipeline_name": "pl_customer_dimension_orchestrator",
        "updated_at": str(execution_date)
    })
    dbutils.fs.put(checkpoint_path, checkpoint_payload, overwrite=True)
    print(f"Updated customer watermark checkpoint JSON: {new_watermark}")

display(spark.sql(f"SELECT * FROM {tbl_gold_dim_customer} ORDER BY customer_key LIMIT 20"))
