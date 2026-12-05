# Databricks notebook source
# MAGIC %md
# MAGIC # 01_part_dimension_load: Bronze -> Silver -> Gold Conformed Part/Product Dimension
# MAGIC
# MAGIC **Author:** Shivansh Kumar (Senior Data Engineer)  
# MAGIC **Source:** Neon PostgreSQL (`master_data.products`) -> ADLS Gen2 Bronze (`products`)  
# MAGIC **Targets:**  
# MAGIC - `${catalog_name}.silver.silver_products`  
# MAGIC - `${catalog_name}.gold.dim_part`  
# MAGIC
# MAGIC ### Overview:
# MAGIC 1. Reads raw product/part records extracted from Neon PostgreSQL (`master_data.products`) into ADLS Gen2 Bronze.
# MAGIC 2. Deduplicates by `part_number` keeping the latest record by `updated_at`.
# MAGIC 3. Merges cleansed product records into `${catalog_name}.silver.silver_products`.
# MAGIC 4. Ensures the `-1 (UNKNOWN)` late-arriving dimension sentinel row exists in `${catalog_name}.gold.dim_part`.
# MAGIC 5. Assigns deterministic integer surrogate keys (`part_key` starting at `2001`, preserving existing keys) and merges into `${catalog_name}.gold.dim_part`.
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
bronze_path = f"abfss://bronze@{STORAGE_ACCOUNT}.dfs.core.windows.net/products"
tbl_silver_products = f"{catalog_name}.silver.silver_products"
tbl_gold_dim_part = f"{catalog_name}.gold.dim_part"
tbl_control_watermark = f"{catalog_name}.control.pipeline_watermark_control"

print(f"Running Part Dimension ETL | Catalog: {catalog_name} | Env: {env} | RunId: {pipeline_run_id}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Cell 2: Read Bronze Parquet & Deduplicate for Silver Merge

# COMMAND ----------

df_bronze_raw = spark.read.parquet(bronze_path)
rows_extracted = df_bronze_raw.count()
print(f"Extracted {rows_extracted} raw product/part rows from Bronze: {bronze_path}")

if rows_extracted > 0:
    dedup_window = Window.partitionBy("part_number").orderBy(
        F.coalesce(F.col("updated_at"), F.col("created_at")).desc()
    )

    df_silver_staged = (
        df_bronze_raw
        .withColumn("updated_at", F.coalesce(F.col("updated_at"), F.col("created_at"), F.current_timestamp()))
        .withColumn("_rn", F.row_number().over(dedup_window))
        .filter(F.col("_rn") == 1)
        .select(
            F.trim(F.col("part_number")).alias("part_number"),
            F.trim(F.col("product_name")).alias("product_name"),
            F.trim(F.col("product_family")).alias("product_family"),
            F.trim(F.col("unit_of_measure")).alias("unit_of_measure"),
            F.coalesce(F.col("is_active").cast("boolean"), F.lit(True)).alias("is_active"),
            F.col("created_at").cast("timestamp").alias("created_at"),
            F.col("updated_at").cast("timestamp").alias("updated_at"),
            F.current_timestamp().alias("silver_processed_at")
        )
    )

    df_silver_staged.createOrReplaceTempView("vw_silver_products_staged")

    spark.sql(f"""
    MERGE INTO {tbl_silver_products} AS t
    USING vw_silver_products_staged AS s
    ON t.part_number = s.part_number
    WHEN MATCHED AND s.updated_at >= COALESCE(t.updated_at, TIMESTAMP '1970-01-01 00:00:00') THEN
      UPDATE SET
        t.product_name = s.product_name,
        t.product_family = s.product_family,
        t.unit_of_measure = s.unit_of_measure,
        t.is_active = s.is_active,
        t.created_at = COALESCE(t.created_at, s.created_at),
        t.updated_at = s.updated_at,
        t.silver_processed_at = s.silver_processed_at
    WHEN NOT MATCHED THEN
      INSERT (
        part_number, product_name, product_family, unit_of_measure,
        is_active, created_at, updated_at, silver_processed_at
      )
      VALUES (
        s.part_number, s.product_name, s.product_family, s.unit_of_measure,
        s.is_active, s.created_at, s.updated_at, s.silver_processed_at
      )
    """)
    print(f"Successfully merged product/part batch into Silver: {tbl_silver_products}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Cell 3: Ensure `-1 (UNKNOWN)` Sentinel & Merge Silver -> Gold `dim_part`

# COMMAND ----------

# 1. Ensure -1 UNKNOWN member exists in Gold dim_part
spark.sql(f"""
MERGE INTO {tbl_gold_dim_part} AS t
USING (
    SELECT
        -1 AS part_key,
        'UNKNOWN' AS part_number,
        'Unknown / Late Arriving Part' AS product_name,
        'Unassigned' AS product_family,
        'Units' AS unit_of_measure,
        FALSE AS is_active,
        current_timestamp() AS gold_updated_at
) AS s
ON t.part_number = s.part_number
WHEN MATCHED THEN
  UPDATE SET
    t.part_key = s.part_key,
    t.product_name = s.product_name,
    t.product_family = s.product_family,
    t.unit_of_measure = s.unit_of_measure,
    t.is_active = s.is_active,
    t.gold_updated_at = s.gold_updated_at
WHEN NOT MATCHED THEN
  INSERT (part_key, part_number, product_name, product_family, unit_of_measure, is_active, gold_updated_at)
  VALUES (s.part_key, s.part_number, s.product_name, s.product_family, s.unit_of_measure, s.is_active, s.gold_updated_at)
""")

# 2. Assign deterministic surrogate keys (preserving existing keys, new keys start after max(part_key, 2000))
spark.sql(f"""
CREATE OR REPLACE TEMP VIEW vw_gold_dim_part_staged AS
WITH max_sk AS (
    SELECT COALESCE(MAX(CASE WHEN part_key > 0 THEN part_key END), 2000) AS base_key
    FROM {tbl_gold_dim_part}
),
joined AS (
    SELECT
        s.part_number,
        s.product_name,
        s.product_family,
        s.unit_of_measure,
        s.is_active,
        g.part_key AS existing_key
    FROM {tbl_silver_products} s
    LEFT JOIN {tbl_gold_dim_part} g
      ON s.part_number = g.part_number
)
SELECT
    COALESCE(
        existing_key,
        CAST((SELECT base_key FROM max_sk) + ROW_NUMBER() OVER (PARTITION BY CASE WHEN existing_key IS NULL THEN 0 ELSE 1 END ORDER BY part_number) AS INT)
    ) AS part_key,
    part_number,
    product_name,
    product_family,
    unit_of_measure,
    is_active,
    current_timestamp() AS gold_updated_at
FROM joined
""")

spark.sql(f"""
MERGE INTO {tbl_gold_dim_part} AS t
USING vw_gold_dim_part_staged AS s
ON t.part_number = s.part_number
WHEN MATCHED THEN
  UPDATE SET
    t.product_name = s.product_name,
    t.product_family = s.product_family,
    t.unit_of_measure = s.unit_of_measure,
    t.is_active = s.is_active,
    t.gold_updated_at = s.gold_updated_at
WHEN NOT MATCHED THEN
  INSERT (part_key, part_number, product_name, product_family, unit_of_measure, is_active, gold_updated_at)
  VALUES (s.part_key, s.part_number, s.product_name, s.product_family, s.unit_of_measure, s.is_active, s.gold_updated_at)
""")

rows_loaded = spark.table(tbl_gold_dim_part).count()
print(f"Successfully merged {tbl_gold_dim_part} (Total dimension rows: {rows_loaded})")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Cell 4: Commit ACID Watermark & Checkpoint File

# COMMAND ----------

max_wm_row = spark.table(tbl_silver_products).select(F.max("updated_at")).collect()
new_watermark = max_wm_row[0][0] if max_wm_row and max_wm_row[0][0] else None

if new_watermark:
    spark.sql(f"""
    MERGE INTO {tbl_control_watermark} AS t
    USING (
        SELECT
            '{pipeline_run_id}' AS pipeline_id,
            'pl_part_dimension_orchestrator' AS pipeline_name,
            'neon_oltp' AS source_system,
            'master_data' AS source_schema,
            'products' AS source_table,
            '{bronze_path}' AS source_path,
            'ep-bold-wave-aoq3m6gy-pooler.c-2.ap-southeast-1.aws.neon.tech' AS source_url,
            '{tbl_gold_dim_part}' AS target_table,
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

    checkpoint_path = f"abfss://checkpoints@{STORAGE_ACCOUNT}.dfs.core.windows.net/watermarks/part_watermark.json"
    checkpoint_payload = json.dumps({
        "last_watermark": str(new_watermark),
        "pipeline_name": "pl_part_dimension_orchestrator",
        "updated_at": str(execution_date)
    })
    dbutils.fs.put(checkpoint_path, checkpoint_payload, overwrite=True)
    print(f"Updated part watermark checkpoint JSON: {new_watermark}")

display(spark.sql(f"SELECT * FROM {tbl_gold_dim_part} ORDER BY part_key LIMIT 20"))
