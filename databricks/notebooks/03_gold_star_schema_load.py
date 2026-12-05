# Databricks notebook source
# MAGIC %md
# MAGIC # 03_gold_star_schema_load: Conformed Dimension Lookups & Star Schema Delta MERGE
# MAGIC
# MAGIC **Author:** Shivansh Kumar (Senior Data Engineer)  
# MAGIC **Layer:** Gold (Dimensional Serving / Star Schema)  
# MAGIC **Namespace:** `${catalog_name}.gold.<table>`
# MAGIC
# MAGIC ### Overview:
# MAGIC 1. Ingests cleansed rule headers and exploded tiers from `${catalog_name}.silver`.
# MAGIC 2. Performs surrogate key lookups against Conformed Dimensions populated from Neon DB in `${catalog_name}.gold`:
# MAGIC    - `dim_customer` (`customer_id` -> `customer_key`)
# MAGIC    - `dim_part` (`part_number` -> `part_key`)
# MAGIC 3. Implements **Late-Arriving Dimension Handling**: Unmatched keys map to `-1 (UNKNOWN)`.
# MAGIC 4. Computes business validity flags (`is_current` based on `CURRENT_DATE BETWEEN date_start AND date_end`).
# MAGIC 5. Performs idempotent Delta `MERGE` into Gold OLAP tables and prunes orphaned tiers:
# MAGIC    - `${catalog_name}.gold.dim_pricing_rule` (Header dimension with surrogate keys)
# MAGIC    - `${catalog_name}.gold.dim_ratecard_tiers` (Exploded tier outrigger dimension)
# MAGIC 6. Commits ACID delta watermark to `${catalog_name}.control.pipeline_watermark_control` and ADLS checkpoints.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Cell 1: Pipeline Parameters (Widgets)

# COMMAND ----------

import json

from pyspark.sql import functions as F

try:
    dbutils.widgets.text("execution_date", "", "Execution Date (YYYY-MM-DD)")
    dbutils.widgets.text("env", "dev", "Environment (dev/qa/prod)")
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

print(f"Executing Gold Load | Catalog: {catalog_name} | Env: {env} | Date: {execution_date}")

STORAGE_ACCOUNT = "stlakehousedevsk01"
bronze_path = f"abfss://bronze@{STORAGE_ACCOUNT}.dfs.core.windows.net/subscription_ratecard_rules"
tbl_silver_rules = f"{catalog_name}.silver.silver_ratecard_rules"
tbl_silver_tiers = f"{catalog_name}.silver.silver_ratecard_tier_rules"
tbl_dim_cust = f"{catalog_name}.gold.dim_customer"
tbl_dim_part = f"{catalog_name}.gold.dim_part"
tbl_gold_pricing_rule = f"{catalog_name}.gold.dim_pricing_rule"
tbl_gold_ratecard_tiers = f"{catalog_name}.gold.dim_ratecard_tiers"
tbl_control_watermark = f"{catalog_name}.control.pipeline_watermark_control"

# COMMAND ----------

# MAGIC %md
# MAGIC ### Cell 2: Load Silver Inputs & Conformed Dimensions

# COMMAND ----------

df_silver_rules = spark.table(tbl_silver_rules)
df_silver_tiers = spark.table(tbl_silver_tiers)

df_dim_customer = spark.table(tbl_dim_cust)
df_dim_part = spark.table(tbl_dim_part)

silver_rules_count = df_silver_rules.count()
print(f"Silver Rules: {silver_rules_count} | Silver Tiers: {df_silver_tiers.count()}")
print(f"Conformed Customers: {df_dim_customer.count()} | Conformed Parts: {df_dim_part.count()}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Cell 3: Dimensional Joins & Late-Arriving Dimension Handling

# COMMAND ----------

UNKNOWN_SK = -1

# 1. Lookup Customer Surrogate Key (-1 Fallback)
df_with_cust = df_silver_rules.join(
    df_dim_customer.select("customer_id", "customer_key"),
    on="customer_id",
    how="left"
).fillna({"customer_key": UNKNOWN_SK})

# 2. Lookup Part Surrogate Key (-1 Fallback)
df_with_dims = df_with_cust.join(
    df_dim_part.select("part_number", "part_key"),
    on="part_number",
    how="left"
).fillna({"part_key": UNKNOWN_SK})

# 3. Build Gold Pricing Rule Dimension
dim_pricing_rule = df_with_dims.select(
    F.sha2(F.col("pricing_rule_id"), 256).alias("pricing_rule_key"),
    F.col("pricing_rule_id"),
    F.col("customer_key"),
    F.col("part_key"),
    F.col("subscription_id"),
    F.col("subscription_line_id"),
    F.col("date_start"),
    F.col("date_end"),
    F.when(
        (F.col("date_start") <= F.current_date()) & (F.col("date_end") >= F.current_date()),
        F.lit(True)
    ).otherwise(F.lit(False)).alias("is_current"),
    F.current_timestamp().alias("gold_created_at")
)
dim_pricing_rule.createOrReplaceTempView("vw_gold_pricing_rule_staged")

# 4. Build Gold Ratecard Tier Outrigger Dimension
dim_ratecard_tiers = df_silver_tiers.join(
    dim_pricing_rule.select("pricing_rule_id", "pricing_rule_key"),
    on="pricing_rule_id",
    how="inner"
).select(
    F.col("tier_rule_id").alias("tier_rule_key"),
    F.col("pricing_rule_key"),
    F.col("pricing_rule_id"),
    F.col("tier_number"),
    F.col("min_usage"),
    F.col("max_usage"),
    F.col("unit_price"),
    F.col("overage_price"),
    F.col("is_overage_applicable"),
    F.current_timestamp().alias("dw_inserted_at")
)
dim_ratecard_tiers.createOrReplaceTempView("vw_gold_ratecard_tiers_staged")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Cell 4: Persist Gold Star Schema Tables via Idempotent Delta MERGE & Orphan Cleanup

# COMMAND ----------

# 1. MERGE dim_pricing_rule
spark.sql(f"""
MERGE INTO {tbl_gold_pricing_rule} AS t
USING vw_gold_pricing_rule_staged AS s
ON t.pricing_rule_key = s.pricing_rule_key
WHEN MATCHED THEN
  UPDATE SET
    t.pricing_rule_id = s.pricing_rule_id,
    t.customer_key = s.customer_key,
    t.part_key = s.part_key,
    t.subscription_id = s.subscription_id,
    t.subscription_line_id = s.subscription_line_id,
    t.date_start = s.date_start,
    t.date_end = s.date_end,
    t.is_current = s.is_current,
    t.gold_created_at = s.gold_created_at
WHEN NOT MATCHED THEN
  INSERT (
    pricing_rule_key, pricing_rule_id, customer_key, part_key,
    subscription_id, subscription_line_id, date_start, date_end,
    is_current, gold_created_at
  )
  VALUES (
    s.pricing_rule_key, s.pricing_rule_id, s.customer_key, s.part_key,
    s.subscription_id, s.subscription_line_id, s.date_start, s.date_end,
    s.is_current, s.gold_created_at
  )
""")

# 2. MERGE dim_ratecard_tiers
spark.sql(f"""
MERGE INTO {tbl_gold_ratecard_tiers} AS t
USING vw_gold_ratecard_tiers_staged AS s
ON t.tier_rule_key = s.tier_rule_key
WHEN MATCHED THEN
  UPDATE SET
    t.pricing_rule_key = s.pricing_rule_key,
    t.pricing_rule_id = s.pricing_rule_id,
    t.tier_number = s.tier_number,
    t.min_usage = s.min_usage,
    t.max_usage = s.max_usage,
    t.unit_price = s.unit_price,
    t.overage_price = s.overage_price,
    t.is_overage_applicable = s.is_overage_applicable,
    t.dw_inserted_at = s.dw_inserted_at
WHEN NOT MATCHED THEN
  INSERT (
    tier_rule_key, pricing_rule_key, pricing_rule_id, tier_number,
    min_usage, max_usage, unit_price, overage_price,
    is_overage_applicable, dw_inserted_at
  )
  VALUES (
    s.tier_rule_key, s.pricing_rule_key, s.pricing_rule_id, s.tier_number,
    s.min_usage, s.max_usage, s.unit_price, s.overage_price,
    s.is_overage_applicable, s.dw_inserted_at
  )
""")

# 3. Prune orphaned tiers in Gold that no longer exist in Silver
spark.sql(f"""
DELETE FROM {tbl_gold_ratecard_tiers} AS t
WHERE NOT EXISTS (
    SELECT 1 FROM {tbl_silver_tiers} AS s
    WHERE s.tier_rule_id = t.tier_rule_key
)
""")

gold_rules_count = spark.table(tbl_gold_pricing_rule).count()
print(f"Successfully merged Gold Star Schema tables ({gold_rules_count} active pricing rules).")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Cell 5: Commit ACID Delta Watermark & Checkpoint File

# COMMAND ----------

max_watermark_row = df_silver_rules.select(F.max("updated_at")).collect()
new_watermark = max_watermark_row[0][0] if max_watermark_row and max_watermark_row[0][0] else None

if new_watermark:
    # 1. ACID Delta MERGE into Control Table (aligned with 03_control_tables.sql)
    spark.sql(f"""
    MERGE INTO {tbl_control_watermark} AS t
    USING (
        SELECT
            '{pipeline_run_id}' AS pipeline_id,
            'pl_ratecard_master_orchestrator' AS pipeline_name,
            'neon_oltp' AS source_system,
            'billing_oltp' AS source_schema,
            'subscription_ratecard_rules' AS source_table,
            '{bronze_path}' AS source_path,
            'ep-bold-wave-aoq3m6gy-pooler.c-2.ap-southeast-1.aws.neon.tech' AS source_url,
            '{tbl_gold_pricing_rule}' AS target_table,
            'updated_at' AS watermark_column,
            TIMESTAMP '{watermark_start}' AS watermark_start_date,
            TIMESTAMP '{new_watermark}' AS watermark_end_date,
            'SUCCESS' AS run_status,
            CAST({silver_rules_count} AS BIGINT) AS rows_extracted,
            CAST({gold_rules_count} AS BIGINT) AS rows_loaded,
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
    print(f"Committed ACID Watermark to {tbl_control_watermark}: {new_watermark}")

    # 2. Update Checkpoint JSON for ADF Lookup
    try:
        checkpoint_path = f"abfss://checkpoints@{STORAGE_ACCOUNT}.dfs.core.windows.net/watermarks/ratecard_watermark.json"
        checkpoint_payload = json.dumps({
            "last_watermark": str(new_watermark),
            "pipeline_name": "pl_ratecard_master_orchestrator",
            "updated_at": str(execution_date)
        })
        dbutils.fs.put(checkpoint_path, checkpoint_payload, overwrite=True)
        print(f"Updated ADF checkpoint JSON at: {checkpoint_path}")
    except Exception as e:
        print(f"Checkpoint file write note: {e}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Cell 6: Dimensional Audit Summary

# COMMAND ----------

df_audit = spark.sql(f"""
SELECT 
    COUNT(*) AS total_rules,
    SUM(CASE WHEN customer_key = -1 THEN 1 ELSE 0 END) AS unmapped_customers,
    SUM(CASE WHEN part_key = -1 THEN 1 ELSE 0 END) AS unmapped_parts,
    SUM(CASE WHEN is_current = TRUE THEN 1 ELSE 0 END) AS currently_active_rules
FROM {tbl_gold_pricing_rule}
""")
display(df_audit)
