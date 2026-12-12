# Databricks notebook source
# MAGIC %md
# MAGIC # 02_silver_transform: Ratecard Struct Unnesting, Delta MERGE & Orphaned Row Handling
# MAGIC
# MAGIC **Author:** Shivansh Kumar (Senior Data Engineer)  
# MAGIC **Layer:** Silver (Curated / Metastore Catalog Tables)  
# MAGIC **Namespace:** `${catalog_name}.silver.<table>`
# MAGIC
# MAGIC ### Overview:
# MAGIC 1. Ingests raw ratecard batches landed from Neon OLTP into ADLS Gen2 Bronze container.
# MAGIC 2. Deduplicates incoming Bronze records by `pricing_rule_id` ordering by `updated_at DESC`.
# MAGIC 3. Parses serialized JSON struct strings into native Spark `ArrayType(StructType)`.
# MAGIC 4. Executes idempotent Delta `MERGE` into `${catalog_name}.silver.silver_ratecard_rules`.
# MAGIC 5. Explodes nested tiers into discrete interval records with SHA-256 surrogate keys (`tier_rule_id`), validating boundary intervals (`min_usage < max_usage`) and preserving unbounded sentinels (`999999999999.0`).
# MAGIC 6. Executes idempotent Delta `MERGE` into `${catalog_name}.silver.silver_ratecard_tier_rules` and performs **Orphaned Row Handling** to prune stale tiers removed during rule mutations or lacking a parent rule header.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Cell 1: Parameters & Schema Definitions

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    DecimalType,
    IntegerType,
    StructField,
    StructType,
)
from pyspark.sql.window import Window

try:
    dbutils.widgets.text("execution_date", "", "Execution Date")
    dbutils.widgets.text("env", "dev", "Environment")
    dbutils.widgets.text("catalog_name", "adb_ratecard_dev_001", "Unity Catalog Name")
    dbutils.widgets.text("storage_account_name", "stlakehousedevsk01", "ADLS Gen2 Storage Account")
    execution_date = dbutils.widgets.get("execution_date")
    env = dbutils.widgets.get("env")
    catalog_name = dbutils.widgets.get("catalog_name")
    storage_account_name = dbutils.widgets.get("storage_account_name") or "stlakehousedevsk01"
except Exception:
    execution_date = "2026-11-22"
    env = "dev"
    catalog_name = "adb_ratecard_dev_001"
    storage_account_name = "stlakehousedevsk01"

print(f"Running Silver Transform | Catalog: {catalog_name} | Env: {env} | Date: {execution_date}")

UNBOUNDED_TIER_MAX = 999999999999.0

TierPricingStructSchema = ArrayType(StructType([
    StructField("tier_number", IntegerType(), False),
    StructField("min_usage", DecimalType(18, 4), False),
    StructField("max_usage", DecimalType(18, 4), True),
    StructField("unit_price", DecimalType(18, 6), False),
    StructField("overage_price", DecimalType(18, 6), True),
    StructField("is_overage_applicable", BooleanType(), True)
]))

bronze_path = f"abfss://bronze@{storage_account_name}.dfs.core.windows.net/subscription_ratecard_rules"
target_silver_rules = f"{catalog_name}.silver.silver_ratecard_rules"
target_silver_tiers = f"{catalog_name}.silver.silver_ratecard_tier_rules"

# COMMAND ----------

# MAGIC %md
# MAGIC ### Cell 2: Read Raw Parquet from ADLS Gen2 Bronze & Deduplicate Headers

# COMMAND ----------

df_bronze_raw = spark.read.parquet(bronze_path)
raw_count = df_bronze_raw.count()
print(f"Successfully read from ADLS Gen2 Bronze: {raw_count} raw records.")

# Deduplicate on pricing_rule_id by latest updated_at BEFORE parsing/exploding
dedup_window = Window.partitionBy("pricing_rule_id").orderBy(F.col("updated_at").desc())

df_deduped = (
    df_bronze_raw
    .withColumn("_rn", F.row_number().over(dedup_window))
    .filter(F.col("_rn") == 1)
    .drop("_rn")
    .withColumn(
        "tier_pricing_rules_parsed",
        F.from_json(F.col("tier_pricing_rules"), TierPricingStructSchema)
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Cell 3: Stage Rule Headers & Explode Tiers with Boundary Validation

# COMMAND ----------

# 1. Clean Rule Header DataFrame (directly from deduplicated headers, without redundant explosion)
df_silver_rules_staged = df_deduped.select(
    F.col("pricing_rule_id"),
    F.col("customer_id"),
    F.col("part_number"),
    F.col("subscription_id"),
    F.col("subscription_line_id"),
    F.col("date_start").cast("date").alias("date_start"),
    F.col("date_end").cast("date").alias("date_end"),
    F.col("updated_at").cast("timestamp").alias("updated_at")
)
df_silver_rules_staged.createOrReplaceTempView("vw_silver_rules_staged")

# 2. Explode Nested Tier Structs & Enforce Domain Rules
df_silver_tiers_staged = (
    df_deduped
    .select(
        F.col("pricing_rule_id"),
        F.explode(F.col("tier_pricing_rules_parsed")).alias("tier")
    )
    .select(
        F.col("pricing_rule_id"),
        F.col("tier.tier_number").cast("int").alias("tier_number"),
        F.col("tier.min_usage").cast("decimal(18,4)").alias("min_usage"),
        F.when(F.col("tier.max_usage").isNull(), F.lit(UNBOUNDED_TIER_MAX))
         .otherwise(F.col("tier.max_usage"))
         .cast("decimal(18,4)").alias("max_usage"),
        F.col("tier.unit_price").cast("decimal(18,6)").alias("unit_price"),
        F.col("tier.overage_price").cast("decimal(18,6)").alias("overage_price"),
        F.coalesce(F.col("tier.is_overage_applicable"), F.lit(False)).alias("is_overage_applicable")
    )
    # Boundary Validation: keep only valid usage intervals
    .filter((F.col("min_usage") < F.col("max_usage")) | (F.col("max_usage") == F.lit(UNBOUNDED_TIER_MAX)))
    .select(
        F.sha2(F.concat_ws("||", F.col("pricing_rule_id"), F.col("tier_number")), 256).alias("tier_rule_id"),
        "pricing_rule_id",
        "tier_number",
        "min_usage",
        "max_usage",
        "unit_price",
        "overage_price",
        "is_overage_applicable",
        F.current_timestamp().alias("silver_processed_at")
    )
)
df_silver_tiers_staged.createOrReplaceTempView("vw_silver_tiers_staged")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Cell 4: Delta MERGE into Silver Tables & Orphaned Row Handling

# COMMAND ----------

if raw_count > 0:
    # 1. Upsert Rule Headers into silver_ratecard_rules
    spark.sql(f"""
    MERGE INTO {target_silver_rules} AS t
    USING vw_silver_rules_staged AS s
    ON t.pricing_rule_id = s.pricing_rule_id
    WHEN MATCHED AND s.updated_at >= COALESCE(t.updated_at, TIMESTAMP '1970-01-01 00:00:00') THEN
      UPDATE SET
        t.customer_id = s.customer_id,
        t.part_number = s.part_number,
        t.subscription_id = s.subscription_id,
        t.subscription_line_id = s.subscription_line_id,
        t.date_start = s.date_start,
        t.date_end = s.date_end,
        t.updated_at = s.updated_at
    WHEN NOT MATCHED THEN
      INSERT (
        pricing_rule_id, customer_id, part_number, subscription_id,
        subscription_line_id, date_start, date_end, updated_at
      )
      VALUES (
        s.pricing_rule_id, s.customer_id, s.part_number, s.subscription_id,
        s.subscription_line_id, s.date_start, s.date_end, s.updated_at
      )
    """)
    print(f"Successfully merged rule headers into: {target_silver_rules}")

    # 2. Upsert Exploded Tiers into silver_ratecard_tier_rules
    spark.sql(f"""
    MERGE INTO {target_silver_tiers} AS t
    USING vw_silver_tiers_staged AS s
    ON t.tier_rule_id = s.tier_rule_id
    WHEN MATCHED THEN
      UPDATE SET
        t.pricing_rule_id = s.pricing_rule_id,
        t.tier_number = s.tier_number,
        t.min_usage = s.min_usage,
        t.max_usage = s.max_usage,
        t.unit_price = s.unit_price,
        t.overage_price = s.overage_price,
        t.is_overage_applicable = s.is_overage_applicable,
        t.silver_processed_at = s.silver_processed_at
    WHEN NOT MATCHED THEN
      INSERT (
        tier_rule_id, pricing_rule_id, tier_number, min_usage, max_usage,
        unit_price, overage_price, is_overage_applicable, silver_processed_at
      )
      VALUES (
        s.tier_rule_id, s.pricing_rule_id, s.tier_number, s.min_usage, s.max_usage,
        s.unit_price, s.overage_price, s.is_overage_applicable, s.silver_processed_at
      )
    """)
    print(f"Successfully merged exploded tiers into: {target_silver_tiers}")

    # 3. Orphaned Row Handling:
    #    a) Prune obsolete tiers for any pricing_rule_id updated in this batch where tier count shrank
    #    b) Prune any referential orphan tiers lacking a parent pricing_rule_id in silver_ratecard_rules
    spark.sql(f"""
    DELETE FROM {target_silver_tiers} AS t
    WHERE (
        EXISTS (
            SELECT 1 FROM vw_silver_rules_staged r
            WHERE r.pricing_rule_id = t.pricing_rule_id
        )
        AND NOT EXISTS (
            SELECT 1 FROM vw_silver_tiers_staged s
            WHERE s.pricing_rule_id = t.pricing_rule_id
              AND s.tier_rule_id = t.tier_rule_id
        )
    )
    OR NOT EXISTS (
        SELECT 1 FROM {target_silver_rules} h
        WHERE h.pricing_rule_id = t.pricing_rule_id
    )
    """)
    print(f"Completed orphaned tier row cleanup on: {target_silver_tiers}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Cell 5: Silver Layer Verification

# COMMAND ----------

df_audit = spark.sql(f"""
SELECT 
    r.pricing_rule_id,
    r.customer_id,
    r.part_number,
    t.tier_number,
    t.min_usage,
    t.max_usage,
    t.unit_price,
    t.overage_price
FROM {target_silver_rules} r
JOIN {target_silver_tiers} t ON r.pricing_rule_id = t.pricing_rule_id
ORDER BY r.pricing_rule_id, t.tier_number
LIMIT 10
""")
display(df_audit)
