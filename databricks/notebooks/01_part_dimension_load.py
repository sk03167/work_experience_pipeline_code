# Databricks notebook source
# MAGIC %md
# MAGIC # 01_part_dimension_load: Bronze -> Silver Part/Product Ingestion
# MAGIC
# MAGIC **Author:** Shivansh Kumar (Senior Data Engineer)  
# MAGIC **Source:** Neon PostgreSQL (`master_data.products`) -> ADLS Gen2 Bronze (`products`)  
# MAGIC **Target:** `${catalog_name}.silver.silver_products`  
# MAGIC
# MAGIC ### Architecture Note (Hybrid Pattern):
# MAGIC - **PySpark (this notebook):** Handles Bronze -> Silver cleansing, deduplication, and Delta `MERGE`.
# MAGIC - **dbt (`dbt/models/gold/dim_part.sql`):** Builds Gold `dim_part` (with `-1 UNKNOWN` sentinel & surrogate keys).
# MAGIC - **Azure SQL (`ctrl.pipeline_watermark_control`):** Tracks watermarks and run audit status via ADF.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Cell 1: Pipeline Parameters

# COMMAND ----------

from pyspark.sql import functions as F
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

bronze_path = f"abfss://bronze@{storage_account_name}.dfs.core.windows.net/products"
tbl_silver_products = f"{catalog_name}.silver.silver_products"

print(f"Running Silver Part Load | Catalog: {catalog_name} | Env: {env} | Date: {execution_date}")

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
# MAGIC ### Cell 3: Silver Layer Verification

# COMMAND ----------

display(spark.sql(f"SELECT * FROM {tbl_silver_products} ORDER BY updated_at DESC LIMIT 20"))
