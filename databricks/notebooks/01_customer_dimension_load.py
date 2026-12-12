# Databricks notebook source
# MAGIC %md
# MAGIC # 01_customer_dimension_load: Bronze -> Silver Customer Ingestion
# MAGIC
# MAGIC **Author:** Shivansh Kumar (Senior Data Engineer)  
# MAGIC **Source:** Neon PostgreSQL (`master_data.customers`) -> ADLS Gen2 Bronze (`customers`)  
# MAGIC **Target:** `${catalog_name}.silver.silver_customers`  
# MAGIC
# MAGIC ### Architecture Note (Hybrid Pattern):
# MAGIC - **PySpark (this notebook):** Handles Bronze -> Silver cleansing, deduplication, and Delta `MERGE`.
# MAGIC - **dbt (`dbt/models/gold/dim_customer.sql`):** Builds Gold `dim_customer` (with `-1 UNKNOWN` sentinel & surrogate keys).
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

bronze_path = f"abfss://bronze@{storage_account_name}.dfs.core.windows.net/customers"
tbl_silver_customers = f"{catalog_name}.silver.silver_customers"

print(f"Running Silver Customer Load | Catalog: {catalog_name} | Env: {env} | Date: {execution_date}")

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
# MAGIC ### Cell 3: Silver Layer Verification

# COMMAND ----------

display(spark.sql(f"SELECT * FROM {tbl_silver_customers} ORDER BY updated_at DESC LIMIT 20"))
