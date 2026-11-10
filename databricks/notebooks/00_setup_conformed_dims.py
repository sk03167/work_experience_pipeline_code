# Databricks notebook source
# MAGIC %md
# MAGIC # 00_setup_conformed_dims: Seed Conformed Dimensions in Databricks Catalog
# MAGIC
# MAGIC **Author:** Shivansh Kumar (Senior Data Engineer)  
# MAGIC **Layer:** Gold (Dimensional Serving / Catalog Tables)  
# MAGIC **Target:** `${catalog_name}.gold.dim_customer`, `${catalog_name}.gold.dim_part`
# MAGIC
# MAGIC Seeds the enterprise conformed dimension tables created by `catalog_objects/tables/02_gold_tables.sql`:
# MAGIC - `dim_customer` (`customer_key` [SK], `customer_id` [BK], customer_name, customer_tier, billing_currency)
# MAGIC - `dim_part` (`part_key` [SK], `part_number` [BK], product_name, uom, service_category)
# MAGIC
# MAGIC Uses idempotent Delta MERGE statements to populate or update reference dimension records without dropping table DDL or metadata.

# COMMAND ----------

try:
    dbutils.widgets.text("catalog_name", "adb_ratecard_dev_001", "Unity Catalog Name")
    catalog_name = dbutils.widgets.get("catalog_name")
except Exception:
    catalog_name = "adb_ratecard_dev_001"

print(f"Seeding Conformed Dimensions into Catalog: {catalog_name}.gold")

target_dim_cust = f"{catalog_name}.gold.dim_customer"
target_dim_part = f"{catalog_name}.gold.dim_part"

# COMMAND ----------

# MAGIC %md
# MAGIC ### 1. Seed `dim_customer` (Idempotent Delta Merge)

# COMMAND ----------

customers_data = [
    (1001, "CUST_1001", "Acme Global Financials", "Banking & Capital Markets", "USD"),
    (1002, "CUST_1002", "Nova Health Therapeutics", "Healthcare & Life Sciences", "USD"),
    (1003, "CUST_1003", "Apex Logistics Worldwide", "Transportation & Logistics", "EUR"),
    (1004, "CUST_1004", "Kyoto Telecom Network", "Telecommunications", "JPY"),
    (1005, "CUST_1005", "Nordic Retail Group", "Retail & Consumer Goods", "EUR"),
    (1006, "CUST_1006", "Horizon Autonomous Systems", "Automotive & AI", "GBP"),
    (1007, "CUST_1007", "Solaria Energy Grid", "Energy & Utilities", "EUR"),
    (1008, "CUST_1008", "Vanguard Media Streaming", "Media & Entertainment", "USD"),
    (-1, "UNKNOWN", "Unknown / Late Arriving Customer", "Unassigned", "USD"),
]

cust_columns = ["customer_key", "customer_id", "customer_name", "customer_tier", "billing_currency"]
df_cust = spark.createDataFrame(customers_data, cust_columns)
df_cust.createOrReplaceTempView("vw_seed_customers")

spark.sql(f"""
MERGE INTO {target_dim_cust} t
USING vw_seed_customers s
ON t.customer_key = s.customer_key
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
""")
print(f"Successfully seeded/merged records into: {target_dim_cust}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2. Seed `dim_part` (Idempotent Delta Merge)

# COMMAND ----------

parts_data = [
    (2001, "B91128", "OCI Compute Standard E4", "OCPU-Hour", "Cloud Compute"),
    (2002, "B91129", "OCI Compute DenseIO E4", "OCPU-Hour", "Cloud Compute"),
    (2003, "B88317", "OCI Autonomous Data Warehouse", "ECPU-Hour", "Cloud Database"),
    (2004, "B88318", "OCI Autonomous Transaction Processing", "ECPU-Hour", "Cloud Database"),
    (2005, "B91961", "OCI Block Volume Storage", "GB-Month", "Cloud Storage"),
    (2006, "B91962", "OCI Object Storage Standard", "GB-Month", "Cloud Storage"),
    (2007, "B93120", "OCI Streaming Service", "Gigabytes-In-Out", "Cloud Integration"),
    (2008, "B95011", "OCI Web Application Firewall", "Requests-Million", "Cloud Security"),
    (-1, "UNKNOWN", "Unknown / Late Arriving Part", "Units", "Unassigned"),
]

parts_columns = ["part_key", "part_number", "product_name", "uom", "service_category"]
df_parts = spark.createDataFrame(parts_data, parts_columns)
df_parts.createOrReplaceTempView("vw_seed_parts")

spark.sql(f"""
MERGE INTO {target_dim_part} t
USING vw_seed_parts s
ON t.part_key = s.part_key
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
""")
print(f"Successfully seeded/merged records into: {target_dim_part}")

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Verification Queries
# MAGIC SELECT * FROM ${catalog_name}.gold.dim_customer ORDER BY customer_key;
# MAGIC SELECT * FROM ${catalog_name}.gold.dim_part ORDER BY part_key;
