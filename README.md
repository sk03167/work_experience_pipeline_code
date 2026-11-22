# Enterprise Ratecard Lakehouse Pipeline: OLTP -> ADF -> Databricks (Medallion Star Schema)

## 1. High-Level Architecture Overview

```mermaid
flowchart TD
    subgraph OLTP_Source ["OLTP Database Tier (Neon / PostgreSQL)"]
        CustOLTP[("master_data.customers")]
        PartOLTP[("master_data.products")]
        RateOLTP[("billing_oltp.subscription_ratecard_rules\n(Nested Struct Tiers)")]
    end

    subgraph Azure_Network ["Microsoft Azure Data Platform"]
        ADF_Cust["ADF: pl_customer_dimension_orchestrator\n(PostgreSqlV2 Copy & Orchestration)"]
        ADF_Part["ADF: pl_part_dimension_orchestrator\n(PostgreSqlV2 Copy & Orchestration)"]
        ADF_Rate["ADF: pl_ratecard_master_orchestrator\n(PostgreSqlV2 Copy & Orchestration)"]

        ADLS_Bronze[("ADLS Gen2 Bronze\n(customers, products,\nsubscription_ratecard_rules)")]
        ADLS_Silver[("Unity Catalog Silver\n(silver_customers, silver_products,\nsilver_ratecard_rules, silver_ratecard_tier_rules)")]
        ADLS_Gold[("Unity Catalog Gold\n(dim_customer, dim_part,\ndim_pricing_rule, dim_ratecard_tiers)")]

        CustOLTP --> ADF_Cust --> ADLS_Bronze
        PartOLTP --> ADF_Part --> ADLS_Bronze
        RateOLTP --> ADF_Rate --> ADLS_Bronze

        ADLS_Bronze -->|"Delta MERGE & Orphan Cleanup"| ADLS_Silver
        ADLS_Silver -->|"Conformed SK Lookups & Star Schema MERGE"| ADLS_Gold
    end
```

## 2. Key Architectural Components

### A. 100% Neon PostgreSQL Sourced (Zero Mock Data in Notebooks)
* **Customer Dimension Pipeline (`pl_customer_dimension_orchestrator`)**: Incrementally extracts `master_data.customers` from Neon DB via the ADF `PostgreSqlV2` connector into Bronze (`customers`), merges into `${catalog}.silver.silver_customers`, and builds `${catalog}.gold.dim_customer` with deterministic surrogate keys (`1001+`) and `-1 (UNKNOWN)` sentinel handling.
* **Part / Product Dimension Pipeline (`pl_part_dimension_orchestrator`)**: Incrementally extracts `master_data.products` from Neon DB via the ADF `PostgreSqlV2` connector into Bronze (`products`), merges into `${catalog}.silver.silver_products`, and builds `${catalog}.gold.dim_part` with deterministic surrogate keys (`2001+`) and `-1 (UNKNOWN)` sentinel handling.
* **Ratecard Master Pipeline (`pl_ratecard_master_orchestrator`)**: Incrementally extracts `billing_oltp.subscription_ratecard_rules` with `to_json(tier_pricing_rules)` serialization into Bronze (`subscription_ratecard_rules`), executes Silver tier explosion & orphan cleanup, and performs Gold Star Schema lookups against `dim_customer` and `dim_part`.

### B. Silver Delta MERGE & Orphaned Row Handling
* **Problem**: When an existing ratecard rule in OLTP is mutated and its number of pricing tiers decreases (e.g., from 4 tiers to 2 tiers), a standard upsert on `tier_rule_id` (`SHA-256(pricing_rule_id || tier_number)`) updates tiers 1 and 2 but leaves old tiers 3 and 4 behind as orphaned rows.
* **Solution**: `02_silver_transform.py` deduplicates incoming Bronze records by `pricing_rule_id` (`ORDER BY updated_at DESC`), performs idempotent `MERGE INTO` on `silver_ratecard_rules` and `silver_ratecard_tier_rules`, and runs an explicit orphan cleanup `DELETE` removing any tier belonging to an updated rule that is no longer present in the incoming exploded tier set, as well as any referential orphans lacking a parent rule header.

### C. Latest ADF V2 Connectors & Parameterized Watermarks
* **PostgreSQL V2**: Uses `PostgreSqlV2` (`version: "2.0"`), `PostgreSqlV2Table`, and `PostgreSqlV2Source` across all linked services, datasets, and Copy activities.
* **Parameterized Checkpoint Dataset**: A single parameterized dataset (`ds_adls_checkpoint_watermark` with `p_watermark_file`) manages independent watermarks (`customer_watermark.json`, `part_watermark.json`, `ratecard_watermark.json`) synchronized with `${catalog}.control.pipeline_watermark_control`.
