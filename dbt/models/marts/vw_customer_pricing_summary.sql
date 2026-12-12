{{
    config(
        materialized='view'
    )
}}

-- Customer Pricing Summary View (View-on-View DAG managed automatically by dbt)
-- Aggregates active pricing rule coverage and unit rate ranges per customer & product family.

SELECT
    customer_key,
    customer_id,
    customer_name,
    country_code,
    industry_segment,
    product_family,
    COUNT(DISTINCT pricing_rule_id) AS active_pricing_rules,
    COUNT(tier_rule_key)            AS total_active_tiers,
    MIN(unit_price)                 AS min_unit_price,
    MAX(unit_price)                 AS max_unit_price,
    MAX(CASE WHEN is_overage_applicable THEN 1 ELSE 0 END) = 1 AS has_overage_rules
FROM {{ ref('vw_active_ratecards') }}
GROUP BY
    customer_key,
    customer_id,
    customer_name,
    country_code,
    industry_segment,
    product_family
