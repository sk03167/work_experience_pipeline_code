{{
    config(
        materialized='view'
    )
}}

-- Active Ratecards Serving View
-- Denormalized star-schema view of currently effective pricing rules and exploded tiers for BI / Billing rating.

SELECT
    r.pricing_rule_key,
    r.pricing_rule_id,
    r.subscription_id,
    r.subscription_line_id,
    c.customer_key,
    c.customer_id,
    c.customer_name,
    c.country_code,
    c.industry_segment,
    p.part_key,
    p.part_number,
    p.product_name,
    p.product_family,
    p.unit_of_measure,
    r.date_start,
    r.date_end,
    t.tier_rule_key,
    t.tier_number,
    t.min_usage,
    t.max_usage,
    t.unit_price,
    t.overage_price,
    t.is_overage_applicable
FROM {{ ref('dim_pricing_rule') }} AS r
INNER JOIN {{ ref('dim_ratecard_tiers') }} AS t
    ON r.pricing_rule_key = t.pricing_rule_key
INNER JOIN {{ ref('dim_customer') }} AS c
    ON r.customer_key = c.customer_key
INNER JOIN {{ ref('dim_part') }} AS p
    ON r.part_key = p.part_key
WHERE r.is_current = TRUE
