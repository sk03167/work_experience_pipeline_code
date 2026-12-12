{{
    config(
        materialized='incremental',
        unique_key='tier_rule_key',
        incremental_strategy='merge',
        post_hook="DELETE FROM {{ this }} AS t WHERE NOT EXISTS (SELECT 1 FROM {{ source('silver', 'silver_ratecard_tier_rules') }} AS s WHERE s.tier_rule_id = t.tier_rule_key)"
    )
}}

-- Gold Ratecard Tier Outrigger Dimension
-- Merges exploded usage tiers linked to dim_pricing_rule and prunes orphaned tiers via post_hook.

SELECT
    t.tier_rule_id      AS tier_rule_key,
    r.pricing_rule_key,
    t.pricing_rule_id,
    t.tier_number,
    t.min_usage,
    t.max_usage,
    t.unit_price,
    t.overage_price,
    t.is_overage_applicable,
    current_timestamp() AS dw_inserted_at
FROM {{ source('silver', 'silver_ratecard_tier_rules') }} AS t
INNER JOIN {{ ref('dim_pricing_rule') }} AS r
    ON t.pricing_rule_id = r.pricing_rule_id
