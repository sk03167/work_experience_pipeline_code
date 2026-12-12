{{
    config(
        materialized='incremental',
        unique_key='pricing_rule_key',
        incremental_strategy='merge'
    )
}}

-- Gold Pricing Rule Dimension
-- Performs conformed dimension surrogate key lookups with -1 (UNKNOWN) late-arriving fallback.

SELECT
    sha2(r.pricing_rule_id, 256)              AS pricing_rule_key,
    r.pricing_rule_id,
    COALESCE(c.customer_key, CAST(-1 AS INT)) AS customer_key,
    COALESCE(p.part_key, CAST(-1 AS INT))     AS part_key,
    r.subscription_id,
    r.subscription_line_id,
    r.date_start,
    r.date_end,
    CASE
        WHEN current_date() BETWEEN r.date_start AND r.date_end THEN TRUE
        ELSE FALSE
    END                                       AS is_current,
    current_timestamp()                       AS gold_created_at
FROM {{ source('silver', 'silver_ratecard_rules') }} AS r
LEFT JOIN {{ ref('dim_customer') }} AS c
    ON r.customer_id = c.customer_id
LEFT JOIN {{ ref('dim_part') }} AS p
    ON r.part_number = p.part_number
