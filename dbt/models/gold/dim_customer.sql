{{
    config(
        materialized='incremental',
        unique_key='customer_id',
        incremental_strategy='merge'
    )
}}

-- Conformed Customer Dimension
-- Preserves deterministic integer surrogate keys starting at 1001 and includes -1 (UNKNOWN) sentinel.

WITH unknown_member AS (
    SELECT
        CAST(-1 AS INT)                          AS customer_key,
        CAST('UNKNOWN' AS STRING)                AS customer_id,
        CAST('Unknown / Late Arriving Customer' AS STRING) AS customer_name,
        CAST('UNK' AS STRING)                    AS country_code,
        CAST('Unassigned' AS STRING)             AS industry_segment,
        current_timestamp()                      AS gold_updated_at
),

{% if is_incremental() %}
max_sk AS (
    SELECT COALESCE(MAX(CASE WHEN customer_key > 0 THEN customer_key END), 1000) AS base_key
    FROM {{ this }}
),

joined AS (
    SELECT
        s.customer_id,
        s.customer_name,
        s.country_code,
        s.industry_segment,
        g.customer_key AS existing_key
    FROM {{ source('silver', 'silver_customers') }} AS s
    LEFT JOIN {{ this }} AS g
        ON s.customer_id = g.customer_id
),

customers_with_keys AS (
    SELECT
        COALESCE(
            existing_key,
            CAST(
                (SELECT base_key FROM max_sk)
                + ROW_NUMBER() OVER (
                    PARTITION BY CASE WHEN existing_key IS NULL THEN 0 ELSE 1 END
                    ORDER BY customer_id
                )
                AS INT
            )
        ) AS customer_key,
        customer_id,
        customer_name,
        country_code,
        industry_segment,
        current_timestamp() AS gold_updated_at
    FROM joined
)
{% else %}
customers_with_keys AS (
    SELECT
        CAST(1000 + ROW_NUMBER() OVER (ORDER BY customer_id) AS INT) AS customer_key,
        customer_id,
        customer_name,
        country_code,
        industry_segment,
        current_timestamp() AS gold_updated_at
    FROM {{ source('silver', 'silver_customers') }}
)
{% endif %}

SELECT * FROM unknown_member
UNION ALL
SELECT * FROM customers_with_keys
