{{
    config(
        materialized='incremental',
        unique_key='part_number',
        incremental_strategy='merge'
    )
}}

-- Conformed Product / Part Dimension
-- Preserves deterministic integer surrogate keys starting at 2001 and includes -1 (UNKNOWN) sentinel.

WITH unknown_member AS (
    SELECT
        CAST(-1 AS INT)                              AS part_key,
        CAST('UNKNOWN' AS STRING)                    AS part_number,
        CAST('Unknown / Late Arriving Part' AS STRING) AS product_name,
        CAST('Unassigned' AS STRING)                 AS product_family,
        CAST('Units' AS STRING)                      AS unit_of_measure,
        CAST(FALSE AS BOOLEAN)                       AS is_active,
        current_timestamp()                          AS gold_updated_at
),

{% if is_incremental() %}
max_sk AS (
    SELECT COALESCE(MAX(CASE WHEN part_key > 0 THEN part_key END), 2000) AS base_key
    FROM {{ this }}
),

joined AS (
    SELECT
        s.part_number,
        s.product_name,
        s.product_family,
        s.unit_of_measure,
        s.is_active,
        g.part_key AS existing_key
    FROM {{ source('silver', 'silver_products') }} AS s
    LEFT JOIN {{ this }} AS g
        ON s.part_number = g.part_number
),

parts_with_keys AS (
    SELECT
        COALESCE(
            existing_key,
            CAST(
                (SELECT base_key FROM max_sk)
                + ROW_NUMBER() OVER (
                    PARTITION BY CASE WHEN existing_key IS NULL THEN 0 ELSE 1 END
                    ORDER BY part_number
                )
                AS INT
            )
        ) AS part_key,
        part_number,
        product_name,
        product_family,
        unit_of_measure,
        is_active,
        current_timestamp() AS gold_updated_at
    FROM joined
)
{% else %}
parts_with_keys AS (
    SELECT
        CAST(2000 + ROW_NUMBER() OVER (ORDER BY part_number) AS INT) AS part_key,
        part_number,
        product_name,
        product_family,
        unit_of_measure,
        is_active,
        current_timestamp() AS gold_updated_at
    FROM {{ source('silver', 'silver_products') }}
)
{% endif %}

SELECT * FROM unknown_member
UNION ALL
SELECT * FROM parts_with_keys
