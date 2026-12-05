"""
Unit Tests for Ratecard PySpark Transformations
Tests struct unnesting, tier explosion, boundary validation, Silver MERGE with orphaned row cleanup,
and conformed dimension surrogate key assignment & lookups.
"""

from datetime import date
from decimal import Decimal

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    DateType,
    DecimalType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)


@pytest.fixture(scope="session")
def spark():
    return (
        SparkSession.builder
        .appName("RatecardUnitTests")
        .master("local[1]")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )


def test_tier_explosion_and_surrogate_key_generation(spark):
    """
    Asserts that an array of N tier structs explodes into N discrete rows,
    calculates correct tier_rule_id hash, and preserves unbounded 999999999999.0.
    """
    tier_schema = StructType([
        StructField("tier_number", IntegerType()),
        StructField("min_usage", DecimalType(18, 4)),
        StructField("max_usage", DecimalType(18, 4)),
        StructField("unit_price", DecimalType(18, 6)),
        StructField("overage_price", DecimalType(18, 6)),
        StructField("is_overage_applicable", BooleanType())
    ])

    test_data = [
        (
            "RULE_1001", "CUST_01", "B91128", "SUB_1", "LINE_1",
            date(2024, 1, 1), date(2024, 12, 31),
            [
                (1, Decimal("0.0000"), Decimal("1000.0000"), Decimal("0.025000"), Decimal("0.030000"), True),
                (2, Decimal("1000.0001"), Decimal("999999999999.0000"), Decimal("0.020000"), Decimal("0.020000"), False)
            ]
        )
    ]

    schema = StructType([
        StructField("pricing_rule_id", StringType()),
        StructField("customer_id", StringType()),
        StructField("part_number", StringType()),
        StructField("subscription_id", StringType()),
        StructField("subscription_line_id", StringType()),
        StructField("date_start", DateType()),
        StructField("date_end", DateType()),
        StructField("tier_pricing_rules", ArrayType(tier_schema))
    ])

    df_raw = spark.createDataFrame(test_data, schema)

    df_exploded = df_raw.select(
        F.col("pricing_rule_id"),
        F.explode(F.col("tier_pricing_rules")).alias("tier")
    ).select(
        F.sha2(F.concat_ws("||", F.col("pricing_rule_id"), F.col("tier.tier_number")), 256).alias("tier_rule_id"),
        F.col("pricing_rule_id"),
        F.col("tier.tier_number").alias("tier_number"),
        F.col("tier.min_usage").alias("min_usage"),
        F.col("tier.max_usage").alias("max_usage"),
        F.col("tier.unit_price").alias("unit_price")
    )

    rows = df_exploded.collect()
    assert len(rows) == 2
    assert rows[0]["tier_number"] == 1
    assert float(rows[0]["max_usage"]) == 1000.0
    assert rows[1]["tier_number"] == 2
    assert float(rows[1]["max_usage"]) == 999999999999.0
    assert rows[0]["tier_rule_id"] != rows[1]["tier_rule_id"]


def test_silver_merge_and_orphaned_tier_row_cleanup(spark):
    """
    Asserts that when a pricing rule is mutated from 3 tiers down to 2 tiers,
    Silver tier merge + orphan handling updates tiers 1 & 2, removes orphaned tier 3
    for the updated rule, and leaves untouched rules intact.
    """
    # Existing Silver tiers: RULE_1 has 3 tiers, RULE_2 has 2 tiers
    existing_tiers = [
        ("RULE_1", 1, 0.0, 500.0, 0.10),
        ("RULE_1", 2, 500.0001, 2000.0, 0.08),
        ("RULE_1", 3, 2000.0001, 999999999999.0, 0.05),
        ("RULE_2", 1, 0.0, 1000.0, 0.20),
        ("RULE_2", 2, 1000.0001, 999999999999.0, 0.15),
    ]
    df_existing = (
        spark.createDataFrame(existing_tiers, ["pricing_rule_id", "tier_number", "min_usage", "max_usage", "unit_price"])
        .withColumn("tier_rule_id", F.sha2(F.concat_ws("||", F.col("pricing_rule_id"), F.col("tier_number")), 256))
    )
    df_existing.createOrReplaceTempView("vw_existing_silver_tiers")

    # Incoming incremental batch only updates RULE_1, shrinking it from 3 tiers to 2 tiers
    df_incoming_rules = spark.createDataFrame([("RULE_1",)], ["pricing_rule_id"])
    df_incoming_rules.createOrReplaceTempView("vw_silver_rules_staged")

    incoming_tiers = [
        ("RULE_1", 1, 0.0, 1000.0, 0.09),
        ("RULE_1", 2, 1000.0001, 999999999999.0, 0.06),
    ]
    df_incoming_tiers = (
        spark.createDataFrame(incoming_tiers, ["pricing_rule_id", "tier_number", "min_usage", "max_usage", "unit_price"])
        .withColumn("tier_rule_id", F.sha2(F.concat_ws("||", F.col("pricing_rule_id"), F.col("tier_number")), 256))
    )
    df_incoming_tiers.createOrReplaceTempView("vw_silver_tiers_staged")

    # Active valid rules in Silver headers
    df_all_rules = spark.createDataFrame([("RULE_1",), ("RULE_2",)], ["pricing_rule_id"])
    df_all_rules.createOrReplaceTempView("vw_all_silver_rules")

    # Simulate MERGE + Orphaned Row Deletion
    df_merged_and_cleaned = spark.sql("""
    WITH upserted AS (
        SELECT
            COALESCE(s.tier_rule_id, t.tier_rule_id) AS tier_rule_id,
            COALESCE(s.pricing_rule_id, t.pricing_rule_id) AS pricing_rule_id,
            COALESCE(s.tier_number, t.tier_number) AS tier_number,
            COALESCE(s.min_usage, t.min_usage) AS min_usage,
            COALESCE(s.max_usage, t.max_usage) AS max_usage,
            COALESCE(s.unit_price, t.unit_price) AS unit_price
        FROM vw_existing_silver_tiers t
        FULL OUTER JOIN vw_silver_tiers_staged s
          ON t.tier_rule_id = s.tier_rule_id
    )
    SELECT *
    FROM upserted t
    WHERE NOT (
        EXISTS (
            SELECT 1 FROM vw_silver_rules_staged r
            WHERE r.pricing_rule_id = t.pricing_rule_id
        )
        AND NOT EXISTS (
            SELECT 1 FROM vw_silver_tiers_staged s
            WHERE s.pricing_rule_id = t.pricing_rule_id
              AND s.tier_rule_id = t.tier_rule_id
        )
    )
    AND EXISTS (
        SELECT 1 FROM vw_all_silver_rules h
        WHERE h.pricing_rule_id = t.pricing_rule_id
    )
    ORDER BY pricing_rule_id, tier_number
    """)

    result = df_merged_and_cleaned.collect()
    rule1_tiers = [r for r in result if r["pricing_rule_id"] == "RULE_1"]
    rule2_tiers = [r for r in result if r["pricing_rule_id"] == "RULE_2"]

    assert len(rule1_tiers) == 2
    assert [r["tier_number"] for r in rule1_tiers] == [1, 2]
    assert float(rule1_tiers[0]["unit_price"]) == 0.09
    assert len(rule2_tiers) == 2


def test_conformed_dimension_lookup_with_unknown_fallback(spark):
    """
    Asserts that customer_key and part_key resolve correctly,
    and missing/unmapped foreign keys fallback to -1 (UNKNOWN).
    """
    rules_data = [
        ("RULE_KNOWN", "CUST_MATCH", "PART_MATCH"),
        ("RULE_UNKNOWN", "CUST_MISSING", "PART_MISSING")
    ]
    df_rules = spark.createDataFrame(rules_data, ["pricing_rule_id", "customer_id", "part_number"])

    df_cust = spark.createDataFrame([(100, "CUST_MATCH")], ["customer_key", "customer_id"])
    df_part = spark.createDataFrame([(200, "PART_MATCH")], ["part_key", "part_number"])

    df_joined = df_rules.join(df_cust, on="customer_id", how="left").fillna({"customer_key": -1})
    df_joined = df_joined.join(df_part, on="part_number", how="left").fillna({"part_key": -1})

    res = {r["pricing_rule_id"]: (r["customer_key"], r["part_key"]) for r in df_joined.collect()}

    assert res["RULE_KNOWN"] == (100, 200)
    assert res["RULE_UNKNOWN"] == (-1, -1)
