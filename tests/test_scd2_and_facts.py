from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    StringType,
    StructField,
    StructType,
)
from src.transformations.silver_to_gold import (
    build_carrier_scd2_updates,
    build_fact_shipments,
)


def test_carrier_scd2_and_fact_shipments(spark):
    existing_schema = StructType(
        [
            StructField("carrier_id", StringType(), True),
            StructField("carrier_name", StringType(), True),
            StructField("sla_tier", StringType(), True),
            StructField("base_rate_per_kg", DoubleType(), True),
            StructField("country_code", StringType(), True),
            StructField("attr_hash", StringType(), True),
            StructField("effective_from", StringType(), True),
            StructField("effective_to", StringType(), True),
            StructField("is_current", BooleanType(), True),
        ]
    )
    existing_rows = [
        ("C201", "SwiftHaul", "TIER_2", 2.0, "IN", "h1", "2026-11-01T00:00:00Z", None, True),
    ]
    existing_dim = spark.createDataFrame(existing_rows, schema=existing_schema)

    incoming_rows = [
        ("C201", "SwiftHaul", "TIER_1", 2.5, "IN"),
        ("C202", "MetroFreight", "TIER_2", 3.0, "IN"),
    ]
    incoming_cols = ["carrier_id", "carrier_name", "sla_tier", "base_rate_per_kg", "country_code"]
    incoming_snap = spark.createDataFrame(incoming_rows, incoming_cols)

    updates = build_carrier_scd2_updates(existing_dim, incoming_snap, "2026-11-05T00:00:00Z")
    closed = updates.filter("is_current = false").collect()
    active_new = updates.filter("is_current = true").collect()

    assert len(closed) == 1
    assert closed[0]["carrier_id"] == "C201"
    assert closed[0]["effective_to"] == "2026-11-05T00:00:00Z"

    assert len(active_new) == 2
    active_map = {r["carrier_id"]: r for r in active_new}
    assert active_map["C201"]["sla_tier"] == "TIER_1"
    assert active_map["C202"]["carrier_name"] == "MetroFreight"

    current_dim = existing_dim.filter("is_current = false").unionByName(
        updates.filter("is_current = true").drop("merge_key")
    )

    shipments_rows = [
        ("SHP-1", "C201", 10.0, 24.0, "2026-11-05T00:00:00Z", "2026-11-05T12:00:00Z"),
        ("SHP-2", "C202", 5.0, 6.0, "2026-11-05T00:00:00Z", "2026-11-05T12:00:00Z"),
    ]
    shipments_cols = [
        "shipment_id",
        "carrier_id",
        "weight_kg",
        "promised_hours",
        "dispatched_at",
        "delivered_at",
    ]
    shipments_df = spark.createDataFrame(shipments_rows, shipments_cols)

    facts = {r["shipment_id"]: r for r in build_fact_shipments(shipments_df, current_dim).collect()}
    assert facts["SHP-1"]["transit_hours"] == 12.0
    assert facts["SHP-1"]["is_on_time"] is True
    assert facts["SHP-1"]["estimated_shipping_cost"] == 25.0

    assert facts["SHP-2"]["transit_hours"] == 12.0
    assert facts["SHP-2"]["is_on_time"] is False
    assert facts["SHP-2"]["estimated_shipping_cost"] == 15.0
