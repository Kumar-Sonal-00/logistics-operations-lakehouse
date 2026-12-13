from decimal import Decimal
from delta.tables import DeltaTable
from pyspark.sql.types import (
    BooleanType,
    DecimalType,
    StringType,
    StructField,
    StructType,
)
from src.ingestion.watermark_ingest import (
    compute_next_watermark,
    filter_by_watermark,
    load_watermark,
    save_watermark,
)
from src.transformations.silver_to_gold import (
    apply_carrier_scd2,
    build_fact_shipments,
)


def test_carrier_scd2_delta_merge_and_fact_shipments(spark, tmp_path):
    delta_path = str(tmp_path / "dim_carrier")

    initial_schema = StructType(
        [
            StructField("carrier_id", StringType(), True),
            StructField("carrier_name", StringType(), True),
            StructField("sla_tier", StringType(), True),
            StructField("base_rate_per_kg", DecimalType(18, 4), True),
            StructField("country_code", StringType(), True),
            StructField("attr_hash", StringType(), True),
            StructField("effective_from", StringType(), True),
            StructField("effective_to", StringType(), True),
            StructField("is_current", BooleanType(), True),
        ]
    )
    initial_rows = [
        ("C201", "SwiftHaul", "TIER_2", Decimal("2.0000"), "IN", "h1", "2026-11-01T00:00:00Z", None, True),
    ]
    spark.createDataFrame(initial_rows, schema=initial_schema).write.format("delta").mode("overwrite").save(delta_path)

    incoming_rows = [
        ("C201", "SwiftHaul", "TIER_1", Decimal("2.5000"), "IN"),
        ("C202", "MetroFreight", "TIER_2", Decimal("3.0000"), "IN"),
    ]
    incoming_cols = ["carrier_id", "carrier_name", "sla_tier", "base_rate_per_kg", "country_code"]
    incoming_snap = spark.createDataFrame(incoming_rows, incoming_cols)

    delta_table = DeltaTable.forPath(spark, delta_path)
    apply_carrier_scd2(delta_table, incoming_snap, "2026-11-05T00:00:00Z")

    dim_df = spark.read.format("delta").load(delta_path)
    c201_rows = dim_df.filter("carrier_id = 'C201'").collect()
    assert len(c201_rows) == 2
    assert any(r["is_current"] is False and r["effective_to"] == "2026-11-05T00:00:00Z" for r in c201_rows)
    assert any(r["is_current"] is True and r["effective_to"] is None and r["sla_tier"] == "TIER_1" for r in c201_rows)

    shipments_rows = [
        ("SHP-PRE", "C201", Decimal("10.0000"), 24.0, "2026-11-04T12:00:00Z", "2026-11-05T00:00:00Z"),
        ("SHP-1", "C201", Decimal("10.0000"), 24.0, "2026-11-05T00:00:00Z", "2026-11-05T12:00:00Z"),
        ("SHP-2", "C202", Decimal("5.0000"), 6.0, "2026-11-05T00:00:00Z", "2026-11-05T12:00:00Z"),
        ("SHP-3", "C999", Decimal("4.0000"), 12.0, "2026-11-05T00:00:00Z", "2026-11-05T06:00:00Z"),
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

    facts = {r["shipment_id"]: r for r in build_fact_shipments(shipments_df, dim_df).collect()}
    assert facts["SHP-PRE"]["is_matched_carrier"] is True
    assert facts["SHP-PRE"]["sla_tier"] == "TIER_2"
    assert facts["SHP-PRE"]["base_rate_per_kg"] == Decimal("2.0000")
    assert facts["SHP-PRE"]["estimated_shipping_cost"] == Decimal("20.0000")

    assert facts["SHP-1"]["is_matched_carrier"] is True
    assert facts["SHP-1"]["sla_tier"] == "TIER_1"
    assert facts["SHP-1"]["base_rate_per_kg"] == Decimal("2.5000")
    assert float(facts["SHP-1"]["transit_hours"]) == 12.0
    assert facts["SHP-1"]["is_on_time"] is True
    assert facts["SHP-1"]["estimated_shipping_cost"] == Decimal("25.0000")

    assert facts["SHP-2"]["is_matched_carrier"] is True
    assert facts["SHP-2"]["is_on_time"] is False
    assert facts["SHP-2"]["estimated_shipping_cost"] == Decimal("15.0000")

    assert facts["SHP-3"]["is_matched_carrier"] is False
    assert facts["SHP-3"]["estimated_shipping_cost"] is None


def test_watermark_persistence_and_late_arrival(spark, tmp_path):
    ckpt_file = tmp_path / "watermarks" / "tracking_watermark.json"
    assert load_watermark(ckpt_file) is None

    rows = [
        ("TRK-LATE-OK", 1, "SHP-1", "C201", "IN_TRANSIT", 10.0, "2026-11-01T11:55:00Z", "2026-11-01T12:02:00Z"),
        ("TRK-TOO-OLD", 1, "SHP-1", "C201", "IN_TRANSIT", 10.0, "2026-11-01T11:30:00Z", "2026-11-01T12:02:00Z"),
        ("TRK-NEW", 1, "SHP-1", "C201", "DELIVERED", 10.0, "2026-11-01T12:05:00Z", "2026-11-01T12:06:00Z"),
    ]
    cols = [
        "event_id",
        "event_version",
        "shipment_id",
        "carrier_id",
        "status",
        "weight_kg",
        "event_ts",
        "_ingested_at",
    ]
    df = spark.createDataFrame(rows, cols)

    filtered = filter_by_watermark(df, "event_ts", "2026-11-01T12:00:00Z", late_arrival_seconds=600)
    kept_ids = {r["event_id"] for r in filtered.collect()}
    assert kept_ids == {"TRK-LATE-OK", "TRK-NEW"}

    next_wm = compute_next_watermark(filtered, "event_ts", "2026-11-01T12:00:00Z")
    save_watermark(ckpt_file, next_wm)
    assert load_watermark(ckpt_file) == next_wm
