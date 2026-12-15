from src.ingestion.watermark_ingest import filter_by_watermark
from src.transformations.bronze_to_silver import (build_silver_shipments,
                                                  deduplicate_tracking_events,
                                                  split_valid_and_quarantined)


def test_watermark_and_quarantine_and_dedup(spark):
    raw_rows = [
        ("TRK-1", 1, "SHP-100", "C201", "IN_TRANSIT", 15.0, "2026-11-01T10:00:00Z", "2026-11-01T10:01:00Z"),
        ("TRK-1", 2, "SHP-100", "C201", "DELIVERED", 15.0, "2026-11-01T12:00:00Z", "2026-11-01T12:02:00Z"),
        ("TRK-2", 1, "SHP-101", "C202", "IN_TRANSIT", -2.5, "2026-11-01T13:00:00Z", "2026-11-01T13:01:00Z"),
        ("TRK-3", 1, None, "C201", "HUB_SCAN", 8.0, "2026-11-01T14:00:00Z", "2026-11-01T14:01:00Z"),
        ("TRK-4", 1, "SHP-102", "C203", "BAD_STATUS", 5.0, "2026-11-01T15:00:00Z", "2026-11-01T15:01:00Z"),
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
    df = spark.createDataFrame(raw_rows, cols)

    watermarked = filter_by_watermark(df, "event_ts", "2026-11-01T09:00:00Z")
    valid_df, quarantined_df = split_valid_and_quarantined(watermarked)
    dedup_df = deduplicate_tracking_events(valid_df)

    reasons = {r["event_id"]: r["quarantine_reason"] for r in quarantined_df.collect()}
    assert reasons == {
        "TRK-2": "INVALID_WEIGHT",
        "TRK-3": "MISSING_SHIPMENT_ID",
        "TRK-4": "INVALID_STATUS",
    }

    trk1_rows = dedup_df.filter("event_id = 'TRK-1'").collect()
    assert len(trk1_rows) == 1
    assert trk1_rows[0]["event_version"] == 2
    assert trk1_rows[0]["status"] == "DELIVERED"


def test_watermark_filters_older_events(spark):
    rows = [
        ("TRK-OLD", 1, "SHP-100", "C201", "IN_TRANSIT", 10.0, "2026-11-01T08:00:00Z", "2026-11-01T08:05:00Z"),
        ("TRK-NEW", 1, "SHP-100", "C201", "DELIVERED", 10.0, "2026-11-01T11:00:00Z", "2026-11-01T11:05:00Z"),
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
    filtered = filter_by_watermark(df, "event_ts", "2026-11-01T10:00:00Z").collect()
    assert [r["event_id"] for r in filtered] == ["TRK-NEW"]


def test_whitespace_ids_and_null_status_quarantined(spark):
    rows = [
        ("TRK-WS-SHP", 1, "   ", "C201", "IN_TRANSIT", 10.0, "2026-11-01T10:00:00Z", "2026-11-01T10:01:00Z"),
        ("TRK-WS-CAR", 1, "SHP-200", "  ", "IN_TRANSIT", 10.0, "2026-11-01T10:02:00Z", "2026-11-01T10:03:00Z"),
        ("TRK-NULL-ST", 1, "SHP-201", "C201", None, 10.0, "2026-11-01T10:04:00Z", "2026-11-01T10:05:00Z"),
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

    valid_df, quarantined_df = split_valid_and_quarantined(df)
    assert valid_df.count() == 0
    reasons = {r["event_id"]: r["quarantine_reason"] for r in quarantined_df.collect()}
    assert reasons == {
        "TRK-WS-SHP": "MISSING_SHIPMENT_ID",
        "TRK-WS-CAR": "MISSING_CARRIER_ID",
        "TRK-NULL-ST": "INVALID_STATUS",
    }


def test_build_silver_shipments_grain_and_lifecycle(spark):
    events_rows = [
        ("E1", 1, "SHP-500", "C201", "PICKED_UP", 12.0, "2026-11-01T06:00:00Z", "2026-11-01T06:01:00Z"),
        ("E2", 1, "SHP-500", "C201", "DELIVERED", 12.5, "2026-11-01T18:00:00Z", "2026-11-01T18:02:00Z"),
        ("E3", 1, "SHP-501", "C202", "IN_TRANSIT", 8.0, "2026-11-01T08:00:00Z", "2026-11-01T08:01:00Z"),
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
    events_df = spark.createDataFrame(events_rows, cols)

    shipments = {
        r["shipment_id"]: r
        for r in build_silver_shipments(events_df, default_promised_hours=24.0).collect()
    }
    assert set(shipments.keys()) == {"SHP-500", "SHP-501"}
    assert shipments["SHP-500"]["dispatched_at"] == "2026-11-01T06:00:00Z"
    assert shipments["SHP-500"]["delivered_at"] == "2026-11-01T18:00:00Z"
    assert float(shipments["SHP-500"]["weight_kg"]) == 12.5
    assert shipments["SHP-501"]["dispatched_at"] == "2026-11-01T08:00:00Z"
    assert shipments["SHP-501"]["delivered_at"] is None