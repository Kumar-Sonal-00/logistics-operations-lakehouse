from typing import Iterable

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from src.common.dq_checks import evaluate_shipment_dq

DEFAULT_ALLOWED_STATUSES = [
    "CREATED",
    "PICKED_UP",
    "IN_TRANSIT",
    "HUB_SCAN",
    "OUT_FOR_DELIVERY",
    "DELIVERED",
    "DELAYED",
    "CANCELLED",
]

DISPATCHED_STATUSES = [
    "PICKED_UP",
    "IN_TRANSIT",
    "HUB_SCAN",
    "OUT_FOR_DELIVERY",
    "DELIVERED",
]


def split_valid_and_quarantined(
    bronze_df: DataFrame,
    allowed_statuses: Iterable[str] = DEFAULT_ALLOWED_STATUSES,
) -> tuple[DataFrame, DataFrame]:
    """Routes invalid rows to quarantine and returns (valid_rows, quarantined_rows)."""
    checked = evaluate_shipment_dq(bronze_df, allowed_statuses)
    quarantined = checked.filter(F.col("quarantine_reason").isNotNull())
    valid = checked.filter(F.col("quarantine_reason").isNull()).drop("quarantine_reason")
    return valid, quarantined


def deduplicate_tracking_events(valid_df: DataFrame) -> DataFrame:
    """Deterministic dedup by `event_id`, keeping highest `event_version` then latest `_ingested_at`."""
    dedup_window = Window.partitionBy("event_id").orderBy(
        F.col("event_version").desc_nulls_last(),
        F.col("_ingested_at").desc_nulls_last(),
    )
    return (
        valid_df.withColumn("_rn", F.row_number().over(dedup_window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )


def build_silver_shipments(
    events_df: DataFrame,
    default_promised_hours: float = 48.0,
) -> DataFrame:
    """
    Aggregates deduplicated tracking events into a shipment-grain Silver table
    (`1 row per shipment_id`) with `dispatched_at`, `delivered_at`, `weight_kg`,
    `promised_hours`, and `carrier_id` so Gold can enrich directly from Silver.
    """
    latest_event_win = Window.partitionBy("shipment_id").orderBy(
        F.to_timestamp(F.col("event_ts")).desc_nulls_last(),
        F.col("event_version").desc_nulls_last(),
        F.col("_ingested_at").desc_nulls_last(),
    )
    earliest_event_win = Window.partitionBy("shipment_id").orderBy(
        F.to_timestamp(F.col("event_ts")).asc_nulls_last(),
        F.col("event_version").asc_nulls_last(),
    )

    has_promised = "promised_hours" in events_df.columns
    promised_col = (
        F.coalesce(F.col("promised_hours").cast("double"), F.lit(float(default_promised_hours)))
        if has_promised
        else F.lit(float(default_promised_hours))
    )

    enriched = events_df.withColumn("promised_hours_clean", promised_col)

    latest_attrs = (
        enriched.withColumn("_rn", F.row_number().over(latest_event_win))
        .filter(F.col("_rn") == 1)
        .select(
            "shipment_id",
            "carrier_id",
            F.col("weight_kg").cast("decimal(18,4)").alias("weight_kg"),
            F.col("promised_hours_clean").alias("promised_hours"),
        )
    )

    fallback_dispatch = (
        enriched.withColumn("_rn", F.row_number().over(earliest_event_win))
        .filter(F.col("_rn") == 1)
        .select(
            "shipment_id",
            F.col("event_ts").alias("first_event_ts"),
        )
    )

    lifecycle_ts = (
        enriched.groupBy("shipment_id").agg(
            F.min(
                F.when(F.col("status").isin(DISPATCHED_STATUSES), F.col("event_ts"))
            ).alias("dispatch_event_ts"),
            F.max(
                F.when(F.col("status") == F.lit("DELIVERED"), F.col("event_ts"))
            ).alias("delivered_at"),
        )
    )

    return (
        latest_attrs.join(lifecycle_ts, on="shipment_id", how="left")
        .join(fallback_dispatch, on="shipment_id", how="left")
        .withColumn(
            "dispatched_at",
            F.coalesce(F.col("dispatch_event_ts"), F.col("first_event_ts")),
        )
        .select(
            "shipment_id",
            "carrier_id",
            "weight_kg",
            "promised_hours",
            "dispatched_at",
            "delivered_at",
        )
    )