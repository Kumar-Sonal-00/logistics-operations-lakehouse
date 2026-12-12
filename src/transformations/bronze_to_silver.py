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
