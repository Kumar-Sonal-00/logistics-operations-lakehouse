from pyspark.sql import DataFrame
from pyspark.sql import functions as F

TRACKED_CARRIER_COLS = [
    "carrier_name",
    "sla_tier",
    "base_rate_per_kg",
    "country_code",
]


def _with_carrier_hash(df: DataFrame) -> DataFrame:
    hash_exprs = [F.coalesce(F.col(c).cast("string"), F.lit("")) for c in TRACKED_CARRIER_COLS]
    return df.withColumn("attr_hash", F.sha2(F.concat_ws("||", *hash_exprs), 256))


def build_carrier_scd2_updates(
    existing_dim: DataFrame,
    incoming_snapshot: DataFrame,
    run_ts: str,
) -> DataFrame:
    """
    Produces SCD Type 2 delta rows ready for a Delta MERGE:
    - Closes active rows (`is_current = False`, `effective_to = run_ts`) when attributes change.
    - Inserts new/changed active rows (`is_current = True`, `effective_from = run_ts`, `effective_to = None`).
    """
    inc = _with_carrier_hash(incoming_snapshot).alias("inc")
    active_cur = existing_dim.filter(F.col("is_current") == F.lit(True)).alias("cur")

    joined = inc.join(active_cur, on="carrier_id", how="left")

    changed_or_new = joined.filter(
        F.col("cur.carrier_id").isNull() | (F.col("inc.attr_hash") != F.col("cur.attr_hash"))
    )

    closed_rows = changed_or_new.filter(F.col("cur.carrier_id").isNotNull()).select(
        F.col("cur.carrier_id").alias("merge_key"),
        F.col("cur.carrier_id").alias("carrier_id"),
        F.col("cur.carrier_name").alias("carrier_name"),
        F.col("cur.sla_tier").alias("sla_tier"),
        F.col("cur.base_rate_per_kg").alias("base_rate_per_kg"),
        F.col("cur.country_code").alias("country_code"),
        F.col("cur.attr_hash").alias("attr_hash"),
        F.col("cur.effective_from").alias("effective_from"),
        F.lit(run_ts).alias("effective_to"),
        F.lit(False).alias("is_current"),
    )

    inserted_rows = changed_or_new.select(
        F.lit(None).cast("string").alias("merge_key"),
        F.col("inc.carrier_id").alias("carrier_id"),
        F.col("inc.carrier_name").alias("carrier_name"),
        F.col("inc.sla_tier").alias("sla_tier"),
        F.col("inc.base_rate_per_kg").alias("base_rate_per_kg"),
        F.col("inc.country_code").alias("country_code"),
        F.col("inc.attr_hash").alias("attr_hash"),
        F.lit(run_ts).alias("effective_from"),
        F.lit(None).cast("string").alias("effective_to"),
        F.lit(True).alias("is_current"),
    )

    return closed_rows.unionByName(inserted_rows)


def build_fact_shipments(
    shipments_df: DataFrame,
    current_carrier_dim: DataFrame,
) -> DataFrame:
    """Enriches shipments with current carrier SLA/rate and computes transit hours & estimated cost."""
    carriers = current_carrier_dim.filter(F.col("is_current") == F.lit(True)).select(
        "carrier_id",
        "sla_tier",
        "base_rate_per_kg",
    )

    dispatched = F.to_timestamp(F.col("dispatched_at"))
    delivered = F.to_timestamp(F.col("delivered_at"))
    transit_hours = F.round(
        (delivered.cast("long") - dispatched.cast("long")) / 3600.0,
        2,
    )

    return (
        shipments_df.join(carriers, on="carrier_id", how="left")
        .withColumn("transit_hours", transit_hours)
        .withColumn(
            "is_on_time",
            F.when(delivered.isNull(), F.lit(None).cast("boolean")).otherwise(
                F.col("transit_hours") <= F.col("promised_hours")
            ),
        )
        .withColumn(
            "estimated_shipping_cost",
            F.round(F.col("weight_kg") * F.col("base_rate_per_kg"), 2),
        )
    )
