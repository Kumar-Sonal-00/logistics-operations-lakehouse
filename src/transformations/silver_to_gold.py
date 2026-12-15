from decimal import Decimal

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, Window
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
    existing_dim: DataFrame | None,
    incoming_snapshot: DataFrame,
    run_ts: str,
) -> DataFrame:
    """
    Produces SCD Type 2 delta rows ready for a Delta MERGE on `dim_carrier`:
    - Closes active rows (`is_current = False`, `effective_to = run_ts`) when attributes change.
    - Inserts new/changed active rows (`is_current = True`, `effective_from = run_ts`, `effective_to = None`).
    """
    inc = _with_carrier_hash(incoming_snapshot).alias("inc")

    if existing_dim is None:
        return inc.select(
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


def apply_carrier_scd2(
    target_table: DeltaTable,
    incoming_snapshot: DataFrame,
    run_ts: str,
) -> None:
    """Executes SCD Type 2 merge directly against a DeltaTable (`dim_carrier`)."""
    updates_df = build_carrier_scd2_updates(target_table.toDF(), incoming_snapshot, run_ts)

    target_table.alias("tgt").merge(
        updates_df.alias("upd"),
        "tgt.carrier_id = upd.merge_key AND tgt.is_current = true",
    ).whenMatchedUpdate(
        set={
            "effective_to": "upd.effective_to",
            "is_current": "upd.is_current",
        }
    ).whenNotMatchedInsert(
        condition="upd.merge_key IS NULL",
        values={
            "carrier_id": "upd.carrier_id",
            "carrier_name": "upd.carrier_name",
            "sla_tier": "upd.sla_tier",
            "base_rate_per_kg": "upd.base_rate_per_kg",
            "country_code": "upd.country_code",
            "attr_hash": "upd.attr_hash",
            "effective_from": "upd.effective_from",
            "effective_to": "upd.effective_to",
            "is_current": "upd.is_current",
        },
    ).execute()


def build_fact_shipments(
    shipments_df: DataFrame,
    carrier_dim_df: DataFrame,
) -> DataFrame:
    """
    Shipment-grain fact builder (1 row per shipment_id, distinct from event-grain
    `tracking_events_clean` which has 1 row per deduplicated scan `event_id`).
    Enriches shipments point-in-time against `dim_carrier` using `dispatched_at`
    within `[effective_from, effective_to)` and computes transit hours, SLA status,
    and exact DECIMAL(18, 4) estimated shipping cost.
    """
    dim_prep = carrier_dim_df.select(
        F.col("carrier_id").alias("dim_carrier_id"),
        F.col("sla_tier").alias("sla_tier"),
        F.col("base_rate_per_kg").cast("decimal(18,4)").alias("base_rate_dec"),
        F.to_timestamp(F.col("effective_from")).cast("long").alias("eff_from_epoch"),
        F.to_timestamp(F.col("effective_to")).cast("long").alias("eff_to_epoch"),
    )

    ship_prep = shipments_df.withColumn(
        "dispatch_epoch",
        F.to_timestamp(F.col("dispatched_at")).cast("long"),
    )

    pit_cond = (
        (F.col("s.carrier_id") == F.col("c.dim_carrier_id"))
        & (F.col("c.eff_from_epoch") <= F.col("s.dispatch_epoch"))
        & (F.col("c.eff_to_epoch").isNull() | (F.col("s.dispatch_epoch") < F.col("c.eff_to_epoch")))
    )

    pit_win = Window.partitionBy("s.shipment_id").orderBy(F.col("c.eff_from_epoch").desc_nulls_last())

    joined = (
        ship_prep.alias("s")
        .join(dim_prep.alias("c"), on=pit_cond, how="left")
        .withColumn("_pit_rn", F.row_number().over(pit_win))
        .filter(F.col("_pit_rn") == 1)
        .drop("_pit_rn")
    )

    dispatched = F.to_timestamp(F.col("s.dispatched_at"))
    delivered = F.to_timestamp(F.col("s.delivered_at"))
    transit_hours = F.round(
        (delivered.cast("long") - dispatched.cast("long")).cast("decimal(18,4)") / F.lit(Decimal("3600")),
        2,
    )

    weight_dec = F.col("s.weight_kg").cast("decimal(18,4)")
    is_matched = F.col("c.dim_carrier_id").isNotNull()

    return (
        joined.withColumn("is_matched_carrier", is_matched)
        .withColumn("weight_kg_clean", weight_dec)
        .withColumn("base_rate_per_kg", F.col("c.base_rate_dec"))
        .withColumn("transit_hours", transit_hours)
        .withColumn(
            "is_on_time",
            F.when(delivered.isNull(), F.lit(None).cast("boolean")).otherwise(
                F.col("transit_hours") <= F.col("s.promised_hours").cast("double")
            ),
        )
        .withColumn(
            "estimated_shipping_cost",
            F.when(
                is_matched,
                F.round(F.col("weight_kg_clean") * F.col("c.base_rate_dec"), 4).cast("decimal(18,4)"),
            ).otherwise(F.lit(None).cast("decimal(18,4)")),
        )
        .select(
            F.col("s.shipment_id").alias("shipment_id"),
            F.col("s.carrier_id").alias("carrier_id"),
            "is_matched_carrier",
            F.col("weight_kg_clean").alias("weight_kg"),
            F.col("s.promised_hours").alias("promised_hours"),
            F.col("s.dispatched_at").alias("dispatched_at"),
            F.col("s.delivered_at").alias("delivered_at"),
            F.col("c.sla_tier").alias("sla_tier"),
            "base_rate_per_kg",
            "transit_hours",
            "is_on_time",
            "estimated_shipping_cost",
        )
    )
