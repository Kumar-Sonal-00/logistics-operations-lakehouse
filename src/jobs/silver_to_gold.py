from __future__ import annotations

import argparse
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import SparkSession

from src.common.spark_session import get_spark_session
from src.transformations.silver_to_gold import (apply_carrier_scd2,
                                                build_carrier_scd2_updates,
                                                build_fact_shipments)

REPO_ROOT = Path(__file__).resolve().parents[2]
REQUIRED_SHIPMENT_COLS = {
    "shipment_id",
    "carrier_id",
    "weight_kg",
    "promised_hours",
    "dispatched_at",
    "delivered_at",
}


def run_silver_to_gold(
    silver_delta_path: Path,
    shipments_input_path: Path,
    carriers_snapshot_path: Path,
    dim_carrier_delta_path: Path,
    fact_shipments_delta_path: Path,
    run_ts: str = "2026-11-01T00:00:00Z",
    spark: SparkSession | None = None,
) -> None:
    lakehouse_dir = dim_carrier_delta_path.parents[1]
    owns_session = spark is None
    session = spark or get_spark_session(app_name="LogisticsSilverToGold", lakehouse_dir=lakehouse_dir)
    try:
        snapshot_df = session.read.option("header", True).csv(str(carriers_snapshot_path))

        if not DeltaTable.isDeltaTable(session, str(dim_carrier_delta_path)):
            init_dim = build_carrier_scd2_updates(None, snapshot_df, run_ts).drop("merge_key")
            init_dim.write.format("delta").mode("overwrite").save(str(dim_carrier_delta_path))
        else:
            dim_table = DeltaTable.forPath(session, str(dim_carrier_delta_path))
            apply_carrier_scd2(dim_table, snapshot_df, run_ts)

        dim_df = session.read.format("delta").load(str(dim_carrier_delta_path))

        if DeltaTable.isDeltaTable(session, str(silver_delta_path)):
            silver_df = session.read.format("delta").load(str(silver_delta_path))
            if REQUIRED_SHIPMENT_COLS.issubset(set(silver_df.columns)):
                shipments_df = silver_df
            else:
                shipments_df = session.read.json(str(shipments_input_path))
        else:
            shipments_df = session.read.json(str(shipments_input_path))

        fact_df = build_fact_shipments(shipments_df, dim_df)

        if not DeltaTable.isDeltaTable(session, str(fact_shipments_delta_path)):
            fact_df.write.format("delta").mode("overwrite").save(str(fact_shipments_delta_path))
        else:
            fact_table = DeltaTable.forPath(session, str(fact_shipments_delta_path))
            fact_table.alias("tgt").merge(
                fact_df.alias("src"),
                "tgt.shipment_id = src.shipment_id",
            ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()

        dim_df.select(
            "carrier_id",
            "carrier_name",
            "sla_tier",
            "base_rate_per_kg",
            "country_code",
            "is_current",
        ).show(truncate=False)

        session.read.format("delta").load(str(fact_shipments_delta_path)).show(truncate=False)
    finally:
        if owns_session:
            session.stop()


def main() -> None:
    parser = argparse.ArgumentParser(description="Run Logistics Silver-to-Gold pipeline.")
    parser.add_argument(
        "--lakehouse-dir",
        type=Path,
        default=REPO_ROOT / "lakehouse",
    )
    parser.add_argument(
        "--shipments-path",
        type=Path,
        default=REPO_ROOT / "sample_data" / "shipments_batch_01.json",
    )
    parser.add_argument(
        "--carriers-path",
        type=Path,
        default=REPO_ROOT / "sample_data" / "carriers_snapshot.csv",
    )
    parser.add_argument(
        "--run-ts",
        type=str,
        default="2026-11-01T00:00:00Z",
    )
    args = parser.parse_args()

    run_silver_to_gold(
        silver_delta_path=args.lakehouse_dir / "silver" / "tracking_events_clean",
        shipments_input_path=args.shipments_path,
        carriers_snapshot_path=args.carriers_path,
        dim_carrier_delta_path=args.lakehouse_dir / "gold" / "dim_carrier",
        fact_shipments_delta_path=args.lakehouse_dir / "gold" / "fact_shipments",
        run_ts=args.run_ts,
    )


if __name__ == "__main__":
    main()