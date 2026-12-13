from __future__ import annotations

import argparse
from pathlib import Path
from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession
from src.ingestion.watermark_ingest import (
    compute_next_watermark,
    filter_by_watermark,
    load_watermark,
    save_watermark,
)
from src.transformations.bronze_to_silver import (
    deduplicate_tracking_events,
    split_valid_and_quarantined,
)

REPO_ROOT = Path(__file__).resolve().parents[2]


def _get_spark(app_name: str = "LogisticsBronzeToSilver") -> SparkSession:
    builder = (
        SparkSession.builder.appName(app_name)
        .master("local[1]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.ui.enabled", "false")
    )
    return configure_spark_with_delta_pip(builder).getOrCreate()


def run_bronze_to_silver(
    input_path: Path,
    bronze_delta_path: Path,
    silver_delta_path: Path,
    quarantine_delta_path: Path,
    checkpoint_path: Path,
    watermark_col: str = "event_ts",
    late_arrival_seconds: int = 600,
    spark: SparkSession | None = None,
) -> None:
    owns_session = spark is None
    session = spark or _get_spark()
    try:
        raw_df = session.read.json(str(input_path))
        raw_df.write.format("delta").mode("overwrite").save(str(bronze_delta_path))

        last_wm = load_watermark(checkpoint_path)
        filtered_df = filter_by_watermark(
            raw_df,
            watermark_col=watermark_col,
            last_watermark_ts=last_wm,
            late_arrival_seconds=late_arrival_seconds,
        )

        valid_df, quarantine_df = split_valid_and_quarantined(filtered_df)
        silver_df = deduplicate_tracking_events(valid_df)

        silver_df.write.format("delta").mode("overwrite").save(str(silver_delta_path))
        quarantine_df.write.format("delta").mode("overwrite").save(str(quarantine_delta_path))

        next_wm = compute_next_watermark(silver_df, watermark_col=watermark_col, current_watermark_ts=last_wm)
        if next_wm:
            save_watermark(checkpoint_path, next_wm)
    finally:
        if owns_session:
            session.stop()


def main() -> None:
    parser = argparse.ArgumentParser(description="Run Logistics Bronze-to-Silver pipeline.")
    parser.add_argument(
        "--input-path",
        type=Path,
        default=REPO_ROOT / "sample_data" / "tracking_events_batch_01.json",
    )
    parser.add_argument(
        "--lakehouse-dir",
        type=Path,
        default=REPO_ROOT / "lakehouse",
    )
    parser.add_argument(
        "--late-arrival-seconds",
        type=int,
        default=600,
    )
    args = parser.parse_args()

    run_bronze_to_silver(
        input_path=args.input_path,
        bronze_delta_path=args.lakehouse_dir / "bronze" / "tracking_events",
        silver_delta_path=args.lakehouse_dir / "silver" / "tracking_events_clean",
        quarantine_delta_path=args.lakehouse_dir / "quarantine" / "tracking_events",
        checkpoint_path=args.lakehouse_dir / "checkpoints" / "tracking_watermark.json",
        late_arrival_seconds=args.late_arrival_seconds,
    )


if __name__ == "__main__":
    main()
