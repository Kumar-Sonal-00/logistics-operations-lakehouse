# Logistics Operations Lakehouse

[![CI - Unit Tests & Validation](https://github.com/Kumar-Sonal-00/logistics-operations-lakehouse/actions/workflows/ci-validate.yml/badge.svg)](https://github.com/Kumar-Sonal-00/logistics-operations-lakehouse/actions/workflows/ci-validate.yml)

Lakehouse portfolio project demonstrating watermark checkpointing with late-arrival grace windows, Medallion ETL, quarantine routing with reason codes, deterministic event deduplication, shipment-grain Silver aggregation, SHA-256 hash-based SCD Type 2 carrier tracking via Delta `MERGE`, and point-in-time shipment SLA and `DECIMAL(18, 4)` cost enrichment.

## About the Project

In supply chain and logistics operations, two operational challenges come up constantly:

1. **Dirty, late, or duplicate event streams:** Upstream carrier scan feeds and shipment systems can emit malformed or invalid records—such as non-positive or missing package weights (`INVALID_WEIGHT`), missing shipment identifiers (`MISSING_SHIPMENT_ID`), missing carrier identifiers (`MISSING_CARRIER_ID`), or unrecognized scan statuses (`INVALID_STATUS`)—as well as late or duplicate/out-of-order retries for the same `event_id`. Aborting an entire batch on a bad record delays operational visibility, while blindly ingesting duplicates inflates shipment counts and distorts transit and cost metrics.
2. **Mutable carrier terms over time:** Carriers change `carrier_name`, `sla_tier`, `base_rate_per_kg`, and `country_code` across snapshots. Overwriting dimension attributes in place rewrites history and makes historical SLA and shipping cost calculations inaccurate.

This project implements a **Logistics Operations Lakehouse** using **PySpark**, **Delta Lake**, **SQL**, and **GitHub Actions** CI to address both problems cleanly across a **Medallion Architecture** with explicit quarantine routing, watermark checkpointing with late-arrival windows, deterministic deduplication, shipment-grain Silver aggregation, and **Slowly Changing Dimension Type 2 (SCD2)** tracking.

## Architecture & How the Pipeline Works

The lakehouse uses a **Medallion Architecture** with explicit quarantine routing so bad records are isolated with reason codes while valid tracking events are deduplicated, aggregated to shipment grain in Silver, and enriched into dimensional Gold tables:

```text
[Raw Tracking Events & Carrier Snapshots]
                    │
                    ▼
    ┌───────────────────────────────┐
    │   Bronze (Raw Delta)          │  <- Watermark checkpointing & raw ingestion
    └───────────────┬───────────────┘
                    │
            ┌───────┴───────┐
            ▼               ▼
┌───────────────────────┐ ┌────────────────────────────────┐
│ Silver                │ │ Quarantine Dataset             │
│ - tracking_events_clean│ │ (quarantine_reason:            │
│ - shipments_clean     │ │  INVALID_WEIGHT,               │
│   (1 row/shipment_id) │ │  MISSING_SHIPMENT_ID,          │
│                       │ │  MISSING_CARRIER_ID,           │
│                       │ │  INVALID_STATUS)               │
└───────────┬───────────┘ └────────────────────────────────┘
            │
            ▼
┌──────────────────────────────────────────────────┐
│ Gold (Dimensional Model + SCD Type 2)            │
│ - dim_carrier (SCD Type 2 via Delta MERGE)       │
│ - fact_shipments (from silver/shipments_clean,   │
│   point-in-time join, SLA & DECIMAL(18, 4) cost)│
└────────────────────────┬─────────────────────────┘
                         │
                         ▼
         [Logistics Ops, SLA, Cost & BI]

```

- **Watermark Checkpointing & Bronze -> Silver (`src/ingestion/watermark_ingest.py`, `src/transformations/bronze_to_silver.py`, `src/jobs/bronze_to_silver.py`, `src/common/dq_checks.py`):** Loads and persists watermark checkpoints (`tracking_watermark.json`), filters incoming events using `last_watermark_ts` with a configurable `late_arrival_seconds` grace window, routes invalid rows to quarantine with explicit `quarantine_reason` codes (`INVALID_WEIGHT`, `MISSING_SHIPMENT_ID`, `MISSING_CARRIER_ID`, `INVALID_STATUS`) without failing the batch, deduplicates valid events deterministically by `event_id` (`event_version` descending, `_ingested_at` descending) into `silver/tracking_events_clean`, and builds `silver/shipments_clean` (`build_silver_shipments`) aggregated to one row per `shipment_id` (`dispatched_at`, `delivered_at`, `weight_kg`, `promised_hours`, `carrier_id`).
- **Silver -> Gold (`src/transformations/silver_to_gold.py`, `src/jobs/silver_to_gold.py`):** Computes a SHA-256 `attr_hash` across tracked carrier fields (`carrier_name`, `sla_tier`, `base_rate_per_kg`, `country_code`), applies SCD Type 2 updates to `dim_carrier` via Delta `MERGE` (`apply_carrier_scd2`), and builds shipment-grain `fact_shipments` directly from `silver/shipments_clean` and `gold/dim_carrier` using point-in-time joins (`effective_from <= dispatched_at < effective_to`) with `transit_hours`, `is_on_time`, and exact `DECIMAL(18, 4)` `estimated_shipping_cost` (leaving unmatched carriers `NULL` rather than defaulting to `0`).
- **Packaging, DDL, Bundles & CI (`pyproject.toml`, `databricks.yml`, `resources/lakehouse_etl_job.yml`, `sql/`, `sample_data/`, `.github/workflows/`):** Defines console entry points (`logistics_bronze_to_silver`, `logistics_silver_to_gold`), Lakehouse schemas/tables, synthetic fixtures in `sample_data/`, and automated CI checks alongside `pytest` unit tests.

For deeper design notes, see [docs/architecture.md](docs/architecture.md).

## Sample Fixture & Test Verification

Verified locally with `pytest` and in GitHub Actions CI on synthetic fixtures in `sample_data/` (note: local `pytest` and bundle YAML validation are verified; live remote execution against a Databricks workspace depends on configured workspace secrets/environment):

- **Watermark, DQ, deduplication & Silver shipment grain (`tests/test_dq_and_dedup.py`):** Verifies watermark filtering (`filter_by_watermark`), quarantine routing with reason codes (`INVALID_WEIGHT`, `MISSING_SHIPMENT_ID`, `MISSING_CARRIER_ID`, `INVALID_STATUS`), deterministic deduplication by `event_id` (`event_version` descending, `_ingested_at` descending), and shipment-grain lifecycle aggregation (`build_silver_shipments`).
- **Carrier SCD2, point-in-time facts & checkpoints (`tests/test_scd2_and_facts.py`):** Executes real Delta `MERGE` on `dim_carrier`, verifies point-in-time shipment enrichment (`build_fact_shipments`) across pre- and post-rate-change dispatches as well as unmatched-carrier `NULL` cost handling, and tests watermark persistence (`load_watermark`, `save_watermark`, `compute_next_watermark`) and late-arrival windows.
- **Automated CI (`.github/workflows/ci-validate.yml`):** Sets up Java 17 and Python 3.11, installs the package, runs `pytest -v`, and validates bundle YAML files on pushes and pull requests to `main`.

## Repository Structure

```text
├── .github/workflows/       # GitHub Actions CI validation workflows
├── docs/                    # Architecture and design documentation
├── resources/               # Workflow and job resource definitions
├── sample_data/             # Synthetic JSON & CSV fixtures for unit tests
├── sql/                     # Lakehouse SQL DDL scripts
├── src/
│   ├── common/              # Spark session & reusable DQ checks
│   ├── ingestion/           # Watermark checkpointing & late-arrival filtering
│   ├── jobs/                # Runnable Bronze-to-Silver and Silver-to-Gold drivers
│   └── transformations/     # Bronze-to-Silver and Silver-to-Gold PySpark pipelines
├── tests/                   # PyTest unit tests for watermark, DQ, dedup, SCD2 & facts
├── databricks.yml           # Databricks Asset Bundle root configuration
├── pyproject.toml           # Package metadata & console script entry points
├── LICENSE                  # Repository license
├── requirements.txt         # Python dependencies
└── README.md

```

## Running Pipelines & Tests Locally

### Run Local Medallion Drivers

```powershell
$env:PYTHONPATH = "."
python -m src.jobs.bronze_to_silver
python -m src.jobs.silver_to_gold --run-ts "2026-11-01T00:00:00Z"

```

### Linux / macOS / CI

```bash
export PYTHONPATH=.
pytest -v

```

### Windows (PowerShell)

```powershell
$env:PYTHONPATH = "."
$env:JAVA_HOME = "<path-to-jdk-17>"
$env:HADOOP_HOME = "<path-to-hadoop>"
$env:SPARK_LOCAL_IP = "127.0.0.1"
$env:PYSPARK_PYTHON = "<path-to-python>"
$env:PYSPARK_DRIVER_PYTHON = "<path-to-python>"
python -m pytest -v

```

_(Note: Datasets in `sample_data/` are synthetic test fixtures created for local verification and portfolio demonstration.)_

## Execution & Gold Output

![Local Test Suite Run](docs/images/workflow_run.png)

![Gold Dimension & Fact Output](docs/images/gold_tables.png)
