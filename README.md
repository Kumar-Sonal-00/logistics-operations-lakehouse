@'
@'

# Logistics Operations Lakehouse

## About the Project

In supply chain and logistics operations, two operational challenges come up constantly:

1. **Dirty or duplicate event streams:** Upstream carrier scan feeds and shipment systems can emit malformed or invalid records—such as non-positive or missing package weights (`INVALID_WEIGHT`), missing shipment identifiers (`MISSING_SHIPMENT_ID`), missing carrier identifiers (`MISSING_CARRIER_ID`), or unrecognized scan statuses (`INVALID_STATUS`)—as well as duplicate or out-of-order retries for the same `event_id`. Aborting an entire batch on a bad record delays operational visibility, while blindly ingesting duplicates inflates shipment counts and distorts transit and cost metrics.
2. **Mutable carrier terms over time:** Carriers change `carrier_name`, `sla_tier`, `base_rate_per_kg`, and `country_code` across snapshots. Overwriting dimension attributes in place rewrites history and makes historical SLA and shipping cost calculations inaccurate.

This project implements a **Logistics Operations Lakehouse** using **PySpark**, **Delta Lake**, **SQL**, and **GitHub Actions** CI to address both problems cleanly across a **Medallion Architecture** with explicit quarantine routing, watermark-based incremental filtering, deterministic deduplication, and **Slowly Changing Dimension Type 2 (SCD2)** tracking.

## Architecture & How the Pipeline Works

The lakehouse uses a **Medallion Architecture** with explicit quarantine routing so bad records are isolated with reason codes while valid shipments and tracking events continue through deduplication, enrichment, and dimensional modeling:

    [Raw Shipments, Tracking Events & Carrier Snapshots]
                            │
                            ▼
            ┌───────────────────────────────┐
            │   Bronze (Raw Delta)          │  <- Watermark filtering & ingestion metadata
            └───────────────┬───────────────┘
                            │
                    ┌───────┴───────┐
                    ▼               ▼
            ┌───────────────┐ ┌────────────────────────────────┐
            │ Silver        │ │ Quarantine Dataset             │
            │ (Cleaned &    │ │ (quarantine_reason:            │
            │  Deduplicated)│ │  INVALID_WEIGHT,               │
            └───────┬───────┘ │  MISSING_SHIPMENT_ID,          │
                    │         │  MISSING_CARRIER_ID,           │
                    │         │  INVALID_STATUS)               │
                    ▼         └────────────────────────────────┘
            ┌──────────────────────────────────────────────────┐
            │ Gold (Dimensional Model + SCD Type 2)            │
            │ - SCD Type 2 carrier dimension history           │
            │ - Enriched shipment facts, SLA & cost estimates  │
            └────────────────────────┬─────────────────────────┘
                                     │
                                     ▼
                    [Logistics Ops, SLA, Cost & BI]

- **Incremental Ingestion & Bronze -> Silver (`src/ingestion/watermark_ingest.py`, `src/transformations/bronze_to_silver.py`, `src/common/dq_checks.py`):** Filters incoming records after `last_watermark_ts`, evaluates incoming tracking/shipment events against data quality checks, routes invalid rows to quarantine with explicit `quarantine_reason` codes (`INVALID_WEIGHT`, `MISSING_SHIPMENT_ID`, `MISSING_CARRIER_ID`, `INVALID_STATUS`) without failing the batch, and deduplicates valid events deterministically by `event_id` (`event_version` descending, `_ingested_at` descending) so the latest valid version is retained.
- **Silver -> Gold (`src/transformations/silver_to_gold.py`):** Computes a SHA-256 `attr_hash` across tracked carrier fields (`carrier_name`, `sla_tier`, `base_rate_per_kg`, `country_code`), generates SCD Type 2 delta rows (`is_current`, `effective_from`, `effective_to`, `merge_key`) for Delta `MERGE`, and enriches shipment records with active carrier attributes, `transit_hours`, `is_on_time` SLA status, and `estimated_shipping_cost` (`ROUND(weight_kg * base_rate_per_kg, 2)`).
- **DDL, Fixtures & CI (`sql/`, `sample_data/`, `.github/workflows/`):** Defines target Lakehouse schemas and Delta tables, provides synthetic JSON/CSV fixtures in `sample_data/`, and runs automated CI checks alongside `pytest` unit tests.

For deeper design notes, see `docs/architecture.md`.

## Repository Structure

    ├── .github/workflows/       # GitHub Actions CI validation workflows
    ├── docs/                    # Architecture and design documentation
    ├── resources/               # Workflow and job resource definitions
    ├── sample_data/             # Synthetic JSON & CSV fixtures for unit tests
    ├── sql/                     # Lakehouse SQL DDL scripts
    ├── src/
    │   ├── common/              # Spark session & reusable DQ checks
    │   ├── ingestion/           # Watermark-based incremental filtering
    │   └── transformations/     # Bronze-to-Silver and Silver-to-Gold PySpark pipelines
    ├── tests/                   # PyTest unit tests for watermark, DQ, dedup, SCD2 & facts
    ├── requirements.txt         # Python dependencies
    └── README.md

## Running Unit Tests Locally

### Linux / macOS / CI

    export PYTHONPATH=.
    pytest -v

### Windows (PowerShell)

    $env:PYTHONPATH = "."
    python -m pytest -v

(Note: Datasets in `sample_data/` are synthetic test fixtures created for local verification and portfolio demonstration.)
'@ | Set-Content -Path "README.md" -Encoding UTF8

@'

# Logistics Operations Lakehouse — Architecture

## Medallion Data Flow

    [Shipments, Tracking Events & Carrier Snapshots]
                            │
                            ▼
            ┌───────────────────────────────┐
            │   Bronze (Raw Delta)          │  <- Watermark filtering & ingestion metadata
            └───────────────┬───────────────┘
                            │
                    ┌───────┴───────┐
                    ▼               ▼
            ┌───────────────┐ ┌────────────────────────────────┐
            │ Silver        │ │ Quarantine Dataset             │
            │ (Cleaned &    │ │ (quarantine_reason:            │
            │  Deduplicated)│ │  INVALID_WEIGHT,               │
            └───────┬───────┘ │  MISSING_SHIPMENT_ID,          │
                    │         │  MISSING_CARRIER_ID,           │
                    │         │  INVALID_STATUS)               │
                    ▼         └────────────────────────────────┘
            ┌──────────────────────────────────────────────────┐
            │ Gold (Star Schema + SCD Type 2)                  │
            │ - dim_carrier (SCD Type 2 history)               │
            │ - fact_shipments (transit_hours, SLA, cost)      │
            └────────────────────────┬─────────────────────────┘
                                     │
                                     ▼
                    [Logistics Ops, SLA, Cost & BI]

## Key Design Decisions

- **Watermark-based incremental ingestion (`src/ingestion/watermark_ingest.py`):** Filters rows strictly newer than `last_watermark_ts` so incremental runs avoid reprocessing historical events.
- **Explicit quarantine routing (`src/common/dq_checks.py`, `src/transformations/bronze_to_silver.py`):** Evaluates `shipment_id`, `carrier_id`, `weight_kg`, and `status`, assigning `quarantine_reason` codes (`MISSING_SHIPMENT_ID`, `MISSING_CARRIER_ID`, `INVALID_WEIGHT`, `INVALID_STATUS`) so bad records are quarantined without halting valid shipment processing.
- **Deterministic event deduplication (`src/transformations/bronze_to_silver.py`):** Deduplicates valid events by `event_id` using `event_version` descending and `_ingested_at` descending so retries and out-of-order scans resolve consistently.
- **SCD Type 2 carrier dimension (`src/transformations/silver_to_gold.py`):** Hashes tracked attributes (`carrier_name`, `sla_tier`, `base_rate_per_kg`, `country_code`) with SHA-256 (`attr_hash`) and builds both closing rows (`is_current = False`, `effective_to = run_ts`) and new active rows (`is_current = True`, `effective_to = None`) for Delta `MERGE`.
- **Shipment fact metrics (`src/transformations/silver_to_gold.py`):** Joins shipments with current `dim_carrier` rows to compute `transit_hours`, `is_on_time` (`transit_hours <= promised_hours`), and `estimated_shipping_cost` (`ROUND(weight_kg * base_rate_per_kg, 2)`).
  '@ | Set-Content -Path "docs\architecture.md" -Encoding UTF8

## Execution & Gold Output

![Local Test Suite Run](docs/images/workflow_run.png)

![Gold Carrier & Shipments Output](docs/images/gold_tables.png)

## Execution & Gold Output

![Local Test Suite Run](docs/images/workflow_run.png)

![Gold Carrier & Shipments Output](docs/images/gold_tables.png)
