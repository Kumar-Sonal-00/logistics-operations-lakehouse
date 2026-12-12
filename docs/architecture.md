# Logistics Operations Lakehouse — Architecture

## Data Flow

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

## Key Design Decisions

- **Incremental watermark filtering (`src/ingestion/watermark_ingest.py`):** Filters incoming records strictly after `last_watermark_ts` so scheduled incremental runs process only newly arrived events rather than re-scanning historical data.
- **Quarantine over batch failure (`src/common/dq_checks.py`, `src/transformations/bronze_to_silver.py`):** Evaluates `shipment_id`, `carrier_id`, `weight_kg`, and `status`, routing invalid rows to a quarantine dataset with explicit `quarantine_reason` codes (`MISSING_SHIPMENT_ID`, `MISSING_CARRIER_ID`, `INVALID_WEIGHT`, `INVALID_STATUS`) so valid shipments continue downstream without interruption.
- **Deterministic event deduplication (`src/transformations/bronze_to_silver.py`):** Deduplicates valid tracking events by `event_id` ordering by `event_version` descending and `_ingested_at` descending (`row_number() == 1`) so duplicate or out-of-order retries resolve consistently.
- **SCD Type 2 carrier dimension (`src/transformations/silver_to_gold.py`):** Computes a SHA-256 `attr_hash` over tracked carrier attributes (`carrier_name`, `sla_tier`, `base_rate_per_kg`, `country_code`) and generates closing rows (`is_current = false`, `effective_to = run_ts`, `merge_key = carrier_id`) plus new active rows (`is_current = true`, `effective_to = null`, `merge_key = null`) ready for Delta `MERGE`.
- **Shipment fact enrichment (`src/transformations/silver_to_gold.py`):** Joins shipment records with current `dim_carrier` rows to compute `transit_hours`, evaluate `is_on_time` against `promised_hours`, and calculate `estimated_shipping_cost` (`ROUND(weight_kg * base_rate_per_kg, 2)`).
