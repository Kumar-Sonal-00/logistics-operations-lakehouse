CREATE SCHEMA IF NOT EXISTS logistics_bronze;
CREATE SCHEMA IF NOT EXISTS logistics_silver;
CREATE SCHEMA IF NOT EXISTS logistics_gold;

CREATE TABLE IF NOT EXISTS logistics_bronze.raw_tracking_events (
  event_id STRING,
  event_version INT,
  shipment_id STRING,
  carrier_id STRING,
  status STRING,
  weight_kg DOUBLE,
  event_ts STRING,
  _ingested_at STRING
)
USING DELTA;

CREATE TABLE IF NOT EXISTS logistics_silver.tracking_events_clean (
  event_id STRING,
  event_version INT,
  shipment_id STRING,
  carrier_id STRING,
  status STRING,
  weight_kg DOUBLE,
  event_ts STRING,
  _ingested_at STRING
)
USING DELTA;

CREATE TABLE IF NOT EXISTS logistics_silver.tracking_events_quarantine (
  event_id STRING,
  event_version INT,
  shipment_id STRING,
  carrier_id STRING,
  status STRING,
  weight_kg DOUBLE,
  event_ts STRING,
  _ingested_at STRING,
  quarantine_reason STRING
)
USING DELTA;

CREATE TABLE IF NOT EXISTS logistics_gold.dim_carrier (
  carrier_id STRING,
  carrier_name STRING,
  sla_tier STRING,
  base_rate_per_kg DOUBLE,
  country_code STRING,
  attr_hash STRING,
  effective_from STRING,
  effective_to STRING,
  is_current BOOLEAN
)
USING DELTA;

CREATE TABLE IF NOT EXISTS logistics_gold.fact_shipments (
  shipment_id STRING,
  carrier_id STRING,
  weight_kg DOUBLE,
  promised_hours DOUBLE,
  dispatched_at STRING,
  delivered_at STRING,
  sla_tier STRING,
  base_rate_per_kg DOUBLE,
  transit_hours DOUBLE,
  is_on_time BOOLEAN,
  estimated_shipping_cost DOUBLE
)
USING DELTA;
