-- ==============================================================================
-- 01_DDL_TABLES.SQL: BigQuery Datasets & Partitioned / Clustered Tables
-- ==============================================================================

-- 1. Create Datasets
CREATE SCHEMA IF NOT EXISTS `bank_raw`
OPTIONS (
  location = 'US',
  description = 'Raw streaming buffer and staging lakehouse ingestion layer'
);

CREATE SCHEMA IF NOT EXISTS `bank_dwh`
OPTIONS (
  location = 'US',
  description = 'Core Enterprise Banking Data Warehouse'
);

CREATE SCHEMA IF NOT EXISTS `bank_marts`
OPTIONS (
  location = 'US',
  description = 'Curated Financial, AML, and Regulatory Reporting Data Marts'
);

-- 2. Dimension Tables (DWH)
CREATE TABLE IF NOT EXISTS `bank_dwh.dim_customers` (
  customer_id STRING NOT NULL,
  kyc_status STRING NOT NULL,
  customer_segment STRING NOT NULL,
  country_of_residence STRING NOT NULL,
  risk_tier STRING NOT NULL,
  pep_flag BOOLEAN NOT NULL,
  onboarding_timestamp TIMESTAMP NOT NULL
)
CLUSTER BY customer_id, risk_tier;

CREATE TABLE IF NOT EXISTS `bank_dwh.dim_accounts` (
  account_id STRING NOT NULL,
  customer_id STRING NOT NULL,
  account_type STRING NOT NULL,
  account_status STRING NOT NULL,
  current_balance NUMERIC NOT NULL,
  currency STRING NOT NULL,
  opened_date DATE NOT NULL,
  branch_code STRING
)
CLUSTER BY account_id, customer_id;

-- 3. Fact Tables (DWH)
CREATE TABLE IF NOT EXISTS `bank_dwh.fact_transactions` (
  transaction_id STRING NOT NULL,
  account_id STRING NOT NULL,
  customer_id STRING NOT NULL,
  amount NUMERIC NOT NULL,
  currency STRING NOT NULL,
  transaction_type STRING NOT NULL,
  channel STRING NOT NULL,
  merchant_id STRING,
  merchant_category_code STRING,
  location_city STRING,
  location_country STRING,
  is_international BOOLEAN NOT NULL,
  transaction_timestamp TIMESTAMP NOT NULL,
  created_at TIMESTAMP NOT NULL
)
PARTITION BY DATE(transaction_timestamp)
CLUSTER BY account_id, merchant_category_code;

CREATE TABLE IF NOT EXISTS `bank_dwh.fact_fraud_alerts` (
  alert_id STRING NOT NULL,
  transaction_id STRING NOT NULL,
  account_id STRING NOT NULL,
  customer_id STRING NOT NULL,
  alert_type STRING NOT NULL,
  risk_score FLOAT64 NOT NULL,
  velocity_count_5m INT64,
  velocity_amount_5m NUMERIC,
  reason_codes ARRAY<STRING>,
  status STRING NOT NULL,
  sar_generated BOOLEAN,
  alert_timestamp TIMESTAMP NOT NULL
)
PARTITION BY DATE(alert_timestamp)
CLUSTER BY account_id, alert_type;

-- 4. Analytical Mart Tables (Marts)
CREATE TABLE IF NOT EXISTS `bank_marts.mart_daily_reconciliation` (
  account_id STRING NOT NULL,
  tx_count INT64,
  total_credits FLOAT64,
  total_debits FLOAT64,
  net_tx_change FLOAT64,
  opening_balance FLOAT64,
  closing_balance FLOAT64,
  expected_closing_balance FLOAT64,
  discrepancy_amount FLOAT64,
  reconciliation_status STRING NOT NULL,
  reconciliation_timestamp TIMESTAMP NOT NULL
)
PARTITION BY DATE(reconciliation_timestamp)
CLUSTER BY account_id, reconciliation_status;

CREATE TABLE IF NOT EXISTS `bank_marts.mart_aml_suspicious_activity` (
  account_id STRING NOT NULL,
  inbound_tx_count INT64,
  inbound_total_amount FLOAT64,
  distinct_senders INT64,
  outbound_tx_count INT64,
  outbound_total_amount FLOAT64,
  distinct_beneficiaries INT64,
  is_mule_candidate BOOLEAN,
  smurf_tx_count INT64,
  smurf_distinct_senders INT64,
  smurf_total_amount FLOAT64,
  has_circular_flow BOOLEAN,
  aml_risk_score FLOAT64 NOT NULL,
  risk_tier STRING NOT NULL,
  analysis_timestamp TIMESTAMP NOT NULL
)
PARTITION BY DATE(analysis_timestamp)
CLUSTER BY risk_tier, account_id;

