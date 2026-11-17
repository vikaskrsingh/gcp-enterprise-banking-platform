-- ==============================================================================
-- 06_DATA_QUALITY_FRAMEWORK.SQL: Audit Logging & Quarantine Tables
-- ==============================================================================

-- 1. Data Quality Execution Audit Log
CREATE TABLE IF NOT EXISTS `bank_dwh.dq_audit_log` (
  rule_id STRING NOT NULL,
  rule_name STRING NOT NULL,
  table_name STRING NOT NULL,
  records_evaluated INT64 NOT NULL,
  records_failed INT64 NOT NULL,
  pass_rate FLOAT64 NOT NULL,
  status STRING NOT NULL, -- PASS, WARN, FAIL
  execution_timestamp TIMESTAMP NOT NULL
)
PARTITION BY DATE(execution_timestamp)
CLUSTER BY status, table_name;

-- 2. Quarantine Table for Data Quality Failures
CREATE TABLE IF NOT EXISTS `bank_raw.quarantine_transactions` (
  quarantine_id STRING NOT NULL,
  transaction_id STRING,
  account_id STRING,
  raw_payload STRING,
  failure_reasons ARRAY<STRING>,
  quarantine_timestamp TIMESTAMP NOT NULL
)
PARTITION BY DATE(quarantine_timestamp)
CLUSTER BY transaction_id;

