-- ==============================================================================
-- 07_LAMBDA_SERVING_VIEWS.SQL: Lambda Architecture Unified Serving Layer
-- ==============================================================================

-- 1. Unified Lambda Transactions View (Batch Layer + Speed Layer Synthesis)
CREATE OR REPLACE VIEW `bank_marts.v_lambda_unified_transactions` AS
WITH
-- Batch Layer (Master Cold Data)
batch_layer AS (
  SELECT
    transaction_id,
    account_id,
    customer_id,
    amount,
    currency,
    transaction_type,
    channel,
    merchant_id,
    merchant_category_code,
    location_city,
    location_country,
    is_international,
    transaction_timestamp,
    'BATCH' AS source_layer,
    1 AS layer_priority
  FROM `bank_dwh.fact_transactions`
),

-- Speed Layer (Hot Real-Time Streaming Data from Dataflow / PubSub)
speed_layer AS (
  SELECT
    transaction_id,
    account_id,
    customer_id,
    amount,
    currency,
    transaction_type,
    channel,
    merchant_id,
    merchant_category_code,
    location_city,
    location_country,
    COALESCE(location_country != 'US', FALSE) AS is_international,
    event_timestamp AS transaction_timestamp,
    'SPEED' AS source_layer,
    2 AS layer_priority
  FROM `bank_raw.v_clean_streaming_transactions`
  WHERE ingestion_timestamp >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 48 HOUR)
),

-- Union and Deduplicate (Batch Layer takes precedence for historical, Speed fills the real-time gap)
combined_layers AS (
  SELECT * FROM batch_layer
  UNION ALL
  SELECT * FROM speed_layer
),
deduped_transactions AS (
  SELECT *,
    ROW_NUMBER() OVER(
      PARTITION BY transaction_id
      ORDER BY layer_priority ASC, transaction_timestamp DESC
    ) AS rn
  FROM combined_layers
)
SELECT
  t.transaction_id,
  t.account_id,
  t.customer_id,
  t.amount,
  t.currency,
  t.transaction_type,
  t.channel,
  t.merchant_id,
  t.merchant_category_code,
  t.location_city,
  t.location_country,
  t.is_international,
  t.transaction_timestamp,
  t.source_layer,
  -- SCD Type 2 Customer Attributes (Current Version)
  c.customer_segment,
  c.risk_tier AS customer_risk_tier,
  c.pep_flag,
  c.valid_from AS customer_profile_version_ts,
  -- SCD Type 1 Account Attributes
  a.account_type,
  a.account_status,
  a.branch_code
FROM deduped_transactions t
LEFT JOIN `bank_dwh.dim_customers_scd2` c
  ON t.customer_id = c.customer_id AND c.is_current = TRUE
LEFT JOIN `bank_dwh.dim_accounts_scd1` a
  ON t.account_id = a.account_id
WHERE t.rn = 1;


-- 2. Real-Time Lambda Account Balance View
-- Synthesizes Core Batch Balance + Real-Time Streaming Delta
CREATE OR REPLACE VIEW `bank_marts.v_lambda_realtime_account_balance` AS
WITH streaming_deltas AS (
  SELECT
    account_id,
    SUM(CASE WHEN transaction_type = 'CREDIT' THEN amount ELSE -amount END) AS pending_stream_delta,
    COUNT(transaction_id) AS pending_stream_tx_count,
    MAX(event_timestamp) AS last_streaming_tx_time
  FROM `bank_raw.v_clean_streaming_transactions`
  WHERE ingestion_timestamp >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 24 HOUR)
  GROUP BY account_id
)
SELECT
  a.account_id,
  a.customer_id,
  a.account_type,
  a.account_status,
  a.current_balance AS batch_reconciled_balance,
  COALESCE(s.pending_stream_delta, 0.0) AS pending_speed_delta,
  ROUND(a.current_balance + COALESCE(s.pending_stream_delta, 0.0), 2) AS real_time_available_balance,
  COALESCE(s.pending_stream_tx_count, 0) AS unposted_streaming_tx_count,
  s.last_streaming_tx_time,
  a.last_updated_timestamp AS last_batch_reconciled_time
FROM `bank_dwh.dim_accounts_scd1` a
LEFT JOIN streaming_deltas s ON a.account_id = s.account_id;

