-- ==============================================================================
-- 02_STAGING_VIEWS.SQL: Real-time Deduplication & Enriched Operational Views
-- ==============================================================================

-- Deduplicated View over Streaming Buffer
CREATE OR REPLACE VIEW `bank_raw.v_clean_streaming_transactions` AS
WITH ranked_transactions AS (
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
    terminal_id,
    location_city,
    location_country,
    ip_address,
    device_fingerprint,
    event_timestamp,
    ingestion_timestamp,
    ROW_NUMBER() OVER(
      PARTITION BY transaction_id
      ORDER BY ingestion_timestamp DESC
    ) AS row_num
  FROM `bank_raw.streaming_transactions`
  WHERE ingestion_timestamp >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 7 DAY)
)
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
  terminal_id,
  location_city,
  location_country,
  ip_address,
  device_fingerprint,
  event_timestamp,
  ingestion_timestamp
FROM ranked_transactions
WHERE row_num = 1;


-- Real-time Enriched Fraud Monitoring View
CREATE OR REPLACE VIEW `bank_dwh.v_live_fraud_investigations` AS
SELECT
  a.alert_id,
  a.alert_timestamp,
  a.alert_type,
  a.risk_score,
  a.velocity_count_5m,
  a.velocity_amount_5m,
  a.reason_codes,
  a.status,
  t.transaction_id,
  t.amount AS transaction_amount,
  t.currency,
  t.channel,
  t.location_city,
  t.location_country,
  t.is_international,
  c.customer_id,
  c.customer_segment,
  c.risk_tier AS customer_kyc_risk,
  c.pep_flag,
  acc.account_type,
  acc.current_balance
FROM `bank_dwh.fact_fraud_alerts` a
JOIN `bank_dwh.fact_transactions` t ON a.transaction_id = t.transaction_id
JOIN `bank_dwh.dim_customers` c ON a.customer_id = c.customer_id
JOIN `bank_dwh.dim_accounts` acc ON a.account_id = acc.account_id
WHERE a.alert_timestamp >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 24 HOUR)
ORDER BY a.risk_score DESC, a.alert_timestamp DESC;

