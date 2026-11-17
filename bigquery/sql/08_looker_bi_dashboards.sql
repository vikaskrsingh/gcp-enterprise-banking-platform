-- ==============================================================================
-- 08_looker_bi_dashboards.sql
-- Enterprise Looker & BigQuery BI Analytics Views
-- Purpose: Pre-aggregated semantic models and direct-query views optimized for
--          Looker Studio, PowerBI, and Executive Ops Dashboards.
-- ==============================================================================

-- ------------------------------------------------------------------------------
-- DASHBOARD 1: Real-Time Fraud Operations & Anomaly Intelligence Hub
-- Refresh Rate: Continuous / Sub-minute Direct Query
-- ------------------------------------------------------------------------------
CREATE OR REPLACE VIEW `bank_marts.vw_looker_fraud_operations_kpis` AS
WITH recent_alerts AS (
  SELECT
    a.alert_id,
    a.transaction_id,
    a.account_id,
    a.risk_score,
    a.reason_codes AS fraud_reasons,
    t.channel,
    t.amount,
    t.currency,
    t.location_country AS location,
    a.alert_timestamp,
    EXTRACT(DATE FROM a.alert_timestamp) AS alert_date,
    EXTRACT(HOUR FROM a.alert_timestamp) AS alert_hour
  FROM
    `bank_dwh.fact_fraud_alerts` a
  JOIN
    `bank_dwh.fact_transactions` t
    ON a.transaction_id = t.transaction_id
  WHERE
    a.alert_timestamp >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 7 DAY)
)
SELECT
  alert_date,
  alert_hour,
  channel,
  location,
  COUNT(alert_id) AS total_fraud_alerts,
  ROUND(SUM(amount), 2) AS total_fraud_exposure_usd,
  ROUND(AVG(risk_score), 4) AS avg_fraud_risk_score,
  COUNTIF(risk_score >= 0.85) AS critical_severity_alerts,
  COUNTIF(EXISTS(SELECT 1 FROM UNNEST(fraud_reasons) r WHERE r = 'GEO_IMPOSSIBLE_TRAVEL')) AS geo_impossible_travel_count,
  COUNTIF(EXISTS(SELECT 1 FROM UNNEST(fraud_reasons) r WHERE r = 'HIGH_VELOCITY_5M')) AS high_velocity_count
FROM
  recent_alerts
GROUP BY
  alert_date, alert_hour, channel, location;


-- ------------------------------------------------------------------------------
-- DASHBOARD 2: Anti-Money Laundering (AML) Compliance & FinCEN SAR Tracker
-- Refresh Rate: Daily Batch Refresh
-- ------------------------------------------------------------------------------
CREATE OR REPLACE VIEW `bank_marts.vw_looker_aml_compliance_tracker` AS
SELECT
  c.customer_id,
  c.customer_segment,
  c.country_of_residence,
  c.risk_tier AS kyc_risk_tier,
  c.pep_flag,
  sar.account_id,
  sar.smurf_tx_count AS structuring_transaction_count,
  ROUND(sar.smurf_total_amount, 2) AS structuring_volume_usd,
  sar.is_mule_candidate AS smurfing_flag,
  sar.aml_risk_score AS composite_aml_risk_score,
  sar.risk_tier AS risk_classification,
  CASE
    WHEN sar.aml_risk_score >= 0.85 THEN 'MANDATORY_SAR_FILING_REQUIRED'
    WHEN sar.aml_risk_score >= 0.70 THEN 'ENHANCED_DUE_DILIGENCE_CASE'
    ELSE 'STANDARD_COMPLIANCE_REVIEW'
  END AS compliance_action_required,
  sar.analysis_timestamp AS last_evaluation_timestamp
FROM
  `bank_marts.mart_aml_suspicious_activity` sar
JOIN
  `bank_dwh.dim_accounts` acc
  ON sar.account_id = acc.account_id
JOIN
  `bank_dwh.dim_customers_scd2` c
  ON acc.customer_id = c.customer_id
WHERE
  c.is_current = TRUE;


-- ------------------------------------------------------------------------------
-- DASHBOARD 3: General Ledger EoD Reconciliation Break Summary
-- Refresh Rate: Daily EoD
-- ------------------------------------------------------------------------------
CREATE OR REPLACE VIEW `bank_marts.vw_looker_ledger_reconciliation_breaks` AS
SELECT
  DATE(reconciliation_timestamp) AS audit_date,
  account_id,
  ROUND(opening_balance, 2) AS opening_balance,
  ROUND(closing_balance, 2) AS general_ledger_balance,
  ROUND(expected_closing_balance, 2) AS core_calculated_balance,
  ROUND(discrepancy_amount, 2) AS discrepancy_usd,
  reconciliation_status,
  CASE
    WHEN ABS(discrepancy_amount) > 1000.00 THEN 'SEVERITY_1_BLOCKING_BREAK'
    WHEN ABS(discrepancy_amount) > 0.00 THEN 'SEVERITY_2_LEDGER_ADJUSTMENT'
    ELSE 'BALANCED_OK'
  END AS break_severity,
  reconciliation_timestamp
FROM
  `bank_marts.mart_daily_reconciliation`
WHERE
  DATE(reconciliation_timestamp) >= DATE_SUB(CURRENT_DATE(), INTERVAL 30 DAY);


-- ------------------------------------------------------------------------------
-- DASHBOARD 4: Real-Time Speed vs Batch Liquidity & Available Balance Health
-- Refresh Rate: Real-time Streaming
-- ------------------------------------------------------------------------------
CREATE OR REPLACE VIEW `bank_marts.vw_looker_realtime_liquidity_summary` AS
SELECT
  account_id,
  customer_id,
  account_type,
  account_status,
  batch_reconciled_balance AS settled_eod_balance,
  pending_speed_delta AS pending_hot_stream_delta,
  real_time_available_balance AS realtime_available_balance,
  CASE
    WHEN real_time_available_balance < 0 THEN 'OVERDRAFT_DEFICIT'
    WHEN real_time_available_balance < 1000 THEN 'LOW_LIQUIDITY_BUFFER'
    ELSE 'HEALTHY_SOLVENT'
  END AS liquidity_health_status,
  CURRENT_TIMESTAMP() AS as_of_timestamp
FROM
  `bank_marts.v_lambda_realtime_account_balance`;
