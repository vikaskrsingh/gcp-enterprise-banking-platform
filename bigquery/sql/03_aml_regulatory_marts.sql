-- ==============================================================================
-- 03_AML_REGULATORY_MARTS.SQL: Regulatory & Executive Risk Marts
-- ==============================================================================

-- Executive Fraud & Risk KPI Mart View
CREATE OR REPLACE VIEW `bank_marts.v_executive_fraud_kpis` AS
SELECT
  DATE(t.transaction_timestamp) AS report_date,
  t.channel,
  COUNT(DISTINCT t.transaction_id) AS total_transactions,
  SUM(t.amount) AS total_volume_usd,
  COUNT(DISTINCT a.alert_id) AS total_alerts_generated,
  COUNT(DISTINCT CASE WHEN a.risk_score >= 0.85 THEN a.alert_id END) AS high_severity_alerts,
  ROUND(
    SAFE_DIVIDE(COUNT(DISTINCT a.alert_id), COUNT(DISTINCT t.transaction_id)) * 100,
    3
  ) AS alert_rate_percentage,
  SUM(CASE WHEN a.alert_id IS NOT NULL THEN t.amount ELSE 0 END) AS total_flagged_volume_usd
FROM `bank_dwh.fact_transactions` t
LEFT JOIN `bank_dwh.fact_fraud_alerts` a ON t.transaction_id = a.transaction_id
GROUP BY report_date, t.channel;


-- FinCEN SAR (Suspicious Activity Report) Candidates View
CREATE OR REPLACE VIEW `bank_marts.v_regulatory_sar_candidates` AS
SELECT
  aml.account_id,
  c.customer_id,
  c.customer_segment,
  c.country_of_residence,
  c.pep_flag,
  aml.aml_risk_score,
  aml.risk_tier,
  aml.is_mule_candidate,
  aml.smurf_tx_count,
  aml.smurf_total_amount,
  aml.has_circular_flow,
  aml.inbound_total_amount,
  aml.outbound_total_amount,
  aml.analysis_timestamp,
  ARRAY_AGG(STRUCT(
    a.alert_id,
    a.alert_type,
    a.risk_score,
    a.reason_codes,
    a.alert_timestamp
  ) IGNORE NULLS) AS associated_stream_alerts
FROM `bank_marts.mart_aml_suspicious_activity` aml
JOIN `bank_dwh.dim_accounts` acc ON aml.account_id = acc.account_id
JOIN `bank_dwh.dim_customers` c ON acc.customer_id = c.customer_id
LEFT JOIN `bank_dwh.fact_fraud_alerts` a ON aml.account_id = a.account_id
WHERE aml.risk_tier = 'CRITICAL_AML_RISK'
   OR aml.aml_risk_score >= 0.75
GROUP BY
  aml.account_id,
  c.customer_id,
  c.customer_segment,
  c.country_of_residence,
  c.pep_flag,
  aml.aml_risk_score,
  aml.risk_tier,
  aml.is_mule_candidate,
  aml.smurf_tx_count,
  aml.smurf_total_amount,
  aml.has_circular_flow,
  aml.inbound_total_amount,
  aml.outbound_total_amount,
  aml.analysis_timestamp;

