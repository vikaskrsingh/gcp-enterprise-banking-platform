-- ==============================================================================
-- 06_DATA_QUALITY_FRAMEWORK.SQL: Enterprise Audit & Financial Rule Assertions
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

-- 3. Stored Procedure: Execute End-to-End Enterprise Data Quality Rules
CREATE OR REPLACE PROCEDURE `bank_dwh.sp_execute_data_quality_suite`(run_date DATE)
BEGIN
  DECLARE v_eval_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP();
  DECLARE v_total_tx INT64;
  DECLARE v_failed_pk INT64;
  DECLARE v_failed_amt INT64;
  DECLARE v_failed_curr INT64;
  DECLARE v_failed_ofac INT64;
  DECLARE v_failed_smurf INT64;

  -- Step 1: Count total transactions for evaluation date
  SET v_total_tx = (
    SELECT COUNT(*) 
    FROM `bank_dwh.fact_transactions` 
    WHERE DATE(transaction_timestamp) = run_date
  );

  -- Step 2: Rule DQ-01 - PK Completeness
  SET v_failed_pk = (
    SELECT COUNT(*) 
    FROM `bank_dwh.fact_transactions` 
    WHERE DATE(transaction_timestamp) = run_date 
      AND (transaction_id IS NULL OR TRIM(transaction_id) = '')
  );

  -- Step 3: Rule DQ-02 - Amount Range Check (> $0 and <= $10,000,000)
  SET v_failed_amt = (
    SELECT COUNT(*) 
    FROM `bank_dwh.fact_transactions` 
    WHERE DATE(transaction_timestamp) = run_date 
      AND (amount <= 0.0 OR amount > 10000000.0)
  );

  -- Step 4: Rule DQ-03 - ISO Currency Check
  SET v_failed_curr = (
    SELECT COUNT(*) 
    FROM `bank_dwh.fact_transactions` 
    WHERE DATE(transaction_timestamp) = run_date 
      AND currency NOT IN ('USD', 'EUR', 'GBP', 'CAD', 'JPY', 'SGD', 'CHF', 'AUD')
  );

  -- Step 5: Rule DQ-09 - OFAC Sanctioned Country Block
  SET v_failed_ofac = (
    SELECT COUNT(*) 
    FROM `bank_dwh.fact_transactions` 
    WHERE DATE(transaction_timestamp) = run_date 
      AND location_country IN ('IR', 'KP', 'SY', 'CU')
  );

  -- Step 6: Rule DQ-07 - FinCEN Structuring / Smurfing Anomaly ($9k - $10k Deposits)
  SET v_failed_smurf = (
    SELECT COUNT(*) 
    FROM `bank_dwh.fact_transactions` 
    WHERE DATE(transaction_timestamp) = run_date 
      AND transaction_type = 'DEPOSIT'
      AND amount >= 9000.0 AND amount < 10000.0
  );

  -- Step 7: Record Audit Metrics into dq_audit_log
  INSERT INTO `bank_dwh.dq_audit_log` (rule_id, rule_name, table_name, records_evaluated, records_failed, pass_rate, status, execution_timestamp)
  VALUES
    ('DQ-01', 'PK_COMPLETENESS', 'fact_transactions', v_total_tx, v_failed_pk, 
     ROUND(IEEE_DIVIDE(v_total_tx - v_failed_pk, GREATEST(v_total_tx, 1)), 4), 
     IF(v_failed_pk = 0, 'PASS', 'FAIL'), v_eval_time),

    ('DQ-02', 'AMOUNT_RANGE_CHECK', 'fact_transactions', v_total_tx, v_failed_amt, 
     ROUND(IEEE_DIVIDE(v_total_tx - v_failed_amt, GREATEST(v_total_tx, 1)), 4), 
     IF(v_failed_amt = 0, 'PASS', 'FAIL'), v_eval_time),

    ('DQ-03', 'CURRENCY_ISO_VALID', 'fact_transactions', v_total_tx, v_failed_curr, 
     ROUND(IEEE_DIVIDE(v_total_tx - v_failed_curr, GREATEST(v_total_tx, 1)), 4), 
     IF(v_failed_curr = 0, 'PASS', 'WARN'), v_eval_time),

    ('DQ-09', 'SANCTIONED_JURISDICTION_BLOCK', 'fact_transactions', v_total_tx, v_failed_ofac, 
     ROUND(IEEE_DIVIDE(v_total_tx - v_failed_ofac, GREATEST(v_total_tx, 1)), 4), 
     IF(v_failed_ofac = 0, 'PASS', 'FAIL'), v_eval_time),

    ('DQ-07', 'STRUCTURING_SMURFING_ANOMALY', 'fact_transactions', v_total_tx, v_failed_smurf, 
     ROUND(IEEE_DIVIDE(v_total_tx - v_failed_smurf, GREATEST(v_total_tx, 1)), 4), 
     IF(v_failed_smurf = 0, 'PASS', 'WARN'), v_eval_time);

  -- Circuit breaker: Raise error if critical fatal rules failed
  IF v_failed_pk > 0 OR v_failed_amt > 0 OR v_failed_ofac > 0 THEN
    RAISE USING MESSAGE = FORMAT('DATA QUALITY FATAL FAILURE: %d critical rule failures detected on %t', (v_failed_pk + v_failed_amt + v_failed_ofac), run_date);
  END IF;

END;
