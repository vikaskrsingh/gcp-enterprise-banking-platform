-- ==============================================================================
-- 04_RECONCILIATION_STORED_PROC.SQL: Daily Automated Reconciliation Validation
-- ==============================================================================

CREATE OR REPLACE PROCEDURE `bank_dwh.sp_validate_daily_reconciliation`(IN target_date DATE)
BEGIN
  DECLARE total_breaks INT64 DEFAULT 0;
  DECLARE max_discrepancy FLOAT64 DEFAULT 0.0;
  DECLARE audit_status STRING;

  -- 1. Query metrics from reconciliation mart
  SET (total_breaks, max_discrepancy) = (
    SELECT AS STRUCT
      COUNT(CASE WHEN reconciliation_status != 'RECONCILED' THEN 1 END),
      COALESCE(MAX(discrepancy_amount), 0.0)
    FROM `bank_marts.mart_daily_reconciliation`
    WHERE DATE(reconciliation_timestamp) = target_date
  );

  -- 2. Determine compliance threshold status
  IF total_breaks > 0 AND max_discrepancy > 100.0 THEN
    SET audit_status = 'CRITICAL_LEDGER_BREAK';
  ELSEIF total_breaks > 0 THEN
    SET audit_status = 'MINOR_TIMING_DISCREPANCY';
  ELSE
    SET audit_status = 'CLEAN_RECONCILIATION';
  END IF;

  -- 3. Log into Audit Ledger Table
  CREATE TABLE IF NOT EXISTS `bank_dwh.audit_reconciliation_log` (
    audit_date DATE,
    reconciliation_run_timestamp TIMESTAMP,
    total_ledger_breaks INT64,
    max_discrepancy_amount FLOAT64,
    audit_status STRING
  );

  INSERT INTO `bank_dwh.audit_reconciliation_log`
  VALUES (target_date, CURRENT_TIMESTAMP(), total_breaks, max_discrepancy, audit_status);

  SELECT
    target_date AS processed_date,
    total_breaks AS accounts_with_breaks,
    max_discrepancy AS largest_discrepancy_usd,
    audit_status AS conclusion;
END;

