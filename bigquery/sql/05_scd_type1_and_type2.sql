-- ==============================================================================
-- 05_SCD_TYPE1_AND_TYPE2.SQL: Slowly Changing Dimensions (SCD) Implementation
-- ==============================================================================

-- 1. Staging Tables for CDC Ingestion
CREATE TABLE IF NOT EXISTS `bank_raw.cdc_accounts_staging` (
  account_id STRING NOT NULL,
  customer_id STRING NOT NULL,
  account_type STRING,
  account_status STRING,
  current_balance NUMERIC,
  currency STRING,
  branch_code STRING,
  cdc_operation STRING, -- INSERT, UPDATE, DELETE
  cdc_timestamp TIMESTAMP NOT NULL
);

CREATE TABLE IF NOT EXISTS `bank_raw.cdc_customers_staging` (
  customer_id STRING NOT NULL,
  kyc_status STRING,
  customer_segment STRING,
  country_of_residence STRING,
  risk_tier STRING,
  pep_flag BOOLEAN,
  cdc_operation STRING, -- INSERT, UPDATE, DELETE
  cdc_timestamp TIMESTAMP NOT NULL
);

-- 2. SCD Type 1: Accounts Dimension (In-Place Overwrite)
CREATE TABLE IF NOT EXISTS `bank_dwh.dim_accounts_scd1` (
  account_id STRING NOT NULL,
  customer_id STRING NOT NULL,
  account_type STRING NOT NULL,
  account_status STRING NOT NULL,
  current_balance NUMERIC NOT NULL,
  currency STRING NOT NULL,
  branch_code STRING,
  last_updated_timestamp TIMESTAMP NOT NULL
)
CLUSTER BY account_id, customer_id;

-- 3. SCD Type 2: Customers Dimension (Historical Versioning with valid_from / valid_to)
CREATE TABLE IF NOT EXISTS `bank_dwh.dim_customers_scd2` (
  surrogate_key STRING NOT NULL,
  customer_id STRING NOT NULL,
  kyc_status STRING NOT NULL,
  customer_segment STRING NOT NULL,
  country_of_residence STRING NOT NULL,
  risk_tier STRING NOT NULL,
  pep_flag BOOLEAN NOT NULL,
  checksum STRING NOT NULL,
  valid_from TIMESTAMP NOT NULL,
  valid_to TIMESTAMP,
  is_current BOOLEAN NOT NULL
)
PARTITION BY DATE(valid_from)
CLUSTER BY customer_id, is_current;


-- ==============================================================================
-- STORED PROCEDURE: Apply SCD Type 1 on dim_accounts
-- ==============================================================================
CREATE OR REPLACE PROCEDURE `bank_dwh.sp_apply_scd1_accounts`()
BEGIN
  -- Deduplicate staging to take the latest state per account
  MERGE `bank_dwh.dim_accounts_scd1` T
  USING (
    SELECT
      account_id, customer_id, account_type, account_status,
      current_balance, currency, branch_code, cdc_timestamp
    FROM (
      SELECT *,
        ROW_NUMBER() OVER(PARTITION BY account_id ORDER BY cdc_timestamp DESC) as rn
      FROM `bank_raw.cdc_accounts_staging`
    )
    WHERE rn = 1
  ) S
  ON T.account_id = S.account_id
  WHEN MATCHED AND S.cdc_timestamp > T.last_updated_timestamp THEN
    UPDATE SET
      T.customer_id = S.customer_id,
      T.account_type = COALESCE(S.account_type, T.account_type),
      T.account_status = COALESCE(S.account_status, T.account_status),
      T.current_balance = COALESCE(S.current_balance, T.current_balance),
      T.currency = COALESCE(S.currency, T.currency),
      T.branch_code = COALESCE(S.branch_code, T.branch_code),
      T.last_updated_timestamp = S.cdc_timestamp
  WHEN NOT MATCHED THEN
    INSERT (account_id, customer_id, account_type, account_status, current_balance, currency, branch_code, last_updated_timestamp)
    VALUES (S.account_id, S.customer_id, S.account_type, S.account_status, S.current_balance, S.currency, S.branch_code, S.cdc_timestamp);

  -- Truncate staging table once merged
  TRUNCATE TABLE `bank_raw.cdc_accounts_staging`;
END;


-- ==============================================================================
-- STORED PROCEDURE: Apply SCD Type 2 on dim_customers
-- ==============================================================================
CREATE OR REPLACE PROCEDURE `bank_dwh.sp_apply_scd2_customers`()
BEGIN
  DECLARE update_ts TIMESTAMP DEFAULT CURRENT_TIMESTAMP();

  -- Temporary table of latest staged customer updates with computed attribute checksum
  CREATE TEMP TABLE staging_latest AS
  SELECT
    customer_id,
    kyc_status,
    customer_segment,
    country_of_residence,
    risk_tier,
    pep_flag,
    TO_HEX(MD5(CONCAT(
      COALESCE(kyc_status, ''), '|',
      COALESCE(customer_segment, ''), '|',
      COALESCE(country_of_residence, ''), '|',
      COALESCE(risk_tier, ''), '|',
      CAST(COALESCE(pep_flag, FALSE) AS STRING)
    ))) AS new_checksum,
    cdc_timestamp
  FROM (
    SELECT *,
      ROW_NUMBER() OVER(PARTITION BY customer_id ORDER BY cdc_timestamp DESC) as rn
    FROM `bank_raw.cdc_customers_staging`
  )
  WHERE rn = 1;

  -- 1. Expire existing records where attributes have changed
  UPDATE `bank_dwh.dim_customers_scd2` target
  SET
    valid_to = update_ts,
    is_current = FALSE
  FROM staging_latest src
  WHERE target.customer_id = src.customer_id
    AND target.is_current = TRUE
    AND target.checksum != src.new_checksum;

  -- 2. Insert new versions for changed records and new customers
  INSERT INTO `bank_dwh.dim_customers_scd2` (
    surrogate_key,
    customer_id,
    kyc_status,
    customer_segment,
    country_of_residence,
    risk_tier,
    pep_flag,
    checksum,
    valid_from,
    valid_to,
    is_current
  )
  SELECT
    GENERATE_UUID() AS surrogate_key,
    src.customer_id,
    src.kyc_status,
    src.customer_segment,
    src.country_of_residence,
    src.risk_tier,
    src.pep_flag,
    src.new_checksum,
    update_ts AS valid_from,
    CAST(NULL AS TIMESTAMP) AS valid_to,
    TRUE AS is_current
  FROM staging_latest src
  LEFT JOIN `bank_dwh.dim_customers_scd2` curr
    ON src.customer_id = curr.customer_id AND curr.is_current = TRUE
  WHERE curr.customer_id IS NULL -- Brand new customer
     OR curr.checksum != src.new_checksum; -- Changed existing customer

  -- Clear staging table
  TRUNCATE TABLE `bank_raw.cdc_customers_staging`;
END;

