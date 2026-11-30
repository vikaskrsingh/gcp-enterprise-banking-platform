# Enterprise Banking Platform - Master Data Model & Schema Architecture

This document specifies the complete **Enterprise Banking Data Model**: Entity-Relationship Diagrams (ERDs), Dimensional Modeling (Star Schema & Snowflake), grain definitions, partition/clustering strategies, and Slowly Changing Dimensions (SCD).

---

## 1. Enterprise Entity-Relationship Diagram (ERD)

The diagram below details the operational entities, conformed dimensional models, transactional facts, regulatory data marts, and audit logs:

```mermaid
erDiagram
    %% Core Entities & Dimensions
    DIM_CUSTOMERS ||--o{ DIM_ACCOUNTS : owns
    DIM_CUSTOMERS ||--o{ DIM_CUSTOMERS_SCD2 : "tracks history"
    DIM_ACCOUNTS ||--o{ FACT_TRANSACTIONS : debits_credits
    DIM_CUSTOMERS ||--o{ FACT_TRANSACTIONS : initiates
    FACT_TRANSACTIONS ||--o{ FACT_FRAUD_ALERTS : flags

    %% Mart Relationships
    DIM_ACCOUNTS ||--o{ MART_DAILY_RECONCILIATION : reconciles
    DIM_ACCOUNTS ||--o{ MART_AML_SUSPICIOUS_ACTIVITY : monitors
    MART_AML_SUSPICIOUS_ACTIVITY ||--o{ MART_AML_SAR_NARRATIVES : generates
    MART_DAILY_RECONCILIATION ||--o{ AUDIT_RECONCILIATION_LOG : audits

    DIM_CUSTOMERS {
        string customer_id PK "Natural Key"
        string kyc_status "VERIFIED, PENDING, REJECTED"
        string customer_segment "RETAIL, SME, WEALTH, CORPORATE"
        string country_of_residence "ISO 3166-1 alpha-3"
        string risk_tier "LOW, MEDIUM, HIGH, CRITICAL"
        boolean pep_flag "Politically Exposed Person"
        timestamp onboarding_timestamp "Registration Time"
    }

    DIM_CUSTOMERS_SCD2 {
        string surrogate_key PK "UUIDv5 Hash"
        string customer_id FK "Natural Key"
        string kyc_status "Tracked Attribute"
        string customer_segment "Tracked Attribute"
        string risk_tier "Tracked Attribute"
        string checksum "MD5 of tracked attributes"
        timestamp valid_from "Effective start timestamp"
        timestamp valid_to "Effective end timestamp (NULL if active)"
        boolean is_current "Active flag"
    }

    DIM_ACCOUNTS {
        string account_id PK "Account Natural Key"
        string customer_id FK "Owning Customer ID"
        string account_type "CHECKING, SAVINGS, CREDIT"
        string account_status "ACTIVE, FROZEN, CLOSED"
        numeric current_balance "Real-time ledger balance"
        string currency "ISO 4217 Currency Code"
        date opened_date "Account open date"
        string branch_code "Originating branch"
    }

    FACT_TRANSACTIONS {
        string transaction_id PK "Unique Transaction ID"
        string account_id FK "Originating Account ID"
        string customer_id FK "Customer ID"
        numeric amount "Monetary value (positive)"
        string currency "ISO 4217 Code"
        string transaction_type "PURCHASE, TRANSFER, WITHDRAWAL"
        string channel "POS, ONLINE, ATM, WIRE"
        string merchant_id "Merchant ID (NULL for P2P)"
        string merchant_category_code "ISO 18245 MCC"
        string location_city "Terminal City"
        string location_country "Terminal Country"
        boolean is_international "Country != US"
        timestamp transaction_timestamp "Event Time (Partition Key)"
        timestamp created_at "System Ingest Time"
    }

    FACT_FRAUD_ALERTS {
        string alert_id PK "Unique Alert ID"
        string transaction_id FK "Flagged Transaction ID"
        string account_id FK "Account ID"
        string customer_id FK "Customer ID"
        string alert_type "HIGH_VELOCITY, ANOMALOUS_AMOUNT, GEO_DRIFT"
        float64 risk_score "Vertex AI Score (0.00 - 1.00)"
        int64 velocity_count_5m "Tx count in 5m sliding window"
        numeric velocity_amount_5m "Total amount in 5m window"
        array reason_codes "ARRAY of failed rule strings"
        string status "OPEN, INVESTIGATING, DISMISSED, CONFIRMED"
        boolean sar_generated "FinCEN Form 111 drafted flag"
        timestamp alert_timestamp "Alert Trigger Time (Partition Key)"
    }

    MART_DAILY_RECONCILIATION {
        string account_id FK "Account ID"
        int64 tx_count "Daily transaction volume"
        float64 total_credits "Sum of credit transactions"
        float64 total_debits "Sum of debit transactions"
        float64 net_tx_change "Credits - Debits"
        float64 opening_balance "Midnight SOD Snapshot"
        float64 closing_balance "Midnight EOD Snapshot"
        float64 expected_closing_balance "Opening + Net Change"
        float64 discrepancy_amount "ABS(Closing - Expected)"
        string reconciliation_status "BALANCED, DISCREPANCY"
        timestamp reconciliation_timestamp "Run Time (Partition Key)"
    }

    MART_AML_SUSPICIOUS_ACTIVITY {
        string account_id FK "Account ID"
        int64 inbound_tx_count "Total inbound transfers (30d)"
        float64 inbound_total_amount "Total inbound sum"
        int64 distinct_senders "Unique sender count"
        int64 outbound_tx_count "Total outbound transfers (30d)"
        float64 outbound_total_amount "Total outbound sum"
        int64 distinct_beneficiaries "Unique beneficiary count"
        boolean is_mule_candidate "Inbound/outbound pass-through"
        int64 smurf_tx_count "Deposits between $9,000 - $9,999"
        float64 smurf_total_amount "Sum of smurfed deposits"
        boolean has_circular_flow "GraphFrames circular ring detected"
        float64 aml_risk_score "Composite AML Score"
        string risk_tier "LOW, MEDIUM, HIGH, CRITICAL"
        timestamp analysis_timestamp "Run Time (Partition Key)"
    }

    MART_AML_SAR_NARRATIVES {
        string case_id PK "Unique Investigation Case ID"
        string account_id FK "Target Account ID"
        string customer_id FK "Target Customer ID"
        string sar_narrative_text "Gemini 1.5 Pro Legal Text"
        string regulatory_form "FinCEN Form 111"
        string filing_status "DRAFT, REVIEWED, SUBMITTED"
        timestamp generated_at "Generation Timestamp"
    }

    AUDIT_RECONCILIATION_LOG {
        string reconciliation_id PK "UUIDv4 Execution Run ID"
        date reconciliation_date "Accounting Business Date"
        timestamp reconciled_at "Stored Proc Execution Time"
        string status "BALANCED, DISCREPANCY"
        numeric discrepancy_amount "Total dollar variance"
        int64 accounts_evaluated "Total accounts audited"
    }
```

---

## 2. Dimensional Model Architecture (Star Schema)

The analytical data warehouse follows Kimball Dimensional Modeling principles organized in a **Constellation Star Schema**:

### Fact Tables (Business Measurements)
1. **`fact_transactions`**:
   - **Grain**: One row per distinct financial debit or credit transaction event executed at a payment terminal, switch, or online portal.
   - **Physical Optimization**:
     - `PARTITION BY DATE(transaction_timestamp)`: Limits query costs to specific business days.
     - `CLUSTER BY account_id, merchant_category_code`: Groups account records together into physical 1GB Capacitor storage blocks.
2. **`fact_fraud_alerts`**:
   - **Grain**: One row per fraud or risk alert triggered by the Cloud Dataflow sliding-window pipeline or Vertex AI ML scoring engine.
   - **Physical Optimization**:
     - `PARTITION BY DATE(alert_timestamp)`.
     - `CLUSTER BY account_id, alert_type`.

### Dimension Tables (Business Context)
1. **`dim_customers`** (SCD Type 1 - Current Snapshot):
   - Fast dimension lookup for retail customer metadata where historical attribute evolution is not required.
2. **`dim_customers_scd2`** (SCD Type 2 - Full Historical Versioning):
   - **Surrogate Key**: SHA256 / UUID of `customer_id + valid_from`.
   - **Tracked Attributes**: `risk_tier`, `kyc_status`, `customer_segment`, `pep_flag`.
   - **Validity Range**: `valid_from` to `valid_to` with `is_current = TRUE` on the active profile.
3. **`dim_accounts`**:
   - **Grain**: One row per customer bank account (checking, savings, credit, loan).

---

## 3. Data Tiering Across the Medallion Architecture

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                          MEDALLION DATA TIERS                               │
├───────────────────┬───────────────────────────┬─────────────────────────────┤
│ Lakehouse Tier    │ Dataset / Physical Path   │ Purpose & Storage Format    │
├───────────────────┼───────────────────────────┼─────────────────────────────┤
│ 1. Bronze (Raw)   │ bank_raw_dev              │ Append-only streaming logs  │
│                   │ bank_raw_public (CDC)     │ Immutable raw change events │
│                   │ gs://lake-bronze-dev      │ Compressed raw archives     │
├───────────────────┼───────────────────────────┼─────────────────────────────┤
│ 2. Silver (Curated│ bank_dwh_dev              │ Conformed Star Schema       │
│    Data Warehouse)│ gs://lake-silver-dev      │ Deduplicated, partitioned   │
│                   │                           │ Parquet & BigQuery tables   │
├───────────────────┼───────────────────────────┼─────────────────────────────┤
│ 3. Gold (Marts &  │ bank_marts_dev            │ Aggregated business marts   │
│    Serving)       │ BigQuery BI Engine        │ Sub-second Looker dashboards│
│                   │                           │ FinCEN SAR compliance text  │
└───────────────────┴───────────────────────────┴─────────────────────────────┘
```

---

## 4. BigQuery DDL Physical Specifications

### 4.1 Core Fact Table DDL
```sql
CREATE TABLE IF NOT EXISTS `bank_dwh_dev.fact_transactions` (
  transaction_id STRING NOT NULL,
  account_id STRING NOT NULL,
  customer_id STRING NOT NULL,
  amount NUMERIC(18, 4) NOT NULL,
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
CLUSTER BY account_id, merchant_category_code
OPTIONS (
  description = "Conformed transaction fact table. Partitioned by transaction date, clustered by account and MCC.",
  require_partition_filter = true
);
```

### 4.2 SCD Type 2 Customer Dimension DDL
```sql
CREATE TABLE IF NOT EXISTS `bank_dwh_dev.dim_customers_scd2` (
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
CLUSTER BY customer_id, is_current
OPTIONS (
  description = "Slowly Changing Dimension Type 2 for tracking customer risk, KYC, and PEP attribute version history."
);
```

### 4.3 Automated Reconciliation Mart DDL
```sql
CREATE TABLE IF NOT EXISTS `bank_marts_dev.mart_daily_reconciliation` (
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
```
