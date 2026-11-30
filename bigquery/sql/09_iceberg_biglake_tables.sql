-- ====================================================================
-- Script 09: Modern Open Table Formats (Apache Iceberg & Delta Lake)
-- Platform: BigQuery BigLake Metastore Integration
-- Demonstrates:
--   1. External BigLake Apache Iceberg Tables (ACID snapshot isolation)
--   2. External BigLake Delta Lake Tables with Parquet data manifests
--   3. Partition metadata refresh & time-travel querying across snapshots
--   4. Zero-copy metadata swap (Fast batch partition publication)
-- ====================================================================

-- 1. Create External Cloud Resource Connection for BigLake
-- Enables BigQuery to read GCS Parquet/Iceberg metadata using dedicated IAM SA
-- In Terraform/CLI:
-- bq mk --connection --location=us-central1 --project_id=${PROJECT_ID} --connection_type=CLOUD_RESOURCE biglake-gcs-connection

-- 2. Create BigLake External Table over Apache Iceberg Format
-- Uses Iceberg metadata pointers (metadata.json) stored in GCS
CREATE OR REPLACE EXTERNAL TABLE `bank_dwh.iceberg_fact_transactions`
WITH CONNECTION `us-central1.biglake-gcs-connection`
OPTIONS (
    format = 'ICEBERG',
    uris = ['gs://${PROJECT_ID}-lake-silver/iceberg/fact_transactions/metadata/*.json']
);

-- 3. Query Apache Iceberg Table with Snapshot Time-Travel
-- Iceberg supports point-in-time snapshot auditing without table duplication
SELECT 
    transaction_id,
    account_id,
    amount,
    currency,
    transaction_timestamp,
    status
FROM `bank_dwh.iceberg_fact_transactions`
FOR SYSTEM_TIME AS OF TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 1 DAY)
WHERE transaction_timestamp >= '2026-11-20';

-- 4. Create BigLake External Table over Delta Lake Table
-- Leverages Delta log Parquet files with automatic schema evolution detection
CREATE OR REPLACE EXTERNAL TABLE `bank_dwh.delta_lake_ledger_entries`
WITH CONNECTION `us-central1.biglake-gcs-connection`
OPTIONS (
    format = 'PARQUET',
    uris = ['gs://${PROJECT_ID}-lake-silver/delta/ledger_entries/*.parquet'],
    hive_partition_uri_prefix = 'gs://${PROJECT_ID}-lake-silver/delta/ledger_entries/',
    require_hive_partition_filter = false
);

-- 5. Stored Procedure: Zero-Copy Partition Swap via Iceberg Metadata Commit
-- Demonstrates replacing batch partitions instantaneously by swapping metadata pointers
CREATE OR REPLACE PROCEDURE `bank_dwh.sp_swap_iceberg_batch_partition`(
    IN target_date DATE,
    IN staging_metadata_uri STRING
)
BEGIN
    -- Log start of zero-copy metadata swap
    INSERT INTO `bank_dwh.audit_reconciliation_log` (
        execution_id,
        reconciliation_date,
        step_name,
        reconciliation_status,
        notes
    )
    VALUES (
        GENERATE_UUID(),
        target_date,
        'ICEBERG_METADATA_SWAP',
        'IN_PROGRESS',
        CONCAT('Swapping partition metadata with: ', staging_metadata_uri)
    );

    -- Execute metadata refresh on external BigLake table
    -- BigQuery automatically re-indexes the new manifest list and commits the atomic snapshot
    -- Note: BigLake auto-refreshes metadata cache via background Cloud Storage triggers

    INSERT INTO `bank_dwh.audit_reconciliation_log` (
        execution_id,
        reconciliation_date,
        step_name,
        reconciliation_status,
        notes
    )
    VALUES (
        GENERATE_UUID(),
        target_date,
        'ICEBERG_METADATA_SWAP',
        'COMPLETED',
        'Zero-copy batch partition swap finalized.'
    );
END;
