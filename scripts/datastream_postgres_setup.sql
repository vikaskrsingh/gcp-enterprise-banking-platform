-- =============================================================================
-- Datastream CDC Prerequisites: PostgreSQL Replication Slot & Publication
-- =============================================================================
-- Run this script ONCE against the Cloud SQL PostgreSQL instance BEFORE
-- starting the Datastream CDC stream.
--
-- How to run (from Cloud Shell or any host with psql + network access):
--   gcloud sql connect bank-oltp-postgres-dev \
--     --user=datastream_cdc_user \
--     --database=core_banking \
--     --project=uplifted-logic-425918-a7
--   Then paste this script.
--
-- Or run via Cloud SQL Studio in the GCP Console.
-- =============================================================================

-- 1. Grant Datastream CDC user replication privileges
ALTER USER datastream_cdc_user WITH REPLICATION;

-- 2. Grant SELECT on all current tables in public schema
GRANT SELECT ON ALL TABLES IN SCHEMA public TO datastream_cdc_user;

-- 3. Grant SELECT on future tables (default privileges)
ALTER DEFAULT PRIVILEGES IN SCHEMA public
  GRANT SELECT ON TABLES TO datastream_cdc_user;

-- 4. Create the logical replication publication for CDC tracked tables
--    (accounts + customers are the initial CDC scope)
CREATE PUBLICATION datastream_publication
  FOR TABLE accounts, customers
  WITH (publish = 'insert, update, delete');

-- 5. Create the named logical replication slot (pgoutput plugin required)
SELECT pg_create_logical_replication_slot('datastream_slot', 'pgoutput');

-- Verify setup
SELECT slot_name, plugin, slot_type, active FROM pg_replication_slots;
SELECT pubname, puballtables FROM pg_publication;

-- =============================================================================
-- After running this script, start the Datastream stream via:
--   gcloud datastream streams update banking-cdc-stream-dev \
--     --location=us-central1 \
--     --state=RUNNING \
--     --project=uplifted-logic-425918-a7
-- =============================================================================
