-- ==============================================================================
-- Cloud SQL PostgreSQL: Datastream CDC Setup Script
-- Configures Logical Replication, Publication, and Slots for Google Cloud Datastream
-- ==============================================================================

-- 1. Create Datastream Replication User
DO $$
BEGIN
   IF NOT EXISTS (SELECT FROM pg_catalog.pg_roles WHERE rolname = 'datastream_cdc_user') THEN
      CREATE ROLE datastream_cdc_user WITH REPLICATION LOGIN PASSWORD 'SecureDatastreamPassword2026!';
   END IF;
END
$$;

-- 2. Grant permissions on Core Banking schema and tables
GRANT CONNECT ON DATABASE core_banking TO datastream_cdc_user;
GRANT USAGE ON SCHEMA public TO datastream_cdc_user;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO datastream_cdc_user;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO datastream_cdc_user;

-- 3. Create Publication for Datastream CDC
-- Replicates changes on core accounts and customers tables
DROP PUBLICATION IF EXISTS datastream_publication;
CREATE PUBLICATION datastream_publication FOR TABLE accounts, customers;

-- 4. Create Logical Replication Slot using native 'pgoutput'
-- Note: Cloud SQL logical decoding flag must be 'on' (cloudsql.logical_decoding = on)
SELECT pg_create_logical_replication_slot('datastream_slot', 'pgoutput')
WHERE NOT EXISTS (
  SELECT 1 FROM pg_replication_slots WHERE slot_name = 'datastream_slot'
);

-- 5. Verification Queries
SELECT slot_name, plugin, slot_type, active FROM pg_replication_slots WHERE slot_name = 'datastream_slot';
SELECT pubname, puballtables FROM pg_publication WHERE pubname = 'datastream_publication';

