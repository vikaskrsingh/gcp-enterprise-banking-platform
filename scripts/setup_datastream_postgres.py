"""
Direct PostgreSQL Setup for Datastream CDC via pg8000
No psql or bash required - works natively on Windows
"""

import sys
import pg8000.native

DB_HOST = "35.254.71.98"
DB_PORT = 5432
DB_NAME = "core_banking"
DB_USER = "postgres"
DB_PASS = "SecurePostgresPassword2026!"
CDC_USER = "datastream_cdc_user"

def setup_postgres():
    print(f"Connecting to Cloud SQL PostgreSQL at {DB_HOST}:{DB_PORT}/{DB_NAME} as {DB_USER}...")
    try:
        conn = pg8000.native.Connection(
            user=DB_USER,
            password=DB_PASS,
            host=DB_HOST,
            port=DB_PORT,
            database=DB_NAME,
            timeout=15
        )
        print("Connected successfully!")
    except Exception as e:
        print(f"Connection failed: {e}")
        return False

    try:
        # 1. Create Core Banking OLTP Tables
        print("\n[1/5] Creating core tables (customers, accounts)...")
        conn.run("""
        CREATE TABLE IF NOT EXISTS customers (
            customer_id VARCHAR(64) PRIMARY KEY,
            kyc_status VARCHAR(32) NOT NULL,
            customer_segment VARCHAR(32) NOT NULL,
            country_of_residence VARCHAR(8) NOT NULL,
            risk_tier VARCHAR(32) NOT NULL,
            pep_flag BOOLEAN NOT NULL DEFAULT FALSE,
            onboarding_timestamp TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
        );
        """)

        conn.run("""
        CREATE TABLE IF NOT EXISTS accounts (
            account_id VARCHAR(64) PRIMARY KEY,
            customer_id VARCHAR(64) NOT NULL REFERENCES customers(customer_id),
            account_type VARCHAR(32) NOT NULL,
            account_status VARCHAR(32) NOT NULL,
            current_balance NUMERIC(18, 2) NOT NULL DEFAULT 0.00,
            currency VARCHAR(8) NOT NULL DEFAULT 'USD',
            opened_date DATE NOT NULL DEFAULT CURRENT_DATE,
            branch_code VARCHAR(32)
        );
        """)
        print("Tables customers and accounts created/verified.")

        # 2. Insert Seed Records if empty
        print("\n[2/5] Seeding initial banking data...")
        count = conn.run("SELECT COUNT(*) FROM customers")[0][0]
        if count == 0:
            conn.run("""
            INSERT INTO customers (customer_id, kyc_status, customer_segment, country_of_residence, risk_tier, pep_flag)
            VALUES 
                ('CUST-5000', 'VERIFIED', 'SME', 'US', 'LOW', FALSE),
                ('CUST-5001', 'VERIFIED', 'CORPORATE', 'DE', 'LOW', FALSE),
                ('CUST-5002', 'VERIFIED', 'RETAIL', 'GB', 'MEDIUM', FALSE),
                ('CUST-5003', 'VERIFIED', 'RETAIL', 'US', 'HIGH', TRUE),
                ('CUST-5004', 'VERIFIED', 'WEALTH', 'CH', 'LOW', FALSE);
            """)
            conn.run("""
            INSERT INTO accounts (account_id, customer_id, account_type, account_status, current_balance, currency, branch_code)
            VALUES 
                ('ACC-1000', 'CUST-5000', 'CHECKING', 'ACTIVE', 125000.50, 'USD', 'BR-NYC-01'),
                ('ACC-1001', 'CUST-5001', 'SAVINGS', 'ACTIVE', 540200.00, 'USD', 'BR-LON-02'),
                ('ACC-1002', 'CUST-5002', 'CHECKING', 'ACTIVE', 4890.25, 'USD', 'BR-CHI-01'),
                ('ACC-1003', 'CUST-5003', 'CHECKING', 'ACTIVE', 750.00, 'USD', 'BR-MIA-01'),
                ('ACC-1004', 'CUST-5004', 'INVESTMENT', 'ACTIVE', 1500000.00, 'USD', 'BR-ZUR-01');
            """)
            print("Seeded 5 customers and 5 accounts.")
        else:
            print(f"Database already contains {count} customers. Skipping seed.")

        # 3. Grant Datastream CDC user privileges
        print("\n[3/5] Granting replication & select privileges to datastream_cdc_user & postgres...")
        try:
            conn.run("ALTER USER postgres WITH REPLICATION;")
        except Exception as e:
            print(f"Note on postgres replication: {e}")
        conn.run(f"ALTER USER {CDC_USER} WITH REPLICATION;")
        conn.run(f"GRANT CONNECT ON DATABASE {DB_NAME} TO {CDC_USER};")
        conn.run(f"GRANT USAGE ON SCHEMA public TO {CDC_USER};")
        conn.run(f"GRANT SELECT ON ALL TABLES IN SCHEMA public TO {CDC_USER};")
        conn.run(f"ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO {CDC_USER};")
        print("Privileges granted.")

        # 4. Publication for CDC
        print("\n[4/5] Creating logical replication publication 'datastream_publication'...")
        conn.run("DROP PUBLICATION IF EXISTS datastream_publication;")
        conn.run("CREATE PUBLICATION datastream_publication FOR TABLE accounts, customers WITH (publish = 'insert, update, delete');")
        pub_info = conn.run("SELECT pubname FROM pg_publication WHERE pubname = 'datastream_publication';")
        print(f"Publication verified: {pub_info}")

        # 5. Replication Slot (Connect as datastream_cdc_user which has REPLICATION role)
        print("\n[5/5] Creating logical replication slot 'datastream_slot'...")
        cdc_conn = pg8000.native.Connection(
            user=CDC_USER,
            password="SecureDatastreamPassword2026!",
            host=DB_HOST,
            port=DB_PORT,
            database=DB_NAME,
            timeout=15
        )
        try:
            slot_exists = cdc_conn.run("SELECT COUNT(*) FROM pg_replication_slots WHERE slot_name = 'datastream_slot';")[0][0]
            if not slot_exists:
                cdc_conn.run("SELECT pg_create_logical_replication_slot('datastream_slot', 'pgoutput');")
                print("Created replication slot 'datastream_slot'.")
            else:
                print("Replication slot 'datastream_slot' already exists.")

            slots = cdc_conn.run("SELECT slot_name, plugin, slot_type, active FROM pg_replication_slots;")
            print(f"Replication slots: {slots}")
        finally:
            cdc_conn.close()

        print("\n=== PostgreSQL CDC Setup COMPLETE & READY FOR DATASTREAM ===")
        return True

    finally:
        conn.close()

if __name__ == "__main__":
    success = setup_postgres()
    sys.exit(0 if success else 1)
