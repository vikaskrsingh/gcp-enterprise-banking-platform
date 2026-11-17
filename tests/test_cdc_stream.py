"""
Unit Tests for Cloud Dataflow CDC Stream Routing
- Tests routing of account update events
- Tests routing of customer KYC risk changes
- Tests schema normalization for CDC staging tables
"""

import json
import unittest
from dataflow.cdc_stream_processor import RouteCDCEventsFn


class TestCDCStreamProcessor(unittest.TestCase):

    def test_route_account_cdc_event(self):
        fn = RouteCDCEventsFn()
        cdc_msg = {
            "source_table": "accounts",
            "operation": "UPDATE",
            "timestamp": "2026-11-17T12:00:00Z",
            "payload": {
                "account_id": "ACC-5555",
                "customer_id": "CUST-7777",
                "account_type": "CHECKING",
                "account_status": "ACTIVE",
                "current_balance": 12500.50,
                "currency": "USD",
                "branch_code": "BR-10"
            }
        }

        results = list(fn.process(json.dumps(cdc_msg)))
        self.assertEqual(len(results), 1)
        self.assertEqual(results[0].tag, RouteCDCEventsFn.TAG_ACCOUNTS)
        account_rec = results[0].value
        self.assertEqual(account_rec["account_id"], "ACC-5555")
        self.assertEqual(account_rec["current_balance"], 12500.50)
        self.assertEqual(account_rec["cdc_operation"], "UPDATE")

    def test_route_customer_cdc_event(self):
        fn = RouteCDCEventsFn()
        cdc_msg = {
            "source_table": "customers",
            "operation": "UPDATE",
            "timestamp": "2026-11-17T12:00:00Z",
            "payload": {
                "customer_id": "CUST-9999",
                "kyc_status": "VERIFIED",
                "customer_segment": "WEALTH",
                "country_of_residence": "US",
                "risk_tier": "HIGH",
                "pep_flag": True
            }
        }

        results = list(fn.process(json.dumps(cdc_msg)))
        self.assertEqual(len(results), 1)
        self.assertEqual(results[0].tag, RouteCDCEventsFn.TAG_CUSTOMERS)
        cust_rec = results[0].value
        self.assertEqual(cust_rec["customer_id"], "CUST-9999")
        self.assertEqual(cust_rec["risk_tier"], "HIGH")
        self.assertTrue(cust_rec["pep_flag"])

    def test_datastream_terraform_spec_exists(self):
        import os
        project_root = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
        ds_main = os.path.join(project_root, "terraform", "modules", "datastream", "main.tf")
        self.assertTrue(os.path.exists(ds_main), "Datastream Terraform module is missing")

        with open(ds_main, "r") as f:
            content = f.read()

        self.assertIn("google_datastream_connection_profile", content)
        self.assertIn("postgres_source", content)
        self.assertIn("bigquery_destination", content)

        # Datastream stream activation script exists for post-apply CDC activation
        activate_script = os.path.join(project_root, "scripts", "datastream_activate.sh")
        self.assertTrue(os.path.exists(activate_script), "Datastream activation script missing")
        with open(activate_script, "r") as f:
            script_content = f.read()
        self.assertIn("datastream_publication", script_content)
        self.assertIn("datastream_slot", script_content)

    def test_secret_manager_terraform_spec_exists(self):
        import os
        project_root = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
        sm_main = os.path.join(project_root, "terraform", "modules", "secret_manager", "main.tf")
        self.assertTrue(os.path.exists(sm_main), "Secret Manager Terraform module is missing")

        with open(sm_main, "r") as f:
            content = f.read()

        self.assertIn("google_secret_manager_secret", content)
        self.assertIn("google_secret_manager_secret_version", content)
        self.assertIn("bank-oltp-app-password", content)
        self.assertIn("bank-oltp-datastream-password", content)

    def test_postgres_datastream_sql_script(self):
        import os
        project_root = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
        sql_path = os.path.join(project_root, "scripts", "setup_postgres_datastream.sql")
        self.assertTrue(os.path.exists(sql_path), "Postgres Datastream setup SQL script is missing")

        with open(sql_path, "r") as f:
            content = f.read()

        self.assertIn("CREATE PUBLICATION datastream_publication", content)
        self.assertIn("pg_create_logical_replication_slot", content)
        self.assertIn("datastream_slot", content)


if __name__ == "__main__":
    unittest.main()

