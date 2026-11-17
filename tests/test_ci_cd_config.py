"""
Unit Tests for CI/CD Automation & Build Configurations
- Validates GitHub Actions workflow structure and step definitions
- Validates Google Cloud Build specifications
- Validates smoke test script execution
"""

import os
import unittest


class TestCICDConfigurations(unittest.TestCase):

    def setUp(self):
        self.project_root = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))

    def test_github_actions_workflow_exists(self):
        gh_workflow = os.path.join(self.project_root, ".github", "workflows", "ci_cd_pipeline.yaml")
        self.assertTrue(os.path.exists(gh_workflow), "GitHub Actions workflow file is missing")

        with open(gh_workflow, "r") as f:
            content = f.read()

        # Assert key stages exist
        self.assertIn("lint_and_security", content)
        self.assertIn("unit_tests", content)
        self.assertIn("terraform_plan", content)
        self.assertIn("deploy", content)
        self.assertIn("ci_smoke_test.py", content)

    def test_cloudbuild_specs_exist(self):
        cb_main = os.path.join(self.project_root, "cloudbuild.yaml")
        cb_pr = os.path.join(self.project_root, "cloudbuild-pr.yaml")

        self.assertTrue(os.path.exists(cb_main), "cloudbuild.yaml is missing")
        self.assertTrue(os.path.exists(cb_pr), "cloudbuild-pr.yaml is missing")

        with open(cb_main, "r") as f:
            content = f.read()
        self.assertIn("unit-tests", content)
        self.assertIn("stage-pyspark-artifacts", content)
        self.assertIn("deploy-transaction-ingestor", content)

    def test_smoke_test_script_exists(self):
        smoke_script = os.path.join(self.project_root, "scripts", "ci_smoke_test.py")
        self.assertTrue(os.path.exists(smoke_script), "Smoke test script is missing")

    def test_monitoring_terraform_module_exists(self):
        mon_main = os.path.join(self.project_root, "terraform", "modules", "monitoring", "main.tf")
        self.assertTrue(os.path.exists(mon_main), "Monitoring Terraform module is missing")

        with open(mon_main, "r") as f:
            content = f.read()

        self.assertIn("google_monitoring_alert_policy", content)
        self.assertIn("google_monitoring_dashboard", content)
        self.assertIn("num_undelivered_messages", content)
        self.assertIn("system_lag", content)
        self.assertIn("cloudsql_database", content)

    def test_looker_bi_sql_queries_exist(self):
        bi_sql = os.path.join(self.project_root, "bigquery", "sql", "08_looker_bi_dashboards.sql")
        self.assertTrue(os.path.exists(bi_sql), "Looker BI Dashboards SQL file is missing")

        with open(bi_sql, "r") as f:
            content = f.read()

        self.assertIn("vw_looker_fraud_operations_kpis", content)
        self.assertIn("vw_looker_aml_compliance_tracker", content)
        self.assertIn("vw_looker_ledger_reconciliation_breaks", content)
        self.assertIn("vw_looker_realtime_liquidity_summary", content)

    def test_dataplex_governance_module_exists(self):
        dp_main = os.path.join(self.project_root, "terraform", "modules", "dataplex", "main.tf")
        self.assertTrue(os.path.exists(dp_main), "Dataplex Terraform module is missing")

        with open(dp_main, "r") as f:
            content = f.read()

        self.assertIn("google_dataplex_lake", content)
        self.assertIn("google_dataplex_zone", content)
        self.assertTrue("google_tags_tag_key" in content or "google_data_catalog_tag_template" in content)
        self.assertIn("data-classification", content)

    def test_docker_compose_and_dockerfile_exist(self):
        dc_file = os.path.join(self.project_root, "docker-compose.yaml")
        df_file = os.path.join(self.project_root, "Dockerfile")
        self.assertTrue(os.path.exists(dc_file), "docker-compose.yaml is missing")
        self.assertTrue(os.path.exists(df_file), "Dockerfile is missing")

        with open(dc_file, "r") as f:
            content = f.read()

        self.assertIn("postgres-oltp", content)
        self.assertIn("pubsub-emulator", content)
        self.assertIn("wal_level=logical", content)


if __name__ == "__main__":
    unittest.main()

