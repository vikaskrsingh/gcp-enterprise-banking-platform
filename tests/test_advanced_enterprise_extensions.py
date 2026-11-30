"""
Unit Tests for Advanced Enterprise Data Engineering Modules:
  1. Apache Beam Stateful Deduplication & Allowed Lateness
  2. Cloud Workflows Production Orchestration Pipeline Schema
  3. Agentic AI AML Investigation Multi-Step ReAct Loop
  4. PySpark Full vs Incremental Delta Loader Logic
"""

import os
import unittest
import json
import yaml

from vertex_ai.agentic_ai.aml_investigator_agent import (
    AutonomousAMLInvestigationAgent,
    query_customer_activity,
    check_ofac_sanctions,
    freeze_compromised_account
)
from dataflow.streaming_fraud_detector import StatefulDeduplicateTransactionsFn, DeduplicateTransactionsFn

class TestEnterpriseDataEngineeringExtensions(unittest.TestCase):

    def test_stateful_deduplication_micro_cache(self):
        dedup = DeduplicateTransactionsFn()
        tx = {"transaction_id": "TX-DEDUP-001", "account_id": "ACC-1", "amount": 100.0}

        # First delivery: element emitted
        out1 = list(dedup.process(tx))
        self.assertEqual(len(out1), 1)

        # Duplicate delivery: suppressed
        out2 = list(dedup.process(tx))
        self.assertEqual(len(out2), 0)

    def test_workflows_yaml_validity(self):
        workflow_path = "orchestration/workflows/daily_banking_pipeline.yaml"
        self.assertTrue(os.path.exists(workflow_path), "Workflow YAML file must exist")
        with open(workflow_path, "r") as f:
            data = yaml.safe_load(f)
        self.assertIn("main", data)
        self.assertIn("steps", data["main"])
        step_names = [list(step.keys())[0] for step in data["main"]["steps"]]
        self.assertIn("init_constants", step_names)
        self.assertIn("trigger_dataproc_eod_batch", step_names)
        self.assertIn("run_bigquery_dq_circuit_breaker", step_names)

    def test_agentic_ai_aml_investigation(self):
        agent = AutonomousAMLInvestigationAgent()
        alert = {
            "alert_id": "ALT-999",
            "customer_id": "CUST-SMURF-01",
            "account_id": "ACC-8800",
            "amount": 9800.00,
            "reason": "SMURFING_STRUCTURED_BURST"
        }
        res = agent.investigate_alert(alert)

        self.assertEqual(res["status"], "INVESTIGATION_COMPLETED")
        self.assertTrue(res["account_frozen"])
        self.assertEqual(len(res["investigation_trajectory"]), 3)
        self.assertIn("FINCEN SUSPICIOUS ACTIVITY REPORT", res["regulatory_sar_narrative"])

    def test_agentic_ai_tools_direct(self):
        sanctions_hit = check_ofac_sanctions("SMURF_NET_LTD")
        self.assertTrue(sanctions_hit["sanctions_hit"])

        sanctions_clean = check_ofac_sanctions("JOHN_DOE")
        self.assertFalse(sanctions_clean["sanctions_hit"])

        frozen = freeze_compromised_account("ACC-1234", "TEST_HOLD")
        self.assertEqual(frozen["status"], "FROZEN")
        self.assertIn("OUTBOUND_WIRE_HOLD", frozen["holds_placed"])

if __name__ == "__main__":
    unittest.main()
