"""
Unit Tests for Cloud Dataflow (Apache Beam) Components
- Tests parsing and validation of Pub/Sub messages
- Tests sliding window fraud detection rules and velocity calculations
"""

import json
import unittest
from dataflow.streaming_fraud_detector import ParseTransactionFn, DetectFraudAndAggregateFn, DeduplicateTransactionsFn


class TestBeamComponents(unittest.TestCase):

    def test_parse_transaction_valid(self):
        fn = ParseTransactionFn()
        payload = {
            "transaction_id": "TX-001",
            "account_id": "ACC-100",
            "customer_id": "CUST-200",
            "amount": 250.0,
            "currency": "USD",
            "event_timestamp": "2026-11-17T12:00:00+00:00"
        }
        raw_bytes = json.dumps(payload).encode("utf-8")
        results = list(fn.process(raw_bytes))
        self.assertEqual(len(results), 1)
        self.assertEqual(results[0].tag, ParseTransactionFn.OUTPUT_TAG_VALID)
        self.assertEqual(results[0].value.value["transaction_id"], "TX-001")

    def test_parse_transaction_deadletter_on_invalid(self):
        fn = ParseTransactionFn()
        invalid_bytes = b"not-a-valid-json-string"
        results = list(fn.process(invalid_bytes))
        self.assertEqual(len(results), 1)
        self.assertEqual(results[0].tag, ParseTransactionFn.OUTPUT_TAG_DEADLETTER)

    def test_fraud_rule_high_velocity(self):
        fn = DetectFraudAndAggregateFn()
        # Simulate 5 transactions within a 5-minute window for the same account
        account_id = "ACC-999"
        txs = [
            {
                "transaction_id": f"TX-{i}",
                "account_id": account_id,
                "customer_id": "CUST-999",
                "amount": 1200.0,
                "currency": "USD",
                "location_city": "New York",
                "location_country": "US",
                "channel": "ONLINE",
                "event_timestamp": "2026-11-17T12:01:00+00:00"
            }
            for i in range(5)
        ]

        results = list(fn.process((account_id, txs)))
        alert_outputs = [r for r in results if r.tag == DetectFraudAndAggregateFn.OUTPUT_TAG_ALERTS]
        clean_outputs = [r for r in results if r.tag == DetectFraudAndAggregateFn.OUTPUT_TAG_TRANSACTIONS]

        self.assertEqual(len(clean_outputs), 5)
        # Should generate alerts due to velocity count >= 4 and velocity amount >= 5000
        self.assertTrue(len(alert_outputs) > 0)
        first_alert = alert_outputs[0].value
        self.assertIn("HIGH_VELOCITY_5M", first_alert["reason_codes"])
        self.assertGreaterEqual(first_alert["risk_score"], 0.70)

    def test_stream_deduplication(self):
        dedup_fn = DeduplicateTransactionsFn()
        tx = {"transaction_id": "TX-DEDUP-100", "account_id": "ACC-1", "amount": 100.0}

        # First delivery -> should yield element
        first_pass = list(dedup_fn.process(tx))
        self.assertEqual(len(first_pass), 1)

        # Duplicate delivery of same transaction_id -> should be eliminated
        second_pass = list(dedup_fn.process(tx))
        self.assertEqual(len(second_pass), 0)


if __name__ == "__main__":
    unittest.main()

