"""
Unit Tests for Cloud Functions Ingestor
- Tests PII masking (PAN card numbers)
- Tests IP hashing
- Tests schema validation with valid and invalid payloads
"""

import json
import unittest
from unittest.mock import MagicMock, patch
from cloud_functions.transaction_ingestor.main import (
    mask_card_number,
    hash_device_or_ip,
    ingest_transaction,
    TransactionPayload
)


class TestCloudFunctionsIngestor(unittest.TestCase):

    def test_pan_masking(self):
        pan = "4532-1189-9832-4412"
        masked = mask_card_number(pan)
        self.assertTrue(masked.endswith("4412"))
        self.assertNotIn("4532", masked)
        self.assertNotIn("1189", masked)

    def test_ip_hashing(self):
        ip = "192.168.1.100"
        hashed = hash_device_or_ip(ip)
        self.assertEqual(len(hashed), 16)
        self.assertNotEqual(ip, hashed)

    def test_valid_payload_parsing(self):
        payload = {
            "transaction_id": "TX-998877",
            "account_id": "ACC-1001",
            "customer_id": "CUST-5001",
            "amount": 150.50,
            "currency": "USD",
            "transaction_type": "DEBIT",
            "channel": "MOBILE",
            "card_number": "4111222233334444"
        }
        tx = TransactionPayload(**payload)
        self.assertEqual(tx.amount, 150.50)
        self.assertEqual(tx.channel, "MOBILE")

    @patch("cloud_functions.transaction_ingestor.main.publisher")
    def test_ingest_transaction_http_success(self, mock_publisher):
        mock_future = MagicMock()
        mock_future.result.return_value = "msg-123456"
        mock_publisher.publish.return_value = mock_future

        req = MagicMock()
        req.method = "POST"
        req.get_json.return_value = {
            "transaction_id": "TX-12345",
            "account_id": "ACC-9000",
            "customer_id": "CUST-9000",
            "amount": 99.99,
            "currency": "USD",
            "transaction_type": "DEBIT",
            "channel": "POS",
            "card_number": "5555666677778888"
        }

        resp_text, status_code, headers = ingest_transaction(req)
        resp = json.loads(resp_text)

        self.assertEqual(status_code, 200)
        self.assertEqual(resp["status"], "ACCEPTED")
        self.assertEqual(resp["pubsub_message_id"], "msg-123456")

    @patch("cloud_functions.transaction_ingestor.main.publisher")
    def test_idempotency_duplicate_suppression(self, mock_publisher):
        mock_future = MagicMock()
        mock_future.result.return_value = "msg-999"
        mock_publisher.publish.return_value = mock_future

        req = MagicMock()
        req.method = "POST"
        req.headers = {"Idempotency-Key": "IDEM-TEST-UNIQUE-001"}
        req.get_json.return_value = {
            "transaction_id": "TX-IDEM-001",
            "account_id": "ACC-100",
            "customer_id": "CUST-100",
            "amount": 500.0,
            "currency": "USD",
            "transaction_type": "DEBIT",
            "channel": "ONLINE"
        }

        # First request: ACCEPTED & Published
        resp_text1, status1, _ = ingest_transaction(req)
        resp1 = json.loads(resp_text1)
        self.assertEqual(status1, 200)
        self.assertEqual(resp1["status"], "ACCEPTED")
        self.assertEqual(mock_publisher.publish.call_count, 1)

        # Second request with SAME Idempotency-Key: Must be suppressed and return ALREADY_PROCESSED
        resp_text2, status2, _ = ingest_transaction(req)
        resp2 = json.loads(resp_text2)
        self.assertEqual(status2, 200)
        self.assertEqual(resp2["status"], "ALREADY_PROCESSED")
        # Publisher MUST NOT have been called a second time (Zero duplicate message published!)
        self.assertEqual(mock_publisher.publish.call_count, 1)

    def test_dlq_diagnose_missing_primary_key(self):
        from cloud_functions.dlq_remediator.main import diagnose_failure
        corrupt_msg = '{"account_id": "ACC-100", "amount": 100.0}'
        diag = diagnose_failure(corrupt_msg)
        self.assertEqual(diag["diagnosed_root_cause"], "MISSING_PRIMARY_KEY")
        self.assertEqual(diag["remediation_recommendation"], "DROP_OR_REGENERATE_UUID")

    def test_dlq_diagnose_negative_amount(self):
        from cloud_functions.dlq_remediator.main import diagnose_failure
        corrupt_msg = '{"transaction_id": "TX-1", "account_id": "ACC-1", "amount": -25.5}'
        diag = diagnose_failure(corrupt_msg)
        self.assertEqual(diag["diagnosed_root_cause"], "NON_POSITIVE_AMOUNT")
        self.assertEqual(diag["remediation_recommendation"], "CORRECT_TRANSACTION_SIGN")

    def test_dlq_diagnose_malformed_json(self):
        from cloud_functions.dlq_remediator.main import diagnose_failure
        bad_json = '{malformed, "amount": 100'
        diag = diagnose_failure(bad_json)
        self.assertIn("MALFORMED_JSON_PAYLOAD", diag["diagnosed_root_cause"])

    @patch("cloud_functions.dlq_remediator.main.GCS_AVAILABLE", False)
    def test_dlq_process_cloud_event_success(self):
        import base64
        from cloud_functions.dlq_remediator.main import process_dlq_message
        payload = json.dumps({"transaction_id": "TX-FAIL-1", "account_id": "ACC-FAIL-1", "amount": -100.0})
        encoded = base64.b64encode(payload.encode("utf-8")).decode("utf-8")
        event = {
            "message": {
                "data": encoded,
                "attributes": {"original_message_id": "MSG-ORIG-999"}
            }
        }
        res = process_dlq_message(event)
        self.assertEqual(res["status"], "PROCESSED")
        self.assertEqual(res["root_cause"], "NON_POSITIVE_AMOUNT")
        self.assertEqual(res["message_id"], "MSG-ORIG-999")


if __name__ == "__main__":
    unittest.main()

