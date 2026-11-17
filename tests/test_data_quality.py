"""
Unit Tests for Data Quality (DQ) Validation and Quarantine Routing
- Tests completeness (Null PK rejection)
- Tests amount validation (Negative or zero amount rejection)
- Tests currency ISO compliance
- Tests quarantine routing and audit metric tracking
"""

import unittest
import pandas as pd
from data_quality.dq_validator import DataQualityValidator


class TestDataQualityValidator(unittest.TestCase):

    def setUp(self):
        self.validator = DataQualityValidator()

    def test_clean_data_passes_all_rules(self):
        df = pd.DataFrame([
            {"transaction_id": "TX-101", "account_id": "ACC-1", "amount": 150.00, "currency": "USD", "channel": "ONLINE"},
            {"transaction_id": "TX-102", "account_id": "ACC-2", "amount": 25.50, "currency": "EUR", "channel": "POS"},
            {"transaction_id": "TX-103", "account_id": "ACC-3", "amount": 800.00, "currency": "GBP", "channel": "ATM"}
        ])

        clean, quarantined, metrics = self.validator.validate_dataframe(df)
        self.assertEqual(len(clean), 3)
        self.assertEqual(len(quarantined), 0)
        for m in metrics:
            self.assertEqual(m["status"], "PASS")
            self.assertEqual(m["records_failed"], 0)

    def test_corrupted_records_quarantined_with_reasons(self):
        df = pd.DataFrame([
            {"transaction_id": "TX-GOOD", "account_id": "ACC-1", "amount": 100.00, "currency": "USD", "channel": "ONLINE"},
            {"transaction_id": "", "account_id": "ACC-2", "amount": 50.00, "currency": "USD", "channel": "POS"},        # Missing PK
            {"transaction_id": "TX-BAD-AMT", "account_id": "ACC-3", "amount": -20.00, "currency": "USD", "channel": "ATM"},  # Negative amount
            {"transaction_id": "TX-BAD-CURR", "account_id": "ACC-4", "amount": 30.00, "currency": "FAKE", "channel": "POS"}, # Invalid currency
        ])

        clean, quarantined, metrics = self.validator.validate_dataframe(df)
        self.assertEqual(len(clean), 1)
        self.assertEqual(len(quarantined), 3)

        quarantined_ids = quarantined["transaction_id"].tolist()
        self.assertIn("", quarantined_ids)
        self.assertIn("TX-BAD-AMT", quarantined_ids)
        self.assertIn("TX-BAD-CURR", quarantined_ids)

        # Check failure reasons populated
        reasons = quarantined["failure_reasons"].tolist()
        self.assertTrue(any("FAIL_PK_COMPLETENESS" in r for r in reasons))
        self.assertTrue(any("FAIL_AMOUNT_POSITIVE" in r for r in reasons))
        self.assertTrue(any("FAIL_CURRENCY_ISO" in r for r in reasons))


if __name__ == "__main__":
    unittest.main()

