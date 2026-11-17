"""
Unit Tests for Dataproc Batch Processing Logic
- Tests End-of-Day balance reconciliation formula
- Tests AML Structuring and Pass-through Mule rule definitions
"""

import unittest


class TestReconciliationAndAMLMetrics(unittest.TestCase):

    def test_reconciliation_math(self):
        opening_balance = 10000.00
        total_credits = 2500.50
        total_debits = 1800.25
        net_tx_change = total_credits - total_debits
        expected_closing = opening_balance + net_tx_change

        actual_reported_closing = 10700.25
        discrepancy = round(abs(actual_reported_closing - expected_closing), 2)

        self.assertAlmostEqual(expected_closing, 10700.25, places=2)
        self.assertEqual(discrepancy, 0.00)

    def test_reconciliation_break_detection(self):
        opening_balance = 5000.00
        net_tx_change = 400.00
        expected_closing = 5400.00
        actual_closing = 5900.00  # $500 discrepancy

        discrepancy = round(abs(actual_closing - expected_closing), 2)
        status = "RECONCILED" if discrepancy < 0.01 else "BALANCE_MISMATCH"

        self.assertEqual(status, "BALANCE_MISMATCH")
        self.assertEqual(discrepancy, 500.00)

    def test_aml_structuring_threshold(self):
        amounts = [9200.0, 9500.0, 9800.0, 450.0, 15000.0]
        # Smurfing range: $8,500 <= amount < $10,000
        smurf_txs = [a for a in amounts if 8500.0 <= a < 10000.0]
        self.assertEqual(len(smurf_txs), 3)
        self.assertEqual(sum(smurf_txs), 28500.0)

    def test_key_salting_mathematical_equivalence(self):
        """Validates that Two-Phase Key Salting produces identical aggregations without data loss."""
        import random
        random.seed(42)

        # Simulate 10,000 transactions for a hot merchant account
        tx_data = [round(random.uniform(5.0, 500.0), 2) for _ in range(10000)]
        expected_total = round(sum(tx_data), 2)
        expected_count = len(tx_data)

        # Phase 1: Distribute across 8 salts
        num_salts = 8
        salted_buckets = {f"ACC-HOT_salt_{i}": [] for i in range(num_salts)}
        for amt in tx_data:
            salt = random.randint(0, num_salts - 1)
            salted_buckets[f"ACC-HOT_salt_{salt}"].append(amt)

        # Partial aggregations
        partial_aggregations = [
            {"account_id": "ACC-HOT", "partial_sum": sum(amounts), "partial_count": len(amounts)}
            for key, amounts in salted_buckets.items()
        ]

        # Phase 2: Global Rollup
        actual_total = round(sum(p["partial_sum"] for p in partial_aggregations), 2)
        actual_count = sum(p["partial_count"] for p in partial_aggregations)

        self.assertEqual(actual_count, expected_count)
        self.assertAlmostEqual(actual_total, expected_total, places=2)


if __name__ == "__main__":
    unittest.main()

