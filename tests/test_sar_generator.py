"""
Unit Tests for Vertex AI GenAI SAR Narrative Generator
- Validates prompt assembly and output structure
- Tests regulatory section generation
"""

import unittest
from vertex_ai.genai.sar_narrative_generator import SARNarrativeGenerator


class TestSARNarrativeGenerator(unittest.TestCase):

    def setUp(self):
        self.generator = SARNarrativeGenerator()

    def test_sar_narrative_contains_essential_sections(self):
        sample_case = {
            "customer_id": "CUST-88219",
            "account_id": "ACC-77312",
            "customer_segment": "RETAIL",
            "country_of_residence": "US",
            "kyc_status": "VERIFIED",
            "pep_flag": False,
            "aml_risk_score": 0.92,
            "risk_tier": "CRITICAL_AML_RISK",
            "is_mule_candidate": True,
            "smurf_tx_count": 5,
            "smurf_total_amount": 47500.0,
            "has_circular_flow": True,
            "inbound_total_amount": 250000.0,
            "distinct_senders": 8,
            "outbound_total_amount": 248000.0,
            "distinct_beneficiaries": 6,
            "associated_stream_alerts": ["HIGH_VELOCITY_BURST"]
        }

        narrative = self.generator.generate_sar_narrative(sample_case)

        # Assert key regulatory sections exist
        self.assertIn("SUMMARY OF SUSPICIOUS ACTIVITY", narrative)
        self.assertIn("SUBJECT BACKGROUND & ACCOUNT PROFILE", narrative)
        self.assertIn("CHRONOLOGICAL ANALYSIS OF TRANSACTIONS & PATTERNS", narrative)
        self.assertIn("DISPOSITION & LAW ENFORCEMENT RECOMMENDATION", narrative)
        self.assertIn("ACC-77312", narrative)


if __name__ == "__main__":
    unittest.main()

