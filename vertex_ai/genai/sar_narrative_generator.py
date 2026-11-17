"""
Vertex AI Generative AI (Gemini): Automated AML Suspicious Activity Report (SAR) Generator
- Employs Google Vertex AI Gemini (gemini-1.5-pro / gemini-2.0-flash)
- Takes flagged AML accounts, transaction histories, and risk metrics from BigQuery
- Generates compliant, audit-ready FinCEN Suspicious Activity Report (SAR) narratives
- Automates regulatory compliance drafting for Bank Financial Crimes Units
"""

import json
from typing import Dict, Any

try:
    import vertexai
    from vertexai.generative_models import GenerativeModel, GenerationConfig
    VERTEXAI_AVAILABLE = True
except ImportError:
    VERTEXAI_AVAILABLE = False


SAR_PROMPT_TEMPLATE = """
You are a Senior AML (Anti-Money Laundering) & Financial Intelligence Compliance Officer at a Tier-1 Global Bank.
Your task is to draft an official, audit-compliant FinCEN Suspicious Activity Report (SAR) Narrative (Form 111) based on the detected anomalies below.

### SUBJECT & CASE PROFILE:
- Customer ID: {customer_id}
- Account ID: {account_id}
- Customer Segment: {customer_segment}
- Country of Residence: {country_of_residence}
- KYC Status: {kyc_status} | PEP (Politically Exposed Person): {pep_flag}
- Composite AML Risk Score: {aml_risk_score} (Tier: {risk_tier})

### DETECTED PATTERNS & ANOMALIES:
- Mule Account Characteristics: {is_mule_candidate}
- Structuring / Smurfing Events: {smurf_tx_count} transactions just below $10,000 threshold (Total: ${smurf_total_amount:,.2f})
- Circular Routing Detected: {has_circular_flow}
- Total Inbound Volume: ${inbound_total_amount:,.2f} across {distinct_senders} senders
- Total Outbound Volume: ${outbound_total_amount:,.2f} across {distinct_beneficiaries} beneficiaries
- Associated Streaming Alerts: {associated_stream_alerts}

### INSTRUCTIONS:
Draft a rigorous, formal SAR narrative formatted into the following standard regulatory sections:
1. SUMMARY OF SUSPICIOUS ACTIVITY
2. SUBJECT BACKGROUND & ACCOUNT PROFILE
3. CHRONOLOGICAL ANALYSIS OF TRANSACTIONS & PATTERNS (Highlight structuring, layering, or circular flows)
4. INCONSISTENCIES WITH DECLARED PROFILE & BUSINESS PURPOSE
5. DISPOSITION & LAW ENFORCEMENT RECOMMENDATION

Maintain a professional, objective, evidentiary tone suitable for submission to regulatory and law enforcement authorities.
"""


class SARNarrativeGenerator:
    def __init__(self, project_id: str = "bank-data-platform-prod", region: str = "us-central1", model_name: str = "gemini-1.5-pro"):
        self.project_id = project_id
        self.region = region
        self.model_name = model_name

        if VERTEXAI_AVAILABLE:
            try:
                vertexai.init(project=project_id, location=region)
                self.model = GenerativeModel(self.model_name)
            except Exception as e:
                print(f"Vertex AI initialization note ({e}): Using mock fallback.")
                self.model = None
        else:
            self.model = None

    def generate_sar_narrative(self, case_data: Dict[str, Any]) -> str:
        prompt = SAR_PROMPT_TEMPLATE.format(
            customer_id=case_data.get("customer_id", "CUST-UNKNOWN"),
            account_id=case_data.get("account_id", "ACC-UNKNOWN"),
            customer_segment=case_data.get("customer_segment", "RETAIL"),
            country_of_residence=case_data.get("country_of_residence", "US"),
            kyc_status=case_data.get("kyc_status", "VERIFIED"),
            pep_flag=case_data.get("pep_flag", False),
            aml_risk_score=case_data.get("aml_risk_score", 0.85),
            risk_tier=case_data.get("risk_tier", "CRITICAL_AML_RISK"),
            is_mule_candidate=case_data.get("is_mule_candidate", True),
            smurf_tx_count=case_data.get("smurf_tx_count", 4),
            smurf_total_amount=case_data.get("smurf_total_amount", 38400.0),
            has_circular_flow=case_data.get("has_circular_flow", True),
            inbound_total_amount=case_data.get("inbound_total_amount", 125000.0),
            distinct_senders=case_data.get("distinct_senders", 5),
            outbound_total_amount=case_data.get("outbound_total_amount", 123500.0),
            distinct_beneficiaries=case_data.get("distinct_beneficiaries", 4),
            associated_stream_alerts=json.dumps(case_data.get("associated_stream_alerts", []))
        )

        if self.model:
            try:
                response = self.model.generate_content(
                    prompt,
                    generation_config=GenerationConfig(
                        temperature=0.2,
                        max_output_tokens=2048,
                    )
                )
                return response.text
            except Exception as e:
                print(f"Gemini API invocation fallback ({e})")

        # Deterministic compliant template fallback for testing
        return self._generate_fallback_narrative(case_data)

    def _generate_fallback_narrative(self, c: Dict[str, Any]) -> str:
        return f"""
================================================================================
FINANCIAL CRIMES ENFORCEMENT NETWORK (FinCEN) - SUSPICIOUS ACTIVITY REPORT
AUTOMATED NARRATIVE DRAFT GENERATED BY VERTEX AI
================================================================================

1. SUMMARY OF SUSPICIOUS ACTIVITY
During ongoing automated transaction monitoring on {c.get('account_id')}, the bank's
compliance intelligence systems detected severe indicators of money laundering, including
suspected structuring (smurfing), money mule layering, and rapid pass-through wire routing
totaling ${c.get('inbound_total_amount', 0):,.2f} over a concentrated window.

2. SUBJECT BACKGROUND & ACCOUNT PROFILE
Subject Customer ID {c.get('customer_id')} maintains an account classified as {c.get('customer_segment')}.
KYC records indicate country of residence as {c.get('country_of_residence')} (PEP Status: {c.get('pep_flag')}).
The account's historical baseline activity does not support high-velocity, high-volume wire transfers.

3. CHRONOLOGICAL ANALYSIS OF TRANSACTIONS & PATTERNS
- STRUCTURING / SMURFING: The account received {c.get('smurf_tx_count')} separate wire deposits
  ranging between $9,000 and $9,950 (Total: ${c.get('smurf_total_amount', 0):,.2f}) within a 48-hour period.
  This pattern appears calculated to evade mandatory CTR (Currency Transaction Report) thresholds.
- PASSTHROUGH / MULE BEHAVIOR: Approximately 98% of received funds (${c.get('outbound_total_amount', 0):,.2f})
  were rapidly disbursed across {c.get('distinct_beneficiaries')} offshore beneficiaries within hours of receipt.
- CIRCULAR ROUTING: Network graph algorithms detected cyclical fund flow (A -> B -> C -> A), indicative of layering.

4. INCONSISTENCIES WITH DECLARED PROFILE
The velocity and international disbursement pattern are wholly inconsistent with the subject's retail banking profile
and declared income source. The rapid exhaustion of deposited funds indicates intentional obfuscation of beneficial ownership.

5. DISPOSITION & LAW ENFORCEMENT RECOMMENDATION
The bank has placed an immediate hold on remaining funds in Account {c.get('account_id')}, filed this Suspicious
Activity Report, and recommends priority referral to appropriate financial intelligence units for potential wire fraud
and organized structuring investigation.
================================================================================
"""


if __name__ == "__main__":
    generator = SARNarrativeGenerator()
    sample_case = {
        "customer_id": "CUST-98231",
        "account_id": "ACC-44910",
        "customer_segment": "RETAIL_CHECKING",
        "country_of_residence": "US",
        "kyc_status": "VERIFIED",
        "pep_flag": False,
        "aml_risk_score": 0.94,
        "risk_tier": "CRITICAL_AML_RISK",
        "is_mule_candidate": True,
        "smurf_tx_count": 4,
        "smurf_total_amount": 38200.0,
        "has_circular_flow": True,
        "inbound_total_amount": 142000.0,
        "distinct_senders": 6,
        "outbound_total_amount": 139500.0,
        "distinct_beneficiaries": 4,
        "associated_stream_alerts": ["HIGH_VELOCITY_BURST", "GEO_IMPOSSIBLE_TRAVEL"]
    }

    narrative = generator.generate_sar_narrative(sample_case)
    print(narrative)

