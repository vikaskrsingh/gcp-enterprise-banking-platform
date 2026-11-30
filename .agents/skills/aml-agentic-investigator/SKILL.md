---
name: aml-agentic-investigator
description: >-
  Use this skill whenever running or testing the Autonomous ReAct AML Investigator,
  inspecting suspicious account rings, executing deterministic investigation tools, or generating FinCEN SAR Form 111 narratives with Gemini.
---

# AML Agentic AI & FinCEN SAR Narrative Investigator

This skill guides the execution, tool-calling evaluation, and prompt generation for the autonomous Anti-Money Laundering (AML) ReAct investigator.

## 1. Quick Execution (Live or Mock Mode)

To trigger the autonomous ReAct agent on a flagged account:

```bash
# Run agent on candidate account
python vertex_ai/agentic_ai/autonomous_aml_investigator.py --account-id ACC-9901
```

Or test via the full lifecycle demo:
```bash
python scripts/run_full_lifecycle_demo.py
```

## 2. Investigation Architecture & Tool Boundaries

The agent operates in a ReAct loop (Thought -> Action -> Observation) with strict, read-only deterministic tools:

1. **`query_account_graph_metrics(account_id)`**:
   - Queries `bank_marts_dev.mart_aml_suspicious_activity` for circular routing metrics, distinct beneficiaries, and structuring transaction counts.
2. **`inspect_kyc_profile(customer_id)`**:
   - Fetches historical customer KYC tier, PEP status, and occupation details from BigQuery SCD-2 dimension `dim_customers`.
3. **`check_ofac_sanctions(country_code, entity_name)`**:
   - Verifies entities against the OFAC sanctions database.
4. **`place_temporary_compliance_hold(account_id, reason)`**:
   - Circuit-breaker action freezing funds when severe layering or smurfing is detected.

## 3. FinCEN Form 111 SAR Narrative Generation

Once evidence is gathered, the structured telemetry is passed to **Vertex AI Gemini 1.5 Pro** using the regulatory template:
- **Section 1**: Summary of Suspicious Activity
- **Section 2**: Subject Background & Account Profile
- **Section 3**: Chronological Transaction Analysis (Smurfing & Layering)
- **Section 4**: Inconsistencies with Declared Business Purpose
- **Section 5**: Law Enforcement Recommendation

Output narratives are persisted into `bank_marts_dev.mart_aml_sar_narratives`.

## References
- Agentic AI Architecture: [13_AGENTIC_AI_AML_INVESTIGATOR.md](../../docs/13_AGENTIC_AI_AML_INVESTIGATOR.md)
- Code Reference: [autonomous_aml_investigator.py](../../vertex_ai/agentic_ai/autonomous_aml_investigator.py)
- Narrative Generator: [sar_narrative_generator.py](../../vertex_ai/genai/sar_narrative_generator.py)
