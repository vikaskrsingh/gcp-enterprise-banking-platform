import pytest
import json
from mcp_server.banking_mcp_server import (
    query_account_aml_metrics,
    inspect_customer_kyc_history,
    check_ofac_sanctions_status,
    get_dlq_diagnostics,
    get_fact_transactions_schema,
    get_reconciliation_status
)

def test_mcp_tool_query_aml_metrics_suspicious():
    result = query_account_aml_metrics("ACC-9901")
    assert result["status"] == "CRITICAL_SUSPECT"
    assert result["metrics"]["risk_score"] > 0.8
    assert result["metrics"]["circular_loop_detected"] is True

def test_mcp_tool_query_aml_metrics_clean():
    result = query_account_aml_metrics("ACC-1001")
    assert result["status"] == "NORMAL"
    assert result["metrics"]["risk_score"] < 0.5
    assert result["metrics"]["circular_loop_detected"] is False

def test_mcp_tool_kyc_history():
    result = inspect_customer_kyc_history("CUST-ALEX-01")
    assert result["customer_id"] == "CUST-ALEX-01"
    assert result["versions_count"] >= 1
    assert "history" in result

def test_mcp_tool_ofac_sanctions():
    # Sanctioned country test
    sanctioned = check_ofac_sanctions_status("IR")
    assert sanctioned["is_sanctioned"] is True
    assert sanctioned["action"] == "BLOCK_TRANSACTION"

    # Clean country test
    clean = check_ofac_sanctions_status("US")
    assert clean["is_sanctioned"] is False
    assert clean["action"] == "ALLOW"

def test_mcp_tool_dlq_diagnostics():
    result = get_dlq_diagnostics()
    assert result["system_health"] == "HEALTHY"
    assert "quarantine_bucket" in result

def test_mcp_resources():
    schema_str = get_fact_transactions_schema()
    schema = json.loads(schema_str)
    assert isinstance(schema, list)
    assert any(col["name"] == "transaction_id" for col in schema)

    status_str = get_reconciliation_status()
    status = json.loads(status_str)
    assert status["ledger_invariant_status"] == "BALANCED"
    assert status["discrepancy_amount"] == 0.0000
