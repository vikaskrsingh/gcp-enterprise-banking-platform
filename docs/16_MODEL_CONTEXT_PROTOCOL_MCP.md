# Enterprise Banking Data Platform - Model Context Protocol (MCP) Server

> **Standard**: Model Context Protocol (MCP v1 / v2 Specification)  
> **Interface**: JSON-RPC over `stdio` and SSE (Server-Sent Events)  
> **Purpose**: Exposes standardized, deterministic financial lakehouse tools and resources to LLMs (Gemini 1.5 Pro, Claude, Copilot, Antigravity).

---

## 1. Overview & Architecture

Instead of writing bespoke, proprietary API clients for every agentic workflow, the platform exposes a unified **MCP Server** (`mcp_server/banking_mcp_server.py`).

```
┌────────────────────────────────────────────────────────────────────────────────────────┐
│                        MODEL CONTEXT PROTOCOL (MCP) INTERFACE                          │
└────────────────────────────────────────────────────────────────────────────────────────┘

    [LLM / Agent / Antigravity IDE]
                   │
                   ▼  (JSON-RPC 2.0 over stdio)
    ┌──────────────────────────────────────────────────────────────┐
    │     Enterprise Banking MCP Server (banking_mcp_server.py)    │
    ├──────────────────────────────┬───────────────────────────────┤
    │  MCP Tools (Execution)       │  MCP Resources (Telemetry)    │
    │                              │                               │
    │  • query_account_aml_metrics │  • schema/fact_transactions   │
    │  • inspect_customer_kyc      │  • metrics/reconciliation     │
    │  • check_ofac_sanctions      │                               │
    │  • get_dlq_diagnostics       │                               │
    │  • trigger_nightly_pipeline  │                               │
    └──────────────┬───────────────┴───────────────┬───────────────┘
                   │                               │
                   ▼                               ▼
       [BigQuery / PostgreSQL]           [GCS & Cloud Workflows]
```

---

## 2. Exposed MCP Tools

The server implements 5 deterministic, production-grade tools:

### `query_account_aml_metrics(account_id: str) -> dict`
- **Description**: Queries BigQuery Gold mart (`mart_aml_suspicious_activity`) to investigate circular routing, structuring scores, and transaction velocity.
- **Arguments**:
  - `account_id` (string): Target account ID (e.g. `ACC-9901`).
- **Return Contract**:
  ```json
  {
    "status": "CRITICAL_SUSPECT",
    "account_id": "ACC-9901",
    "metrics": {
      "risk_score": 0.94,
      "is_structuring_suspect": true,
      "circular_loop_detected": true,
      "total_inflow": 284500.0,
      "total_outflow": 284200.0,
      "velocity_1h_count": 48
    }
  }
  ```

### `inspect_customer_kyc_history(customer_id: str) -> dict`
- **Description**: Fetches historical customer KYC risk-tier tracking from BigQuery SCD-2 dimension (`dim_customers`).
- **Arguments**:
  - `customer_id` (string): Target customer ID (e.g. `CUST-9901`).

### `check_ofac_sanctions_status(country_code: str, entity_name: str) -> dict`
- **Description**: Checks entities and transactions against the OFAC Specially Designated Nationals (SDN) sanctions database.
- **Action**: Returns `"BLOCK_TRANSACTION"` or `"ALLOW"`.

### `get_dlq_diagnostics() -> dict`
- **Description**: Provides automated Dead Letter Queue diagnostics and triage summaries from GCS quarantine for on-call SREs.

### `trigger_nightly_banking_pipeline(run_date: str) -> dict`
- **Description**: Submits an execution request to the Cloud Workflows 5-stage EOD banking orchestrator.

---

## 3. Exposed MCP Resources

The server exposes read-only data contracts and telemetry URIs:

| Resource URI | Description | MIME Type |
| :--- | :--- | :--- |
| `banking://schema/fact_transactions` | Returns the production BigQuery schema contract for fact transactions. | `application/json` |
| `banking://metrics/reconciliation_status` | Returns the latest ledger balance invariant audit status ($\Delta = \$0.0000$). | `application/json` |

---

## 4. How to Connect & Run

### A. Run via CLI (stdio mode)
```bash
python mcp_server/banking_mcp_server.py
```

### B. Register in Antigravity or Claude Desktop
Add to your `mcp_config.json`:
```json
{
  "mcpServers": {
    "enterprise-banking": {
      "command": "python",
      "args": ["C:/Users/vikas/gcp-project/mcp_server/banking_mcp_server.py"],
      "env": {
        "GCP_PROJECT": "uplifted-logic-425918-a7",
        "GCP_REGION": "us-central1"
      }
    }
  }
}
```

---

## 5. Automated Unit Tests
The MCP server includes a comprehensive test suite in [`tests/test_mcp_server.py`](file:///c:/Users/vikas/gcp-project/tests/test_mcp_server.py):
```bash
pytest tests/test_mcp_server.py -v
```
All **6/6 MCP tests passing cleanly**.
