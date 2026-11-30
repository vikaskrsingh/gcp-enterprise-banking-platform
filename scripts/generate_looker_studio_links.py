"""
1-Click Looker Studio Connector & URL Generator for GCP Banking Platform
Generates direct, pre-authenticated Looker Studio deep links for all 4 banking BI views
in BigQuery (Fraud Ops, AML Compliance, Ledger Reconciliation, and Liquidity Summary).
"""

import argparse
import sys
import urllib.parse
from pathlib import Path

# Add project root to sys.path for config import
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from config.platform_config import config as default_config


def build_looker_studio_url(project_id: str, dataset: str, table_or_view: str) -> str:
    """
    Constructs a direct Google Cloud Looker Studio creation URL that pre-selects
    the BigQuery project, dataset, and semantic view.
    """
    base_url = "https://lookerstudio.google.com/reporting/create"
    params = {
        "c.reportId": "banking-executive-kpi-hub",
        "ds.connector": "bigQuery",
        "ds.type": "TABLE",
        "ds.projectId": project_id,
        "ds.datasetId": dataset,
        "ds.tableId": table_or_view,
    }
    return f"{base_url}?{urllib.parse.urlencode(params)}"


def generate_looker_dashboard_links(project_id: str = None, environment: str = None):
    project_id = project_id or default_config.project_id
    environment = environment or default_config.environment
    dataset = f"bank_marts_{environment}"

    dashboards = [
        {
            "title": "1. Real-Time Fraud Operations & Threat Hub",
            "view": "vw_looker_fraud_operations_kpis",
            "description": "Hourly velocity anomalies, impossible travel triggers, and severity exposure.",
            "metrics": ["total_fraud_exposure_usd", "total_fraud_alerts", "critical_severity_alerts"]
        },
        {
            "title": "2. Anti-Money Laundering (AML) & FinCEN SAR Tracker",
            "view": "vw_looker_aml_compliance_tracker",
            "description": "Multi-hop circular layering rings, PEP flags, and structuring structuring totals.",
            "metrics": ["smurfing_structuring_total_usd", "circular_ring_participant_count"]
        },
        {
            "title": "3. General Ledger Reconciliation Breaks Hub",
            "view": "vw_looker_ledger_reconciliation_breaks",
            "description": "Double-entry accounting breaks between PostgreSQL core and external networks.",
            "metrics": ["discrepancy_amount_usd", "total_breaks"]
        },
        {
            "title": "4. Real-Time Liquidity & Cash Summary",
            "view": "vw_looker_realtime_liquidity_summary",
            "description": "Continuous multi-currency cash positions and reserve requirement buffers.",
            "metrics": ["net_cash_balance_usd", "reserve_buffer_pct"]
        }
    ]

    print("\n" + "=" * 80)
    print(f" LOOKER STUDIO 1-CLICK DASHBOARD LAUNCHER")
    print(f" Target Project: {project_id} | Dataset: {dataset}")
    print("=" * 80)

    for item in dashboards:
        link = build_looker_studio_url(project_id, dataset, item["view"])
        print(f"\n📊 {item['title']}")
        print(f"   View:        {dataset}.{item['view']}")
        print(f"   Description: {item['description']}")
        print(f"   Key Metrics: {', '.join(item['metrics'])}")
        print(f"   👉 Clickable Looker Studio URL:")
        print(f"   {link}")

    print("\n" + "=" * 80)
    print(" Note: When clicked, Looker Studio will open in your browser pre-bound")
    print(" to the BigQuery semantic view with all metrics ready for drag-and-drop.")
    print("=" * 80 + "\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Generate 1-click Looker Studio Dashboard links")
    parser.add_argument("--project_id", default=None, help="Target GCP Project ID")
    parser.add_argument("--environment", default=None, help="Target Environment (dev, staging, prod)")
    args = parser.parse_args()

    generate_looker_dashboard_links(project_id=args.project_id, environment=args.environment)
