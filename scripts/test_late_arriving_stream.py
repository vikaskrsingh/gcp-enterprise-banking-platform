#!/usr/bin/env python3
"""
Test 2.1: Late-Arriving Streaming Transactions
Usage:
    python scripts/test_late_arriving_stream.py [--url <INGESTOR_URL>] [--hours-ago <HOURS>]

Description:
    Injects a transaction with an event timestamp significantly in the past (e.g., 36 hours ago)
    to test the Lambda speed layer's 48-hour late-arrival lookback buffer and subsequent
    deduplication against the batch reconciliation layer in BigQuery.
"""

import sys
import argparse
import requests
from datetime import datetime, timezone, timedelta

DEFAULT_INGESTOR_URL = "https://bank-transaction-ingestor-tlmwqfn6pq-uc.a.run.app"
PROJECT_ID = "uplifted-logic-425918-a7"


def main():
    parser = argparse.ArgumentParser(description="Test Late-Arriving Transaction Ingestion.")
    parser.add_argument("--url", default=DEFAULT_INGESTOR_URL, help="Cloud Function Ingestor URL")
    parser.add_argument("--hours-ago", type=int, default=36, help="Hours backdated (default: 36)")
    args = parser.parse_args()

    # Calculate backdated event timestamp in UTC
    backdated_time = (datetime.now(timezone.utc) - timedelta(hours=args.hours_ago)).strftime("%Y-%m-%dT%H:%M:%SZ")
    tx_id = f"TX-LATE-{args.hours_ago}H-{int(datetime.now().timestamp()) % 10000}"

    payload = {
        "transaction_id": tx_id,
        "account_id": "ACC-001",
        "customer_id": "CUST-001",
        "amount": 250.75,
        "currency": "USD",
        "transaction_type": "PURCHASE",
        "transaction_timestamp": backdated_time,
        "channel": "MOBILE_OFFLINE",
        "merchant_id": "MERCH-LATE-01",
        "merchant_category_code": "5411",
        "location_city": "Chicago",
        "location_country": "US"
    }

    print("=" * 65)
    print(" INJECTING LATE-ARRIVING STREAMING TRANSACTION")
    print("=" * 65)
    print(f"Target URL:            {args.url}")
    print(f"Transaction ID:        {tx_id}")
    print(f"Backdated Event Time:  {backdated_time} ({args.hours_ago} hours in the past)")
    print(f"Amount:                ${payload['amount']} {payload['currency']}")

    try:
        response = requests.post(args.url, json=payload, timeout=15)
        print(f"\nResponse Code: {response.status_code}")
        print(f"Response Body: {response.text}")

        if response.status_code in [200, 202]:
            print("\n[SUCCESS] Late transaction accepted by Ingestor and buffered to Pub/Sub.")
            print("\nNext validation steps in BigQuery:")
            print(f"1. Query the unified Lambda serving view (which queries back 48 hours):")
            print(f"   SELECT transaction_id, transaction_timestamp, source_layer, amount")
            print(f"   FROM `{PROJECT_ID}.bank_marts_dev.v_lambda_unified_transactions`")
            print(f"   WHERE transaction_id = '{tx_id}';")
            print(f"   -- Expected: Record appears with source_layer = 'SPEED'.")
        else:
            print(f"[FAILURE] HTTP status {response.status_code} returned.")
    except Exception as e:
        print(f"[ERROR] Request failed: {e}")
        sys.exit(1)


if __name__ == "__main__":
    main()
