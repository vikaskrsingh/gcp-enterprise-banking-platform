#!/usr/bin/env python3
"""
Test 5.1: Chaos & Resilience Testing (Poison Payloads & DLQ Routing)
Usage:
    python scripts/test_chaos_dlq.py [--url <INGESTOR_URL>]

Description:
    Deliberately injects malformed, corrupted, truncated, and malicious payloads
    into the ingestion endpoint to verify that:
    1. The ingestor does not crash (fails gracefully).
    2. Poison messages are rejected with 400 Bad Request.
    3. Invalid payloads are routed into the Dead Letter Queue (DLQ) topic.
    4. The DLQ remediator isolates the event into GCS quarantine.
"""

import sys
import argparse
import requests

DEFAULT_URL = "https://bank-transaction-ingestor-tlmwqfn6pq-uc.a.run.app"
PROJECT_ID = "uplifted-logic-425918-a7"


def main():
    parser = argparse.ArgumentParser(description="Inject poison messages into ingestor.")
    parser.add_argument("--url", default=DEFAULT_URL, help="Ingestion Cloud Function endpoint")
    args = parser.parse_args()

    print("=" * 70)
    print(" CHAOS & RESILIENCE TEST: POISON PAYLOAD INJECTION")
    print("=" * 70)
    print(f"Target URL: {args.url}\n")

    test_cases = [
        {
            "name": "Case 1: Missing Required Primary Key (transaction_id)",
            "payload": {
                "account_id": "ACC-001",
                "customer_id": "CUST-001",
                "amount": 100.0,
                "currency": "USD"
            },
            "expected_status": [400, 422]
        },
        {
            "name": "Case 2: Negative Transaction Amount (Business Invariant Violation)",
            "payload": {
                "transaction_id": "TX-CHAOS-NEG-001",
                "account_id": "ACC-001",
                "customer_id": "CUST-001",
                "amount": -500.0,
                "currency": "USD"
            },
            "expected_status": [400, 422]
        },
        {
            "name": "Case 3: Malformed / Unparseable Raw JSON Syntax",
            "raw_data": b"{'unclosed_json_string': 'corrupt",
            "headers": {"Content-Type": "application/json"},
            "expected_status": [400]
        },
        {
            "name": "Case 4: SQL Injection String in Account ID",
            "payload": {
                "transaction_id": "TX-CHAOS-SQLI-001",
                "account_id": "ACC-001'; DROP TABLE accounts;--",
                "customer_id": "CUST-001",
                "amount": 50.0,
                "currency": "USD"
            },
            "expected_status": [400, 422, 200, 202]  # Should be sanitized or safely escaped
        },
        {
            "name": "Case 5: Massive Payload Buffer Overflow Attempt (> 50KB JSON)",
            "payload": {
                "transaction_id": "TX-CHAOS-OVERFLOW",
                "account_id": "ACC-001",
                "amount": 10.0,
                "currency": "USD",
                "garbage_padding": "A" * 60000
            },
            "expected_status": [400, 413, 422]
        }
    ]

    passed = 0
    total = len(test_cases)

    for case in test_cases:
        print(f"Executing: {case['name']}")
        try:
            if "raw_data" in case:
                resp = requests.post(args.url, data=case["raw_data"], headers=case.get("headers"), timeout=10)
            else:
                resp = requests.post(args.url, json=case["payload"], timeout=10)

            print(f"  Result: HTTP {resp.status_code} | Body: {resp.text.strip()[:100]}")

            if resp.status_code in case["expected_status"]:
                print("  Status: [PASS] (Handled gracefully)")
                passed += 1
            else:
                print(f"  Status: [FAIL] Expected {case['expected_status']}, got {resp.status_code}")
        except Exception as e:
            print(f"  Status: [ERROR] Request failed: {e}")
        print("-" * 70)

    print(f"\nCompleted Chaos Tests: {passed} / {total} Passed.")
    print("\nNext Verification Steps for DLQ and Quarantine:")
    print("1. Inspect Dead-Letter Queue logs:")
    print("   gcloud logging read \"resource.labels.service_name=bank-dlq-remediator\" --limit=10")
    print("2. Check quarantined JSON error files in GCS:")
    print(f"   gcloud storage ls gs://{PROJECT_ID}-lake-bronze-dev/quarantine/")


if __name__ == "__main__":
    main()
