#!/usr/bin/env python3
"""
Test 4.1: High-Throughput Streaming & Message Spike Load Generator
Usage:
    python scripts/stress_test_streaming_load.py [--url <INGESTOR_URL>] [--requests <TOTAL>] [--concurrency <WORKERS>]

Description:
    Blasts the serverless Cloud Function ingestor with thousands of concurrent HTTP POST requests
    to test Cloud Run auto-scaling, cold-start latency, Pub/Sub topic throughput, and DLQ resilience.
"""

import sys
import time
import uuid
import random
import argparse
import asyncio

try:
    import aiohttp
except ImportError:
    print("Error: aiohttp library not found. Install via: pip install aiohttp")
    sys.exit(1)

DEFAULT_URL = "https://bank-transaction-ingestor-tlmwqfn6pq-uc.a.run.app"
DEFAULT_TOTAL = 1000
DEFAULT_CONCURRENCY = 50


async def send_single_transaction(session, semaphore, url, idx):
    """Sends a single valid banking transaction payload within a concurrency limit."""
    async with semaphore:
        tx_id = f"TX-LOAD-{uuid.uuid4().hex[:12]}"
        payload = {
            "transaction_id": tx_id,
            "account_id": f"ACC-{random.randint(1000, 9999)}",
            "customer_id": f"CUST-{random.randint(100, 999)}",
            "amount": round(random.uniform(5.0, 5000.0), 2),
            "currency": "USD",
            "transaction_type": random.choice(["PURCHASE", "TRANSFER", "ATM_WITHDRAWAL"]),
            "channel": random.choice(["MOBILE", "POS_ONLINE", "BRANCH"]),
            "merchant_id": f"MERCH-{random.randint(10, 99)}",
            "merchant_category_code": "5411",
            "location_city": "New York",
            "location_country": "US"
        }

        try:
            async with session.post(url, json=payload, timeout=aiohttp.ClientTimeout(total=10)) as resp:
                return resp.status
        except Exception:
            return 500


async def run_load_test(url, total_requests, concurrency):
    semaphore = asyncio.Semaphore(concurrency)
    print("=" * 65)
    print(" HIGH-THROUGHPUT STREAMING LOAD TEST")
    print("=" * 65)
    print(f"Target URL:     {url}")
    print(f"Total Requests: {total_requests:,}")
    print(f"Concurrency:    {concurrency} simultaneous workers")
    print("\nSending requests...")

    start_time = time.time()

    async with aiohttp.ClientSession() as session:
        tasks = [
            send_single_transaction(session, semaphore, url, i)
            for i in range(total_requests)
        ]
        results = await asyncio.gather(*tasks)

    elapsed = time.time() - start_time
    success_200 = sum(1 for status in results if status == 200)
    success_202 = sum(1 for status in results if status == 202)
    client_err = sum(1 for status in results if 400 <= status < 500)
    server_err = sum(1 for status in results if status >= 500)

    total_success = success_200 + success_202
    throughput = round(total_requests / elapsed, 2)
    success_pct = round((total_success / total_requests) * 100, 2)

    print("\n" + "=" * 65)
    print(" LOAD TEST RESULTS SUMMARY")
    print("=" * 65)
    print(f"Total Elapsed Time:   {round(elapsed, 2)} seconds")
    print(f"Average Throughput:   {throughput} req/sec")
    print(f"Successful (200/202): {total_success:,} ({success_pct}%)")
    print(f"Client Errors (4xx):  {client_err}")
    print(f"Server Errors (5xx):  {server_err}")

    if total_success == total_requests:
        print("\n[RESULT: PASS] 100% of transactions accepted and buffered to Pub/Sub.")
    else:
        print(f"\n[RESULT: PARTIAL] {server_err} failures encountered under load.")


def main():
    parser = argparse.ArgumentParser(description="Stress test the streaming ingestor.")
    parser.add_argument("--url", default=DEFAULT_URL, help="Ingestion Cloud Function endpoint")
    parser.add_argument("--requests", type=int, default=DEFAULT_TOTAL, help="Total requests to dispatch")
    parser.add_argument("--concurrency", type=int, default=DEFAULT_CONCURRENCY, help="Simultaneous concurrent connections")
    args = parser.parse_args()

    asyncio.run(run_load_test(args.url, args.requests, args.concurrency))


if __name__ == "__main__":
    main()
