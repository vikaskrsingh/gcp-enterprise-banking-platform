"""
Banking Transaction Stream Simulator
- Generates realistic high-throughput banking traffic (normal + fraud anomalies)
- Normal: Point-of-Sale (POS), ATM withdrawals, P2P wires, Mobile payments
- Fraud Injections:
    1. Velocity Spike (>4 transactions in <2 mins)
    2. Geo-Impossible Travel (NYC -> Singapore in 5 minutes)
    3. AML Structuring / Smurfing ($9,500 transfers to evade $10k reporting limit)
    4. Outlier High-Value Transfers ($25,000+ unauthorized wires)
- Publishes to Pub/Sub or saves to JSONL for local pipeline testing
"""

import argparse
import json
import os
import random
import time
import uuid
from datetime import datetime, timezone

try:
    from google.cloud import pubsub_v1
    PUBSUB_AVAILABLE = True
except ImportError:
    PUBSUB_AVAILABLE = False

CITIES = [
    {"city": "New York", "country": "US"},
    {"city": "London", "country": "GB"},
    {"city": "Singapore", "country": "SG"},
    {"city": "Tokyo", "country": "JP"},
    {"city": "San Francisco", "country": "US"},
    {"city": "Frankfurt", "country": "DE"},
    {"city": "Sydney", "country": "AU"}
]

MERCHANTS = [
    {"name": "Whole Foods", "mcc": "5411"},
    {"name": "Amazon US", "mcc": "5311"},
    {"name": "Shell Gas", "mcc": "5541"},
    {"name": "Starbucks", "mcc": "5814"},
    {"name": "Delta Airlines", "mcc": "4511"},
    {"name": "Apple Store", "mcc": "5732"},
    {"name": "CryptoExchange X", "mcc": "6051"}
]

CHANNELS = ["ONLINE", "MOBILE", "POS", "ATM", "WIRE"]
ACCOUNTS = [f"ACC-{1000 + i}" for i in range(50)]
CUSTOMERS = [f"CUST-{5000 + i}" for i in range(50)]


def generate_single_transaction(account_id=None, customer_id=None, fraud_type=None):
    acc = account_id or random.choice(ACCOUNTS)
    cust = customer_id or random.choice(CUSTOMERS)
    loc = random.choice(CITIES)
    merch = random.choice(MERCHANTS)
    channel = random.choice(CHANNELS)
    amount = round(random.uniform(5.0, 450.0), 2)
    tx_type = "DEBIT"

    now_iso = datetime.now(timezone.utc).isoformat()

    if fraud_type == "HIGH_VALUE_ANOMALY":
        amount = round(random.uniform(12000.0, 45000.0), 2)
        channel = "WIRE"
        tx_type = "TRANSFER"
    elif fraud_type == "AML_SMURFING":
        amount = round(random.uniform(9100.0, 9950.0), 2)
        channel = "WIRE"
        tx_type = "TRANSFER"
        merch = {"name": "ACC-MULE-8888", "mcc": "6012"}

    return {
        "transaction_id": f"TX-{uuid.uuid4().hex[:12].upper()}",
        "account_id": acc,
        "customer_id": cust,
        "amount": amount,
        "currency": "USD",
        "transaction_type": tx_type,
        "channel": channel,
        "merchant_id": merch["name"],
        "merchant_category_code": merch["mcc"],
        "terminal_id": f"TERM-{random.randint(100, 999)}",
        "location_city": loc["city"],
        "location_country": loc["country"],
        "ip_address": f"192.168.{random.randint(1, 254)}.{random.randint(1, 254)}",
        "device_fingerprint": f"DEV-{random.randint(10000, 99999)}",
        "event_timestamp": now_iso
    }


def run_simulator(project_id: str, topic_id: str, rate_per_sec: float, max_events: int, output_file: str = None):
    publisher = None
    topic_path = None

    if output_file:
        out_dir = os.path.dirname(output_file)
        if out_dir:
            os.makedirs(out_dir, exist_ok=True)
        out_f = open(output_file, "w")
    else:
        out_f = None
        if PUBSUB_AVAILABLE:
            try:
                publisher = pubsub_v1.PublisherClient()
                topic_path = publisher.topic_path(project_id, topic_id)
                print(f"Publishing live stream to Pub/Sub: {topic_path}")
            except Exception as e:
                print(f"Could not connect to Pub/Sub ({e}). Printing to stdout.")

    print(f"Starting Banking Simulator (Rate: {rate_per_sec} tx/s, Total: {max_events})...")
    events_sent = 0
    interval = 1.0 / max(0.1, rate_per_sec)

    try:
        while events_sent < max_events:
            # Inject fraud patterns occasionally (~8% rate)
            roll = random.random()
            if roll < 0.03:
                # 1. Geo-impossible travel attack (same account in two different countries back-to-back)
                target_acc = random.choice(ACCOUNTS)
                target_cust = random.choice(CUSTOMERS)
                tx1 = generate_single_transaction(target_acc, target_cust)
                tx1["location_city"] = "New York"
                tx1["location_country"] = "US"
                tx2 = generate_single_transaction(target_acc, target_cust)
                tx2["location_city"] = "Tokyo"
                tx2["location_country"] = "JP"
                batch = [tx1, tx2]
            elif roll < 0.06:
                # 2. Velocity spike (5 rapid swipes in succession)
                target_acc = random.choice(ACCOUNTS)
                target_cust = random.choice(CUSTOMERS)
                batch = [generate_single_transaction(target_acc, target_cust) for _ in range(5)]
            elif roll < 0.08:
                # 3. AML Smurfing structuring
                batch = [generate_single_transaction(fraud_type="AML_SMURFING")]
            else:
                # Normal transaction
                batch = [generate_single_transaction()]

            for tx in batch:
                msg_str = json.dumps(tx)
                if out_f:
                    out_f.write(msg_str + "\n")
                elif publisher and topic_path:
                    publisher.publish(topic_path, data=msg_str.encode("utf-8"), account_id=tx["account_id"])
                else:
                    print(f"[{tx['event_timestamp']}] {tx['transaction_id']} | {tx['account_id']} | ${tx['amount']:.2f} | {tx['channel']} | {tx['location_city']}")

                events_sent += 1
                if events_sent >= max_events:
                    break

            time.sleep(interval)

    finally:
        if out_f:
            out_f.close()
            print(f"Finished. Wrote {events_sent} transactions to {output_file}")
        else:
            print(f"Finished. Streamed {events_sent} transactions.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Simulate real-time banking transactions")
    parser.add_argument("--project_id", default="bank-data-platform-prod")
    parser.add_argument("--topic_id", default="bank-transactions-raw")
    parser.add_argument("--rate", type=float, default=2.0, help="Transactions per second")
    parser.add_argument("--max_events", type=int, default=50, help="Total transactions to emit")
    parser.add_argument("--output_file", default=None, help="Save to local JSONL file instead of Pub/Sub")
    args = parser.parse_args()

    run_simulator(args.project_id, args.topic_id, args.rate, args.max_events, args.output_file)
