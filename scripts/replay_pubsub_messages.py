"""
Pub/Sub Message Replay & Snapshot Tool
Demonstrates replaying messages from a specific historical timestamp or snapshot
to test streaming pipeline disaster recovery, idempotency, and backfill.
"""

import argparse
import subprocess
import sys
from datetime import datetime, timezone, timedelta

def replay_messages(project_id: str, subscription_id: str, timestamp_iso: str = None, snapshot_id: str = None):
    print("=" * 70)
    print(" Cloud Pub/Sub Message Replay & Point-in-Time Recovery")
    print("=" * 70)
    print(f"Project ID:       {project_id}")
    print(f"Subscription ID:  {subscription_id}")

    if snapshot_id:
        print(f"Replaying to Snapshot: {snapshot_id}")
        cmd = [
            "gcloud", "pubsub", "subscriptions", "seek", subscription_id,
            f"--snapshot={snapshot_id}",
            f"--project={project_id}"
        ]
    elif timestamp_iso:
        print(f"Replaying to Timestamp: {timestamp_iso}")
        cmd = [
            "gcloud", "pubsub", "subscriptions", "seek", subscription_id,
            f"--time={timestamp_iso}",
            f"--project={project_id}"
        ]
    else:
        # Default: replay last 1 hour of messages
        default_time = (datetime.now(timezone.utc) - timedelta(hours=1)).strftime("%Y-%m-%dT%H:%M:%SZ")
        print(f"No timestamp provided. Defaulting to 1 hour ago: {default_time}")
        cmd = [
            "gcloud", "pubsub", "subscriptions", "seek", subscription_id,
            f"--time={default_time}",
            f"--project={project_id}"
        ]

    print(f"Executing: {' '.join(cmd)}")
    try:
        res = subprocess.run(cmd, capture_output=True, text=True, check=True)
        print("✅ Pub/Sub Seek succeeded! Messages replayed successfully.")
        print(res.stdout)
    except subprocess.CalledProcessError as e:
        print(f"⚠️ Replay command exited with error: {e.stderr}")
        print("Note: Ensure GCP credentials are authenticated and Pub/Sub seek permissions exist.")

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Pub/Sub Message Replay Tool")
    parser.add_argument("--project-id", default="uplifted-logic-425918-a7", help="GCP Project ID")
    parser.add_argument("--subscription", default="bank-transactions-stream-sub", help="Subscription ID")
    parser.add_argument("--time", default=None, help="Timestamp ISO format (e.g. 2026-11-21T10:00:00Z)")
    parser.add_argument("--snapshot", default=None, help="Pub/Sub Snapshot Name")
    args = parser.parse_args()

    replay_messages(args.project_id, args.subscription, args.time, args.snapshot)
