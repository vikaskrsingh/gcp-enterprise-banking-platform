---
name: streaming-outage-recovery
description: >-
  Use this skill during real-world streaming emergency outages, multi-day Pub/Sub backlog drainage,
  or when executing the leapfrog split-stream recovery strategy without dropping live SLA.
---

# Multi-Day Streaming Outage Recovery & Backlog Drainage

This skill details the operational runbook and commands for recovering from a multi-day stream outage or Pub/Sub message backlog.

## The Problem
When downstream systems fail for multiple days, Google Cloud Pub/Sub buffers millions of messages (up to 7 days). 
**Never attempt to process a 5-day backlog and live stream through the exact same consumer group.** Mixing event times across 120 hours destroys sliding-window boundaries and causes massive memory pressure.

## The "Split-Stream / Leapfrog" Recovery Procedure

### Step 1: Restore Live Real-Time SLA First (Path A)
Advance the live subscription pointer to NOW using Pub/Sub Seek:

```bash
# Advance live subscription to current timestamp
gcloud pubsub subscriptions seek bank-transactions-raw-sub-dev \
  --time=$(date -u +"%Y-%m-%dT%H:%M:%SZ") \
  --project=uplifted-logic-425918-a7
```
- **Outcome**: Live transactions resume processing with sub-second latency (< 1s). Mobile alerts and card authorizations operate without delay.

### Step 2: Isolate the Backlog to a Dedicated Drain Subscription (Path B)
Create a dedicated backlog drain subscription pinned to the start of the outage:

```bash
gcloud pubsub subscriptions create bank-backlog-drain-sub \
  --topic=bank-transactions-raw-dev \
  --ack-deadline=60 \
  --retain-acked-messages \
  --project=uplifted-logic-425918-a7

# Seek to outage start timestamp
gcloud pubsub subscriptions seek bank-backlog-drain-sub \
  --time="2026-11-20T00:00:00Z" \
  --project=uplifted-logic-425918-a7
```

### Step 3: Offload Backlog to GCS as Parquet Chunks
Execute the high-throughput batch archiver script to dump the backlog directly into Cloud Storage:

```bash
python scripts/replay_pubsub_messages.py --subscription bank-backlog-drain-sub --output-bucket uplifted-logic-425918-a7-lake-bronze-dev
```

### Step 4: High-Throughput Batch Catch-Up via Dataproc PySpark
Submit a Dataproc PySpark job to merge the historical data into BigQuery:

```bash
python dataproc/jobs/incremental_delta_loader.py \
  --mode=delta \
  --source-path="gs://uplifted-logic-425918-a7-lake-bronze-dev/backlog_drain/*.parquet"
```

## References
- Replay Script: [replay_pubsub_messages.py](../../scripts/replay_pubsub_messages.py)
- Interview Guide Outage Recovery: [04_DATA_ENGINEER_INTERVIEW_QUESTIONS.md](../../docs/04_DATA_ENGINEER_INTERVIEW_QUESTIONS.md#21-multi-day-stream-outage-recovery-backlog-drain-vs-real-time-inflow)
- Staff Architect Playbook: [15_STAFF_ARCHITECT_INTERVIEW_PLAYBOOK.md](../../docs/15_STAFF_ARCHITECT_INTERVIEW_PLAYBOOK.md)
