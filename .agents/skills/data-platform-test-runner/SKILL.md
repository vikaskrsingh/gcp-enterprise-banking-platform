---
name: data-platform-test-runner
description: >-
  Use this skill whenever running test suites, including unit tests (pytest), integration simulation,
  chaos testing (DLQ poison pills), late-arriving event testing, and high-concurrency stress testing.
---

# Banking Data Platform - Comprehensive Test Runner

This skill provides step-by-step procedures for executing all 4 tiers of testing across the banking data platform.

## 1. Tier 1: Local Unit Testing (Fast, < 2s)

Runs 41 mock tests verifying business rules, PII masking, cryptographic checksums, and schema contracts.

```bash
# Run all unit tests
pytest tests/

# Run with verbose names
pytest tests/ -v
```

## 2. Tier 2: Live Integration & Full Lifecycle Demo

Validates all 3 ingestion vectors (HTTP, GCS, CDC) or runs the end-to-end 7-stage pipeline.

```bash
# Smoke test GCP endpoints
python scripts/ci_smoke_test.py

# Multi-vector live simulation
python scripts/run_live_e2e_simulation.py

# Full 7-stage lifecycle demo (Ingestion -> DQ -> SCD-2 -> GenAI)
python scripts/run_full_lifecycle_demo.py
```

## 3. Tier 3: Chaos & Resilience Testing

Injects malformed JSON, negative amounts, and backdated events.

```bash
# Poison pill injection & DLQ triage
python scripts/test_chaos_dlq.py

# 36-hour backdated streaming event
python scripts/test_late_arriving_stream.py

# Cloud SQL CDC mutation testing
python scripts/test_incremental_cdc.py
```

## 4. Tier 4: High-Concurrency Stress Testing

Tests Cloud Run auto-scaling, Pub/Sub throughput, and Dataproc memory limits.

```bash
# Async HTTP blast (1,000 requests, 50 workers)
python scripts/stress_test_streaming_load.py --concurrency 50 --requests 1000

# High-volume mainframe batch generation (5M rows)
python scripts/generate_high_volume_batch.py --rows 5000000 --output-dir ./sample_data/stress_test
```

## References
- Comprehensive Testing Guide: [14_COMPREHENSIVE_TESTING_GUIDE.md](../../docs/14_COMPREHENSIVE_TESTING_GUIDE.md)
- Advanced Testing Guide: [07_ADVANCED_TESTING_GUIDE.md](../../docs/07_ADVANCED_TESTING_GUIDE.md)
