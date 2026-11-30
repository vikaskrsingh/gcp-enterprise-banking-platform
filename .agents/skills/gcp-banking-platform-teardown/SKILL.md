---
name: gcp-banking-platform-teardown
description: >-
  Use this skill whenever tearing down, decommissioning, or cleaning up GCP banking infrastructure
  to halt all cloud billing, drop Cloud SQL databases, purge GCS buckets, and delete Cloud Functions.
---

# GCP Banking Data Platform - 1-Click Automated Teardown

This skill guides the safe, dependency-ordered destruction of all cloud resources to ensure zero lingering costs.

## Quick Start (1-Click Teardown)

To tear down all resources and stop billing:

```bash
python scripts/destroy_all_resources.py --auto-approve
```

Or on Windows:
```cmd
destroy.bat
```

## Destruction Sequence (Dependency Order)

1. **Datastream Streams**: Pause and delete `banking-cdc-stream-dev`.
2. **PostgreSQL Replication Slots**: Drop `datastream_cdc_slot`, publication, and `datastream_cdc_user`.
3. **Cloud Functions Gen 2**: Delete `bank-transaction-ingestor`, `bank-dlq-remediator`, `bank-gcs-batch-reconciler`.
4. **Cloud Storage Buckets**: Force delete all objects across landing, bronze, silver, gold, and artifacts buckets.
5. **BigQuery CDC Datasets**: Purge `bank_raw_public`.
6. **Terraform Destroy**: Tear down Cloud SQL, Cloud Workflows, Cloud Scheduler, Pub/Sub, Dataplex, and core datasets.
7. **Residual Resource Audit**: Verify zero active instances.

## Helper Scripts
- Master Teardown Script: [destroy_all_resources.py](../../scripts/destroy_all_resources.py)

## References
For detailed post-mortem and teardown verification checks, read:
- [05_RESOURCE_CLEANUP.md](../../docs/05_RESOURCE_CLEANUP.md)
