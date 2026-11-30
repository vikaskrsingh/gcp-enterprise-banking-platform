---
name: data-governance-pci-pii-security
description: >-
  Use this skill whenever enforcing data security, PCI-DSS compliance, GDPR cryptographic shredding,
  PII column-level masking, IAM least privilege, or audit logging across BigQuery and Cloud Storage.
---

# Enterprise Data Security, PCI-DSS Compliance & Governance

This skill provides mandatory security baselines, column-level data masking policies, and GDPR compliance patterns for financial engineering on GCP.

## 1. Zero-Trust Security Principles

```text
Rule 1: Never log raw Primary Account Numbers (PAN / Credit Cards) or Social Security Numbers (SSN).
Rule 2: Mask sensitive fields at the earliest ingestion boundary before serialization.
Rule 3: Enforce Column-Level Access Control (Policy Tags) for restricted financial tiers.
Rule 4: Apply Cryptographic Shredding for GDPR Right-to-be-Forgotten compliance.
```

## 2. Ingestion-Time PII Masking Standards

All inbound transactions passing through HTTP Gateways or Cloud Functions must pass through the `mask_pii()` filter *before* reaching Pub/Sub or Cloud Logging:

```python
def mask_pii(record: dict) -> dict:
    masked = record.copy()
    # Mask Card / Account Number: show only last 4 digits
    if "card_number" in masked and masked["card_number"]:
        raw = str(masked["card_number"]).replace("-", "").strip()
        masked["card_number"] = f"XXXX-XXXX-XXXX-{raw[-4:]}"
    # Mask SSN / Tax ID: show only last 4 digits
    if "tax_id" in masked and masked["tax_id"]:
        raw = str(masked["tax_id"]).replace("-", "").strip()
        masked["tax_id"] = f"XXX-XX-{raw[-4:]}"
    return masked
```

## 3. BigQuery Column-Level Security & Policy Tags

Implemented via Dataplex taxonomies and Resource Manager Tags (`terraform/modules/dataplex`):

1. **Tag Taxonomy**:
   - `PCI_RESTRICTED`: For card numbers, CVVs, and account authorization PINs.
   - `PII_CONFIDENTIAL`: For legal full names, date of birth, home address, and phone numbers.
   - `INTERNAL_FINANCIAL`: For ledger transaction amounts and balances.
2. **Dynamic Data Masking Rules**:
   - Default IAM roles (Data Analysts / Looker service accounts) view hashed or partially masked values: `SHA256(customer_name)` or `XXXX-XXXX-XXXX-1234`.
   - Only authorized `roles/datacatalog.maskedReader` (Compliance Officers / Fraud Investigators) can unmask raw records.

## 4. GDPR Article 17: Cryptographic Shredding Pattern

In immutable append-only data lakes and WORM-compliant storage, deleting individual records from multi-terabyte historical Parquet partitions is computationally prohibitive.

### The Cryptographic Shredding Solution:
1. Every customer $C_i$ is assigned a unique 256-bit AES encryption key $K_{C_i}$ managed in **Google Cloud Secret Manager**.
2. All customer PII fields in GCS Parquet files are written encrypted with $K_{C_i}$.
3. When customer submits a **GDPR Right-to-be-Forgotten** request:
   - The platform purges key $K_{C_i}$ from Secret Manager.
   - All historical Parquet blocks, replicas, and backups containing $C_i$'s data become instantly and permanently unrecoverable mathematical noise ($\mathcal{O}(1)$ instant deletion).
   - The platform complies with GDPR Article 17 without rewriting petabytes of immutable historical ledger partitions!

## 5. Security & IAM Audit Checklist
- [ ] Ensure all Cloud Storage buckets have **Uniform Bucket-Level Access (UBLA)** enabled.
- [ ] Verify that public access prevention is active on all GCS buckets (`public_access_prevention = "enforced"`).
- [ ] Confirm Cloud SQL instance has `require_ssl = true` and authorized networks restricted only to Datastream NAT IPs.
- [ ] Verify secrets in Secret Manager use IAM least privilege (only `sa-functions` and `sa-dataproc` have `roles/secretmanager.secretAccessor`).

## References
- Compliance Blueprint: [09_MASTER_TECHNICAL_BLUEPRINT.md](../../docs/09_MASTER_TECHNICAL_BLUEPRINT.md)
- GDPR Shredding Architecture: [04_DATA_ENGINEER_INTERVIEW_QUESTIONS.md](../../docs/04_DATA_ENGINEER_INTERVIEW_QUESTIONS.md#14-regulatory-compliance-gdpr-cryptographic-shredding--sox-404-audits)
