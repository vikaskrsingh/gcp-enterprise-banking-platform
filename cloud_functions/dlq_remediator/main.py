"""
Cloud Function: Dead Letter Queue (DLQ) Auto-Remediator
Trigger: Pub/Sub message on bank-transactions-dlq
Purpose:
  1. Ingest unparseable or rejected banking transactions that exceeded retry limits
  2. Parse the corrupted payload and diagnose failure cause
  3. Route formatted diagnostics to GCS Quarantine Audit Bucket
  4. Emit structured telemetry for SRE observability
"""

import base64
import json
import logging
import os
from datetime import datetime

# Graceful import fallback for functions_framework
try:
    import functions_framework
    from cloudevents.http import CloudEvent
except ImportError:
    class _MockCloudEvent:
        def __init__(self, data):
            self.data = data

    class _MockFramework:
        @staticmethod
        def cloud_event(fn):
            return fn

    functions_framework = _MockFramework()
    CloudEvent = _MockCloudEvent

# Graceful import fallback for GCS
try:
    from google.cloud import storage
    GCS_AVAILABLE = True
except ImportError:
    GCS_AVAILABLE = False

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("dlq_remediator")

LANDING_BUCKET = os.environ.get("LANDING_BUCKET", "bank-lake-landing-prod")


def diagnose_failure(raw_payload: str) -> dict:
    """
    Diagnoses the structural failure reason for a rejected message.
    Acts as an automated triage nurse for poisoned messages:
      - Checks if JSON is parseable
      - Inspects missing mandatory fields (transaction_id, account_id)
      - Flags negative or zero amounts (financial constraint breach)
    """
    diagnostics = {
        "received_at": datetime.utcnow().isoformat() + "Z",
        "raw_length_bytes": len(raw_payload),
        "is_valid_json": False,
        "diagnosed_root_cause": "UNKNOWN_CORRUPTION",
        "remediation_recommendation": "MANUAL_SRE_INVESTIGATION"
    }

    try:
        # Step 1: Attempt JSON deserialization
        data = json.loads(raw_payload)
        diagnostics["is_valid_json"] = True

        # Step 2: Check for missing primary business keys
        if not data.get("transaction_id"):
            diagnostics["diagnosed_root_cause"] = "MISSING_PRIMARY_KEY"
            diagnostics["remediation_recommendation"] = "DROP_OR_REGENERATE_UUID"
        elif not data.get("account_id"):
            diagnostics["diagnosed_root_cause"] = "UNASSIGNED_ACCOUNT"
            diagnostics["remediation_recommendation"] = "RETRY_AFTER_ACCOUNT_PROVISIONING"
        # Step 3: Check for logical financial errors (e.g. Negative amounts)
        elif float(data.get("amount", 0)) <= 0:
            diagnostics["diagnosed_root_cause"] = "NON_POSITIVE_AMOUNT"
            diagnostics["remediation_recommendation"] = "CORRECT_TRANSACTION_SIGN"
        else:
            diagnostics["diagnosed_root_cause"] = "PROCESSING_TIMEOUT_OR_SCHEMA_MISMATCH"
            diagnostics["remediation_recommendation"] = "REPLAY_AFTER_PIPELINE_STABILIZATION"

    except (json.JSONDecodeError, ValueError) as err:
        # If payload is corrupted bytes or truncated text, capture the raw parser error
        diagnostics["diagnosed_root_cause"] = f"MALFORMED_JSON_PAYLOAD: {str(err)}"
        diagnostics["remediation_recommendation"] = "INSPECT_UPSTREAM_CLIENT_SERIALIZATION"

    return diagnostics


@functions_framework.cloud_event
def process_dlq_message(cloud_event, context=None) -> dict:
    """Entry point for Pub/Sub eventarc trigger on transactions DLQ."""
    try:
        # Extract Pub/Sub message data
        event_data = cloud_event.data if hasattr(cloud_event, "data") else cloud_event
        if "message" in event_data and "data" in event_data["message"]:
            pubsub_data = event_data["message"]["data"]
            decoded_bytes = base64.b64decode(pubsub_data)
            raw_payload = decoded_bytes.decode("utf-8", errors="replace")
            attributes = event_data["message"].get("attributes", {})
        else:
            raw_payload = str(event_data)
            attributes = {}

        message_id = attributes.get("original_message_id", "DLQ-" + datetime.utcnow().strftime("%Y%m%d%H%M%S%f"))
        logger.warning(f"Processing DLQ message [ID: {message_id}]")

        # Diagnose failure
        diagnosis = diagnose_failure(raw_payload)
        diagnosis["dlq_message_id"] = message_id
        diagnosis["original_attributes"] = attributes

        # Archive to GCS Quarantine Bucket
        quarantine_key = f"dlq_quarantine/{datetime.utcnow().strftime('%Y-%m-%d')}/{message_id}.json"

        if GCS_AVAILABLE:
            try:
                client = storage.Client()
                bucket = client.bucket(LANDING_BUCKET)
                blob = bucket.blob(quarantine_key)
                blob.upload_from_string(
                    json.dumps({
                        "diagnosis": diagnosis,
                        "raw_payload": raw_payload
                    }, indent=2),
                    content_type="application/json"
                )
                logger.info(f"Archived DLQ diagnostic record to gs://{LANDING_BUCKET}/{quarantine_key}")
            except Exception as gcs_err:
                logger.error(f"Failed uploading to GCS: {gcs_err}")

        logger.info(f"DLQ remediation diagnostics completed: {diagnosis['diagnosed_root_cause']}")
        return {
            "status": "PROCESSED",
            "message_id": message_id,
            "root_cause": diagnosis["diagnosed_root_cause"],
            "recommendation": diagnosis["remediation_recommendation"]
        }

    except Exception as e:
        logger.error(f"DLQ handler unexpected error: {e}", exc_info=True)
        return {"status": "ERROR", "error": str(e)}


if __name__ == "__main__":
    test_msg = '{"transaction_id": "", "amount": -50.0}'
    print(json.dumps(diagnose_failure(test_msg), indent=2))
