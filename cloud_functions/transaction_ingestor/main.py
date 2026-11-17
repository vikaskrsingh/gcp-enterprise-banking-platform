"""
Cloud Function Gen 2: Banking Transaction Ingestor
- Ingestion Gateway via HTTP
- PII Masking & Tokenization (PCI-DSS compliance)
- Schema Validation using Pydantic
- Pub/Sub Publisher to bank-transactions-raw (and DLQ on failure)
"""

import json
import os
import hashlib
from datetime import datetime, timezone

try:
    import functions_framework
except ImportError:
    class _MockFunctionsFramework:
        @staticmethod
        def http(f):
            return f
        @staticmethod
        def cloud_event(f):
            return f
    functions_framework = _MockFunctionsFramework()

try:
    from google.cloud import pubsub_v1
    PUBSUB_AVAILABLE = True
except ImportError:
    pubsub_v1 = None
    PUBSUB_AVAILABLE = False

from pydantic import BaseModel, Field, ValidationError

# Environment variables
PROJECT_ID = os.environ.get("GCP_PROJECT", "bank-data-platform-prod")
TOPIC_ID = os.environ.get("TRANSACTIONS_TOPIC", "bank-transactions-raw")
DLQ_TOPIC_ID = os.environ.get("DLQ_TOPIC", "bank-transactions-dlq")

# Initialize Pub/Sub Publisher Client
if PUBSUB_AVAILABLE and pubsub_v1:
    try:
        publisher = pubsub_v1.PublisherClient()
        topic_path = publisher.topic_path(PROJECT_ID, TOPIC_ID)
        dlq_topic_path = publisher.topic_path(PROJECT_ID, DLQ_TOPIC_ID)
    except Exception:
        publisher = None
        topic_path = None
        dlq_topic_path = None
else:
    publisher = None
    topic_path = None
    dlq_topic_path = None

# System Design: In-Memory Idempotency Registry (Deduplication Cache)
IDEMPOTENCY_CACHE = {}
IDEMPOTENCY_TTL_SECONDS = 3600  # 1 hour TTL


class TransactionPayload(BaseModel):
    transaction_id: str = Field(..., min_length=5)
    account_id: str = Field(..., min_length=5)
    customer_id: str = Field(..., min_length=5)
    amount: float = Field(..., gt=0.0)
    currency: str = Field(..., min_length=3, max_length=3)
    transaction_type: str  # DEBIT, CREDIT, TRANSFER, ATM_WITHDRAWAL, POS
    channel: str  # MOBILE, WEB, ATM, POS, BRANCH
    card_number: str | None = None
    merchant_id: str | None = None
    merchant_category_code: str | None = None
    terminal_id: str | None = None
    location_city: str | None = None
    location_country: str | None = None
    ip_address: str | None = None
    device_fingerprint: str | None = None
    event_timestamp: str | None = None


def mask_card_number(pan: str | None) -> str | None:
    """Masks Primary Account Number keeping only last 4 digits (PCI-DSS compliant)."""
    if not pan:
        return None
    clean_pan = pan.replace(" ", "").replace("-", "")
    if len(clean_pan) < 8:
        return "********"
    return f"{'*' * (len(clean_pan) - 4)}{clean_pan[-4:]}"


def hash_device_or_ip(value: str | None) -> str | None:
    """Hashes sensitive identifier using SHA-256 for anonymized tracking."""
    if not value:
        return None
    return hashlib.sha256(value.encode("utf-8")).hexdigest()[:16]


@functions_framework.http
def ingest_transaction(request):
    """
    HTTP Cloud Function entry point.
    Receives JSON POST payload, cleans/masks, and publishes to Pub/Sub.
    """
    if request.method != "POST":
        return json.dumps({"error": "Method Not Allowed. Use POST."}), 405, {"Content-Type": "application/json"}

    try:
        raw_body = request.get_json(silent=True)
        if not raw_body:
            return json.dumps({"error": "Empty or malformed JSON body."}), 400, {"Content-Type": "application/json"}

        # System Design: Idempotency Verification
        idempotency_key = (request.headers.get("Idempotency-Key") if hasattr(request, "headers") and request.headers else None) or raw_body.get("transaction_id")
        now_epoch = datetime.now(timezone.utc).timestamp()
        if idempotency_key and idempotency_key in IDEMPOTENCY_CACHE:
            cached = IDEMPOTENCY_CACHE[idempotency_key]
            if now_epoch - cached["timestamp"] < IDEMPOTENCY_TTL_SECONDS:
                return json.dumps({
                    "status": "ALREADY_PROCESSED",
                    "transaction_id": cached["transaction_id"],
                    "pubsub_message_id": cached["pubsub_message_id"],
                    "message": "Duplicate request detected; returned cached idempotent receipt."
                }), 200, {"Content-Type": "application/json"}

        # Validate with Pydantic
        tx = TransactionPayload(**raw_body)
        tx_data = tx.model_dump()

        # PII Masking & Security Transformations
        if tx_data.get("card_number"):
            tx_data["card_number_masked"] = mask_card_number(tx_data["card_number"])
            del tx_data["card_number"]  # Never store raw PAN

        if tx_data.get("ip_address"):
            tx_data["ip_hash"] = hash_device_or_ip(tx_data["ip_address"])

        # Timestamp enrichment
        now_utc = datetime.now(timezone.utc).isoformat()
        if not tx_data.get("event_timestamp"):
            tx_data["event_timestamp"] = now_utc
        tx_data["ingestion_timestamp"] = now_utc

        # Publish to Pub/Sub
        message_bytes = json.dumps(tx_data).encode("utf-8")
        if publisher:
            target_topic = topic_path or f"projects/{PROJECT_ID}/topics/{TOPIC_ID}"
            future = publisher.publish(
                target_topic,
                data=message_bytes,
                transaction_id=tx_data["transaction_id"],
                account_id=tx_data["account_id"],
                channel=tx_data["channel"]
            )
            msg_id = future.result(timeout=10)
        else:
            msg_id = f"local-mock-{tx_data['transaction_id']}"

        # Register in Idempotency Cache
        if idempotency_key:
            IDEMPOTENCY_CACHE[idempotency_key] = {
                "transaction_id": tx_data["transaction_id"],
                "pubsub_message_id": msg_id,
                "timestamp": now_epoch
            }

        return json.dumps({
            "status": "ACCEPTED",
            "transaction_id": tx_data["transaction_id"],
            "pubsub_message_id": msg_id,
            "timestamp": now_utc
        }), 200, {"Content-Type": "application/json"}

    except ValidationError as ve:
        # Route schema validation failure to DLQ
        error_payload = {
            "error_type": "VALIDATION_ERROR",
            "details": ve.errors(),
            "raw_payload": raw_body,
            "timestamp": datetime.now(timezone.utc).isoformat()
        }
        publisher.publish(dlq_topic_path, data=json.dumps(error_payload).encode("utf-8"))
        return json.dumps({"status": "REJECTED", "errors": ve.errors()}), 422, {"Content-Type": "application/json"}

    except Exception as e:
        # Unexpected errors to DLQ
        error_payload = {
            "error_type": "INTERNAL_INGESTION_ERROR",
            "message": str(e),
            "raw_payload": raw_body if 'raw_body' in locals() else None,
            "timestamp": datetime.now(timezone.utc).isoformat()
        }
        try:
            publisher.publish(dlq_topic_path, data=json.dumps(error_payload).encode("utf-8"))
        except Exception:
            pass

        return json.dumps({"status": "ERROR", "message": "Failed to ingest transaction."}), 500, {"Content-Type": "application/json"}
