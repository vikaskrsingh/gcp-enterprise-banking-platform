"""
Cloud Dataflow Pipeline: Change Data Capture (CDC) Stream Processor
- Ingests row-level change logs from Cloud SQL via Datastream / Pub/Sub
- Processes CDC operations: INSERT, UPDATE, DELETE
- Routes table events (accounts vs customers)
- Direct streaming sink to BigQuery CDC Staging Tables (bank_raw.cdc_*_staging)
"""

import argparse
import json
import logging
from datetime import datetime, timezone

try:
    import apache_beam as beam
    from apache_beam import DoFn
    from apache_beam.options.pipeline_options import PipelineOptions, SetupOptions, StandardOptions
    BEAM_AVAILABLE = True
except ImportError:
    BEAM_AVAILABLE = False
    class DoFn:
        pass
    class _PVal:
        class TaggedOutput:
            def __init__(self, tag, val):
                self.tag = tag
                self.value = val
    class _BShim:
        pvalue = _PVal
    beam = _BShim()


class RouteCDCEventsFn(DoFn):
    TAG_ACCOUNTS = "accounts_cdc"
    TAG_CUSTOMERS = "customers_cdc"
    TAG_DLQ = "dlq_cdc"

    def process(self, element):
        try:
            # element is Pub/Sub message payload
            if isinstance(element, bytes):
                payload = json.loads(element.decode("utf-8"))
            elif isinstance(element, str):
                payload = json.loads(element)
            else:
                payload = element

            table = payload.get("source_table", "").lower()
            operation = payload.get("operation", "INSERT").upper()
            row_data = payload.get("after") or payload.get("payload") or payload

            now_iso = datetime.now(timezone.utc).isoformat()

            if "account" in table:
                record = {
                    "account_id": str(row_data["account_id"]),
                    "customer_id": str(row_data["customer_id"]),
                    "account_type": row_data.get("account_type", "CHECKING"),
                    "account_status": row_data.get("account_status", "ACTIVE"),
                    "current_balance": float(row_data.get("current_balance", 0.0)),
                    "currency": row_data.get("currency", "USD"),
                    "branch_code": row_data.get("branch_code"),
                    "cdc_operation": operation,
                    "cdc_timestamp": payload.get("timestamp") or now_iso
                }
                yield beam.pvalue.TaggedOutput(self.TAG_ACCOUNTS, record)

            elif "customer" in table:
                record = {
                    "customer_id": str(row_data["customer_id"]),
                    "kyc_status": row_data.get("kyc_status", "VERIFIED"),
                    "customer_segment": row_data.get("customer_segment", "RETAIL"),
                    "country_of_residence": row_data.get("country_of_residence", "US"),
                    "risk_tier": row_data.get("risk_tier", "LOW"),
                    "pep_flag": bool(row_data.get("pep_flag", False)),
                    "cdc_operation": operation,
                    "cdc_timestamp": payload.get("timestamp") or now_iso
                }
                yield beam.pvalue.TaggedOutput(self.TAG_CUSTOMERS, record)
            else:
                yield beam.pvalue.TaggedOutput(self.TAG_DLQ, {"raw": payload, "reason": "Unknown CDC table"})

        except Exception as e:
            yield beam.pvalue.TaggedOutput(self.TAG_DLQ, {"raw": str(element), "error": str(e)})


def run(argv=None):
    if not BEAM_AVAILABLE:
        print("Apache Beam not installed locally. Run inside GCP Dataflow runner.")
        return

    parser = argparse.ArgumentParser()
    parser.add_argument("--input_subscription", required=True, help="Pub/Sub CDC Subscription")
    parser.add_argument("--output_bq_accounts_staging", required=True, help="BigQuery accounts staging table")
    parser.add_argument("--output_bq_customers_staging", required=True, help="BigQuery customers staging table")
    known_args, pipeline_args = parser.parse_known_args(argv)

    pipeline_options = PipelineOptions(pipeline_args)
    pipeline_options.view_as(SetupOptions).save_main_session = True
    pipeline_options.view_as(StandardOptions).streaming = True

    with beam.Pipeline(options=pipeline_options) as p:
        routed = (
            p
            | "ReadCDCFromPubSub" >> beam.io.ReadFromPubSub(subscription=known_args.input_subscription)
            | "RouteCDCEvents" >> beam.ParDo(RouteCDCEventsFn()).with_outputs(
                RouteCDCEventsFn.TAG_ACCOUNTS,
                RouteCDCEventsFn.TAG_CUSTOMERS,
                RouteCDCEventsFn.TAG_DLQ
            )
        )

        # Sink to BigQuery Accounts Staging
        routed[RouteCDCEventsFn.TAG_ACCOUNTS] | "WriteAccountsStaging" >> beam.io.WriteToBigQuery(
            table=known_args.output_bq_accounts_staging,
            write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
            create_disposition=beam.io.BigQueryDisposition.CREATE_NEVER
        )

        # Sink to BigQuery Customers Staging
        routed[RouteCDCEventsFn.TAG_CUSTOMERS] | "WriteCustomersStaging" >> beam.io.WriteToBigQuery(
            table=known_args.output_bq_customers_staging,
            write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
            create_disposition=beam.io.BigQueryDisposition.CREATE_NEVER
        )


if __name__ == "__main__":
    logging.getLogger().setLevel(logging.INFO)
    run()

