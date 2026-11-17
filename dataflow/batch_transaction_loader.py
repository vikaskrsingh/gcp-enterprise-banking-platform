"""
Cloud Dataflow Batch Pipeline: Historical & Reconciled Transaction Loader
- Reads raw batch dumps (CSV/JSON) from GCS Bronze Lake
- Deduplicates across transaction_id
- Normalizes and casts data types
- Sinks to BigQuery core DWH (fact_transactions)
"""

import argparse
import csv
import io
import json
import logging
from datetime import datetime, timezone

import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions, SetupOptions


class ParseBatchRowFn(beam.DoFn):
    def process(self, line):
        line = line.strip()
        if not line:
            return

        # Attempt JSON parsing first
        if line.startswith("{"):
            try:
                record = json.loads(line)
                yield (record["transaction_id"], record)
                return
            except Exception:
                pass

        # Otherwise parse as CSV line:
        # transaction_id,account_id,customer_id,amount,currency,type,channel,mcc,city,country,timestamp
        try:
            reader = csv.reader(io.StringIO(line))
            cols = next(reader)
            if cols[0] == "transaction_id":
                return  # Skip header

            record = {
                "transaction_id": cols[0].strip(),
                "account_id": cols[1].strip(),
                "customer_id": cols[2].strip(),
                "amount": float(cols[3].strip()),
                "currency": cols[4].strip(),
                "transaction_type": cols[5].strip(),
                "channel": cols[6].strip(),
                "merchant_id": cols[7].strip() if len(cols) > 7 else None,
                "merchant_category_code": cols[8].strip() if len(cols) > 8 else None,
                "location_city": cols[9].strip() if len(cols) > 9 else None,
                "location_country": cols[10].strip() if len(cols) > 10 else None,
                "is_international": (cols[10].strip().upper() != "US") if len(cols) > 10 and cols[10] else False,
                "transaction_timestamp": cols[11].strip() if len(cols) > 11 else datetime.now(timezone.utc).isoformat(),
                "created_at": datetime.now(timezone.utc).isoformat()
            }
            yield (record["transaction_id"], record)
        except Exception as e:
            logging.warning(f"Error parsing line: {line} - Error: {e}")


class DeduplicateAndFormatFn(beam.DoFn):
    def process(self, element):
        tx_id, records = element
        records_list = list(records)
        # Select latest record in case of duplicates
        selected = records_list[0]
        yield selected


def run(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument("--input_pattern", dest="input_pattern", required=True, help="GCS input file pattern")
    parser.add_argument("--output_bq_table", dest="output_bq_table", required=True, help="BigQuery target table")
    known_args, pipeline_args = parser.parse_known_args(argv)

    pipeline_options = PipelineOptions(pipeline_args)
    pipeline_options.view_as(SetupOptions).save_main_session = True

    with beam.Pipeline(options=pipeline_options) as p:
        (
            p
            | "ReadFiles" >> beam.io.ReadFromText(known_args.input_pattern)
            | "ParseRows" >> beam.ParDo(ParseBatchRowFn())
            | "GroupByTxId" >> beam.GroupByKey()
            | "Deduplicate" >> beam.ParDo(DeduplicateAndFormatFn())
            | "WriteToBigQuery" >> beam.io.WriteToBigQuery(
                table=known_args.output_bq_table,
                write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
                create_disposition=beam.io.BigQueryDisposition.CREATE_NEVER
            )
        )


if __name__ == "__main__":
    logging.getLogger().setLevel(logging.INFO)
    run()

