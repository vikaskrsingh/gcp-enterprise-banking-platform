#!/usr/bin/env python3
"""
Test 3.1: High-Volume Batch Generator (PySpark / Dataproc Stress Test)
Usage:
    python scripts/generate_high_volume_batch.py [--records <COUNT>] [--output-dir <DIR>]

Description:
    Generates a high-volume compressed batch file (.csv.gz) and its companion control file (.ctl)
    with accurate MD5 checksum and line counts to test Dataproc autoscaling and PySpark batch ETL.
"""

import os
import sys
import gzip
import hashlib
import random
import argparse
from datetime import datetime

DEFAULT_RECORDS = 100_000  # Default 100k records; can be set to 1,000,000+


def main():
    parser = argparse.ArgumentParser(description="Generate synthetic high-volume batch data.")
    parser.add_argument("--records", type=int, default=DEFAULT_RECORDS, help="Number of records to generate")
    parser.add_argument("--output-dir", default="sample_data/stress_test", help="Target output directory")
    args = parser.parse_args()

    os.makedirs(args.output_dir, exist_ok=True)
    timestamp_str = datetime.utcnow().strftime("%Y%m%d_%H%M%S")
    base_name = f"core_tx_stress_{timestamp_str}"
    gz_filename = os.path.join(args.output_dir, f"{base_name}.csv.gz")
    ctl_filename = os.path.join(args.output_dir, f"{base_name}.ctl")

    print("=" * 65)
    print(" GENERATING HIGH-VOLUME BATCH TEST DATA")
    print("=" * 65)
    print(f"Total Records: {args.records:,}")
    print(f"Output File:   {gz_filename}")

    header = b"transaction_id,account_id,customer_id,amount,currency,transaction_type,status,channel,transaction_timestamp\n"

    # Pre-calculated sample distributions
    channels = ["MOBILE", "ONLINE", "ATM", "POS", "WIRE"]
    types = ["TRANSFER", "PURCHASE", "ATM_WITHDRAWAL", "DEPOSIT", "FEE"]
    statuses = ["COMPLETED", "SETTLED"]

    md5_hasher = hashlib.md5()

    with gzip.open(gz_filename, "wb", compresslevel=6) as gz_out:
        gz_out.write(header)

        for i in range(1, args.records + 1):
            tx_id = f"TX-STRESS-{timestamp_str}-{i:07d}"
            acc_id = f"ACC-{random.randint(1000, 9999)}"
            cust_id = f"CUST-{random.randint(100, 999)}"
            amt = round(random.uniform(5.0, 15000.0), 2)
            channel = random.choice(channels)
            ttype = random.choice(types)
            status = random.choice(statuses)
            ts = "2026-11-18 10:00:00"

            line = f"{tx_id},{acc_id},{cust_id},{amt},USD,{ttype},{status},{channel},{ts}\n".encode("utf-8")
            gz_out.write(line)

            if i % 250_000 == 0:
                print(f"  Processed {i:,} / {args.records:,} records...")

    # Compute actual MD5 of the generated compressed archive
    with open(gz_filename, "rb") as f_in:
        while chunk := f_in.read(1024 * 1024):
            md5_hasher.update(chunk)
    compressed_md5 = md5_hasher.hexdigest()

    file_size_mb = round(os.path.getsize(gz_filename) / (1024 * 1024), 2)

    # Write companion control file
    with open(ctl_filename, "w", encoding="utf-8") as ctl_out:
        ctl_out.write(f"FILE_NAME={os.path.basename(gz_filename)}\n")
        ctl_out.write(f"RECORD_COUNT={args.records}\n")
        ctl_out.write(f"COMPRESSED_MD5={compressed_md5}\n")
        ctl_out.write("SOURCE_SYSTEM=CORE_BANKING_MAINFRAME_EOD\n")
        ctl_out.write(f"TIMESTAMP={datetime.utcnow().isoformat()}Z\n")

    print("\n[SUCCESS] Batch generation complete!")
    print(f"Compressed Archive: {gz_filename} ({file_size_mb} MB)")
    print(f"Control File:       {ctl_filename}")
    print(f"MD5 Checksum:       {compressed_md5}")
    print("\nUpload command to test Eventarc & Dataproc:")
    print(f"  gcloud storage cp {gz_filename} {ctl_filename} gs://<PROJECT_ID>-landing-dev/")


if __name__ == "__main__":
    main()
