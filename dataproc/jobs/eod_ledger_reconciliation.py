"""
Cloud Dataproc PySpark Job: End-of-Day (EoD) Balance & Ledger Reconciliation
- Reconciles raw transaction logs against Core Banking General Ledger dumps
- Detects discrepancies: missing records, amount mismatches, unposted transactions
- Computes daily account balance rollups
- Sinks reconciled Gold Parquet datasets to GCS and BigQuery
"""

import sys
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType


def main():
    if len(sys.argv) < 5:
        print("Usage: eod_ledger_reconciliation.py <transactions_path> <ledger_path> <gold_output_path> <bq_table>")
        sys.exit(1)

    transactions_path = sys.argv[1]
    ledger_path = sys.argv[2]
    gold_output_path = sys.argv[3]
    bq_table = sys.argv[4]

    spark = SparkSession.builder \
        .appName("Banking-EoD-Ledger-Reconciliation") \
        .config("spark.sql.session.timeZone", "UTC") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .config("spark.sql.adaptive.skewJoin.enabled", "true") \
        .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    print(f"Reading transactions from: {transactions_path}")
    print(f"Reading ledger from: {ledger_path}")

    # 1. Load Processed Transactions
    df_tx = spark.read.option("header", "true").parquet(transactions_path)

    # 2. Load Core Banking Ledger dump
    df_ledger = spark.read.option("header", "true").csv(ledger_path)

    # Clean & Cast Data Types
    df_tx = df_tx.withColumn("amount", F.col("amount").cast(DoubleType()))
    df_ledger = df_ledger \
        .withColumn("ledger_amount", F.col("amount").cast(DoubleType())) \
        .withColumnRenamed("transaction_id", "ledger_tx_id")

    # 3. System Design: Scalable Two-Phase Key Salting (Mitigates Data Skew on Hot Merchant/Payroll Accounts)
    NUM_SALTS = 8
    salted_tx = df_tx.withColumn(
        "salted_key",
        F.concat(F.col("account_id"), F.lit("_salt_"), F.floor(F.rand() * F.lit(NUM_SALTS)))
    )

    # Phase 1: Distributed Partial Aggregation on Salted Partition Key
    partial_summary = salted_tx.groupBy("salted_key").agg(
        F.count("transaction_id").alias("part_tx_count"),
        F.sum(F.when(F.col("transaction_type") == "CREDIT", F.col("amount")).otherwise(0.0)).alias("part_credits"),
        F.sum(F.when(F.col("transaction_type") == "DEBIT", F.col("amount")).otherwise(0.0)).alias("part_debits"),
        F.sum(
            F.when(F.col("transaction_type") == "CREDIT", F.col("amount"))
            .otherwise(-F.col("amount"))
        ).alias("part_net_change")
    ).withColumn("account_id", F.split(F.col("salted_key"), "_salt_").getItem(0))

    # Phase 2: Global Rollup on Clean account_id
    tx_summary = partial_summary.groupBy("account_id").agg(
        F.sum("part_tx_count").cast("long").alias("tx_count"),
        F.round(F.sum("part_credits"), 2).alias("total_credits"),
        F.round(F.sum("part_debits"), 2).alias("total_debits"),
        F.round(F.sum("part_net_change"), 2).alias("net_tx_change")
    )

    # 4. Join with Ledger Balances
    reconciliation_df = tx_summary.join(
        df_ledger,
        on="account_id",
        how="full_outer"
    ).select(
        F.coalesce(tx_summary["account_id"], df_ledger["account_id"]).alias("account_id"),
        F.coalesce(F.col("tx_count"), F.lit(0)).alias("tx_count"),
        F.coalesce(F.col("total_credits"), F.lit(0.0)).alias("total_credits"),
        F.coalesce(F.col("total_debits"), F.lit(0.0)).alias("total_debits"),
        F.coalesce(F.col("net_tx_change"), F.lit(0.0)).alias("net_tx_change"),
        F.col("opening_balance").cast(DoubleType()),
        F.col("closing_balance").cast(DoubleType()),
        F.current_timestamp().alias("reconciliation_timestamp")
    )

    # 5. Compute Discrepancies
    # Expected closing balance = opening_balance + net_tx_change
    reconciliation_df = reconciliation_df.withColumn(
        "expected_closing_balance",
        F.col("opening_balance") + F.col("net_tx_change")
    ).withColumn(
        "discrepancy_amount",
        F.round(F.abs(F.col("closing_balance") - F.col("expected_closing_balance")), 2)
    ).withColumn(
        "reconciliation_status",
        F.when(F.col("discrepancy_amount") < 0.01, F.lit("RECONCILED"))
        .when(F.col("opening_balance").isNull(), F.lit("MISSING_LEDGER_RECORD"))
        .when(F.col("tx_count") == 0, F.lit("NO_TRANSACTIONS_RECORDED"))
        .otherwise(F.lit("BALANCE_MISMATCH"))
    )

    reconciliation_df.cache()

    total_records = reconciliation_df.count()
    discrepant_records = reconciliation_df.filter(F.col("reconciliation_status") != "RECONCILED").count()
    print(f"Reconciliation Complete. Total Accounts: {total_records}, Discrepancies: {discrepant_records}")

    # 6. Write Gold Dataset to GCS as Parquet
    print(f"Writing Gold Reconciled dataset to: {gold_output_path}")
    reconciliation_df.write \
        .mode("overwrite") \
        .parquet(gold_output_path)

    # 7. Write to BigQuery Marts Table
    print(f"Writing to BigQuery table: {bq_table}")
    reconciliation_df.write \
        .format("bigquery") \
        .option("table", bq_table) \
        .option("temporaryGcsBucket", gold_output_path.split("/")[2] if gold_output_path.startswith("gs://") else "") \
        .mode("append") \
        .save()

    spark.stop()


if __name__ == "__main__":
    main()

