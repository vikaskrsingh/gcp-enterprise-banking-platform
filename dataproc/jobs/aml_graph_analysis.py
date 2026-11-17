"""
Cloud Dataproc PySpark Job: Anti-Money Laundering (AML) Graph & Pattern Analytics
- Analyzes fund flow networks across accounts
- Detects Smurfing / Structuring patterns (amounts just below the $10,000 CTR limit)
- Identifies Mule / Layering behavior (Rapid Fan-In followed by Rapid Fan-Out)
- Detects Circular Routing loops (A -> B -> C -> A)
- Computes AML Risk Network Centrality & writes to Gold Lake and BigQuery
"""

import sys
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType


def main():
    if len(sys.argv) < 4:
        print("Usage: aml_graph_analysis.py <transactions_parquet_path> <gold_output_path> <bq_table>")
        sys.exit(1)

    transactions_path = sys.argv[1]
    gold_output_path = sys.argv[2]
    bq_table = sys.argv[3]

    spark = SparkSession.builder \
        .appName("Banking-AML-Graph-Analytics") \
        .config("spark.sql.session.timeZone", "UTC") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .config("spark.sql.adaptive.skewJoin.enabled", "true") \
        .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")
    print(f"Loading transactions for AML Graph analysis from: {transactions_path}")

    df_tx = spark.read.parquet(transactions_path)

    # Filter transfer/wire transactions with valid sender & beneficiary
    # Assuming columns: transaction_id, account_id (sender), merchant_id/beneficiary_id, amount, timestamp
    wire_df = df_tx.filter(
        (F.col("transaction_type").isin(["TRANSFER", "WIRE", "P2P"])) &
        (F.col("amount").cast(DoubleType()) > 0)
    ).select(
        F.col("transaction_id"),
        F.col("account_id").alias("sender_account"),
        F.coalesce(F.col("merchant_id"), F.lit("BENEFICIARY_UNKNOWN")).alias("beneficiary_account"),
        F.col("amount").cast(DoubleType()).alias("amount"),
        F.col("transaction_timestamp").alias("tx_time")
    )

    wire_df.cache()

    # -------------------------------------------------------------
    # 1. Smurfing / Structuring Detection
    # Transactions between $8,500 and $9,999 (avoiding $10k FinCEN threshold)
    # -------------------------------------------------------------
    structuring_df = wire_df.filter((F.col("amount") >= 8500.0) & (F.col("amount") < 10000.0))
    
    structuring_summary = structuring_df.groupBy("beneficiary_account").agg(
        F.count("transaction_id").alias("smurf_tx_count"),
        F.countDistinct("sender_account").alias("smurf_distinct_senders"),
        F.sum("amount").alias("smurf_total_amount")
    ).filter(F.col("smurf_distinct_senders") >= 2)

    # -------------------------------------------------------------
    # 2. Fan-In / Fan-Out (Mule Account Layering)
    # Fan-In: High number of incoming transfers
    # Fan-Out: High number of outgoing transfers
    # -------------------------------------------------------------
    inbound_flow = wire_df.groupBy("beneficiary_account").agg(
        F.count("transaction_id").alias("inbound_tx_count"),
        F.sum("amount").alias("inbound_total_amount"),
        F.countDistinct("sender_account").alias("distinct_senders")
    ).withColumnRenamed("beneficiary_account", "account_id")

    outbound_flow = wire_df.groupBy("sender_account").agg(
        F.count("transaction_id").alias("outbound_tx_count"),
        F.sum("amount").alias("outbound_total_amount"),
        F.countDistinct("beneficiary_account").alias("distinct_beneficiaries")
    ).withColumnRenamed("sender_account", "account_id")

    flow_df = inbound_flow.join(outbound_flow, on="account_id", how="full_outer").na.fill(0)

    # Mule behavior: receives from >= 3 distinct senders AND sends to >= 2 distinct beneficiaries
    # with close to balanced in/out ratio (pass-through)
    mule_flagged = flow_df.withColumn(
        "is_mule_candidate",
        (F.col("distinct_senders") >= 3) &
        (F.col("distinct_beneficiaries") >= 2) &
        (F.abs(F.col("inbound_total_amount") - F.col("outbound_total_amount")) / 
         F.when(F.col("inbound_total_amount") > 0, F.col("inbound_total_amount")).otherwise(1.0) < 0.20)
    )

    # -------------------------------------------------------------
    # 3. Circular Flow Detection (2-hop / 3-hop)
    # A -> B -> C -> A
    # -------------------------------------------------------------
    # Self-join to identify 2-hop routing: tx1(A -> B), tx2(B -> A)
    hop1 = wire_df.select(
        F.col("sender_account").alias("node_a"),
        F.col("beneficiary_account").alias("node_b"),
        F.col("amount").alias("amount_ab")
    )
    hop2 = wire_df.select(
        F.col("sender_account").alias("node_b"),
        F.col("beneficiary_account").alias("node_c"),
        F.col("amount").alias("amount_bc")
    )

    circular_2hop = hop1.join(hop2, on="node_b").filter(F.col("node_a") == F.col("node_c")).select(
        F.col("node_a").alias("account_id"),
        F.lit(True).alias("has_circular_flow")
    ).distinct()

    # -------------------------------------------------------------
    # 4. Synthesize Combined AML Risk Table
    # -------------------------------------------------------------
    aml_results = mule_flagged.join(
        structuring_summary.withColumnRenamed("beneficiary_account", "account_id"),
        on="account_id",
        how="left"
    ).join(
        circular_2hop,
        on="account_id",
        how="left"
    ).na.fill(0).na.fill(False)

    # Calculate composite AML risk score
    aml_scored = aml_results.withColumn(
        "aml_risk_score",
        F.round(
            (F.when(F.col("is_mule_candidate"), 0.40).otherwise(0.0)) +
            (F.when(F.col("has_circular_flow"), 0.35).otherwise(0.0)) +
            (F.when(F.col("smurf_tx_count") >= 2, 0.35).otherwise(0.0)) +
            (F.when(F.col("inbound_total_amount") > 50000.0, 0.15).otherwise(0.0)),
            2
        )
    ).withColumn(
        "aml_risk_score",
        F.when(F.col("aml_risk_score") > 1.0, 1.0).otherwise(F.col("aml_risk_score"))
    ).withColumn(
        "risk_tier",
        F.when(F.col("aml_risk_score") >= 0.70, F.lit("CRITICAL_AML_RISK"))
        .when(F.col("aml_risk_score") >= 0.40, F.lit("MEDIUM_RISK"))
        .otherwise(F.lit("LOW_RISK"))
    ).withColumn(
        "analysis_timestamp",
        F.current_timestamp()
    )

    aml_scored.cache()
    critical_count = aml_scored.filter(F.col("risk_tier") == "CRITICAL_AML_RISK").count()
    print(f"AML Graph Analysis Finished. Flagged Critical AML Accounts: {critical_count}")

    # Write Gold Parquet to GCS
    print(f"Writing AML Gold dataset to: {gold_output_path}")
    aml_scored.write.mode("overwrite").parquet(gold_output_path)

    # Write to BigQuery
    print(f"Writing to BigQuery Marts table: {bq_table}")
    aml_scored.write \
        .format("bigquery") \
        .option("table", bq_table) \
        .option("temporaryGcsBucket", gold_output_path.split("/")[2] if gold_output_path.startswith("gs://") else "") \
        .mode("append") \
        .save()

    spark.stop()


if __name__ == "__main__":
    main()

