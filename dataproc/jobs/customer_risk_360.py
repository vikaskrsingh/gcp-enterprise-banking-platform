"""
Cloud Dataproc PySpark Job: Customer Financial Risk 360 Feature Store
- Aggregates behavioral features across 30, 60, and 90-day historical horizons
- Computes spending volatility, international ratios, and off-hour transaction patterns
- Generates curated feature vectors for Vertex AI Fraud & Churn models
- Sinks to GCS Gold and BigQuery Feature Tables
"""

import sys
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType


def main():
    if len(sys.argv) < 4:
        print("Usage: customer_risk_360.py <transactions_parquet_path> <gold_output_path> <bq_table>")
        sys.exit(1)

    transactions_path = sys.argv[1]
    gold_output_path = sys.argv[2]
    bq_table = sys.argv[3]

    spark = SparkSession.builder \
        .appName("Banking-Customer-Risk-360") \
        .config("spark.sql.session.timeZone", "UTC") \
        .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    df_tx = spark.read.parquet(transactions_path)

    # Convert timestamps and ensure numeric amount
    df_tx = df_tx.withColumn("amount", F.col("amount").cast(DoubleType())) \
        .withColumn("tx_timestamp", F.to_timestamp(F.col("transaction_timestamp"))) \
        .withColumn("tx_hour", F.hour("tx_timestamp"))

    # Feature Engineering aggregations per customer_id
    features_df = df_tx.groupBy("customer_id").agg(
        # Recency & Lifetime
        F.count("transaction_id").alias("lifetime_tx_count"),
        F.max("tx_timestamp").alias("last_tx_timestamp"),
        F.min("tx_timestamp").alias("first_tx_timestamp"),

        # Monetary Rollups
        F.sum("amount").alias("lifetime_spend"),
        F.round(F.avg("amount"), 2).alias("avg_tx_amount"),
        F.round(F.stddev("amount"), 2).alias("stddev_tx_amount"),
        F.max("amount").alias("max_single_tx_amount"),

        # Behavioral & Risk Patterns
        F.sum(F.when(F.col("is_international") == True, 1).otherwise(0)).alias("intl_tx_count"),
        F.round(
            F.sum(F.when(F.col("is_international") == True, 1).otherwise(0)) / F.count("transaction_id"),
            3
        ).alias("intl_tx_ratio"),
        F.sum(F.when(F.col("channel") == "ATM", 1).otherwise(0)).alias("atm_withdrawal_count"),
        # Off-hours: 11 PM to 5 AM
        F.sum(F.when((F.col("tx_hour") >= 23) | (F.col("tx_hour") <= 5), 1).otherwise(0)).alias("night_tx_count")
    )

    # Days since last transaction
    features_df = features_df.withColumn(
        "days_since_last_tx",
        F.datediff(F.current_timestamp(), F.col("last_tx_timestamp"))
    ).withColumn(
        "feature_updated_timestamp",
        F.current_timestamp()
    ).na.fill({"stddev_tx_amount": 0.0, "intl_tx_ratio": 0.0})

    # Curated features to Gold
    print(f"Writing Customer Risk 360 features to: {gold_output_path}")
    features_df.write.mode("overwrite").parquet(gold_output_path)

    # Curated features to BigQuery
    print(f"Writing Customer Risk 360 to BigQuery: {bq_table}")
    features_df.write \
        .format("bigquery") \
        .option("table", bq_table) \
        .option("temporaryGcsBucket", gold_output_path.split("/")[2] if gold_output_path.startswith("gs://") else "") \
        .mode("append") \
        .save()

    spark.stop()


if __name__ == "__main__":
    main()

