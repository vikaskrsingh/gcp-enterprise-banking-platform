---
name: lakehouse-performance-tuning
description: >-
  Use this skill whenever optimizing pipeline performance, addressing data skew,
  tuning Apache Beam streaming windows, eliminating PySpark shuffle bottlenecks, or speeding up BigQuery joins.
---

# Enterprise Lakehouse Performance Tuning & Optimization Guide

This skill provides concrete tuning patterns, anti-skew techniques, and distributed compute configurations to eliminate latency bottlenecks and shuffle spills across BigQuery, Dataflow, and Dataproc.

## 1. Apache Beam & Cloud Dataflow Tuning

### A. Preventing Stateful Streaming Memory Leaks
- **Anti-Pattern**: Accumulating transaction IDs in an unbounded Python `set()` or dictionary inside worker memory. Causes Out-Of-Memory (OOM) crashes after 12–24 hours.
- **Best Practice**: Use Apache Beam managed `ValueStateSpec` paired with an event-time watermark `TimerSpec`:
  ```python
  # Set state expiration timer to 3 hours past watermark to auto-clean state
  timer.set(event_ts + Duration(seconds=10800))
  ```

### B. Hot-Key Mitigation & Stream Splitting
- If an account experiences burst traffic (> 100 TPS), applying `GroupByKey` causes a single worker to bottleneck.
- **Solution**: Apply local pre-aggregation via `Combine.PerKey()` or add a synthetic random salt to the key (`account_id + "_" + random(0, 5)`) before grouping.

---

## 2. Apache Spark & Cloud Dataproc Performance

### A. Eliminating Hotspot Skew via Key Salting
When joining `fact_transactions` with `dim_merchants`, high-volume merchants (e.g. Amazon, Walmart with 2M+ transactions) overload a single executor task partition.

**The Salting Pattern**:
```python
import pyspark.sql.functions as F

# 1. Salt the skewed transaction table with a random integer [0, 9]
df_tx_salted = df_transactions.withColumn("salt", F.concat(F.col("merchant_id"), F.lit("_"), F.floor(F.rand() * 10)))

# 2. Replicate the merchant dimension across all 10 salt buckets
df_merchants_exploded = df_merchants.withColumn("salt_array", F.array([F.lit(i) for i in range(10)])) \
                                    .withColumn("salt_idx", F.explode("salt_array")) \
                                    .withColumn("salt", F.concat(F.col("merchant_id"), F.lit("_"), F.col("salt_idx")))

# 3. Join on the salted key -> Distributes hot keys across 10 distinct worker executors!
df_joined = df_tx_salted.join(df_merchants_exploded, on="salt", how="inner")
```

### B. Broadcast Joins for Dimensions
- When joining fact tables with dimensions $< 100\text{ MB}$ (`dim_accounts`, `dim_merchants`), always force a broadcast join:
  ```python
  df_joined = df_transactions.join(F.broadcast(df_merchants), on="merchant_id", how="left")
  ```
- **Outcome**: Completely eliminates network shuffle partitions across the cluster.

---

## 3. BigQuery Storage & SQL Query Optimization

### A. Clustering Before Partitioning
- Place high-cardinality search filters first in the clustering definition:
  `CLUSTER BY customer_id, account_id`
- This ensures BigQuery skips non-matching 1GB Capacitor storage blocks.

### B. Deterministic Deduplication via Window Function
When deduplicating streaming data in BigQuery staging tables, use the standard analytical rank pattern:
```sql
CREATE OR REPLACE TABLE `bank_dwh.fact_transactions_deduped` AS
SELECT * EXCEPT(row_num)
FROM (
  SELECT *,
         ROW_NUMBER() OVER (
           PARTITION BY transaction_id 
           ORDER BY transaction_timestamp DESC, ingestion_timestamp DESC
         ) AS row_num
  FROM `bank_raw.streaming_transactions`
  WHERE DATE(transaction_timestamp) = CURRENT_DATE()
)
WHERE row_num = 1;
```

### C. Partition Overwrite vs. Expensive MERGE
- For daily EOD batch updates, avoid running heavy `MERGE INTO` across 100M rows.
- Instead, use dynamic partition overwrite:
  ```sql
  -- Overwrite only the target date partition atomically:
  INSERT OVERWRITE `bank_dwh.fact_transactions`
  PARTITION (transaction_date = '2026-11-28')
  SELECT * FROM `bank_raw.eod_batch_staged`;
  ```
- **Outcome**: 10x faster execution and 90% lower slot consumption.

## References
- System Design & Scalability: [system_design_and_scalability.md](../../docs/system_design_and_scalability.md)
- Performance Bottleneck Guide: [04_DATA_ENGINEER_INTERVIEW_QUESTIONS.md](../../docs/04_DATA_ENGINEER_INTERVIEW_QUESTIONS.md#20-end-to-end-performance-bottlenecks--optimization-engineering)
