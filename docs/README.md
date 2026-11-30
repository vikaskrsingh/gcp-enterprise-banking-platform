# Enterprise Banking Data Platform on GCP - Documentation Index

Welcome to the definitive technical documentation suite for the Enterprise Banking Data Platform on Google Cloud Platform (GCP).

All redundant files have been consolidated into **13 comprehensive, sequentially organized master documents**:

---

## 📚 Complete Document Catalog

| # | Master Document | File Path | Primary Audience | Scope & Content |
|---|---|---|---|---|
| **01** | **Project Overview** | [`docs/01_PROJECT_OVERVIEW.md`](file:///c:/Users/vikas/gcp-project/docs/01_PROJECT_OVERVIEW.md) | All / Architects | Executive summary, business goals, NFRs, technology matrix, ingestion vectors, and complete repository layout. |
| **02** | **Deployment Guide** | [`docs/02_DEPLOYMENT_GUIDE.md`](file:///c:/Users/vikas/gcp-project/docs/02_DEPLOYMENT_GUIDE.md) | DevOps / SRE | Micro-level commands for Terraform, Cloud Functions Gen 2, BigQuery SQL migration, Datastream CDC, and Cloud Workflows. |
| **03** | **Troubleshooting & Fixes** | [`docs/03_TROUBLESHOOTING_AND_FIXES.md`](file:///c:/Users/vikas/gcp-project/docs/03_TROUBLESHOOTING_AND_FIXES.md) | Engineers / Ops | Deep post-mortem of all 21 real-world technical issues encountered, root causes, exact code fixes, and prevention lessons. |
| **04** | **Interview Master Guide (All Levels)** | [`docs/04_DATA_ENGINEER_INTERVIEW_QUESTIONS.md`](file:///c:/Users/vikas/gcp-project/docs/04_DATA_ENGINEER_INTERVIEW_QUESTIONS.md) | All Levels / Senior / Staff / Principal | Exhaustive 23-domain guide with two-tier explanations (Plain-English everyday analogies for beginners + Deep Technical Answers) covering BigQuery Capacitor, Iceberg/BigLake vs BQ, Dataplex cataloging, 5-day streaming recovery, CDC WAL failovers, Beam stateful deduplication, Spark delta loading, FinOps TCO, DR, and Autonomous Agentic AI. |
| **05** | **Resource Cleanup** | [`docs/05_RESOURCE_CLEANUP.md`](file:///c:/Users/vikas/gcp-project/docs/05_RESOURCE_CLEANUP.md) | Platform Ops | Safe tear-down dependency sequence and commands to eliminate cloud billing. |
| **06** | **Production Runbook** | [`docs/06_PRODUCTION_RUNBOOK.md`](file:///c:/Users/vikas/gcp-project/docs/06_PRODUCTION_RUNBOOK.md) | On-Call / Operations | Daily health check SOPs, P0/P1/P2 incident management workflows, monitoring alert thresholds, and recovery playbooks. |
| **07** | **Advanced Testing Guide** | [`docs/07_ADVANCED_TESTING_GUIDE.md`](file:///c:/Users/vikas/gcp-project/docs/07_ADVANCED_TESTING_GUIDE.md) | QA / Test Engineers | Step-by-step methodologies to test incremental loads, late-arriving records (36h past), high-volume batch stress, and DLQ chaos. |
| **08** | **Application Flow & Scheduling** | [`docs/08_APPLICATION_FLOW_AND_SCHEDULING.md`](file:///c:/Users/vikas/gcp-project/docs/08_APPLICATION_FLOW_AND_SCHEDULING.md) | Architects / Operations | Second-by-second transaction walkthrough with concrete \$150 grocery purchase example, **Incremental Loads**, and **Vertex AI**. |
| **09** | **Master Technical Blueprint** | [`docs/09_MASTER_TECHNICAL_BLUEPRINT.md`](file:///c:/Users/vikas/gcp-project/docs/09_MASTER_TECHNICAL_BLUEPRINT.md) | Lead Engineers / Architects | Micro-level schemas, data contracts, Cloud Monitoring alert thresholds, Pub/Sub configurations, and Secret Manager security. |
| **10** | **Data Model & Architecture** | [`docs/10_DATA_MODEL_AND_SCHEMA_ARCHITECTURE.md`](file:///c:/Users/vikas/gcp-project/docs/10_DATA_MODEL_AND_SCHEMA_ARCHITECTURE.md) | Data Modelers / Architects | Enterprise ERD, Dimensional Constellation Star Schema, table grains, partitioning/clustering strategies, and SCD Type 2 specs. |
| **11** | **Business Logic & Data Quality** | [`docs/11_BUSINESS_LOGIC_AND_DATA_QUALITY.md`](file:///c:/Users/vikas/gcp-project/docs/11_BUSINESS_LOGIC_AND_DATA_QUALITY.md) | Compliance / Risk Engineers | 10 core banking rules, OFAC sanctions filtering, FinCEN smurfing structuring, BigQuery circuit breakers, and quarantine schemas. |
| **12** | **Line-by-Line Code Guide (Beginner)** | [`docs/12_LINE_BY_LINE_CODE_EXPLANATION_GUIDE.md`](file:///c:/Users/vikas/gcp-project/docs/12_LINE_BY_LINE_CODE_EXPLANATION_GUIDE.md) | Beginners / Anyone Learning Code | Line-by-line pedagogical breakdown of Ingestion, DLQ, Beam Streaming, PySpark EOD, BigQuery SQL, and Agentic AI with simple everyday analogies. |
| **13** | **Agentic AI & GenAI AML Investigator** | [`docs/13_AGENTIC_AI_AML_INVESTIGATOR.md`](file:///c:/Users/vikas/gcp-project/docs/13_AGENTIC_AI_AML_INVESTIGATOR.md) | AI Engineers / Risk Compliance | Autonomous ReAct reasoning loop, deterministic tool boundaries (BigQuery, PostgreSQL, OFAC), circuit-breaker account holds, and FinCEN Form 111 SAR drafting via Gemini 1.5 Pro. |
| **14** | **Comprehensive Testing Master Guide** | [`docs/14_COMPREHENSIVE_TESTING_GUIDE.md`](file:///c:/Users/vikas/gcp-project/docs/14_COMPREHENSIVE_TESTING_GUIDE.md) | QA / Data Engineers / SRE | Complete testing reference for 4-tiered pyramid: Unit Testing (41/41 passing), Regression Multi-Vector Verification, Poison Pill DLQ Chaos, and Peak TPS Stress Testing. |
| **15** | **Staff & Principal Architect Playbook** | [`docs/15_STAFF_ARCHITECT_INTERVIEW_PLAYBOOK.md`](file:///c:/Users/vikas/gcp-project/docs/15_STAFF_ARCHITECT_INTERVIEW_PLAYBOOK.md) | Staff / Principal / Director | Sizing & capacity math for first 5 mins, high-bar trade-off defenses (Lambda vs Kappa, Iceberg vs BQ, Workflows vs Airflow), 4 STARR leadership stories, and architectural trap question cheat sheet. |
| **16** | **Model Context Protocol (MCP) Server** | [`docs/16_MODEL_CONTEXT_PROTOCOL_MCP.md`](file:///c:/Users/vikas/gcp-project/docs/16_MODEL_CONTEXT_PROTOCOL_MCP.md) | AI Engineers / Platform Ops | Architecture, exposed tools (`query_aml_metrics`, `inspect_kyc`, `get_dlq_diagnostics`), resource contracts, and configuration for LLM agent integration. |
| **17** | **Multi-Environment Configuration** | [`docs/17_MULTI_ENVIRONMENT_CONFIGURATION.md`](file:///c:/Users/vikas/gcp-project/docs/17_MULTI_ENVIRONMENT_CONFIGURATION.md) | Platform Engineers / SRE | Environment-aware resolution hierarchy across `dev`, `staging`, and `prod`, dynamic dataset/bucket mapping, and zero-hardcoding patterns. |

---

## 🛠️ Operational & Testing Scripts Directory

All executable automation scripts reside in [`scripts/`](file:///c:/Users/vikas/gcp-project/scripts):

| Script | Purpose |
|---|---|
| [`scripts/replay_pubsub_messages.py`](file:///c:/Users/vikas/gcp-project/scripts/replay_pubsub_messages.py) | Pub/Sub Seek utility to replay unacknowledged or historical messages during outage recovery. |
| [`scripts/test_incremental_cdc.py`](file:///c:/Users/vikas/gcp-project/scripts/test_incremental_cdc.py) | Injects customer & account mutations into Cloud SQL to test CDC replication and SCD Type 1 & 2 tracking. |
| [`scripts/test_late_arriving_stream.py`](file:///c:/Users/vikas/gcp-project/scripts/test_late_arriving_stream.py) | Injects backdated transactions (36h past) to test the 48-hour streaming buffer and Lambda deduplication. |
| [`scripts/generate_high_volume_batch.py`](file:///c:/Users/vikas/gcp-project/scripts/generate_high_volume_batch.py) | Generates 100k+ compressed transactions (`.csv.gz`) and verified `.ctl` companion files for Dataproc stress-testing. |
| [`scripts/stress_test_streaming_load.py`](file:///c:/Users/vikas/gcp-project/scripts/stress_test_streaming_load.py) | Asynchronous multi-worker load generator testing Cloud Run concurrency and Pub/Sub throughput. |
| [`scripts/test_chaos_dlq.py`](file:///c:/Users/vikas/gcp-project/scripts/test_chaos_dlq.py) | Injects poison payloads, malformed JSON, and invalid amounts to verify DLQ and GCS quarantine isolation. |
| [`scripts/run_live_e2e_simulation.py`](file:///c:/Users/vikas/gcp-project/scripts/run_live_e2e_simulation.py) | Simulates all 3 ingestion vectors simultaneously (Streaming HTTP, Batch GCS, and CDC PostgreSQL). |
| [`scripts/ci_smoke_test.py`](file:///c:/Users/vikas/gcp-project/scripts/ci_smoke_test.py) | Automated health-check validator verifying connectivity, endpoints, buckets, and topics across GCP. |
| [`scripts/destroy_all_resources.py`](file:///c:/Users/vikas/gcp-project/scripts/destroy_all_resources.py) | Automated one-click teardown script to safely destroy all GCP infrastructure and stop cloud billing. |
