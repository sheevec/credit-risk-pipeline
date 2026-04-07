# Credit Risk Data Seeding & FICO Integration

![Python](https://img.shields.io/badge/Python-3.11-blue) ![PySpark](https://img.shields.io/badge/PySpark-3.4-orange) ![GCP](https://img.shields.io/badge/GCP-BigQuery-4285F4) ![dbt](https://img.shields.io/badge/dbt-1.7-FF694B) ![Airflow](https://img.shields.io/badge/Airflow-2.8-017CEE)

> **Enterprise credit risk data platform** built for Equifax — ingesting, seeding, and enriching 50M+ credit profiles per day with FICO scores, bureau data, and transaction records connected to downstream ML feature stores.

---

## Overview

Equifax needed a scalable, reliable pipeline to:
1. Ingest raw bureau data from multiple credit agencies
2. Seed credit profiles using search-and-match algorithms
3. Integrate FICO scores and compute ML-ready features
4. Deliver enriched data to downstream decisioning systems under tight latency SLAs

This project documents the architecture patterns, pipeline design, and key implementation decisions from that engagement.

---

## Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                     DATA SOURCES                                 │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────────────┐  │
│  │ Bureau Files │  │  FICO API    │  │  Transaction DB      │  │
│  │ (CSV/GZIP)   │  │  (REST)      │  │  (BigQuery)          │  │
│  └──────┬───────┘  └──────┬───────┘  └──────────┬───────────┘  │
└─────────┼─────────────────┼─────────────────────┼──────────────┘
          │                 │                     │
          ▼                 ▼                     ▼
┌─────────────────────────────────────────────────────────────────┐
│                   INGESTION LAYER (GCS + Dataflow)               │
│   Schema validation → Deduplication → Format normalization       │
└─────────────────────────────┬───────────────────────────────────┘
                              │
                              ▼
┌─────────────────────────────────────────────────────────────────┐
│                  SEEDING PIPELINE (PySpark on Dataproc)          │
│   Search-and-match → Profile linking → Inquiry orchestration     │
└─────────────────────────────┬───────────────────────────────────┘
                              │
                              ▼
┌─────────────────────────────────────────────────────────────────┐
│              FEATURE PIPELINE (dbt + BigQuery)                   │
│   FICO features → Bureau aggregations → ML-ready feature store   │
└─────────────────────────────┬───────────────────────────────────┘
                              │
                              ▼
┌─────────────────────────────────────────────────────────────────┐
│         DOWNSTREAM CONSUMERS                                     │
│   ML Feature Store │ Credit Decisioning │ Risk Reporting         │
└─────────────────────────────────────────────────────────────────┘
```

---

## Key Results

| Metric | Value |
|--------|-------|
| Records processed per day | **50M+** |
| Pipeline latency reduction | **45% faster** |
| SLA compliance improvement | **~30% better** |
| Seeding accuracy | **>99.2%** |
| Downtime incidents post-launch | **0** |

---

## Tech Stack

| Layer | Technology |
|-------|-----------|
| Compute | PySpark on GCP Dataproc |
| Storage | GCS (raw), BigQuery (processed) |
| Orchestration | Apache Airflow (Cloud Composer) |
| Transformation | dbt (BigQuery adapter) |
| CI/CD | GitHub Actions + Cloud Build |
| Monitoring | Cloud Monitoring + custom dashboards |

---

## Project Structure

```
credit-risk-pipeline/
├── src/
│   ├── seeding_pipeline.py      # Core search-and-match seeding logic
│   └── feature_pipeline.py     # FICO feature computation
├── dbt/
│   └── models/
│       └── credit_features.sql  # dbt feature model
├── requirements.txt
└── README.md
```

---

## Setup

```bash
pip install -r requirements.txt

# Configure GCP credentials
export GOOGLE_APPLICATION_CREDENTIALS=path/to/service-account.json

# Run feature pipeline
python src/feature_pipeline.py --project your-gcp-project --dataset credit_risk
```

---

## Note on Code

This repository contains **sanitized architecture patterns and code samples** representative of the work done at Equifax through LTIMindtree. Production credentials, proprietary schemas, and client-specific business logic are not included.
