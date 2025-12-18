# Books Data Engineering Pipeline

A comprehensive data engineering project that crawls book metadata from the Open Library API, orchestrates ETL workflows with Apache Airflow, and performs advanced transformations using AWS Glue.

## 📋 Table of Contents

- [Overview](#overview)
- [Architecture](#architecture)
- [Features](#features)
- [Tech Stack](#tech-stack)
- [Project Structure](#project-structure)
- [Prerequisites](#prerequisites)
- [Setup & Installation](#setup--installation)
- [Usage](#usage)
- [Data Pipeline](#data-pipeline)
- [Transformation Details](#transformation-details)
- [Troubleshooting](#troubleshooting)
- [Contributing](#contributing)

## 🎯 Overview

This project implements a production-grade data pipeline that:
1. **Crawls** book data from Open Library API using asynchronous requests
2. **Orchestrates** ETL workflows with Apache Airflow running in Docker
3. **Stores** raw data in AWS S3 in CSV format
4. **Transforms** data using AWS Glue with PySpark
5. **Outputs** enriched, analytics-ready data in Parquet/CSV format

## 🏗️ Architecture

```
┌─────────────────┐     ┌──────────────────┐     ┌─────────────────┐
│  Open Library   │────▶│  Apache Airflow  │────▶│    AWS S3       │
│      API        │     │   (Docker)       │     │  (Raw Data)     │
└─────────────────┘     └──────────────────┘     └─────────────────┘
                                                           │
                                                           ▼
                                                   ┌─────────────────┐
                                                   │   AWS Glue      │
                                                   │ (ETL Transform) │
                                                   └─────────────────┘
                                                           │
                                                           ▼
                                                   ┌─────────────────┐
                                                   │    AWS S3       │
                                                   │(Transformed Data)│
                                                   └─────────────────┘
                                                           │
                           ┌───────────────────────────────┴────────────────┐
                           ▼                                                ▼
                   ┌─────────────────┐                            ┌─────────────────┐
                   │  Glue Crawler   │                            │   AWS Athena    │
                   │ (Auto Catalog)  │───────────────────────────▶│  (SQL Queries)  │
                   └─────────────────┘                            └─────────────────┘
                           │
                           ▼
                   ┌─────────────────┐
                   │  Glue Catalog   │
                   │   (Metadata)    │
                   └─────────────────┘
```

## ✨ Features

### Data Ingestion
- **Asynchronous API crawling** with rate limiting and retry logic
- **Checkpoint mechanism** for incremental data loading
- **Error handling** with comprehensive logging
- **Automatic resume** from last successful offset

### Workflow Orchestration
- **Apache Airflow DAGs** for pipeline automation
- **Daily scheduling** with configurable intervals
- **Task dependency management**
- **Dockerized environment** for reproducibility

### Data Transformation
- **Text cleaning** (normalization, whitespace handling, special character removal)
- **Data validation** (year extraction, null handling)
- **Deduplication** by work key
- **Feature engineering**:
  - Primary language extraction
  - Author count calculation
  - Decade categorization (Pre-1900, 1900-1949, etc.)
  - Book age calculation
  - Price range classification (Budget, Standard, Premium, Luxury)
  - Data quality scoring (0-100)
- **Quality filtering** (minimum score threshold)
- **AWS Glue Data Quality** checks

### Data Cataloging & Discovery
- **AWS Glue Crawler** for automatic schema detection
- **Glue Data Catalog** for centralized metadata management
- **Partition discovery** for optimized queries
- **Schema versioning** and evolution tracking

### Data Querying & Analytics
- **AWS Athena** for serverless SQL queries
- **Presto-based engine** for fast analytics
- **Pay-per-query** pricing model
- **Integration with BI tools** (QuickSight, Tableau, Power BI)

### Output Formats
- **Parquet** (optimized for analytics, Snappy compression)
- **CSV** (with pipe delimiter for compatibility)

## 🛠️ Tech Stack

| Component | Technology |
|-----------|------------|
| **Orchestration** | Apache Airflow 2.x |
| **Containerization** | Docker, Docker Compose |
| **Cloud Storage** | AWS S3 |
| **ETL Engine** | AWS Glue (PySpark) |
| **Data Catalog** | AWS Glue Crawler & Data Catalog |
| **Query Engine** | AWS Athena (Presto) |
| **Database** | PostgreSQL (Airflow metadata) |
| **Language** | Python 3.11+ |
| **Key Libraries** | aiohttp, boto3, pandas, awswrangler |

## 📁 Project Structure

```
DE_Project4/
├── airflow/
│   ├── dags/
│   │   └── uploadS3.py              # Main DAG definition
│   └── scripts/
│       ├── checkpoint.py             # Checkpoint management
│       ├── crawl_api.py              # API crawler (async)
│       ├── transform_data.py         # Local transformations
│       └── upload_to_s3.py           # S3 upload utility
├── data/
│   ├── books_data.csv                # Raw crawled data
│   ├── books_data_transformed.csv    # Locally transformed data
│   └── checkpoint.json               # Crawl checkpoint state
├── logs/                             # Airflow logs
├── plugins/                          # Airflow plugins
├── docker-compose.yml                # Multi-container setup
├── Dockerfile                        # Airflow image definition
├── requirements.txt                  # Python dependencies
├── glue_transform_books.py           # AWS Glue ETL script
├── .env                              # Environment variables
└── README.md                         # This file
```

## 📦 Prerequisites

- **Docker** & **Docker Compose** installed
- **AWS Account** with:
  - S3 bucket created (e.g., `de-books-project`)
  - IAM user with S3 and Glue permissions
  - Access Key and Secret Key
- **Python 3.11+** (for local development)
- **Git** for version control


**Last Updated:** December 2025

For questions or support, please open an issue on GitHub.
