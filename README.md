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

## 🚀 Setup & Installation

### 1. Clone Repository

```bash
git clone <repository-url>
cd DE_Project4
```

### 2. Configure Environment Variables

Create a `.env` file:

```bash
# Airflow
AIRFLOW_UID=50000

# AWS Credentials
AWS_ACCESS_KEY_ID=your-access-key-here
AWS_SECRET_ACCESS_KEY=your-secret-key-here
AWS_DEFAULT_REGION=ap-southeast-1

# S3 Bucket
S3_BUCKET_NAME=de-books-project
```

### 3. Update Docker Compose

Uncomment AWS credentials in `docker-compose.yml`:

```yaml
environment:
  AWS_ACCESS_KEY_ID: 'your-access-key-here'
  AWS_SECRET_ACCESS_KEY: 'your-secret-key-here'
  AWS_DEFAULT_REGION: 'ap-southeast-1'
```

### 4. Initialize Airflow Database

```bash
docker-compose up airflow-init
```

### 5. Start Services

```bash
docker-compose up -d
```

### 6. Access Airflow UI

Open browser: `http://localhost:8080`

**Default credentials:**
- Username: `airflow`
- Password: `airflow`

### 7. Upload Glue Script to S3

```bash
aws s3 cp glue_transform_books.py s3://aws-glue-assets-<account-id>-<region>/scripts/book_glue_job.py
```

### 8. Create AWS Glue Job

Via AWS Console:
1. Navigate to **AWS Glue** → **ETL Jobs**
2. Create job: `book_glue_job`
3. Script location: `s3://aws-glue-assets-<account-id>-<region>/scripts/book_glue_job.py`
4. Glue version: 5.0
5. Worker type: G.1X (minimum)

### 9. Create AWS Glue Crawler

Via AWS Console:
1. Navigate to **AWS Glue** → **Crawlers**
2. Click **Create crawler**
3. Crawler name: `books-transformed-crawler`
4. Data source: `s3://de-books-project/transform/`
5. IAM role: Create or use existing with S3/Glue permissions
6. Database: Create new → `books_database`
7. Schedule: On demand or daily
8. Click **Create crawler**

### 10. Setup AWS Athena

Via AWS Console:
1. Navigate to **AWS Athena**
2. Set query result location:
   ```sql
   -- Go to Settings → Manage
   -- Set: s3://de-books-project/athena-results/
   ```
3. Select database: `books_database`
4. Ready to query!

## 💻 Usage

### Run Airflow DAG

1. Enable DAG: `crawl_books_to_s3_v3`
2. Trigger manually or wait for scheduled run
3. Monitor tasks in Graph/Tree view

### Run AWS Glue Job

**Via Console:**
1. Go to AWS Glue → Jobs → `book_glue_job`
2. Click **Run job**

**Via CLI:**
```bash
aws glue start-job-run --job-name book_glue_job
```

### Run AWS Glue Crawler

**Via Console:**
1. Go to AWS Glue → Crawlers → `books-transformed-crawler`
2. Click **Run crawler**
3. Wait for completion (~1-2 minutes)
4. Check Tables: **AWS Glue** → **Databases** → `books_database` → **Tables**

**Via CLI:**
```bash
# Start crawler
aws glue start-crawler --name books-transformed-crawler

# Check status
aws glue get-crawler --name books-transformed-crawler
```

### Query Data with AWS Athena

**Example Queries:**

```sql
-- 1. View all data
SELECT * FROM transform
LIMIT 10;

-- 2. Count books by decade
SELECT decade_category, COUNT(*) as book_count
FROM transform
GROUP BY decade_category
ORDER BY book_count DESC;

-- 3. Top 10 most expensive books
SELECT title, author_name, unit_price_usd, price_range
FROM transform
WHERE unit_price_usd IS NOT NULL
ORDER BY unit_price_usd DESC
LIMIT 10;

-- 4. Books by language distribution
SELECT primary_language, COUNT(*) as count
FROM transform
GROUP BY primary_language
ORDER BY count DESC
LIMIT 20;

-- 5. Average price by decade
SELECT 
    decade_category,
    ROUND(AVG(unit_price_usd), 2) as avg_price,
    COUNT(*) as book_count
FROM transform
WHERE unit_price_usd IS NOT NULL
GROUP BY decade_category
ORDER BY decade_category;

-- 6. Books with multiple authors
SELECT title, author_name, author_count, publish_year
FROM transform
WHERE author_count > 1
ORDER BY author_count DESC
LIMIT 20;

-- 7. Data quality distribution
SELECT 
    CASE 
        WHEN data_quality_score >= 80 THEN 'High'
        WHEN data_quality_score >= 60 THEN 'Medium'
        ELSE 'Low'
    END as quality_level,
    COUNT(*) as count
FROM transform
GROUP BY 
    CASE 
        WHEN data_quality_score >= 80 THEN 'High'
        WHEN data_quality_score >= 60 THEN 'Medium'
        ELSE 'Low'
    END;

-- 8. Recent books with high quality scores
SELECT title, author_name, publish_year, data_quality_score
FROM transform
WHERE publish_year >= 2020
  AND data_quality_score >= 90
ORDER BY publish_year DESC, data_quality_score DESC;
```

**Via CLI:**
```bash
# Run query
aws athena start-query-execution \
  --query-string "SELECT * FROM transform LIMIT 10" \
  --result-configuration "OutputLocation=s3://de-books-project/athena-results/" \
  --query-execution-context "Database=books_database"
```

### Check Output Data

```bash
# List transformed data
aws s3 ls s3://de-books-project/transform/ --recursive

# Download sample
aws s3 cp s3://de-books-project/transform/part-00000.parquet .
```

## 🔄 Data Pipeline

### Stage 1: Data Ingestion (Airflow)

```python
# Task 1: Crawl API
crawl_data_task()
# Output: data/books_data.csv

# Task 2: Upload to S3
upload_to_s3_task()
# Output: s3://de-books-project/raw/books/
```

**Key Features:**
- Async HTTP requests (10-50 concurrent)
- Rate limiting (100ms delay)
- Checkpoint-based resume
- Error retry with exponential backoff

### Stage 2: ETL Transformation (AWS Glue)

**Input:**
```
s3://de-books-project/raw/books/*.csv
```

**Transformation Steps:**

1. **Data Cleaning**
   - Text normalization
   - Whitespace removal
   - Special character handling
   - Newline removal

2. **Data Validation**
   - Year validation (1000-2025)
   - Null handling
   - Type conversions

3. **Deduplication**
   - Remove duplicates by `work_key`

4. **Feature Engineering**
   - Extract primary language
   - Count authors (comma-separated)
   - Categorize by decade
   - Calculate book age
   - Classify price range
   - Compute quality score

5. **Quality Filtering**
   - Keep records with score ≥ 40

6. **Data Quality Checks**
   - Column count validation
   - Completeness checks
   - AWS Glue DQ rules

**Output:**
```
s3://de-books-project/transform/          # Parquet (primary)
s3://de-books-project/transform-csv/      # CSV (backup)
```

## 📊 Transformation Details

### Input Schema

| Column | Type | Description |
|--------|------|-------------|
| work_key | string | Unique book identifier |
| title | string | Book title |
| author_name | string | Author(s) name(s) |
| author_key | string | Author identifier(s) |
| first_publish_year | int | First publication year |
| language | string | Language codes |
| cover_i | string | Cover image ID |
| unit_price | double | Book price (USD) |

### Output Schema

| Column | Type | Description |
|--------|------|-------------|
| work_key | string | Unique identifier |
| title | string | Cleaned title |
| author_name | string | Author(s) (semicolon-separated) |
| author_key | string | Author key(s) (semicolon-separated) |
| author_count | int | Number of authors |
| publish_year | int | Validated publication year |
| decade_category | string | Decade classification |
| book_age_years | int | Age since publication |
| primary_language | string | Primary language code |
| has_cover_image | boolean | Cover availability |
| cover_id | string | Cover image identifier |
| unit_price_usd | double | Price in USD |
| price_range | string | Budget/Standard/Premium/Luxury |
| data_quality_score | int | Quality score (0-100) |

### Quality Score Calculation

- **Title** (20 points): Valid title with >3 characters
- **Author** (20 points): Valid author with >2 characters
- **Year** (20 points): Valid publication year
- **Language** (15 points): Known language code
- **Cover** (15 points): Cover image available
- **Price** (10 points): Price information available

**Total:** 100 points

## �️ Data Cataloging with AWS Glue Crawler

### What is Glue Crawler?

AWS Glue Crawler automatically:
- **Scans S3 data** to infer schema
- **Detects partitions** for optimized queries
- **Creates/updates tables** in Glue Data Catalog
- **Handles schema evolution** (new columns, type changes)

### Crawler Configuration

**Data Source:**
```
s3://de-books-project/transform/
```

**Crawler Settings:**
- **Run frequency:** On-demand or scheduled (daily/weekly)
- **Database:** `books_database`
- **Table prefix:** None (default)
- **Schema detection:** Automatic
- **Partition detection:** Enabled

**IAM Role Permissions:**
```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": [
        "s3:GetObject",
        "s3:PutObject",
        "s3:ListBucket"
      ],
      "Resource": [
        "arn:aws:s3:::de-books-project/*",
        "arn:aws:s3:::de-books-project"
      ]
    },
    {
      "Effect": "Allow",
      "Action": [
        "glue:*"
      ],
      "Resource": "*"
    }
  ]
}
```

### Crawler Output

**Generated Table:** `transform`

**Detected Schema:**
- Column names and types from Parquet metadata
- Statistics: row count, data size
- Partition information (if partitioned)

**Metadata in Glue Catalog:**
- Database: `books_database`
- Table: `transform`
- Location: `s3://de-books-project/transform/`
- Format: Parquet
- Compression: Snappy

## 🔍 Querying Data with AWS Athena

### What is AWS Athena?

AWS Athena is a serverless query service that:
- **Uses standard SQL** (Presto-based)
- **Queries data directly in S3** (no data loading)
- **Integrates with Glue Catalog** for metadata
- **Charges per query** (data scanned)

### Query Optimization Tips

1. **Use Parquet format:**
   - 3-5x faster than CSV
   - Lower cost (scan less data)
   - Built-in compression

2. **Partition data:**
   ```python
   # In Glue script, partition by decade
   connection_options={
       "path": "s3://de-books-project/transform/",
       "partitionKeys": ["decade_category"]
   }
   ```

3. **Select specific columns:**
   ```sql
   -- Good: Only scan needed columns
   SELECT title, author_name FROM transform;
   
   -- Bad: Scan all columns
   SELECT * FROM transform;
   ```

4. **Use WHERE clause:**
   ```sql
   -- Filter early to reduce data scanned
   SELECT * FROM transform
   WHERE decade_category = '2020+'
     AND data_quality_score >= 80;
   ```

5. **Use LIMIT for testing:**
   ```sql
   -- Test queries with small data sample
   SELECT * FROM transform LIMIT 100;
   ```

### Cost Estimation

**Pricing:** $5 per TB scanned

**Example:**
- 100,000 books in Parquet: ~50 MB
- Query cost: $5 × 0.00005 TB = **$0.00025** per full scan
- With partitions + column selection: **$0.00001** per query

### Integration with BI Tools

**AWS QuickSight:**
1. Create Athena dataset
2. Select `books_database.transform`
3. Build dashboards (charts, filters)

**Tableau/Power BI:**
1. Install Athena JDBC/ODBC driver
2. Connect to Athena endpoint
3. Import tables from `books_database`

**Python/Pandas:**
```python
import awswrangler as wr

# Query from Athena
df = wr.athena.read_sql_query(
    sql="SELECT * FROM transform WHERE decade_category = '2020+'",
    database="books_database",
    ctas_approach=False
)

print(df.head())
```

## �🐛 Troubleshooting

### Common Issues

#### 1. AWS CLI Upload Fails (InvalidAccessKeyId)

**Solution:**
```bash
# Reconfigure AWS credentials
aws configure

# Or upload via AWS Console
# Navigate to S3 bucket → Upload files
```

#### 2. Glue Job - NoSuchKeyException

**Error:** Script not found in S3

**Solution:**
```bash
# Verify script exists
aws s3 ls s3://aws-glue-assets-<account-id>-<region>/scripts/

# Re-upload script
aws s3 cp glue_transform_books.py s3://aws-glue-assets-<account-id>-<region>/scripts/book_glue_job.py
```

#### 3. CSV Column Misalignment

**Cause:** Special characters (commas, quotes, newlines) in data

**Solution:** Already handled in current version:
- Newlines removed
- Quotes replaced with single quotes
- Commas replaced with semicolons in author fields
- Parquet format recommended

#### 4. Airflow Web UI Not Accessible

**Check:**
```bash
# Verify containers running
docker-compose ps

# Check logs
docker-compose logs airflow-webserver

# Restart services
docker-compose restart
```

#### 5. Permission Denied (Airflow)

**Solution:**
```bash
# Fix permissions
chmod -R 777 logs/
chmod -R 777 data/

# Set correct UID in .env
echo "AIRFLOW_UID=$(id -u)" > .env
```

#### 6. Glue Crawler - Table Not Found

**Error:** Crawler completes but table not created

**Solution:**
```bash
# Check crawler logs
aws glue get-crawler --name books-transformed-crawler

# Verify S3 data exists
aws s3 ls s3://de-books-project/transform/ --recursive

# Ensure IAM role has S3 read permissions
# Re-run crawler after fixing permissions
```

#### 7. Athena - HIVE_CANNOT_OPEN_SPLIT Error

**Error:** Cannot read data from S3

**Solution:**
```bash
# Check S3 bucket permissions
aws s3api get-bucket-policy --bucket de-books-project

# Ensure Athena query result location is set
# Go to Athena Settings → Manage → Set output location
```

#### 8. Athena - High Query Costs

**Solution:**
- Use Parquet instead of CSV (80% cost reduction)
- Add partitions to limit data scanned
- Select specific columns instead of SELECT *
- Use WHERE clauses to filter early
- Enable query result caching

## 📈 Performance Tips

1. **Airflow:**
   - Adjust `schedule_interval` based on API rate limits
   - Increase worker count for parallel task execution
   - Use Redis/Celery for distributed execution

2. **AWS Glue:**
   - Use `glueparquet` format for faster processing
   - Partition data by decade/year for analytics
   - Increase DPU (Data Processing Units) for large datasets
   - Enable job bookmarking for incremental loads

3. **API Crawling:**
   - Tune `MAX_CONCURRENT_REQUESTS` (default: 30)
   - Adjust `DELAY_BETWEEN_REQUESTS` (default: 0.1s)
   - Implement caching for frequently accessed data

## 🔐 Security Best Practices

- ✅ Store AWS credentials in `.env` (never commit)
- ✅ Use IAM roles instead of access keys (for EC2/ECS)
- ✅ Enable S3 bucket encryption
- ✅ Restrict IAM permissions (principle of least privilege)
- ✅ Enable Glue job bookmarks for data lineage
- ✅ Use VPC endpoints for private S3 access

## 🧪 Testing

```bash
# Test API crawler locally
python airflow/scripts/crawl_api.py

# Test S3 upload
python airflow/scripts/upload_to_s3.py

# Validate Glue script syntax
python glue_transform_books.py  # (requires awsglue library)
```

## 📝 Future Enhancements

- [ ] Add data quality metrics dashboard (Great Expectations)
- [ ] Implement data versioning (Delta Lake)
- [ ] Add email notifications for pipeline failures
- [ ] Create AWS Step Functions for Glue orchestration
- [ ] Implement CDC (Change Data Capture) for incremental loads
- [x] ~~Add data catalog with AWS Glue Data Catalog~~ ✅ Implemented
- [x] ~~Create Athena tables for ad-hoc queries~~ ✅ Implemented
- [ ] Add partitioning by decade/year for optimized queries
- [ ] Create materialized views for common aggregations
- [ ] Implement automated Crawler scheduling post-ETL
- [ ] Add QuickSight dashboards for business analytics
- [ ] Add data lineage tracking
- [ ] Implement data retention policies
- [ ] Add CI/CD pipeline for Glue scripts
- [ ] Create Athena saved queries library
- [ ] Add query performance monitoring

## 🤝 Contributing

Contributions are welcome! Please:

1. Fork the repository
2. Create a feature branch (`git checkout -b feature/AmazingFeature`)
3. Commit changes (`git commit -m 'Add AmazingFeature'`)
4. Push to branch (`git push origin feature/AmazingFeature`)
5. Open a Pull Request

## 📄 License

This project is licensed under the MIT License - see the LICENSE file for details.

## 👥 Authors

- **Your Name** - *Initial work*

## 🙏 Acknowledgments

- Open Library API for providing free book metadata
- Apache Airflow community for excellent documentation
- AWS Glue team for PySpark integration
- Docker community for containerization best practices

---

**Project Status:** ✅ Production Ready

**Last Updated:** December 2025

For questions or support, please open an issue on GitHub.
