# Real-time E-commerce Order Analytics AWS Pipeline
**Capstone Batch 3 Group 3**

## Project Background
This repository contains the code for a real-time data pipeline built to optimize sales strategies, enable real-time monitoring, and enhance decision-making for a fast-growing online retailer.

### Problem Addressed
The client historically relied on a mix of transactional databases (PostgreSQL) and flat files (CSV/JSON) leading to:
- Delayed reporting
- Difficulties in identifying bottlenecks in the order process
- Challenges in optimizing sales strategies

## Architecture overview
1. **Ingestion Layer (Bronze):** Real-time/Continuous ingestion from PostgreSQL to Amazon S3 via **AWS Lambda**, alongside flat file uploads (CSV and JSON).
2. **ETL Layer (Silver):** **AWS Glue** PySpark jobs extract, clean, format, and convert the raw data to efficient columnar **Parquet** format.
3. **Data Cataloging:** **AWS Glue Crawlers** scan the Parquet files to update schema metadata.
4. **Analysis Layer (Gold):** **Amazon Athena** queries the data dynamically via the Data Catalog, serving it directly to **PowerBI** for business intelligence dashboards.

## Repository Structure

- `lambda_ingestion.py`: AWS Lambda Python function (utilizing `psycopg2` and `pandas`) responsible for polling PostgreSQL tables (`transactions`, `orders`, `orderdetails`, `products`), keeping track of row counts, and writing changed records to the S3 `bronze/database` prefix.
- `glue_etl.py`: AWS Glue PySpark script that standardizes schemas, fixes datatypes, extracts regex patterns, deduplicates files, and drops nulls before converting data formats to `.parquet` in the S3 `silver` layer.
- `lambda_workflow_trigger.py`: AWS Lambda function hooked to S3 object creation triggers (EventBridge/S3 Events) that checks and programmatically starts the AWS Glue Workflow.

## AWS Services Utilized
* **Amazon S3**: Data Lake for Raw (Bronze) and Cleaned (Silver) data storage.
* **AWS Lambda**: Data Extraction (Ingestion) and serverless job orchestration.
* **AWS Glue**: Distributed ETL processing and Data Cataloging (Crawlers & Data Catalog).
* **Amazon Athena**: Interactive querying of big data stored in S3.

## Deployment Details
- Python 3.12 is required for Lambda components. The ingestion lambda requires `AWSSDKPandas-Python312` and a `psycopg2` layer.
- Glue runs in an automated workflow initiated by S3 PutObject triggers (`lambda_workflow_trigger.py`).
