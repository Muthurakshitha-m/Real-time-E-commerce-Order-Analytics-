import os
import psycopg2
import pandas as pd
import io
import boto3
import json
from datetime import datetime

# Load the File Environment Variables
S3_BUCKET = os.environ.get("S3_BUCKET")
S3_PREFIX = os.environ.get("S3_PREFIX", "bronze/database/")
LOG_FILE = os.environ.get("LOG_FILE", "monitoring/sync_logs.json")
COUNT_FILE = os.environ.get("COUNT_FILE", "count.json")

# Load PostgreSQL Configuration
PG_HOST = os.environ.get("PG_HOST")
PG_PORT = os.environ.get("PG_PORT", "5432")
PG_DATABASE = os.environ.get("PG_DATABASE")
PG_USER = os.environ.get("PG_USER")
PG_PASSWORD = os.environ.get("PG_PASSWORD")

# AWS S3 Client
s3 = boto3.client("s3")

# PostgreSQL Connection Function
def get_pg_connection():
    return psycopg2.connect(
        host=PG_HOST,
        port=PG_PORT,
        database=PG_DATABASE,
        user=PG_USER,
        password=PG_PASSWORD
    )

# Upload DataFrame to S3 as CSV
def upload_csv_to_s3(df, table_name):
    buffer = io.StringIO()
    df.to_csv(buffer, index=False) # Convert DataFrame to CSV
    buffer.seek(0)
    filename = f"{S3_PREFIX}{table_name}.csv"
    s3.put_object(Bucket=S3_BUCKET, Key=filename, Body=buffer.getvalue())
    print(f"Uploaded {table_name} to {filename} in S3.")

# Get Row Counts from PostgreSQL table
def get_row_count(table_name, conn):
    cursor = conn.cursor()
    cursor.execute(f"SELECT COUNT(*) FROM {table_name};")
    row_count = cursor.fetchone()[0]
    cursor.close()
    return row_count

# Log Sync Status to S3
def log_sync_status(status, details=""):
    log_entry = {
        "timestamp": datetime.utcnow().isoformat(),
        "status": status,
        "details": details
    }
    try:
        response = s3.get_object(Bucket=S3_BUCKET, Key=LOG_FILE)
        logs = json.loads(response['Body'].read().decode('utf-8'))
    except s3.exceptions.NoSuchKey:
        logs = []
    
    logs.append(log_entry)
    s3.put_object(Bucket=S3_BUCKET, Key=LOG_FILE, Body=json.dumps(logs))
    print(f"Log entry added: {log_entry}")

# Load Row Count from S3
def load_row_count():
    try:
        response = s3.get_object(Bucket=S3_BUCKET, Key=f"{S3_PREFIX}{COUNT_FILE}")
        row_counts = json.loads(response['Body'].read().decode('utf-8'))
    except s3.exceptions.NoSuchKey:
        row_counts = {}
    return row_counts

# Save Row Count to S3
def save_row_count(row_counts, updated_row_counts):
    # Only update count.json if there has been a change
    if row_counts != updated_row_counts:
        s3.put_object(Bucket=S3_BUCKET, Key=f"{S3_PREFIX}{COUNT_FILE}", Body=json.dumps(updated_row_counts))
        print(f"Updated row count information in {S3_PREFIX}{COUNT_FILE}.")
    else:
        print("Row counts are the same. No update to count.json.")

# Process Table and Upload
def process_table(table_name, conn, row_counts):
    cursor = conn.cursor()
    cursor.execute(f"SELECT * FROM {table_name};")
    columns = [desc[0] for desc in cursor.description]
    data = cursor.fetchall()
    df = pd.DataFrame(data, columns=columns)
    
    current_row_count = get_row_count(table_name, conn)
    
    # Check if the row count has changed before uploading
    if row_counts.get(table_name) != current_row_count:
        print(f"Row count for {table_name} has changed. Uploading data...")
        upload_csv_to_s3(df, table_name)
        row_counts[table_name] = current_row_count # Update the row count
    else:
        print(f"No changes in row count for {table_name}. Skipping upload.")
    cursor.close()

# Lambda Handler
def lambda_handler(event, context):
    print("Starting data sync process...")
    tables = ["transactions", "orderdetails", "orders", "products"]
    conn = get_pg_connection()
    row_counts = load_row_count()
    updated_row_counts = row_counts.copy()
    
    try:
        for table in tables:
            print(f"Processing table: {table}")
            process_table(table, conn, updated_row_counts)
            
        log_sync_status("Success", "Successfully processed table and uploaded to S3 if changed.")
        
        # Save the updated row counts to S3 only if changed
        save_row_count(row_counts, updated_row_counts)
        log_sync_status("Success", "Data sync completed successfully.")
        
    except Exception as e:
        log_sync_status("Error", f"Error occurred: {e}")
    finally:
        conn.close()
        print("PostgreSQL connection closed.")
        log_sync_status("Info", "PostgreSQL connection closed.")
        
    return {
        "statusCode": 200,
        "body": "Data sync to S3 completed successfully."
    }
