import sys
import boto3
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.sql.functions import (
    col, regexp_replace, regexp_extract, to_timestamp, lower,
    when, row_number
)
from pyspark.sql.types import IntegerType, FloatType, DoubleType
from pyspark.sql.window import Window

# Initialize Glue job
args = getResolvedOptions(sys.argv, ['JOB_NAME'])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

bucket = "group-3-fs-new"

# --- PROCESS CUSTOMERS.CSV ---
customers_path = f"s3://{bucket}/bronze/flat_files/customers.csv"
df_customers = spark.read.csv(customers_path, header=True)

df_customers_clean = df_customers.withColumn("first_name", lower(col("first_name"))) \
    .withColumn("last_name", lower(col("last_name"))) \
    .withColumn("phone_number", regexp_extract(col("phone_number"), r'(\d+)', 1)) \
    .withColumn("account_created_at", to_timestamp(col("account_created_at"), "M/d/yyyy H:mm")) \
    .withColumn("last_login", to_timestamp(col("last_login"), "M/d/yyyy H:mm")) \
    .withColumn("customer_id", col("customer_id").cast(IntegerType())) \
    .withColumn("device_id", col("device_id").cast(IntegerType())) \
    .withColumn("loc_latitude", col("loc_latitude").cast(FloatType())) \
    .withColumn("loc_longitude", col("loc_longitude").cast(FloatType())) \
    .dropDuplicates()

df_customers_clean.write.mode("overwrite").parquet(f"s3://{bucket}/silver/customers/")

# --- PROCESS CLICKSTREAM.JSON ---
clickstream_path = f"s3://{bucket}/bronze/flat_files/clickstream.json"
df_clickstream = spark.read.option("multiline", "true").json(clickstream_path)

df_clickstream_clean = df_clickstream.withColumn("page_url", regexp_replace(col("page_url"), r"\?.*", "")) \
    .withColumn("referrer_url", regexp_replace(col("referrer_url"), r"\?.*", "")) \
    .withColumn("ip_address", regexp_replace(col("ip_address"), r"\s+", "")) \
    .withColumn("timestamp", to_timestamp(col("timestamp"), "yyyy-MM-dd HH:mm:ss"))

df_clickstream_clean.write.mode("overwrite").parquet(f"s3://{bucket}/silver/clickstream/")

# --- PROCESS CSV FILES FROM database/ FOLDER ---
prefix = "bronze/database/"
target_files = [
    "orders.csv",
    "transactions.csv",
    "orderdetails.csv",
    "products.csv"
]

datetime_columns = {
    "transactions.csv": ["transaction_datetime"],
    "orders.csv": ["order_datetime", "delivery_datetime"],
    "products.csv": ["created_date", "last_updated"]
}

type_casts = {
    "orders.csv": {
        "order_id": IntegerType(),
        "customer_id": IntegerType(),
        "amount": DoubleType(),
        "purchased_from_cart": IntegerType()
    },
    "transactions.csv": {
        "transaction_id": IntegerType(),
        "order_id": IntegerType(),
        "new_amount": DoubleType()
    },
    "orderdetails.csv": {
        "order_item_id": IntegerType(),
        "order_id": IntegerType(),
        "product_id": IntegerType(),
        "quantity": IntegerType(),
        "unit_price": DoubleType(),
        "total_cost": DoubleType()
    },
    "products.csv": {
        "pid": IntegerType(),
        "retail_price": DoubleType(),
        "current_discount": DoubleType(),
        "inventory": IntegerType(),
        "time_accumulated": IntegerType(),
        "rating": DoubleType(),
        "times_purchased": IntegerType()
    }
}

for file_name in target_files:
    s3_path = f"s3://{bucket}/{prefix}{file_name}"
    table_name = file_name.replace(".csv", "")
    
    df = spark.read.option("header", "true").csv(s3_path)
    
    # Apply datetime conversions
    if file_name in datetime_columns:
        for dt_col in datetime_columns[file_name]:
            df = df.withColumn(dt_col, to_timestamp(col(dt_col)))
    
    # Apply type casts
    if file_name in type_casts:
        for col_name, dtype in type_casts[file_name].items():
            df = df.withColumn(col_name, col(col_name).cast(dtype))
    
    # Special cleaning for products.csv
    if file_name == "products.csv":
        df = df.filter(col("pid").isNotNull())
        df = df.dropDuplicates(["pid"])
        
        # Calculate null count approximation across columns
        null_count_expr = sum([when(col(c).isNull(), 1).otherwise(0) for c in df.columns])
        df = df.withColumn("null_count", null_count_expr)
        
        window_spec = Window.partitionBy("pid").orderBy("null_count")
        df = df.withColumn("row_num", row_number().over(window_spec))
        df = df.filter(col("row_num") == 1).drop("null_count", "row_num")
    
    df.write.mode("overwrite").parquet(f"s3://{bucket}/silver/{table_name}/")

# Finalize job
job.commit()
