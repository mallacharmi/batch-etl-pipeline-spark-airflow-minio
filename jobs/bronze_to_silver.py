"""
bronze_to_silver.py
--------------------
Reads raw JSON event data from the Bronze MinIO bucket, enforces a strict
schema, cleans/casts the data, derives a date partition column, and writes
the result as partitioned Parquet to the Silver bucket.

Idempotency:
    Uses overwrite mode + spark.sql.sources.partitionOverwriteMode=dynamic
    so that re-running this job for the same event_date only replaces that
    partition, leaving all historical partitions untouched.

Usage (via spark-submit, normally triggered by Airflow's SparkSubmitOperator):
    spark-submit bronze_to_silver.py --execution-date 2026-06-20
"""

import argparse
import os
import sys

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_date, to_timestamp
from pyspark.sql.types import (
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
)

# ---------------------------------------------------------------------------
# Explicit Bronze schema — never rely on schema inference for raw JSON.
# ---------------------------------------------------------------------------
BRONZE_SCHEMA = StructType(
    [
        StructField("event_id", StringType(), True),
        StructField("timestamp", StringType(), True),
        StructField("user_id", LongType(), True),
        StructField("event_type", StringType(), True),
        StructField("product_id", StringType(), True),
        StructField("price", DoubleType(), True),
    ]
)


def build_spark_session(app_name: str) -> SparkSession:
    minio_endpoint = os.environ.get("MINIO_ENDPOINT", "http://minio:9000")
    minio_access_key = os.environ.get("MINIO_ROOT_USER", "minioadmin")
    minio_secret_key = os.environ.get("MINIO_ROOT_PASSWORD", "minioadmin")

    spark = (
        SparkSession.builder.appName(app_name)
        .config("spark.hadoop.fs.s3a.endpoint", minio_endpoint)
        .config("spark.hadoop.fs.s3a.access.key", minio_access_key)
        .config("spark.hadoop.fs.s3a.secret.key", minio_secret_key)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config(
            "spark.jars.packages",
            "org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262",
        )
        .getOrCreate()
    )

    # CRITICAL: prevents Spark from wiping the whole Silver root path when
    # writing a single day's partition with mode("overwrite").
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
    return spark


def run(execution_date: str, bronze_bucket: str, silver_bucket: str):
    spark = build_spark_session(f"bronze_to_silver_{execution_date}")

    bronze_path = f"s3a://{bronze_bucket}/events/{execution_date}/"
    silver_path = f"s3a://{silver_bucket}/events_data/"

    print(f"[bronze_to_silver] Reading raw JSON from {bronze_path}")
    raw_df = spark.read.schema(BRONZE_SCHEMA).json(bronze_path)

    cleaned_df = (
        raw_df.withColumn("timestamp", to_timestamp(col("timestamp"), "yyyy-MM-dd'T'HH:mm:ss'Z'"))
        .withColumn("event_date", to_date(col("timestamp")))
        .withColumn("price", col("price").cast(DoubleType()))
        .withColumn("user_id", col("user_id").cast(LongType()))
        # Data quality filters
        .filter(col("user_id").isNotNull())
        .filter(col("price").isNotNull() & (col("price") >= 0))
        .filter(col("event_type").isin(["view_item", "add_to_cart", "checkout", "purchase"]))
        .filter(col("event_date").isNotNull())
        .dropDuplicates(["event_id"])
    )

    record_count = cleaned_df.count()
    print(f"[bronze_to_silver] {record_count} clean records after filtering/casting.")

    if record_count == 0:
        print("[bronze_to_silver] WARNING: zero records produced for this date.", file=sys.stderr)

    print(f"[bronze_to_silver] Writing partitioned Parquet to {silver_path}")
    (
        cleaned_df.write.mode("overwrite")
        .partitionBy("event_date")
        .parquet(silver_path)
    )

    print("[bronze_to_silver] Done.")
    spark.stop()


def parse_args():
    parser = argparse.ArgumentParser(description="Bronze -> Silver Spark ETL job.")
    parser.add_argument("--execution-date", required=True, help="Logical date (YYYY-MM-DD), e.g. Airflow's {{ ds }}.")
    parser.add_argument("--bronze-bucket", default=os.environ.get("BRONZE_BUCKET", "bronze"))
    parser.add_argument("--silver-bucket", default=os.environ.get("SILVER_BUCKET", "silver"))
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    run(args.execution_date, args.bronze_bucket, args.silver_bucket)
