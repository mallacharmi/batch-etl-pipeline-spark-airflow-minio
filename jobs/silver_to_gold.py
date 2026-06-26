"""
silver_to_gold.py
------------------
Reads cleaned Silver-layer Parquet event data, computes daily business
metrics (grouped by event_date and event_type), and writes the result to
the Gold MinIO bucket as Parquet.

Idempotency:
    Same dynamic-partition-overwrite strategy as bronze_to_silver.py, keyed
    on event_date, so re-running for a given day never disturbs other days.

Usage:
    spark-submit silver_to_gold.py --execution-date 2026-06-20
"""

import argparse
import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, col, count, lit, sum as spark_sum, when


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
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
    return spark


def run(execution_date: str, silver_bucket: str, gold_bucket: str):
    spark = build_spark_session(f"silver_to_gold_{execution_date}")

    silver_path = f"s3a://{silver_bucket}/events_data/"
    gold_path = f"s3a://{gold_bucket}/daily_business_metrics/"

    print(f"[silver_to_gold] Reading Silver Parquet from {silver_path} for event_date={execution_date}")
    silver_df = spark.read.parquet(silver_path).filter(col("event_date") == lit(execution_date))

    record_count = silver_df.count()
    print(f"[silver_to_gold] {record_count} Silver records found for {execution_date}.")

    # Revenue only counts on "purchase" events; views/add_to_cart/checkout
    # contribute to event volume metrics but not revenue.
    metrics_df = silver_df.groupBy("event_date", "event_type").agg(
        count("*").alias("total_events"),
        spark_sum(
            when(col("event_type") == "purchase", col("price")).otherwise(0.0)
        ).alias("total_revenue"),
        avg("price").alias("avg_price"),
    )

    print(f"[silver_to_gold] Writing aggregated metrics to {gold_path}")
    (
        metrics_df.write.mode("overwrite")
        .partitionBy("event_date")
        .parquet(gold_path)
    )

    print("[silver_to_gold] Done.")
    spark.stop()


def parse_args():
    parser = argparse.ArgumentParser(description="Silver -> Gold Spark aggregation job.")
    parser.add_argument("--execution-date", required=True, help="Logical date (YYYY-MM-DD), e.g. Airflow's {{ ds }}.")
    parser.add_argument("--silver-bucket", default=os.environ.get("SILVER_BUCKET", "silver"))
    parser.add_argument("--gold-bucket", default=os.environ.get("GOLD_BUCKET", "gold"))
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    run(args.execution_date, args.silver_bucket, args.gold_bucket)
