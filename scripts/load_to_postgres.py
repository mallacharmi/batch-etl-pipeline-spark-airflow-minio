"""
load_to_postgres.py
--------------------
Downloads the Gold-layer Parquet partition for a given execution date from
MinIO, reads it into a pandas DataFrame, and UPSERTs the rows into the
daily_business_metrics table in PostgreSQL.

Idempotency:
    Uses INSERT ... ON CONFLICT (event_date, event_type) DO UPDATE, so
    re-running this script for the same date always converges on the same
    final state instead of duplicating or erroring out on rerun.

Usage:
    python load_to_postgres.py --execution-date 2026-06-20
"""

import argparse
import io
import os
import sys
import tempfile

import boto3
import pandas as pd
import psycopg2
import psycopg2.extras
from botocore.client import Config


def get_s3_client():
    endpoint_url = os.environ.get("MINIO_ENDPOINT", "http://minio:9000")
    access_key = os.environ.get("MINIO_ROOT_USER", "minioadmin")
    secret_key = os.environ.get("MINIO_ROOT_PASSWORD", "minioadmin")
    return boto3.client(
        "s3",
        endpoint_url=endpoint_url,
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
        config=Config(signature_version="s3v4"),
        region_name="us-east-1",
    )


def get_pg_connection():
    return psycopg2.connect(
        host=os.environ.get("POSTGRES_HOST", "postgres"),
        port=os.environ.get("POSTGRES_PORT", "5432"),
        dbname=os.environ.get("POSTGRES_DB", "warehouse"),
        user=os.environ.get("POSTGRES_USER", "airflow"),
        password=os.environ.get("POSTGRES_PASSWORD", ""),
    )


def list_gold_parquet_keys(s3, bucket: str, execution_date: str) -> list:
    """List every Parquet object under the gold partition for this date."""
    prefix = f"daily_business_metrics/event_date={execution_date}/"
    keys = []
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            if obj["Key"].endswith(".parquet"):
                keys.append(obj["Key"])
    return keys


def download_and_concat_parquet(s3, bucket: str, keys: list) -> pd.DataFrame:
    frames = []
    with tempfile.TemporaryDirectory() as tmp_dir:
        for key in keys:
            local_path = os.path.join(tmp_dir, os.path.basename(key))
            s3.download_file(bucket, key, local_path)
            frames.append(pd.read_parquet(local_path))
    if not frames:
        return pd.DataFrame(columns=["event_date", "event_type", "total_events", "total_revenue", "avg_price"])
    return pd.concat(frames, ignore_index=True)


UPSERT_SQL = """
    INSERT INTO daily_business_metrics
        (event_date, event_type, total_events, total_revenue, avg_price)
    VALUES %s
    ON CONFLICT (event_date, event_type)
    DO UPDATE SET
        total_events  = EXCLUDED.total_events,
        total_revenue = EXCLUDED.total_revenue,
        avg_price     = EXCLUDED.avg_price,
        updated_at    = NOW();
"""


def upsert_dataframe(df: pd.DataFrame):
    if df.empty:
        print("[load_to_postgres] No rows to load, skipping upsert.")
        return 0

    records = [
        (
            row["event_date"],
            row["event_type"],
            int(row["total_events"]),
            float(row["total_revenue"]),
            float(row["avg_price"]) if pd.notnull(row["avg_price"]) else None,
        )
        for _, row in df.iterrows()
    ]

    conn = get_pg_connection()
    try:
        with conn.cursor() as cur:
            psycopg2.extras.execute_values(cur, UPSERT_SQL, records)
        conn.commit()
    finally:
        conn.close()

    return len(records)


def run(execution_date: str, gold_bucket: str):
    s3 = get_s3_client()

    keys = list_gold_parquet_keys(s3, gold_bucket, execution_date)
    print(f"[load_to_postgres] Found {len(keys)} Parquet object(s) for {execution_date}: {keys}")

    if not keys:
        print(
            f"[load_to_postgres] ERROR: no Gold Parquet files found for event_date={execution_date}. "
            "Did the silver_to_gold Spark job run successfully?",
            file=sys.stderr,
        )
        sys.exit(1)

    df = download_and_concat_parquet(s3, gold_bucket, keys)
    df["event_date"] = pd.to_datetime(execution_date).date()

    n_rows = upsert_dataframe(df)
    print(f"[load_to_postgres] Upserted {n_rows} row(s) into daily_business_metrics for {execution_date}.")


def parse_args():
    parser = argparse.ArgumentParser(description="Load Gold layer Parquet into PostgreSQL with idempotent UPSERT.")
    parser.add_argument("--execution-date", required=True, help="Logical date (YYYY-MM-DD), e.g. Airflow's {{ ds }}.")
    parser.add_argument("--gold-bucket", default=os.environ.get("GOLD_BUCKET", "gold"))
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    run(args.execution_date, args.gold_bucket)
