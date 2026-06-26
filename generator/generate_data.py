"""
generate_data.py
----------------
Generates synthetic e-commerce event data and uploads it to the MinIO
"bronze" bucket as newline-delimited JSON (JSONL).

Design goals:
  * Memory-efficient: never holds more than BATCH_SIZE records in memory.
  * Idempotent w.r.t. the pipeline: all events generated in a single run
    carry timestamps that fall strictly within the given --execution-date,
    so re-running this script for the same date always represents
    "the data for that day" (the downstream Spark job overwrites only
    that day's partition, so duplicate bronze files for the same date are
    safe to re-process).
  * Compatible with both local execution and Airflow's PythonOperator.

Usage:
    python generate_data.py --execution-date 2026-06-20 --num-records 1000000
"""

import argparse
import json
import os
import random
import sys
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

import boto3
from botocore.client import Config

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
BATCH_SIZE = 100_000  # records buffered before each flush-to-disk
EVENT_TYPES = ["view_item", "add_to_cart", "checkout", "purchase"]
EVENT_TYPE_WEIGHTS = [0.55, 0.25, 0.12, 0.08]  # realistic funnel drop-off
PRODUCT_CATALOG_SIZE = 500
USER_POOL_SIZE = 50_000


def get_s3_client():
    """Build a boto3 S3 client pointed at the local MinIO endpoint."""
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


def random_timestamp_for_date(execution_date: datetime) -> str:
    """Return a random ISO-8601 UTC timestamp strictly within execution_date."""
    start_of_day = execution_date.replace(hour=0, minute=0, second=0, microsecond=0)
    random_seconds = random.randint(0, 86399)
    ts = start_of_day + timedelta(seconds=random_seconds)
    return ts.strftime("%Y-%m-%dT%H:%M:%SZ")


def generate_record(execution_date: datetime) -> dict:
    """Generate a single synthetic event record."""
    event_type = random.choices(EVENT_TYPES, weights=EVENT_TYPE_WEIGHTS, k=1)[0]

    # Occasionally inject "dirty" data so the Silver-layer cleaning logic
    # in bronze_to_silver.py has something real to filter/clean.
    price = round(random.uniform(2.5, 750.0), 2)
    if random.random() < 0.002:
        price = -price  # invalid negative price, ~0.2% of records

    user_id = random.randint(1, USER_POOL_SIZE)
    if random.random() < 0.001:
        user_id = None  # invalid/missing user_id, ~0.1% of records

    return {
        "event_id": str(uuid.uuid4()),
        "timestamp": random_timestamp_for_date(execution_date),
        "user_id": user_id,
        "event_type": event_type,
        "product_id": f"PROD-{random.randint(1, PRODUCT_CATALOG_SIZE):04d}",
        "price": price,
    }


def generate_and_upload(execution_date_str: str, num_records: int, bucket: str, output_dir: str):
    execution_date = datetime.strptime(execution_date_str, "%Y-%m-%d").replace(tzinfo=timezone.utc)
    Path(output_dir).mkdir(parents=True, exist_ok=True)

    s3 = get_s3_client()
    uploaded_files = []

    total_batches = (num_records + BATCH_SIZE - 1) // BATCH_SIZE
    records_remaining = num_records

    for batch_idx in range(total_batches):
        batch_count = min(BATCH_SIZE, records_remaining)
        records_remaining -= batch_count

        local_filename = f"raw_events_{execution_date_str}_batch_{batch_idx + 1}.json"
        local_path = os.path.join(output_dir, local_filename)

        # Stream-write JSONL: one JSON object per line, never holding the
        # full batch as a list of dicts longer than necessary.
        with open(local_path, "w") as f:
            for _ in range(batch_count):
                record = generate_record(execution_date)
                f.write(json.dumps(record) + "\n")

        # Upload immediately, then we could delete the local copy if disk
        # space is a concern (left in place here for debugging visibility).
        s3_key = f"events/{execution_date_str}/{local_filename}"
        s3.upload_file(local_path, bucket, s3_key)
        uploaded_files.append(s3_key)

        print(
            f"[generate_data] Batch {batch_idx + 1}/{total_batches}: "
            f"wrote {batch_count} records -> uploaded to s3://{bucket}/{s3_key}"
        )

    print(f"[generate_data] Done. {num_records} total records uploaded across "
          f"{len(uploaded_files)} file(s) for execution date {execution_date_str}.")
    return uploaded_files


def parse_args():
    parser = argparse.ArgumentParser(description="Generate synthetic e-commerce events and upload to MinIO bronze bucket.")
    parser.add_argument(
        "--execution-date",
        required=True,
        help="Logical date (YYYY-MM-DD) that generated events should fall within. "
             "When run from Airflow this is normally Airflow's {{ ds }} macro.",
    )
    parser.add_argument(
        "--num-records",
        type=int,
        default=1_000_000,
        help="Total number of synthetic records to generate (default: 1,000,000).",
    )
    parser.add_argument(
        "--bucket",
        default=os.environ.get("BRONZE_BUCKET", "bronze"),
        help="Target MinIO bucket for the raw JSON data (default: env BRONZE_BUCKET or 'bronze').",
    )
    parser.add_argument(
        "--output-dir",
        default="/tmp/bronze_staging",
        help="Local scratch directory used before uploading to MinIO.",
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    try:
        generate_and_upload(
            execution_date_str=args.execution_date,
            num_records=args.num_records,
            bucket=args.bucket,
            output_dir=args.output_dir,
        )
    except Exception as exc:
        print(f"[generate_data] FAILED: {exc}", file=sys.stderr)
        sys.exit(1)
