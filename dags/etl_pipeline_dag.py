"""
etl_pipeline_dag.py
--------------------
End-to-end orchestration of the batch ETL pipeline:

    1. generate_raw_data        -> PythonOperator, runs generate_data.py logic
    2. bronze_to_silver_etl      -> SparkSubmitOperator
    3. silver_data_quality_check -> PythonOperator (fails the run if Silver
                                     partition is missing/empty)
    4. silver_to_gold_etl        -> SparkSubmitOperator
    5. load_gold_to_postgres     -> PythonOperator (idempotent UPSERT)

All credentials are retrieved from Airflow Connections / environment
variables injected by docker-compose — nothing is hardcoded here.
"""

from __future__ import annotations

import os
import subprocess
import sys
from datetime import datetime, timedelta

from airflow import DAG
from airflow.hooks.base import BaseHook
from airflow.operators.python import PythonOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

# ---------------------------------------------------------------------------
# Paths (matching the volume mounts defined in docker-compose.yml)
# ---------------------------------------------------------------------------
GENERATOR_SCRIPT_DIR = "/opt/airflow/generator"
SCRIPTS_DIR = "/opt/airflow/scripts"
JOBS_DIR = "/opt/airflow/jobs"

BRONZE_BUCKET = os.environ.get("BRONZE_BUCKET", "bronze")
SILVER_BUCKET = os.environ.get("SILVER_BUCKET", "silver")
GOLD_BUCKET = os.environ.get("GOLD_BUCKET", "gold")

SPARK_JARS = "/opt/spark-jars/hadoop-aws-3.3.4.jar,/opt/spark-jars/aws-java-sdk-bundle-1.12.262.jar"

default_args = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=3),
    "depends_on_past": False,
}


def _get_minio_connection_details() -> dict:
    """Pull MinIO credentials from the Airflow Connection (no hardcoded secrets)."""
    conn = BaseHook.get_connection("minio_s3_conn")
    extra = conn.extra_dejson
    return {
        "endpoint_url": extra.get("endpoint_url"),
        "aws_access_key_id": extra.get("aws_access_key_id"),
        "aws_secret_access_key": extra.get("aws_secret_access_key"),
    }


def generate_raw_data_callable(**context):
    """Task 1: invoke the synthetic data generator for this logical date."""
    execution_date = context["ds"]
    minio = _get_minio_connection_details()

    env = os.environ.copy()
    env["MINIO_ENDPOINT"] = minio["endpoint_url"]
    env["MINIO_ROOT_USER"] = minio["aws_access_key_id"]
    env["MINIO_ROOT_PASSWORD"] = minio["aws_secret_access_key"]

    cmd = [
        sys.executable,
        os.path.join(GENERATOR_SCRIPT_DIR, "generate_data.py"),
        "--execution-date", execution_date,
        "--num-records", "1000000",
        "--bucket", BRONZE_BUCKET,
        "--output-dir", f"/tmp/bronze_staging/{execution_date}",
    ]
    print(f"[generate_raw_data] Running: {' '.join(cmd)}")
    result = subprocess.run(cmd, env=env, capture_output=True, text=True)
    print(result.stdout)
    if result.returncode != 0:
        print(result.stderr, file=sys.stderr)
        raise RuntimeError(f"generate_data.py failed with exit code {result.returncode}")


def silver_data_quality_check_callable(**context):
    """
    Task 3: assert that the Silver partition for this execution date exists
    and is non-empty in MinIO before allowing the pipeline to continue.
    """
    import boto3
    from botocore.client import Config

    execution_date = context["ds"]
    minio = _get_minio_connection_details()

    s3 = boto3.client(
        "s3",
        endpoint_url=minio["endpoint_url"],
        aws_access_key_id=minio["aws_access_key_id"],
        aws_secret_access_key=minio["aws_secret_access_key"],
        config=Config(signature_version="s3v4"),
        region_name="us-east-1",
    )

    prefix = f"events_data/event_date={execution_date}/"
    response = s3.list_objects_v2(Bucket=SILVER_BUCKET, Prefix=prefix)
    contents = response.get("Contents", [])
    parquet_files = [obj for obj in contents if obj["Key"].endswith(".parquet")]

    print(f"[dq_check] Found {len(parquet_files)} Parquet file(s) under s3://{SILVER_BUCKET}/{prefix}")

    if len(parquet_files) == 0:
        raise Exception(
            f"Data quality check FAILED: no Parquet files found in Silver layer "
            f"for event_date={execution_date} (prefix={prefix}). Halting pipeline."
        )

    total_bytes = sum(obj["Size"] for obj in parquet_files)
    if total_bytes == 0:
        raise Exception(
            f"Data quality check FAILED: Silver partition for {execution_date} "
            f"exists but contains zero bytes of data."
        )

    print(f"[dq_check] PASSED — {len(parquet_files)} file(s), {total_bytes} bytes total.")


def load_gold_to_postgres_callable(**context):
    """Task 5: run the idempotent UPSERT loader script."""
    execution_date = context["ds"]
    pg_conn = BaseHook.get_connection("postgres_dw_conn")
    minio = _get_minio_connection_details()

    env = os.environ.copy()
    env["MINIO_ENDPOINT"] = minio["endpoint_url"]
    env["MINIO_ROOT_USER"] = minio["aws_access_key_id"]
    env["MINIO_ROOT_PASSWORD"] = minio["aws_secret_access_key"]
    env["POSTGRES_HOST"] = pg_conn.host
    env["POSTGRES_PORT"] = str(pg_conn.port or 5432)
    env["POSTGRES_DB"] = pg_conn.schema
    env["POSTGRES_USER"] = pg_conn.login
    env["POSTGRES_PASSWORD"] = pg_conn.password

    cmd = [
        sys.executable,
        os.path.join(SCRIPTS_DIR, "load_to_postgres.py"),
        "--execution-date", execution_date,
        "--gold-bucket", GOLD_BUCKET,
    ]
    print(f"[load_gold_to_postgres] Running: {' '.join(cmd)}")
    result = subprocess.run(cmd, env=env, capture_output=True, text=True)
    print(result.stdout)
    if result.returncode != 0:
        print(result.stderr, file=sys.stderr)
        raise RuntimeError(f"load_to_postgres.py failed with exit code {result.returncode}")


with DAG(
    dag_id="batch_etl_pipeline",
    description="Bronze -> Silver -> Gold -> Postgres batch ETL with Spark + MinIO + Airflow",
    default_args=default_args,
    schedule_interval="@daily",
    start_date=datetime(2026, 6, 1),
    catchup=False,
    max_active_runs=1,
    tags=["etl", "spark", "minio", "medallion"],
) as dag:

    generate_task = PythonOperator(
        task_id="generate_raw_data",
        python_callable=generate_raw_data_callable,
    )

    bronze_to_silver_task = SparkSubmitOperator(
        task_id="bronze_to_silver_etl",
        application=os.path.join(JOBS_DIR, "bronze_to_silver.py"),
        conn_id="spark_default",
        application_args=["--execution-date", "{{ ds }}", "--bronze-bucket", BRONZE_BUCKET, "--silver-bucket", SILVER_BUCKET],
        jars=SPARK_JARS,
        conf={
            "spark.executor.memory": "2g",
            "spark.driver.memory": "2g",
        },
        env_vars={
            "MINIO_ENDPOINT": "{{ conn.minio_s3_conn.extra_dejson['endpoint_url'] }}",
            "MINIO_ROOT_USER": "{{ conn.minio_s3_conn.extra_dejson['aws_access_key_id'] }}",
            "MINIO_ROOT_PASSWORD": "{{ conn.minio_s3_conn.extra_dejson['aws_secret_access_key'] }}",
        },
        verbose=False,
    )

    dq_check_task = PythonOperator(
        task_id="silver_data_quality_check",
        python_callable=silver_data_quality_check_callable,
    )

    silver_to_gold_task = SparkSubmitOperator(
        task_id="silver_to_gold_etl",
        application=os.path.join(JOBS_DIR, "silver_to_gold.py"),
        conn_id="spark_default",
        application_args=["--execution-date", "{{ ds }}", "--silver-bucket", SILVER_BUCKET, "--gold-bucket", GOLD_BUCKET],
        jars=SPARK_JARS,
        conf={
            "spark.executor.memory": "2g",
            "spark.driver.memory": "2g",
        },
        env_vars={
            "MINIO_ENDPOINT": "{{ conn.minio_s3_conn.extra_dejson['endpoint_url'] }}",
            "MINIO_ROOT_USER": "{{ conn.minio_s3_conn.extra_dejson['aws_access_key_id'] }}",
            "MINIO_ROOT_PASSWORD": "{{ conn.minio_s3_conn.extra_dejson['aws_secret_access_key'] }}",
        },
        verbose=False,
    )

    load_postgres_task = PythonOperator(
        task_id="load_gold_to_postgres",
        python_callable=load_gold_to_postgres_callable,
    )

    # ------------------------------------------------------------------
    # Dependency chain (strict execution order)
    # ------------------------------------------------------------------
    generate_task >> bronze_to_silver_task >> dq_check_task >> silver_to_gold_task >> load_postgres_task
