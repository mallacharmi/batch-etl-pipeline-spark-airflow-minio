# Batch ETL Pipeline — Spark, Airflow, MinIO, Postgres & Streamlit

An end-to-end, fully containerized batch ETL pipeline that ingests synthetic
e-commerce event data, processes it through a **Medallion architecture**
(Bronze → Silver → Gold) using **Apache Spark**, orchestrates everything with
**Apache Airflow**, stores raw/intermediate data in **MinIO** (S3-compatible
object storage), loads business metrics into **PostgreSQL**, and visualizes
the results in a **Streamlit** dashboard.

## Architecture

```mermaid
flowchart LR
    subgraph Orchestration["1. Orchestration — Airflow"]
        A1[Task 1: Generate Raw Data]
        A2[Task 2: Bronze → Silver Spark Job]
        A3[Task 3: DQ Check]
        A4[Task 4: Silver → Gold Spark Job]
        A5[Task 5: Load Gold → Postgres]
        A1 --> A2 --> A3 --> A4 --> A5
    end

    subgraph Lake["3. MinIO Data Lake"]
        Bronze[(Bronze Bucket<br/>Raw JSON)]
        Silver[(Silver Bucket<br/>Cleaned Parquet)]
        Gold[(Gold Bucket<br/>Aggregated Parquet)]
    end

    subgraph Spark["4. Spark Cluster"]
        S1[bronze_to_silver.py]
        S2[silver_to_gold.py]
    end

    DB[(PostgreSQL<br/>Data Warehouse)]
    UI[Streamlit Dashboard]

    A1 -- boto3 upload --> Bronze
    A2 -. submits .-> S1
    S1 -- read --> Bronze
    S1 -- write partitioned parquet --> Silver
    A4 -. submits .-> S2
    S2 -- read --> Silver
    S2 -- write aggregations --> Gold
    A5 -- pandas/boto3 UPSERT --> DB
    DB -- SQL queries --> UI
```

### Component summary

| Layer | Tool | Role |
|---|---|---|
| Orchestration | Apache Airflow | Schedules and sequences all pipeline tasks (`@daily`) |
| Generation | Python + boto3 | Streams synthetic JSONL events into the Bronze bucket |
| Object storage | MinIO | S3-compatible lake holding Bronze / Silver / Gold buckets |
| Processing | Apache Spark (Bitnami) | Schema enforcement, cleaning, partitioning, aggregation |
| Warehouse | PostgreSQL | Stores Gold-layer business metrics for fast SQL access |
| Serving | Streamlit | Interactive dashboard reading directly from Postgres |

## Repository layout

```
.
├── docker-compose.yml          # Orchestrates every service
├── .env.example                 # All required env vars (no real secrets)
├── airflow/
│   ├── Dockerfile               # Custom Airflow image with required providers
│   └── requirements.txt
├── dags/
│   └── etl_pipeline_dag.py      # The 5-task Airflow DAG
├── generator/
│   ├── generate_data.py         # Streaming synthetic event generator
│   └── requirements.txt
├── jobs/
│   ├── bronze_to_silver.py      # PySpark: raw JSON -> cleaned partitioned Parquet
│   └── silver_to_gold.py        # PySpark: Silver Parquet -> aggregated Gold Parquet
├── scripts/
│   ├── load_to_postgres.py      # Idempotent UPSERT loader (boto3 + pandas + psycopg2)
│   └── requirements.txt
├── postgres/
│   └── init.sql                 # Creates daily_business_metrics table + unique constraint
├── streamlit_app/
│   ├── app.py                   # Dashboard (KPIs + 3 charts)
│   ├── Dockerfile
│   └── requirements.txt
├── logs/                        # Airflow logs (mounted volume)
└── plugins/                     # Airflow plugins (mounted volume, empty by default)
```

## Medallion Data Lake Design

- **Bronze (`bronze` bucket)** — immutable, append-only raw JSON events exactly
  as produced by the generator. Never updated or deleted.
- **Silver (`silver` bucket)** — cleaned, strictly-typed, deduplicated data,
  written as Parquet and partitioned by `event_date` for partition pruning.
- **Gold (`gold` bucket)** — aggregated business metrics (`total_events`,
  `total_revenue`, `avg_price` grouped by `event_date` + `event_type`),
  written as Parquet, then loaded into Postgres for serving.

## Idempotency strategy

| Stage | Mechanism |
|---|---|
| Bronze generation | Events are generated with timestamps strictly inside the given `execution_date`; reprocessing the same date is safe because downstream steps only ever touch that date's partition. |
| Silver write | `mode("overwrite")` + `partitionBy("event_date")` + `spark.sql.sources.partitionOverwriteMode = dynamic` — only the target day's partition is replaced, history is untouched. |
| Gold write | Same dynamic partition overwrite strategy, keyed on `event_date`. |
| Postgres load | `INSERT ... ON CONFLICT (event_date, event_type) DO UPDATE ...` — reruns converge to the same final row instead of duplicating or failing. |

## Prerequisites

- Docker Desktop (or Docker Engine + Compose v2)
- **At least 8 GB of RAM** allocated to Docker (Spark + Airflow + Postgres + MinIO together are memory-hungry)
- Ports `5432, 7077, 8081, 8082, 8501, 9000, 9001` free on the host

## Setup

1. **Clone and configure environment variables**

   ```bash
   git clone <your-repo-url>
   cd batch-etl-pipeline
   cp .env.example .env
   # Edit .env and set real passwords / secret key:
   #   python -c "import secrets; print(secrets.token_hex(16))"   # for AIRFLOW_SECRET_KEY
   ```

2. **Build and start the entire stack**

   ```bash
   docker compose up -d --build
   ```

   This will, in order:
   - Start Postgres and MinIO, waiting for health checks to pass
   - Run `minio-mc` to auto-provision the `bronze`, `silver`, `gold` buckets
   - Start the Spark master + worker
   - Run `airflow-init` (DB migration, admin user, and Connections setup), then exit
   - Start the Airflow webserver and scheduler
   - Build and start the Streamlit dashboard

3. **Verify everything is healthy**

   ```bash
   docker compose ps
   ```

   All services should show `running (healthy)` or `running` (containers with
   no healthcheck, like `spark-worker` and `airflow-scheduler`, will simply
   show `Up`). `minio-mc` and `airflow-init` are expected to exit with code 0
   after completing their one-time setup.

4. **Access the UIs**

   | Service | URL | Credentials |
   |---|---|---|
   | Airflow | http://localhost:8081 | `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD` from `.env` |
   | MinIO Console | http://localhost:9001 | `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD` from `.env` |
   | Spark Master UI | http://localhost:8082 | — |
   | Streamlit Dashboard | http://localhost:8501 | — |
   | PostgreSQL | `localhost:5432` | `POSTGRES_USER` / `POSTGRES_PASSWORD` from `.env` |

5. **Trigger the pipeline**

   In the Airflow UI, unpause and trigger the `batch_etl_pipeline` DAG (or
   from the CLI):

   ```bash
   docker compose exec airflow-webserver airflow dags trigger batch_etl_pipeline
   ```

   Watch progress in the Airflow Grid/Graph view. A full run (1,000,000
   generated records) typically takes a few minutes depending on host
   resources.

6. **View the results**

   Once the DAG completes, refresh http://localhost:8501 to see the KPI
   metrics, revenue trend, event-volume trend, and event-type distribution
   chart populated from the `daily_business_metrics` table.

## Validation commands

```bash
# 1. Confirm all containers are up
docker compose ps

# 2. Confirm Medallion buckets exist in MinIO
docker compose exec minio-mc mc ls myminio

# 3. Confirm Bronze data landed for a given date
docker compose exec minio-mc mc ls myminio/bronze/events/2026-06-20/

# 4. Confirm Silver partition exists and is non-empty
docker compose exec minio-mc mc ls myminio/silver/events_data/event_date=2026-06-20/

# 5. Confirm Gold aggregates exist
docker compose exec minio-mc mc ls myminio/gold/daily_business_metrics/event_date=2026-06-20/

# 6. Query the warehouse table directly
docker compose exec postgres psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" \
  -c "SELECT * FROM daily_business_metrics ORDER BY event_date DESC LIMIT 10;"

# 7. List Airflow DAGs and confirm the pipeline is registered
docker compose exec airflow-webserver airflow dags list

# 8. Check task-level status for the most recent run
docker compose exec airflow-webserver airflow tasks states-for-dag-run batch_etl_pipeline <run_id>
```

## Re-running / backfilling a specific date

```bash
docker compose exec airflow-webserver airflow dags backfill \
  -s 2026-06-18 -e 2026-06-20 batch_etl_pipeline
```

Because every stage is idempotent, this is always safe to re-run.

## Tearing down

```bash
docker compose down            # stop containers, keep volumes (data persists)
docker compose down -v         # stop containers AND wipe all volumes/data
```

## Troubleshooting

See the task's FAQ for common issues (S3A filesystem not found, Spark OOM,
Docker networking `Connection refused`, partition overwrite wiping history,
passing `{{ ds }}` into PySpark, and Streamlit `localhost` vs `postgres`
hostname issues). The fixes for all of these are already implemented in this
repository:

- **S3A / MinIO connectivity**: `hadoop-aws` and `aws-java-sdk-bundle` are
  pre-downloaded into `/opt/spark-jars/` **at image build time** (see
  `airflow/Dockerfile`) and passed to every `SparkSubmitOperator` via `--jars`.
  This is deliberately *not* done via Spark's `--packages` flag, which
  re-resolves dependencies from Maven Central over the network on every
  single task run — a real source of flaky failures on slow/unstable
  connections. Baking the jars in once at build time makes every DAG run
  fully deterministic afterward.
- **JVM availability**: the official `apache/airflow` image ships no JDK at
  all. `default-jdk-headless` is installed in `airflow/Dockerfile` and
  `JAVA_HOME`/`PATH` are set accordingly — without this, `spark-submit` fails
  instantly with "JAVA_HOME is not set".
- **Spark cluster image**: uses the official `spark:3.5.8-python3` image
  (Apache's own Docker Official Image), not `bitnami/spark`. Bitnami moved
  nearly all of its images behind a paid subscription in 2026, so
  `bitnami/spark:*` tags are no longer pullable for free.
- **PySpark/cluster version match**: `pyspark==3.5.8` is pinned explicitly in
  `airflow/requirements.txt` to exactly match the `spark:3.5.8-python3`
  cluster image. Leaving this unpinned lets pip install the newest PySpark
  release, which can silently mismatch the standalone cluster's protocol
  version.
- **Spark connection format**: the `spark_default` Airflow connection is
  created with `--conn-host 'spark-master' --conn-port 7077` (not the full
  `spark://spark-master:7077` URL as the host) — Airflow's `spark` connection
  type already prepends the `spark://` scheme itself, so passing the full URL
  as the host produces a malformed double-prefixed master URL.
- All inter-service hostnames (`postgres`, `minio`, `spark-master`) use Docker
  Compose service names, never `localhost`.
- Spark executor/driver memory is set via `conf` on the `SparkSubmitOperator`
  tasks; increase `spark.executor.memory` / `spark.driver.memory` further if
  you hit OOM errors on a memory-constrained host.

### If you still hit a stuck/stale container name conflict

If `docker compose up` ever complains a container name is already in use
(common after an interrupted `down -v`), force-remove the specific stragglers
and retry:

```bash
docker rm -f postgres minio minio-mc spark-master spark-worker airflow-init airflow-webserver airflow-scheduler streamlit
docker compose up -d --build
```

## Security notes

- No credentials are hardcoded anywhere in DAGs, PySpark scripts, or the
  Streamlit app — everything is read from environment variables or Airflow
  Connections (`minio_s3_conn`, `postgres_dw_conn`, `spark_default`), which
  are created once by `airflow-init` from the values in `.env`.
- `.env` is excluded via `.gitignore`; only `.env.example` (with placeholder
  values) is committed.
