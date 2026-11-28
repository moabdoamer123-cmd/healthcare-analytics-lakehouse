import os
import json
import requests
import time
import uuid
import psycopg2
import boto3
from botocore.exceptions import ClientError, EndpointConnectionError
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

# Default Retries and Scheduling Config
default_args = {
    "owner": "Mo Amer",
    "depends_on_past": False,
    "start_date": datetime(2026, 1, 1),
    "email": ["mo.abdo.amer123@gmail.com"],   
    "email_on_failure": True,                  
    "email_on_retry": False,
    "retries": 3,
    "retry_delay": timedelta(minutes=1),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=5),
}

# Python Callables for Lightweight Checks & API Triggers

def run_pre_run_checks():
    """
    Verify Neon connectivity, MinIO liveness and bucket availability.

    Non-empty environment variables prove configuration, not connectivity, so
    every dependency is actually contacted here before Spark starts.
    """
    print("🔍 Executing Pre-run Health Checks...")

    neon_host = os.getenv("NEON_HOST")
    neon_port = os.getenv("NEON_PORT", "5432")
    neon_db = os.getenv("NEON_DB")
    neon_user = os.getenv("NEON_USER")
    neon_password = os.getenv("NEON_PASSWORD")
    minio_endpoint = os.getenv("MINIO_ENDPOINT")
    minio_access_key = os.getenv("MINIO_ACCESS_KEY")
    minio_secret_key = os.getenv("MINIO_SECRET_KEY")
    bucket_name = os.getenv("MINIO_BUCKET", "hmd-lakehouse")
    iceberg_rest_uri = os.getenv("ICEBERG_REST_URI", "http://iceberg-rest:8181")

    required = {
        "NEON_HOST": neon_host, "NEON_DB": neon_db, "NEON_USER": neon_user,
        "NEON_PASSWORD": neon_password, "MINIO_ENDPOINT": minio_endpoint,
        "MINIO_ACCESS_KEY": minio_access_key, "MINIO_SECRET_KEY": minio_secret_key,
        "ICEBERG_REST_URI": iceberg_rest_uri,
    }
    missing = [name for name, val in required.items() if not val]
    if missing:
        raise ValueError(f"❌ Missing required environment variables: {', '.join(missing)}")

    # 1. Neon Postgres CONNECTIVITY — a real connection + query, not a string check.
    try:
        conn = psycopg2.connect(
            host=neon_host, port=neon_port, dbname=neon_db,
            user=neon_user, password=neon_password,
            sslmode="require", connect_timeout=10,
        )
        conn.cursor().execute("SELECT 1;")
        conn.close()
        print(f"✅ Neon Postgres reachable at {neon_host}")
    except Exception as e:
        raise ConnectionError(f"❌ Neon Postgres connectivity check failed: {e}")

    # 2. MinIO SERVER HEALTH — MinIO's standard liveness probe endpoint.
    try:
        resp = requests.get(f"{minio_endpoint}/minio/health/live", timeout=10)
        if resp.status_code != 200:
            raise ConnectionError(f"unexpected status code {resp.status_code}")
        print(f"✅ MinIO server healthy at {minio_endpoint}")
    except Exception as e:
        raise ConnectionError(f"❌ MinIO health check failed: {e}")

    # 3. BUCKET AVAILABILITY — create target bucket automatically if it doesn't exist
    try:
        s3 = boto3.client(
            "s3",
            endpoint_url=minio_endpoint,
            aws_access_key_id=minio_access_key,
            aws_secret_access_key=minio_secret_key,
        )
        try:
            s3.head_bucket(Bucket=bucket_name)
            print(f"✅ Bucket '{bucket_name}' exists and is reachable")
        except ClientError:
            print(f"⚠️ Bucket '{bucket_name}' not found. Creating it now...")
            s3.create_bucket(Bucket=bucket_name)
            print(f"✅ Bucket '{bucket_name}' created successfully!")
    except Exception as e:
        raise ConnectionError(f"❌ Failed to verify or create bucket '{bucket_name}': {e}")

    # 4. Iceberg REST catalog.
    # Bronze, Silver and Gold all read/write through this catalog, so the run
    # must not start if it is unreachable (every Spark job would fail later).
    try:
        resp = requests.get(f"{iceberg_rest_uri}/v1/config", timeout=10)
        if resp.status_code != 200:
            raise ConnectionError(f"unexpected status code {resp.status_code}")
        catalog = os.getenv("ICEBERG_CATALOG", "lakehouse")
        print(f"✅ Iceberg REST catalog reachable at {iceberg_rest_uri} (catalog: {catalog})")
    except Exception as e:
        raise ConnectionError(f"❌ Iceberg REST catalog check failed: {e}")


def _require_guid(name, value):
    """
    Validate a GUID here so a malformed environment variable is reported by
    name instead of surfacing later as a provider-side `BadRequest`.
    """
    try:
        uuid.UUID(str(value))
    except (ValueError, AttributeError, TypeError):
        raise ValueError(f"{name} is not a valid GUID: {value!r}") from None


def _refresh_failure_detail(entry):
    """Human-readable reason from a refresh-history entry."""
    raw = entry.get("serviceExceptionJson")
    if not raw:
        return "no error details returned by Power BI"
    try:
        data = json.loads(raw)
    except (TypeError, json.JSONDecodeError):
        return str(raw)
    code = data.get("errorCode")
    message = data.get("errorDescription") or data.get("message")
    if code and message:
        return f"{code}: {message}"
    return message or code or str(raw)


def trigger_power_bi_refresh():
    """Trigger the semantic model refresh and poll until it reaches a final status."""
    print("🚀 Initiating Power BI Semantic Model Refresh...")

    tenant_id = os.getenv("POWERBI_TENANT_ID")
    client_id = os.getenv("POWERBI_CLIENT_ID")
    client_secret = os.getenv("POWERBI_CLIENT_SECRET")
    dataset_id = os.getenv("POWERBI_DATASET_ID")
    workspace_id = os.getenv("POWERBI_WORKSPACE_ID")

    if not all([tenant_id, client_id, client_secret, dataset_id]):
        print("⚠️ Power BI Credentials not fully configured in .env. Skipping API call for local dry-run.")
        return

    _require_guid("POWERBI_TENANT_ID", tenant_id)
    _require_guid("POWERBI_CLIENT_ID", client_id)
    _require_guid("POWERBI_DATASET_ID", dataset_id)
    if workspace_id:
        _require_guid("POWERBI_WORKSPACE_ID", workspace_id)

    # 1. Fetch OAuth Access Token
    token_url = f"https://login.microsoftonline.com/{tenant_id}/oauth2/v2.0/token"
    token_data = {
        "grant_type": "client_credentials",
        "client_id": client_id,
        "client_secret": client_secret,
        "scope": "https://analysis.windows.net/powerbi/api/.default",
    }
    token_res = requests.post(token_url, data=token_data, timeout=30)
    token_res.raise_for_status()
    access_token = token_res.json().get("access_token")

    # 2. Trigger Refresh using Group Endpoint (Workspace explicit URL)
    if workspace_id:
        refresh_url = f"https://api.powerbi.com/v1.0/myorg/groups/{workspace_id}/datasets/{dataset_id}/refreshes"
    else:
        refresh_url = f"https://api.powerbi.com/v1.0/myorg/datasets/{dataset_id}/refreshes"

    headers = {"Authorization": f"Bearer {access_token}"}
    refresh_res = requests.post(refresh_url, headers=headers, timeout=30)
    refresh_res.raise_for_status()
    print("      ✅ Power BI refresh triggered via API")

    # Step 3: Poll refresh status until completed or failed
    max_retries = 60  # 5 minutes timeout (30 sec * 60)
    retry_interval = 5  # seconds

    for attempt in range(1, max_retries + 1):
        time.sleep(retry_interval)
        status_response = requests.get(refresh_url, headers=headers, timeout=30)
        status_response.raise_for_status()
        payload = status_response.json()

        # The refresh-history endpoint returns {"value": [...]}; a bare list is
        # accepted too.
        if isinstance(payload, dict):
            history = payload.get("value") or []
        else:
            history = payload or []

        if not history:
            print(f"      ⏳ No refresh history yet (attempt {attempt}/{max_retries}, sleeping {retry_interval}s)")
            continue

        # The API does not guarantee an order, so pick the newest entry by
        # startTime (ISO-8601 UTC sorts lexicographically) instead of trusting
        # the array position — the last element may be the oldest refresh.
        latest = max(history, key=lambda entry: entry.get("startTime") or "")
        status = latest.get("status", "Unknown")

        if status == "Completed":
            finish_time = latest.get("finishTime", "unknown")
            duration = latest.get("frameDurationInMs", 0) / 1000
            print(f"      ✅ Power BI refresh COMPLETED in {duration:.1f}s ({finish_time})")
            return True
        elif status == "Failed":
            # The reason is nested in serviceExceptionJson as
            # {errorCode, errorDescription}.
            raise Exception(
                f"Power BI refresh FAILED: {_refresh_failure_detail(latest)}"
            )
        else:
            # In-progress statuses: Queued, NotStarted, Running, New
            print(f"      ⏳ Refresh in {status} (attempt {attempt}/{max_retries}, sleeping {retry_interval}s)")

    # If we exit the loop, we reached max retries without completion
    raise Exception(f"Power BI refresh timed out after {max_retries} retries ({max_retries * retry_interval}s)")



# DAG Pipeline Definition

with DAG(
    dag_id="hmd_medallion_etl_pipeline",
    default_args=default_args,
    description="Orchestrates End-to-End Healthcare Analytics Lakehouse (Bronze -> Silver -> Gold)",
    schedule_interval="@daily",
    catchup=False,
    tags=["pyspark", "minio", "medallion", "healthcare"],
) as dag:

    # Task 1: Pre-run Check
    t1_pre_run_check = PythonOperator(
        task_id="pre_run_check",
        python_callable=run_pre_run_checks,
    )

    # Task 2: PySpark Extraction (Neon DB -> MinIO Bronze)
    t2_pyspark_extraction = BashOperator(
        task_id="pyspark_extraction",
        bash_command="python /opt/airflow/scripts/01_bronze_ingestion.py",
    )

    # Task 3: Data Quality Rules (Bronze -> Silver & Quarantine)
    t3_data_quality_rules = BashOperator(
        task_id="data_quality_rules",
        bash_command="python /opt/airflow/scripts/02_silver_ingestion.py",
    )

    # Task 4: Gold Transformations (Silver -> Gold Dimensional Model)
    t4_gold_transformations = BashOperator(
        task_id="gold_transformations",
        bash_command="python /opt/airflow/scripts/03_gold_transformation.py",
    )

    # Task 5: Reconciliation Checks
    t5_reconciliation_checks = BashOperator(
        task_id="reconciliation_checks",
        bash_command="python /opt/airflow/scripts/04_reconciliation_checks.py",
    )

    # Task 6: Iceberg maintenance — compacts small files (rewrite_data_files) and expires old snapshots
    # (expire_snapshots) for every table in bronze/silver/gold. Runs after a
    # successful reconciliation and before the BI refresh, so the report never
    # reads a dataset that is being compacted.
    t6_iceberg_maintenance = BashOperator(
        task_id="iceberg_maintenance",
        bash_command="python /opt/airflow/scripts/07_iceberg_maintenance.py",
    )

    # Task 7: Power BI Refresh Trigger
    t7_power_bi_refresh = PythonOperator(
        task_id="power_bi_refresh",
        python_callable=trigger_power_bi_refresh,
    )


    # Execution Order

    (
        t1_pre_run_check
        >> t2_pyspark_extraction
        >> t3_data_quality_rules
        >> t4_gold_transformations
        >> t5_reconciliation_checks
        >> t6_iceberg_maintenance
        >> t7_power_bi_refresh
    )
