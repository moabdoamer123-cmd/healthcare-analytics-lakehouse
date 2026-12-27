import os
import re
import json
import requests
import time
import uuid
import psycopg2
import boto3
from botocore.exceptions import ClientError, EndpointConnectionError
from datetime import datetime, timedelta
from pathlib import Path
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

def notify_failure(context):
    """Post a failure alert to ALERT_WEBHOOK_URL when it is set.

    The body is JSON with a ``text`` field, which Slack incoming webhooks,
    Mattermost and Google Chat accept. When ALERT_WEBHOOK_URL is empty nothing
    is sent and False is returned. A failed POST is only printed: the task has
    already failed with its real error, and the alert must not replace it.
    """
    webhook_url = os.getenv("ALERT_WEBHOOK_URL")
    if not webhook_url:
        return False

    ti = context.get("task_instance")
    dag_id = (
        getattr(context.get("dag"), "dag_id", None)
        or context.get("dag_id")
        or os.getenv("AIRFLOW_CTX_DAG_ID", "hmd_medallion_etl_pipeline")
    )
    task_id = getattr(ti, "task_id", None) or context.get("task_id") or "unknown"
    run_id = getattr(ti, "run_id", None) or context.get("run_id") or "unknown"
    log_url = getattr(ti, "log_url", None) or context.get("log_url") or ""
    exception = context.get("exception")
    if exception is not None:
        error = f"{type(exception).__name__}: {exception}"
    else:
        error = "no exception in context"

    lines = [
        f"Airflow task failed: {dag_id}.{task_id}",
        f"run: {run_id}",
        f"error: {error}",
    ]
    if log_url:
        lines.append(f"log: {log_url}")
    payload = {
        "text": "\n".join(lines),
        "dag_id": dag_id,
        "task_id": task_id,
        "run_id": run_id,
        "error": error,
        "log_url": log_url,
    }

    try:
        response = requests.post(webhook_url, json=payload, timeout=10)
    except requests.RequestException as exc:
        print(f"⚠️ Failure alert could not be sent: {type(exc).__name__}")
        return False
    if response.status_code >= 400:
        print(f"⚠️ Failure alert rejected: HTTP {response.status_code}")
        return False
    print("✅ Failure alert sent")
    return True


# Default Retries and Scheduling Config
default_args = {
    "owner": "Mo Amer",
    "depends_on_past": False,
    "start_date": datetime(2026, 1, 1),
    "email": ["mo.abdo.amer123@gmail.com"],   
    "email_on_failure": True,                  
    "email_on_retry": False,
    # Webhook alert when a task finally fails; email_on_failure needs SMTP_* set.
    "on_failure_callback": notify_failure,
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


POWERBI_SCOPE = "https://analysis.windows.net/powerbi/api/Dataset.ReadWrite.All"
# Mounted from the project root in docker-compose.yaml so a rotated token can be
# written back; the container environment only ever holds the value it started with.
POWERBI_ENV_FILE = Path(os.getenv("POWERBI_ENV_FILE", "/opt/airflow/.env"))

# Azure AD reports the real reason in error_description; these are the ones a
# headless delegated login actually hits, spelled out so the Airflow log says
# what to fix instead of just "invalid_grant".
_AADSTS_REASONS = {
    "AADSTS50076": "multi-factor authentication is required and a scheduled job cannot answer an MFA prompt",
    "AADSTS50079": "the account must enrol in multi-factor authentication first",
    "AADSTS50074": "strong authentication is required by a Conditional Access policy",
    "AADSTS50158": "an external security challenge (Conditional Access) must be completed in a browser",
    "AADSTS50126": "wrong username or password",
    "AADSTS65001": "consent for the Power BI API scope has not been granted for this user",
    "AADSTS70000": "the refresh token is revoked or invalid",
    "AADSTS70008": "the refresh token is expired or was already rotated",
    "AADSTS700082": "the refresh token expired (90-day limit)",
    "AADSTS700084": "the refresh token expired through inactivity",
    "AADSTS7000218": "the app is treated as confidential: enable 'Allow public client flows' on the registration",
    "AADSTS90002": "tenant not found",
}


def _aadsts_code(description):
    """Pull the AADSTSxxxxx code out of an Azure AD error_description."""
    for token in re.split(r"[\s:,]+", description or ""):
        if token.startswith("AADSTS"):
            return token
    return None


def _auth_failure(response):
    """Secret-free one-line reason for a failed token request."""
    try:
        payload = response.json()
    except ValueError:
        return f"HTTP {response.status_code}"
    description = payload.get("error_description") or payload.get("error") or ""
    code = _aadsts_code(description)
    parts = [f"HTTP {response.status_code}"]
    if code:
        parts.append(code)
    if _AADSTS_REASONS.get(code):
        parts.append(_AADSTS_REASONS[code])
    elif description:
        # Keep only the first line: the rest is trace ids / timestamps.
        parts.append(description.strip().splitlines()[0][:300])
    return " | ".join(parts)


def _pbi_error(response):
    """Power BI error message from the response body, without credentials."""
    try:
        payload = response.json()
    except ValueError:
        return (response.text or "").strip()[:300] or "no response body"
    if isinstance(payload, dict):
        error = payload.get("error")
        if isinstance(error, dict):
            return error.get("message") or str(error.get("code") or error)[:300]
        return payload.get("Message") or payload.get("message") or str(payload)[:300]
    return str(payload)[:300]


def _get_delegated_powerbi_token(tenant_id, client_id, username, password, refresh_token):
    """Exchange the user's own credentials for a Power BI access token.

    A service principal cannot reach My workspace (Power BI answers
    `403 API is not accessible for application`), so the refresh has to run as
    the dataset owner. Two delegated grants are supported:

      * POWERBI_REFRESH_TOKEN  — the delegated token obtained once with
        `scripts/powerbi_device_login.py`; survives MFA and is the right choice
        for a scheduled run.
      * POWERBI_USERNAME + POWERBI_PASSWORD — ROPC password grant; only works
        when the account has no MFA / Conditional Access challenge.
    """
    token_url = f"https://login.microsoftonline.com/{tenant_id}/oauth2/v2.0/token"
    scope = f"{POWERBI_SCOPE} offline_access"

    if refresh_token:
        print("🔐 Acquiring delegated Power BI token (refresh_token grant)...")
        grant = {
            "grant_type": "refresh_token",
            "client_id": client_id,
            "refresh_token": refresh_token,
            "scope": scope,
        }
    elif username and password:
        print("🔐 Acquiring delegated Power BI token (password/ROPC grant)...")
        grant = {
            "grant_type": "password",
            "client_id": client_id,
            "username": username,
            "password": password,
            "scope": scope,
        }
    else:
        raise ValueError(
            "Delegated Power BI auth is not configured: set POWERBI_REFRESH_TOKEN, "
            "or POWERBI_USERNAME + POWERBI_PASSWORD in .env"
        )

    token_res = requests.post(token_url, data=grant, timeout=30)
    if token_res.status_code != 200:
        raise PermissionError(f"❌ Power BI token request rejected: {_auth_failure(token_res)}")

    access_token = token_res.json().get("access_token")
    if not access_token:
        raise PermissionError("❌ Power BI token response contained no access_token")

    issued = token_res.json().get("refresh_token")
    if issued and issued != refresh_token:
        # Azure AD invalidates the previous token shortly after issuing a new
        # one, so the rotated value has to be persisted or the next scheduled
        # run fails with invalid_grant. Never log the value itself.
        if _persist_refresh_token(issued):
            print("      ℹ️ Rotated refresh token written back to .env")
        else:
            print("      ⚠️ A rotated refresh token was issued: update POWERBI_REFRESH_TOKEN in .env")
    print("      ✅ Delegated Power BI token acquired")
    return access_token


def _env_file_value(name):
    """Read one key from the mounted .env (the newest rotated credential)."""
    try:
        for line in POWERBI_ENV_FILE.read_text(encoding="utf-8").splitlines():
            key, _, raw = line.partition("=")
            if key.strip() == name:
                return raw.strip().strip('"').strip("'")
    except OSError:
        pass
    return None


def _persist_refresh_token(token):
    """Write a rotated refresh token back to .env; True when it was stored."""
    try:
        lines = POWERBI_ENV_FILE.read_text(encoding="utf-8").splitlines()
        updated, replaced = [], False
        for line in lines:
            if line.split("=", 1)[0].strip() == "POWERBI_REFRESH_TOKEN":
                updated.append(f"POWERBI_REFRESH_TOKEN={token}")
                replaced = True
            else:
                updated.append(line)
        if not replaced:
            updated.append(f"POWERBI_REFRESH_TOKEN={token}")
        POWERBI_ENV_FILE.write_text("\n".join(updated) + "\n", encoding="utf-8")
        return True
    except OSError:
        return False


POWERBI_POLL_INTERVAL = 30  # seconds between status polls
POWERBI_MAX_WAIT = 20 * 60  # 20 minutes before giving up


def _refresh_request_id(response):
    """Request id returned by the refresh call (Location header or request header)."""
    headers = getattr(response, "headers", None) or {}
    for name in ("Location", "location"):
        location = headers.get(name)
        if location:
            tail = str(location).rstrip("/").rsplit("/", 1)[-1]
            if tail:
                return tail
    for name in ("x-ms-request-id", "RequestId", "requestId"):
        value = headers.get(name)
        if value:
            return value
    try:
        payload = response.json()
    except (ValueError, AttributeError):
        return None
    if isinstance(payload, dict):
        return payload.get("requestId") or payload.get("id")
    return None


def _history_entries(payload):
    if isinstance(payload, dict):
        return payload.get("value") or []
    return payload or []


def _refresh_phase(entry):
    """Map Power BI status + extendedStatus to completed / failed / running.

    Power BI often reports status='Unknown' while a refresh is still active,
    with the real progress in extendedStatus. Unknown means still running.
    """
    status = entry.get("status") or "Unknown"
    extended = entry.get("extendedStatus") or ""
    if status in ("Failed", "Cancelled", "Disabled"):
        return "failed"
    if status == "Completed" or extended == "Completed":
        return "completed"
    if extended in ("Failed", "Cancelled"):
        return "failed"
    return "running"


def _find_refresh_entry(entries, request_id):
    if request_id:
        for entry in entries:
            if entry.get("requestId") == request_id:
                return entry
        return None
    if not entries:
        return None
    return max(entries, key=lambda entry: entry.get("startTime") or "")


def _running_refresh_request_id(http, refresh_url, headers, log=print):
    """Request id of the refresh that Power BI says is already executing."""
    try:
        response = http.get(refresh_url, headers=headers, params={"$top": 50}, timeout=30)
        if response.status_code != 200:
            return None
        entries = _history_entries(response.json())
    except Exception as exc:
        log(f"      ⚠️ Could not read refresh history for the running refresh: {type(exc).__name__}")
        return None
    running = [e for e in entries if _refresh_phase(e) == "running"]
    if not running:
        return None
    latest = max(running, key=lambda entry: entry.get("startTime") or "")
    return latest.get("requestId")


def _wait_for_power_bi_refresh(
    http,
    refresh_url,
    headers,
    request_id,
    max_wait=POWERBI_MAX_WAIT,
    poll_interval=POWERBI_POLL_INTERVAL,
    sleep=time.sleep,
    monotonic=time.monotonic,
    log=print,
):
    """Poll the refresh until Completed/Failed, treating Unknown as running."""
    deadline = monotonic() + max_wait
    attempt = 0

    while True:
        attempt += 1
        sleep(poll_interval)
        status_response = http.get(refresh_url, headers=headers, timeout=30)
        if status_response.status_code != 200:
            raise Exception(
                f"❌ Power BI refresh status check failed: HTTP {status_response.status_code} — "
                f"{_pbi_error(status_response)}"
            )
        entries = _history_entries(status_response.json())
        entry = _find_refresh_entry(entries, request_id)

        if entry is None:
            status = "Unknown"
            extended = "not in history yet"
        else:
            status = entry.get("status") or "Unknown"
            extended = entry.get("extendedStatus") or "None"
            if request_id is None and entry.get("requestId"):
                request_id = entry.get("requestId")

        elapsed = max(0, int(max_wait - max(0, deadline - monotonic())))
        log(
            f"      ⏳ Power BI refresh status={status} extendedStatus={extended} "
            f"requestId={request_id or 'unknown'} (attempt {attempt}, elapsed {elapsed}s/{max_wait}s)"
        )

        if entry is not None:
            phase = _refresh_phase(entry)
            if phase == "completed":
                end_time = entry.get("endTime") or entry.get("finishTime") or "unknown"
                duration_ms = entry.get("durationInMs") or entry.get("frameDurationInMs")
                if duration_ms is not None:
                    seconds = f"{float(duration_ms) / 1000:.1f}s"
                else:
                    seconds = "unknown duration"
                log(f"      ✅ Power BI refresh COMPLETED in {seconds} (finished {end_time})")
                return True
            if phase == "failed":
                raise Exception(f"Power BI refresh FAILED: {_refresh_failure_detail(entry)}")

        if monotonic() >= deadline:
            raise Exception(
                f"Power BI refresh timed out after {max_wait}s "
                f"(last status={status}, extendedStatus={extended}, requestId={request_id or 'unknown'})"
            )


def _request_and_wait_power_bi_refresh(
    http,
    refresh_url,
    headers,
    max_wait=POWERBI_MAX_WAIT,
    poll_interval=POWERBI_POLL_INTERVAL,
    sleep=time.sleep,
    monotonic=time.monotonic,
    log=print,
):
    """Start one refresh, or poll the one already running, then wait for it."""
    refresh_res = http.post(refresh_url, headers=headers, timeout=30)
    if refresh_res.status_code in (200, 202):
        request_id = _refresh_request_id(refresh_res)
        log(f"      ✅ Power BI refresh triggered via API (requestId={request_id or 'not returned'})")
    else:
        error = _pbi_error(refresh_res)
        if refresh_res.status_code == 400 and "another refresh request is already executing" in error.lower():
            log("      ⚠️ A Power BI refresh is already executing; polling it instead of starting another")
            request_id = _running_refresh_request_id(http, refresh_url, headers, log=log)
            log(f"      ↪️ Adopted in-progress requestId={request_id or 'not reported yet'}")
        else:
            raise Exception(
                f"❌ Power BI refresh request rejected: HTTP {refresh_res.status_code} — {error}"
            )

    return _wait_for_power_bi_refresh(
        http,
        refresh_url,
        headers,
        request_id,
        max_wait=max_wait,
        poll_interval=poll_interval,
        sleep=sleep,
        monotonic=monotonic,
        log=log,
    )


def trigger_power_bi_refresh():
    """Trigger the semantic model refresh as the user and poll until it finishes."""
    print("🚀 Initiating Power BI Semantic Model Refresh (delegated user auth)...")

    tenant_id = os.getenv("POWERBI_TENANT_ID")
    client_id = os.getenv("POWERBI_CLIENT_ID")
    dataset_id = os.getenv("POWERBI_DATASET_ID")
    workspace_id = os.getenv("POWERBI_WORKSPACE_ID")
    username = os.getenv("POWERBI_USERNAME")
    password = os.getenv("POWERBI_PASSWORD")
    # The .env file is authoritative: it holds the newest rotated token, while
    # the container environment keeps the value it was started with.
    refresh_token = _env_file_value("POWERBI_REFRESH_TOKEN") or os.getenv("POWERBI_REFRESH_TOKEN")

    if not all([tenant_id, client_id, dataset_id]):
        raise ValueError(
            "Power BI refresh is not configured: set POWERBI_TENANT_ID, POWERBI_CLIENT_ID "
            "and POWERBI_DATASET_ID in .env (see README → Getting Started)."
        )

    _require_guid("POWERBI_TENANT_ID", tenant_id)
    _require_guid("POWERBI_CLIENT_ID", client_id)
    _require_guid("POWERBI_DATASET_ID", dataset_id)
    if workspace_id:
        _require_guid("POWERBI_WORKSPACE_ID", workspace_id)

    # 1. Fetch a delegated OAuth access token for the dataset owner.
    access_token = _get_delegated_powerbi_token(
        tenant_id, client_id, username, password, refresh_token
    )

    # 2. Trigger Refresh using Group Endpoint (Workspace explicit URL)
    if workspace_id:
        refresh_url = f"https://api.powerbi.com/v1.0/myorg/groups/{workspace_id}/datasets/{dataset_id}/refreshes"
    else:
        refresh_url = f"https://api.powerbi.com/v1.0/myorg/datasets/{dataset_id}/refreshes"

    target = f"workspace {workspace_id}" if workspace_id else "My workspace"
    print(f"      📍 Target: {target} / dataset {dataset_id}")

    headers = {"Authorization": f"Bearer {access_token}"}

    # Start the refresh (or adopt one already running) and poll for up to
    # 20 minutes, every 30 seconds, logging the state on each poll.
    return _request_and_wait_power_bi_refresh(requests, refresh_url, headers)



# DAG Pipeline Definition

with DAG(
    dag_id="hmd_medallion_etl_pipeline",
    default_args=default_args,
    description="Orchestrates End-to-End Healthcare Analytics Lakehouse (Bronze -> Silver -> Gold)",
    schedule_interval="@daily",
    catchup=False,
    # The Iceberg REST catalog keeps its metadata in SQLite, which allows a
    # single writer. Two overlapping runs lock the catalog file and every
    # Bronze commit fails with SQLITE_BUSY, so the DAG is serialised.
    max_active_runs=1,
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

    def _parse_tmdl_columns(tmdl_text):
        """Return the real data column names defined in one table .tmdl file.

        Measures (`measure ...`) and calculated columns (`column 'Name' = ...`)
        are not data columns and are ignored. Parsing stops at the partition
        section because the M query below it can mention column names too.
        """
        columns = set()
        for raw_line in tmdl_text.splitlines():
            line = raw_line.strip()
            if line.startswith("partition "):
                break
            if not line.startswith("column "):
                continue
            spec = line[len("column "):].strip()
            if not spec or "=" in spec:
                continue
            if spec.startswith("'") and spec.endswith("'"):
                spec = spec[1:-1]
            columns.add(spec)
        return columns

    def _read_model_columns(reports_dir):
        """Read semantic model data columns from the mounted .tmdl files.

        Fails loudly when the model files cannot be read. Skipping the check or
        falling back to a hardcoded list would hide the drift this guard exists
        to catch.
        """
        tables_dir = (
            Path(reports_dir)
            / "Healthcare_Operational_Efficiency.SemanticModel"
            / "definition"
            / "tables"
        )
        if not tables_dir.is_dir():
            raise RuntimeError(
                f"Cannot read semantic model TMDL directory {tables_dir}: "
                "directory does not exist. Check that ./reports is mounted at "
                "/opt/airflow/reports in docker-compose.yaml."
            )
        model_files = sorted(
            path for path in tables_dir.glob("*.tmdl") if not path.stem.startswith("_")
        )
        if not model_files:
            raise RuntimeError(
                f"Cannot read semantic model TMDL files in {tables_dir}: "
                "no table .tmdl files found. Check that ./reports is mounted at "
                "/opt/airflow/reports in docker-compose.yaml."
            )
        expected = {}
        for path in model_files:
            try:
                tmdl_text = path.read_text(encoding="utf-8")
            except OSError as exc:
                raise RuntimeError(
                    f"Cannot read semantic model file {path}: {exc}"
                ) from exc
            columns = _parse_tmdl_columns(tmdl_text)
            if not columns:
                raise RuntimeError(
                    f"Semantic model file {path} defines no data columns; "
                    "refusing to continue with an empty expectation."
                )
            expected[path.stem] = columns
        return expected

    def _fetch_gold_columns(table_names):
        """Column names currently present in Neon public.<table> for each table."""
        neon_host = os.getenv("NEON_HOST")
        neon_port = os.getenv("NEON_PORT", "5432")
        neon_db = os.getenv("NEON_DB")
        neon_user = os.getenv("NEON_USER")
        neon_password = os.getenv("NEON_PASSWORD")
        required = {
            "NEON_HOST": neon_host,
            "NEON_DB": neon_db,
            "NEON_USER": neon_user,
            "NEON_PASSWORD": neon_password,
        }
        missing_env = [name for name, value in required.items() if not value]
        if missing_env:
            raise RuntimeError(
                "Cannot validate the Gold schema against the semantic model: "
                f"missing environment variables {', '.join(missing_env)}."
            )
        conn = psycopg2.connect(
            host=neon_host,
            port=neon_port,
            dbname=neon_db,
            user=neon_user,
            password=neon_password,
            sslmode="require",
            connect_timeout=30,
        )
        try:
            with conn.cursor() as cursor:
                actual = {}
                for table in table_names:
                    cursor.execute(
                        """
                        SELECT column_name
                        FROM information_schema.columns
                        WHERE table_schema = 'public'
                          AND table_name = %s
                        ORDER BY ordinal_position
                        """,
                        (table,),
                    )
                    actual[table] = {row[0] for row in cursor.fetchall()}
        finally:
            conn.close()
        return actual

    def _validate_gold_columns(
        tmdl_texts=None,
        column_mapping=None,
        reports_dir="/opt/airflow/reports",
    ):
        """Verify the Power BI semantic model columns exist in the Gold tables.

        Reads the model definitions from the mounted reports/ directory and the
        actual Gold columns from Neon public.* by default. For pure unit tests:
        tmdl_texts ({table: tmdl string}) replaces the files, and column_mapping
        ({table: iterable of column names}) replaces the database query.

        Measures and calculated columns are not data columns and are ignored.

        Runs immediately before power_bi_refresh. The failure it catches is the
        one that broke the refresh on Dec 24: the model still selected
        date_of_birth after it was removed from Gold, and the refresh failed
        with an opaque error instead of naming the missing column.
        """
        print("Validating Gold schema against semantic model definitions...")

        if tmdl_texts is not None:
            expected_columns = {
                table: _parse_tmdl_columns(text) for table, text in tmdl_texts.items()
            }
            empty_tables = sorted(
                table for table, cols in expected_columns.items() if not cols
            )
            if not expected_columns or empty_tables:
                raise RuntimeError(
                    "Semantic model TMDL text defines no data columns for: "
                    f"{', '.join(empty_tables) or 'no tables'}"
                )
        else:
            expected_columns = _read_model_columns(reports_dir)

        if column_mapping is not None:
            actual_columns = {
                table: set(columns) for table, columns in column_mapping.items()
            }
        else:
            actual_columns = _fetch_gold_columns(list(expected_columns))

        missing = {}
        for table, required_columns in expected_columns.items():
            lacking = sorted(required_columns - actual_columns.get(table, set()))
            if lacking:
                missing[table] = lacking

        if missing:
            error_lines = [
                "Gold schema validation failed - the semantic model expects "
                "columns that Gold does not produce:"
            ]
            for table, cols in missing.items():
                for col in cols:
                    error_lines.append(f"  * {table}.{col}")
            raise ValueError(
                "\n".join(error_lines)
                + "\n\nRemove these columns from the semantic model before refreshing Power BI."
            )

        print("Gold schema validation passed - all model columns exist in Gold tables")

    # Task 7a: Power BI Gold Schema Column Guard
    t7a_gold_column_guard = PythonOperator(
        task_id="validate_gold_columns",
        python_callable=_validate_gold_columns,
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
        >> t7a_gold_column_guard
        >> t7_power_bi_refresh
    )
