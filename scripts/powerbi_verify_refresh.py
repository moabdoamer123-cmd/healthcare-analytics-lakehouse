"""
Check the Power BI refresh history of the configured dataset (delegated auth).

Also used to keep the delegated credential chain healthy: every refresh_token
grant makes Azure AD issue a rotated token, so the fresh one is written back to
.env before anything else happens. The token value is never printed.

Usage:
    python scripts/powerbi_verify_refresh.py
"""

import json
import os
import sys
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

SCOPE = "https://analysis.windows.net/powerbi/api/Dataset.ReadWrite.All offline_access"
ENV_PATH = Path(__file__).resolve().parent.parent / ".env"


def env_value(name):
    value = os.getenv(name)
    if value:
        return value
    for line in ENV_PATH.read_text(encoding="utf-8").splitlines():
        key, _, raw = line.partition("=")
        if key.strip() == name:
            return raw.strip().strip('"').strip("'")
    return None


def store(name, value):
    lines = ENV_PATH.read_text(encoding="utf-8").splitlines()
    updated, replaced = [], False
    for line in lines:
        if line.split("=", 1)[0].strip() == name:
            updated.append(f"{name}={value}")
            replaced = True
        else:
            updated.append(line)
    if not replaced:
        updated.append(f"{name}={value}")
    ENV_PATH.write_text("\n".join(updated) + "\n", encoding="utf-8")


def post(url, data):
    request = urllib.request.Request(
        url,
        data=urllib.parse.urlencode(data).encode(),
        headers={"Content-Type": "application/x-www-form-urlencoded"},
    )
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            return json.load(response)
    except urllib.error.HTTPError as err:
        return json.loads(err.read().decode())


def main():
    tenant_id = env_value("POWERBI_TENANT_ID")
    client_id = env_value("POWERBI_CLIENT_ID")
    dataset_id = env_value("POWERBI_DATASET_ID")
    refresh_token = env_value("POWERBI_REFRESH_TOKEN")
    if not all([tenant_id, client_id, dataset_id, refresh_token]):
        print("POWERBI_TENANT_ID / POWERBI_CLIENT_ID / POWERBI_DATASET_ID / POWERBI_REFRESH_TOKEN missing")
        return 1

    token = post(
        f"https://login.microsoftonline.com/{tenant_id}/oauth2/v2.0/token",
        {
            "grant_type": "refresh_token",
            "client_id": client_id,
            "refresh_token": refresh_token,
            "scope": SCOPE,
        },
    )
    if "access_token" not in token:
        print(f"Token request failed: {token.get('error')}")
        print((token.get("error_description") or "").splitlines()[0][:400])
        return 1
    if token.get("refresh_token"):
        store("POWERBI_REFRESH_TOKEN", token["refresh_token"])
        print("Rotated refresh token written back to .env (value not printed)")

    url = f"https://api.powerbi.com/v1.0/myorg/datasets/{dataset_id}/refreshes?$top=5"
    request = urllib.request.Request(
        url, headers={"Authorization": f"Bearer {token['access_token']}"}
    )
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            history = json.load(response).get("value") or []
    except urllib.error.HTTPError as err:
        body = json.loads(err.read().decode() or "{}")
        print(f"HTTP {err.code}: {body.get('error', {}).get('message') or body}")
        return 1

    if not history:
        print("No refresh history returned")
        return 1

    for entry in history:
        print(
            "status={status} type={refreshType} start={startTime} end={endTime} "
            "duration_ms={duration} requestId={requestId}".format(
                status=entry.get("status"),
                refreshType=entry.get("refreshType"),
                startTime=entry.get("startTime"),
                endTime=entry.get("endTime"),
                duration=(entry.get("durationInMs") or entry.get("frameDurationInMs")),
                requestId=entry.get("requestId"),
            )
        )
    return 0


if __name__ == "__main__":
    sys.exit(main())
