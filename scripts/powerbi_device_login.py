"""
Mint a delegated Power BI refresh token for the Airflow DAG (device-code flow).

`power_bi_refresh` runs as the dataset owner because a service principal is
refused on My workspace (`403 API is not accessible for application`). The
interactive part happens once, on a workstation:

    1. the script prints a short code and https://microsoft.com/devicelogin,
    2. you approve it in a browser (MFA is fine here — a human is present),
    3. the refresh token is written to .env as POWERBI_REFRESH_TOKEN.

The token value is never printed. Requires POWERBI_TENANT_ID and
POWERBI_CLIENT_ID in .env (or the environment) and "Allow public client flows"
enabled on the app registration.

Usage:
    python scripts/powerbi_device_login.py
"""

import json
import os
import sys
import time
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
    if not ENV_PATH.exists():
        return None
    for line in ENV_PATH.read_text(encoding="utf-8").splitlines():
        key, _, raw = line.partition("=")
        if key.strip() == name:
            return raw.strip().strip('"').strip("'")
    return None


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


def store_refresh_token(token):
    lines = ENV_PATH.read_text(encoding="utf-8").splitlines() if ENV_PATH.exists() else []
    updated, replaced = [], False
    for line in lines:
        if line.split("=", 1)[0].strip() == "POWERBI_REFRESH_TOKEN":
            updated.append(f"POWERBI_REFRESH_TOKEN={token}")
            replaced = True
        else:
            updated.append(line)
    if not replaced:
        updated.append(f"POWERBI_REFRESH_TOKEN={token}")
    ENV_PATH.write_text("\n".join(updated) + "\n", encoding="utf-8")


def main():
    tenant_id = env_value("POWERBI_TENANT_ID")
    client_id = env_value("POWERBI_CLIENT_ID")
    if not (tenant_id and client_id):
        print("POWERBI_TENANT_ID and POWERBI_CLIENT_ID must be set in .env")
        return 1

    base = f"https://login.microsoftonline.com/{tenant_id}/oauth2/v2.0"
    start = post(f"{base}/devicecode", {"client_id": client_id, "scope": SCOPE})
    if "device_code" not in start:
        print(f"Device-code request failed: {start.get('error')}")
        print((start.get("error_description") or "").splitlines()[0][:400])
        return 1

    print(f"Open {start['verification_uri']} and enter the code: {start['user_code']}", flush=True)
    interval = max(1, int(start.get("interval", 5)))
    deadline = time.time() + int(start.get("expires_in", 900))

    while time.time() < deadline:
        time.sleep(interval)
        token = post(
            f"{base}/token",
            {
                "grant_type": "urn:ietf:params:oauth:grant-type:device_code",
                "client_id": client_id,
                "device_code": start["device_code"],
            },
        )
        if "access_token" in token:
            if not token.get("refresh_token"):
                print("Signed in, but Azure AD returned no refresh token")
                return 1
            store_refresh_token(token["refresh_token"])
            print("OK Refresh token stored in .env as POWERBI_REFRESH_TOKEN (value not printed)")
            return 0

        error = token.get("error")
        if error == "authorization_pending":
            continue
        if error == "slow_down":
            interval += 5
            continue
        print(f"FAILED Login failed: {error}")
        print((token.get("error_description") or "").splitlines()[0][:400])
        return 1

    print("FAILED Device code expired before it was approved")
    return 1


if __name__ == "__main__":
    sys.exit(main())
