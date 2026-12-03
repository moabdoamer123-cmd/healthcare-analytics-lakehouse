"""
Read or set the Power BI scheduled refresh of the configured dataset.

Uses the delegated credential chain in .env (POWERBI_REFRESH_TOKEN) and writes
the rotated token back, exactly like powerbi_verify_refresh.py — the token value
is never printed.

Usage:
    python scripts/powerbi_refresh_schedule.py --show
    python scripts/powerbi_refresh_schedule.py --enable --time 06:00
    python scripts/powerbi_refresh_schedule.py --disable
"""

import argparse
import json
import os
import sys
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

SCOPE = "https://analysis.windows.net/powerbi/api/Dataset.ReadWrite.All offline_access"
ENV_PATH = Path(__file__).resolve().parent.parent / ".env"
API = "https://api.powerbi.com/v1.0/myorg/datasets"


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


def post_form(url, data):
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


def api(method, url, access_token, body=None):
    data = json.dumps(body).encode() if body is not None else None
    headers = {"Authorization": f"Bearer {access_token}"}
    if data:
        headers["Content-Type"] = "application/json"
    request = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            raw = response.read().decode()
            return response.status, (json.loads(raw) if raw.strip() else {})
    except urllib.error.HTTPError as err:
        raw = err.read().decode()
        return err.code, (json.loads(raw) if raw.strip() else {})


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--show", action="store_true", help="print schedule and data sources")
    parser.add_argument("--enable", action="store_true", help="enable a daily schedule")
    parser.add_argument("--disable", action="store_true", help="disable the schedule")
    parser.add_argument("--time", default="06:00", help="UTC HH:MM for the daily refresh")
    parser.add_argument("--datasources", action="store_true", help="print data sources only")
    args = parser.parse_args()

    tenant_id = env_value("POWERBI_TENANT_ID")
    client_id = env_value("POWERBI_CLIENT_ID")
    dataset_id = env_value("POWERBI_DATASET_ID")
    refresh_token = env_value("POWERBI_REFRESH_TOKEN")
    if not all([tenant_id, client_id, dataset_id, refresh_token]):
        print("POWERBI_TENANT_ID / POWERBI_CLIENT_ID / POWERBI_DATASET_ID / POWERBI_REFRESH_TOKEN missing")
        return 1

    token = post_form(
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
    access_token = token["access_token"]

    if args.show or args.datasources:
        status, body = api("GET", f"{API}/{dataset_id}/datasources", access_token)
        print(f"data sources -> HTTP {status}")
        for source in body.get("value", []):
            print(
                "  type={datasourceType} server={server} database={database} "
                "gateway={gatewayId}".format(
                    datasourceType=source.get("datasourceType"),
                    server=source.get("connectionDetails", {}).get("server"),
                    database=source.get("connectionDetails", {}).get("database"),
                    gatewayId=source.get("gatewayId"),
                )
            )

    if args.show:
        status, body = api("GET", f"{API}/{dataset_id}/refreshSchedule", access_token)
        print(f"refresh schedule -> HTTP {status}")
        print(json.dumps(body, indent=2))

    if args.enable or args.disable:
        if args.enable:
            hour, minute = (int(part) for part in args.time.split(":"))
            payload = {
                "value": {
                    "enabled": True,
                    "days": ["Sunday", "Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday"],
                    "times": [f"{hour:02d}:{minute:02d}"],
                    "localTimeZoneId": "UTC",
                    "notifyOption": "MailOnFailure",
                }
            }
        else:
            payload = {"value": {"enabled": False}}
        status, body = api("PATCH", f"{API}/{dataset_id}/refreshSchedule", access_token, payload)
        print(f"update schedule -> HTTP {status} {json.dumps(body) if body else ''}")
        if status != 200:
            return 1
        status, body = api("GET", f"{API}/{dataset_id}/refreshSchedule", access_token)
        print("now:", json.dumps(body))

    return 0


if __name__ == "__main__":
    sys.exit(main())
