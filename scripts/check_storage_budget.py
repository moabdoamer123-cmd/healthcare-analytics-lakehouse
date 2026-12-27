"""Storage guardrail for the Neon project: warn / fail against the Free plan ceiling.

Read-only: runs one ``SELECT pg_database_size(current_database())`` against Neon
and compares the size with the thresholds below. Nothing is written.

Defaults (checked December 2026, https://neon.com/docs/introduction/plans):
  * limit  = 1 GiB (1024 MB), the Neon Free plan Postgres storage cap per project
  * WARN   at 70 % of the limit (about 717 MiB)
  * FAIL   at 90 % of the limit (about 922 MiB)

At the cap, inserts and updates that need more space fail until space is freed
or the plan is upgraded; reads and DELETE still work. The guardrail therefore
fails the run before the hard wall, not at it.

Usage:
    python scripts/check_storage_budget.py
    python scripts/check_storage_budget.py --size-bytes 123456789   # no database
    python scripts/check_storage_budget.py --json

Environment overrides:
    NEON_STORAGE_LIMIT_BYTES    (default 1073741824)
    NEON_STORAGE_WARN_FRACTION  (default 0.70)
    NEON_STORAGE_FAIL_FRACTION  (default 0.90)

Exit code: 0 = OK or WARN, 1 = FAIL, 2 = could not measure.
"""

import argparse
import json
import os
import sys

MIB = 1024 ** 2
FREE_PLAN_LIMIT_BYTES = 1024 ** 3  # 1 GiB per Neon project on the Free plan
WARN_FRACTION = 0.70
FAIL_FRACTION = 0.90


def _env_int(name, default):
    raw = os.getenv(name)
    try:
        return int(raw) if raw else default
    except ValueError:
        return default


def _env_float(name, default):
    raw = os.getenv(name)
    try:
        return float(raw) if raw else default
    except ValueError:
        return default


def evaluate(size_bytes, limit_bytes=None, warn_fraction=None, fail_fraction=None):
    """Return (level, detail) for a measured size. level is OK, WARN or FAIL."""
    if limit_bytes is None:
        limit_bytes = _env_int("NEON_STORAGE_LIMIT_BYTES", FREE_PLAN_LIMIT_BYTES)
    if warn_fraction is None:
        warn_fraction = _env_float("NEON_STORAGE_WARN_FRACTION", WARN_FRACTION)
    if fail_fraction is None:
        fail_fraction = _env_float("NEON_STORAGE_FAIL_FRACTION", FAIL_FRACTION)

    size_bytes = int(size_bytes)
    limit_bytes = int(limit_bytes)
    pct = (100.0 * size_bytes / limit_bytes) if limit_bytes > 0 else 100.0
    headroom = limit_bytes - size_bytes
    detail = (
        f"used={size_bytes / MIB:.2f} MiB ({pct:.2f}% of {limit_bytes / MIB:.0f} MiB), "
        f"headroom={headroom / MIB:.1f} MiB"
    )
    if pct >= fail_fraction * 100:
        return "FAIL", detail
    if pct >= warn_fraction * 100:
        return "WARN", detail
    return "OK", detail


def neon_database_size_bytes():
    """Current Neon database size in bytes (read-only query)."""
    import psycopg2

    missing = [
        name
        for name in ("NEON_HOST", "NEON_DB", "NEON_USER", "NEON_PASSWORD")
        if not os.getenv(name)
    ]
    if missing:
        raise RuntimeError(f"Missing required environment variables: {', '.join(missing)}")
    conn = psycopg2.connect(
        host=os.getenv("NEON_HOST"),
        port=os.getenv("NEON_PORT") or 5432,
        dbname=os.getenv("NEON_DB"),
        user=os.getenv("NEON_USER"),
        password=os.getenv("NEON_PASSWORD"),
        sslmode="require",
        connect_timeout=30,
    )
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT pg_database_size(current_database())")
            return int(cur.fetchone()[0])
    finally:
        conn.close()


def main(argv=None):
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument(
        "--size-bytes",
        type=int,
        default=None,
        help="evaluate this size instead of querying Neon",
    )
    parser.add_argument("--json", action="store_true", help="print the result as JSON")
    args = parser.parse_args(argv)

    try:
        size = args.size_bytes if args.size_bytes is not None else neon_database_size_bytes()
    except Exception as exc:  # noqa: BLE001 - the CLI must report, not traceback
        print(f"❌ could not measure Neon storage: {type(exc).__name__}: {exc}")
        return 2

    level, detail = evaluate(size)
    if args.json:
        print(json.dumps({"level": level, "size_bytes": size, "detail": detail}))
    else:
        icon = {"OK": "✅", "WARN": "⚠️ ", "FAIL": "❌"}[level]
        print(f"{icon} Neon storage guardrail: {level} — {detail}")
        if level == "FAIL":
            print("   Free plan cap is close or reached: writes that need more space will fail.")
            print("   Free space (VACUUM / delete old rows) or upgrade the Neon plan.")
    return 1 if level == "FAIL" else 0


if __name__ == "__main__":
    sys.exit(main())
