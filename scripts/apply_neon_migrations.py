"""
Apply the SQL migrations in scripts/migrations/ to the Neon source database.

Incremental Bronze extraction needs `raw.<table>.updated_at` plus a
trigger that maintains it. That is schema work on the *source*, not on the
lakehouse, so it lives in versioned SQL files instead of being issued from the
Spark job.

Every migration is written to be idempotent, so running this script repeatedly
is safe:

    python scripts/apply_neon_migrations.py
    python scripts/apply_neon_migrations.py --check   # report, change nothing

Exit code is non-zero when a migration fails, so it can be wired into a
deployment step without silently skipping schema drift.
"""

import argparse
import os
import sys
from pathlib import Path

import psycopg2

MIGRATIONS_DIR = Path(__file__).resolve().parent / "migrations"

NEON_HOST = os.getenv("NEON_HOST")
NEON_PORT = os.getenv("NEON_PORT", "5432")
NEON_DB = os.getenv("NEON_DB")
NEON_USER = os.getenv("NEON_USER")
NEON_PASSWORD = os.getenv("NEON_PASSWORD")

REQUIRED_COLUMN = ("updated_at", "timestamptz")


def connect():
    missing = [
        name
        for name, value in (
            ("NEON_HOST", NEON_HOST),
            ("NEON_DB", NEON_DB),
            ("NEON_USER", NEON_USER),
            ("NEON_PASSWORD", NEON_PASSWORD),
        )
        if not value
    ]
    if missing:
        raise ValueError(f"Missing required environment variables: {', '.join(missing)}")
    return psycopg2.connect(
        host=NEON_HOST,
        port=NEON_PORT,
        dbname=NEON_DB,
        user=NEON_USER,
        password=NEON_PASSWORD,
        sslmode="require",
        connect_timeout=30,
    )


def migration_files():
    if not MIGRATIONS_DIR.is_dir():
        return []
    return sorted(MIGRATIONS_DIR.glob("*.sql"))


def describe_watermark_columns(conn, schema="raw"):
    """Return {table: data_type} for the watermark column in each raw table."""
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT table_name, data_type
            FROM information_schema.columns
            WHERE table_schema = %s AND column_name = %s
            ORDER BY table_name
            """,
            (schema, REQUIRED_COLUMN[0]),
        )
        return dict(cur.fetchall())


def run(check_only=False):
    files = migration_files()
    if not files:
        print(f"No migrations found in {MIGRATIONS_DIR}")
        return 0

    conn = connect()
    try:
        for path in files:
            sql = path.read_text(encoding="utf-8")
            print(f"{'[check]' if check_only else '[apply]'} {path.name}")
            if check_only:
                continue
            with conn.cursor() as cur:
                cur.execute(sql)
            conn.commit()
            print(f"          ✅ applied {path.name}")

        columns = describe_watermark_columns(conn)
    finally:
        conn.close()

    print("\nraw.<table>.updated_at:")
    for table, data_type in columns.items():
        print(f"   ✅ {table}: {data_type}")

    missing = {"patients", "doctors", "appointments", "treatments", "billing"} - set(columns)
    if missing:
        print(f"\n❌ watermark column still missing on: {', '.join(sorted(missing))}")
        return 1

    print("\n🎉 Neon source is ready for incremental extraction")
    return 0


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--check",
        action="store_true",
        help="only report the migrations that would run; do not touch the database",
    )
    args = parser.parse_args(argv)
    return run(check_only=args.check)


if __name__ == "__main__":
    sys.exit(main())
