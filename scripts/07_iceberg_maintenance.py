"""
Iceberg table maintenance.

Small files and old snapshots are the two things that degrade an Iceberg table
over time. This script runs the periodic administrative procedures for every
table in every namespace:

    rewrite_data_files  -> compacts small data files
    expire_snapshots    -> drops old snapshots (keeps the last N + recent ones)

Usage:
    python 07_iceberg_maintenance.py                     # all tables, defaults
    python 07_iceberg_maintenance.py --retain-last 3
    python 07_iceberg_maintenance.py --older-than-days 3
    python 07_iceberg_maintenance.py --skip-expire
"""

import argparse
from datetime import datetime, timedelta, timezone

import lakehouse_io as lh


def rewrite_files(spark, target, target_file_size_bytes):
    try:
        rows = spark.sql(
            f"""
            CALL {lh.CATALOG}.system.rewrite_data_files(
                table => '{target}',
                options => map(
                    'min-input-files', '2',
                    'target-file-size-bytes', '{target_file_size_bytes}'
                )
            )
            """
        ).collect()
    except Exception as e:
        print(f"      ⚠️  rewrite_data_files skipped: {e}")
        return

    if not rows:
        print("      ℹ️  rewrite_data_files: nothing to compact")
        return

    result = rows[0]
    print(
        f"      ✅ rewrite_data_files: {result['rewritten_data_files_count']} file(s) rewritten, "
        f"{result['added_data_files_count']} file(s) added"
    )


def expire_snapshots(spark, target, older_than, retain_last):
    try:
        spark.sql(
            f"""
            CALL {lh.CATALOG}.system.expire_snapshots(
                table => '{target}',
                older_than => TIMESTAMP '{older_than.strftime('%Y-%m-%d %H:%M:%S')}',
                retain_last => {retain_last}
            )
            """
        )
        print(f"      ✅ expire_snapshots: older than {older_than:%Y-%m-%d %H:%M} (keep last {retain_last})")
    except Exception as e:
        print(f"      ⚠️  expire_snapshots skipped: {e}")


def main():
    parser = argparse.ArgumentParser(description="Iceberg maintenance for the lakehouse catalog")
    parser.add_argument("--retain-last", type=int, default=5,
                        help="snapshots to always keep per table (default: 5)")
    parser.add_argument("--older-than-days", type=int, default=7,
                        help="expire snapshots older than N days (default: 7)")
    parser.add_argument("--target-file-size-bytes", type=int, default=134217728,
                        help="compaction target file size (default: 128 MiB)")
    parser.add_argument("--skip-rewrite", action="store_true", help="skip file compaction")
    parser.add_argument("--skip-expire", action="store_true", help="skip snapshot expiration")
    parser.add_argument("--namespace", action="append", metavar="NS",
                        help="limit maintenance to a namespace (repeatable)")
    parser.add_argument("--table", action="append", metavar="NS.TABLE",
                        help="limit maintenance to a table (repeatable)")
    args = parser.parse_args()

    spark = lh.build_spark("HMD_Iceberg_Maintenance")
    lh.ensure_namespaces(spark)

    older_than = datetime.now(timezone.utc) - timedelta(days=args.older_than_days)

    print("\n" + "=" * 70)
    print("ICEBERG MAINTENANCE — rewrite_data_files + expire_snapshots")
    print("=" * 70)
    print(f"   Catalog:    {lh.CATALOG}")
    print(f"   Warehouse:  {lh.WAREHOUSE}")
    print(f"   Policy:     retain_last={args.retain_last}, snapshots older than "
          f"{args.older_than_days}d expire")
    print("=" * 70)

    # Which tables to maintain: explicit --table wins, then --namespace, then all.
    if args.table:
        targets = []
        for raw in args.table:
            if "." not in raw:
                parser.error(f"--table expects namespace.table, got '{raw}'")
            namespace, table = raw.split(".", 1)
            targets.append((namespace, table))
    else:
        namespaces = args.namespace or list(lh.NAMESPACES)
        targets = [
            (namespace, table)
            for namespace in namespaces
            for table in lh.table_names(spark, namespace)
        ]

    total_tables = 0
    current_namespace = None

    for namespace, table in targets:
        if namespace != current_namespace:
            current_namespace = namespace
            print(f"\n🗂️  {lh.CATALOG}.{namespace}")

        target = lh.qualified(namespace, table)
        total_tables += 1
        print(f"   🔧 {target}")

        if not args.skip_rewrite:
            rewrite_files(spark, target, args.target_file_size_bytes)
        if not args.skip_expire:
            expire_snapshots(spark, target, older_than, args.retain_last)

    print("\n" + "=" * 70)
    print(f"✅ MAINTENANCE COMPLETED for {total_tables} table(s)")
    print("=" * 70)

    spark.stop()


if __name__ == "__main__":
    try:
        main()
    except Exception:
        raise
