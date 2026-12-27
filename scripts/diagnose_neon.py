"""Ad-hoc Neon diagnostic: list schemas, target tables and the hmd schema.

Reads the Neon connection from the NEON_HOST, NEON_PORT, NEON_DB, NEON_USER and
NEON_PASSWORD environment variables and prints what this database contains.
It is a read-only check and is not part of the pipeline.
"""

import os

import psycopg2


def main():
    neon_host = os.getenv("NEON_HOST")
    neon_port = os.getenv("NEON_PORT")
    neon_db = os.getenv("NEON_DB")
    neon_user = os.getenv("NEON_USER")
    neon_password = os.getenv("NEON_PASSWORD")

    conn = psycopg2.connect(
        host=neon_host,
        port=neon_port,
        dbname=neon_db,
        user=neon_user,
        password=neon_password,
        sslmode="require",
    )
    cur = conn.cursor()

    print("== Current database ==")
    cur.execute("SELECT current_database();")
    print(cur.fetchone())

    print("\n== All schemas in this database ==")
    cur.execute("SELECT schema_name FROM information_schema.schemata;")
    for row in cur.fetchall():
        print(row)

    print("\n== All tables (any schema) named like our target tables ==")
    cur.execute("""
        SELECT table_schema, table_name
        FROM information_schema.tables
        WHERE table_name IN ('patients','doctors','appointments','treatments','billing')
        ORDER BY table_schema, table_name;
    """)
    rows = cur.fetchall()
    if rows:
        for row in rows:
            print(row)
    else:
        print("No matching tables found in ANY schema. The tables genuinely don't exist yet.")

    print("\n== Everything inside hmd schema specifically (if it exists) ==")
    cur.execute("""
        SELECT table_name FROM information_schema.tables WHERE table_schema = 'hmd';
    """)
    rows = cur.fetchall()
    print(rows if rows else "hmd schema exists but is empty, or doesn't exist at all.")

    cur.close()
    conn.close()


if __name__ == "__main__":
    main()
