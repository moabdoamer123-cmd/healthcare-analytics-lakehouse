"""
One-off bootstrap: materialise the Neon raw source schema (`raw`).

Why this exists
---------------
Bronze must read a *raw* source. In this Neon database the raw tables never
existed: `public.dim_patients` / `public.fact_*` are the Gold serving copy that
the pipeline overwrites on every run, so they cannot double as the source
(after the first Gold publish the raw-only columns such as patient/doctor
names, contacts and insurance number are gone).

This script creates `raw.<table>` in Neon once, from the Bronze Iceberg tables
that already hold the extracted raw shape (lineage columns dropped), so every
later DAG run has a stable source at `raw.*`.

Run once:
    python /opt/airflow/scripts/bootstrap_neon_raw_source.py
"""

import os

import psycopg2

import lakehouse_io as lh

NEON_HOST = os.getenv("NEON_HOST")
NEON_PORT = os.getenv("NEON_PORT", "5432")
NEON_DB = os.getenv("NEON_DB")
NEON_USER = os.getenv("NEON_USER")
NEON_PASSWORD = os.getenv("NEON_PASSWORD")

JDBC_URL = f"jdbc:postgresql://{NEON_HOST}:{NEON_PORT}/{NEON_DB}?sslmode=require"
WRITE_PROPERTIES = {
    "user": NEON_USER,
    "password": NEON_PASSWORD,
    "driver": "org.postgresql.Driver",
}


def main():
    spark = lh.build_spark("HMD_Bootstrap_Raw_Source")

    conn = psycopg2.connect(
        host=NEON_HOST,
        port=NEON_PORT,
        dbname=NEON_DB,
        user=NEON_USER,
        password=NEON_PASSWORD,
        sslmode="require",
        connect_timeout=30,
    )
    try:
        with conn.cursor() as cur:
            cur.execute(f'CREATE SCHEMA IF NOT EXISTS "{lh.SOURCE_SCHEMA}"')
        conn.commit()
    finally:
        conn.close()

    print(f"🚀 Bootstrapping {lh.SOURCE_SCHEMA}.* in Neon from lakehouse.bronze.*")

    for table in lh.SOURCE_TABLES:
        columns = list(lh.SOURCE_MAPPING[table][1].keys())
        df = spark.table(lh.qualified(lh.BRONZE, table)).select(*columns)
        count = df.count()
        (
            df.write.mode("overwrite")
            .option("truncate", "true")
            .jdbc(JDBC_URL, f'"{lh.SOURCE_SCHEMA}"."{table}"', properties=WRITE_PROPERTIES)
        )
        print(f"✅ {lh.SOURCE_SCHEMA}.{table}: {count} rows ({len(columns)} columns)")

    print("🎉 RAW SOURCE BOOTSTRAP COMPLETED")
    spark.stop()


if __name__ == "__main__":
    main()
