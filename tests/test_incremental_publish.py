"""Step 3: the Neon serving publish must touch only the changed keys.

The tests run the real ``publish_to_neon_atomic`` function from
``scripts/03_gold_transformation.py`` against an in-memory fake Postgres
connection. The first publish (table absent) must use the full stage-then-swap
path; the second publish must stage and MERGE only the changed keys, leaving
untouched serving rows alone.
"""

import re

import pytest


class FakeCursor:
    def __init__(self, db):
        self.db = db
        self.rowcount = 0
        self._result = []

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def fetchall(self):
        return list(self._result)

    def fetchone(self):
        return self._result[0] if self._result else None

    def execute(self, sql, params=None):
        sql = " ".join(sql.split())
        self.rowcount = 0
        self._result = []
        rows = self.db["rows"]
        tables = self.db["tables"]

        if "information_schema.columns" in sql:
            table = params[0]
            self._result = [(c,) for c in tables.get(table, [])]
            return

        if sql.startswith("SELECT COUNT(*)"):
            table = re.search(r'FROM "([^"]+)"', sql).group(1)
            self._result = [(len(rows.get(table, [])),)]
            return

        if sql.startswith("DROP TABLE"):
            table = re.search(r'"([^"]+)"', sql).group(1)
            rows.pop(table, None)
            tables.pop(table, None)
            return

        if sql.startswith("ALTER TABLE"):
            names = re.findall(r'"([^"]+)"', sql)
            old, new = names[0], names[-1]
            rows[new] = rows.pop(old)
            tables[new] = tables.pop(old)
            return

        if sql.startswith("DELETE FROM"):
            table = re.search(r'FROM "([^"]+)"', sql).group(1)
            pk = re.search(r'WHERE "([^"]+)"', sql).group(1)
            stale = {str(k) for k in params[0]}
            before = rows.get(table, [])
            kept = [r for r in before if str(r[pk]) not in stale]
            self.rowcount = len(before) - len(kept)
            rows[table] = kept
            self.db["touched"].extend(sorted(stale))
            return

        if sql.startswith("MERGE INTO"):
            match = re.search(
                r'MERGE INTO "([^"]+)" AS t USING "([^"]+)" AS s ON t\."([^"]+)"',
                sql,
            )
            target, staging, pk = match.groups()
            staged = rows.get(staging, [])
            current = rows.setdefault(target, [])
            by_key = {str(r[pk]): r for r in current}
            for row in staged:
                by_key[str(row[pk])] = dict(row)
            rows[target] = list(by_key.values())
            self.rowcount = len(staged)
            self.db["touched"].extend(str(r[pk]) for r in staged)
            return

        raise AssertionError(f"unexpected SQL in fake Postgres: {sql}")


class FakeConnection:
    def __init__(self, db):
        self.db = db

    def cursor(self):
        return FakeCursor(self.db)

    def commit(self):
        pass

    def rollback(self):
        pass

    def close(self):
        pass


@pytest.fixture
def fake_neon(monkeypatch, gold):
    db = {"tables": {}, "rows": {}, "touched": [], "staged_keys": []}
    monkeypatch.setattr(gold, "_neon_connect", lambda: FakeConnection(db))

    def fake_load_staging(df, staging_table):
        collected = [row.asDict() for row in df.collect()]
        db["tables"][staging_table] = list(df.columns)
        db["rows"][staging_table] = collected
        db["staged_keys"].append([row["id"] for row in collected])

    monkeypatch.setattr(gold, "_load_staging", fake_load_staging)
    return db


def _rows(spark, values):
    return spark.createDataFrame(values, "id int, name string")


def test_second_run_touches_only_the_changed_keys(gold, spark, fake_neon):
    full = _rows(spark, [(1, "a"), (2, "b")])
    delta = _rows(spark, [(1, "A")])

    first = gold.publish_to_neon_atomic(
        full, "dim_test", pk_col="id", full_df=full
    )
    assert first["mode"] == "full_swap"
    assert first["staged_rows"] == 2
    assert first["served_before"] == 0
    assert first["served_after"] == 2

    fake_neon["touched"].clear()
    fake_neon["staged_keys"].clear()

    second = gold.publish_to_neon_atomic(
        delta, "dim_test", pk_col="id", stale_keys=[], full_df=full
    )

    assert second["mode"] == "incremental_merge"
    assert second["staged_rows"] == 1
    assert second["served_before"] == 2
    assert second["served_after"] == 2
    # Only key 1 was staged and merged; key 2 was never rewritten.
    assert fake_neon["staged_keys"] == [[1]]
    assert fake_neon["touched"] == ["1"]
    rows = {r["id"]: r["name"] for r in fake_neon["rows"]["dim_test"]}
    assert rows == {1: "A", 2: "b"}


def test_scoped_stale_key_is_deleted_and_new_key_is_inserted(gold, spark, fake_neon):
    full = _rows(spark, [(1, "a"), (2, "b")])
    gold.publish_to_neon_atomic(full, "dim_test", pk_col="id", full_df=full)

    delta = _rows(spark, [(3, "c")])
    result = gold.publish_to_neon_atomic(
        delta, "dim_test", pk_col="id", stale_keys=["2"], full_df=full
    )

    assert result["mode"] == "incremental_merge"
    assert result["deleted_rows"] == 1
    assert result["merged_rows"] == 1
    assert result["served_before"] == 2
    assert result["served_after"] == 2
    rows = {r["id"]: r["name"] for r in fake_neon["rows"]["dim_test"]}
    # Key 2 was deleted (left Gold), key 3 inserted, key 1 untouched.
    assert rows == {1: "a", 3: "c"}
