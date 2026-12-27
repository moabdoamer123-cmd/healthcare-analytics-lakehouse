-- Migration: soft delete for every raw source table.
--
-- A hard DELETE in the source never reached the lakehouse: Bronze only sees
-- INSERT / UPDATE rows through `updated_at`, and there was no tombstone.
-- This migration turns a DELETE into an UPDATE that the incremental window can
-- see:
--
--   raw.<table>.deleted_at  timestamptz NULL  -> set by the trigger below
--   trigger raw.set_deleted_at()  BEFORE DELETE:
--       * writes deleted_at = COALESCE(deleted_at, now()) and updated_at = now()
--         to the row with an UPDATE, so the next Bronze extract sees the change
--       * returns NULL, which cancels the DELETE (the row stays in the table)
--
-- Postgres notes (checked against live Neon on 2026-12-27)
--   * A DELETE trigger's changes to NEW are not saved, and returning NEW lets
--     the DELETE go ahead. Only RETURN NULL cancels it, so the trigger writes
--     the flag with an UPDATE on the same row (WHERE ctid = OLD.ctid).
--   * raw.* tables have no primary key, and the Neon database publishes
--     deletes for every table (publication_01). Postgres rejects DELETE on
--     such a table before the trigger runs ("... does not have a replica
--     identity and publishes deletes"), so this migration also sets
--     REPLICA IDENTITY FULL on each raw table.
--
-- The pipeline then carries `deleted_at` through Bronze and Silver, and Gold
-- and the Neon serving tables exclude deleted keys (see scripts/03_gold_transformation.py
-- and scripts/04_reconciliation_checks.py).
--
-- Both statements are idempotent, so this file can be re-applied safely:
--   python scripts/apply_neon_migrations.py
--
-- Notes
--   * `deleted_at` is NULL on every live row (the default), so existing rows stay live.
--   * An UPDATE of a deleted row keeps deleted_at set (the trigger only fills it,
--     never clears it), so the row stays deleted.
--   * raw.* is the ingestion source only. Gold writes the public.* serving
--     tables, so nothing in this file touches what Power BI reads.
--   * Removing a person's PII from every layer (including Bronze and Silver) is
--     still the manual runbook in docs/ERASURE.md.

BEGIN;

CREATE OR REPLACE FUNCTION raw.set_deleted_at()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    -- A DELETE trigger cannot keep the row by returning NEW (Postgres then
    -- deletes it). Write the flag with an UPDATE on the same row, then return
    -- NULL so Postgres cancels the DELETE.
    EXECUTE format(
        'UPDATE %I.%I SET deleted_at = COALESCE(deleted_at, now()), '
        'updated_at = now() WHERE ctid = $1',
        TG_TABLE_SCHEMA, TG_TABLE_NAME
    ) USING OLD.ctid;
    RETURN NULL;
END;
$$;

DO $$
DECLARE
    table_name text;
BEGIN
    FOREACH table_name IN ARRAY ARRAY[
        'patients', 'doctors', 'appointments', 'treatments', 'billing'
    ]
    LOOP
        EXECUTE format(
            'ALTER TABLE raw.%I ADD COLUMN IF NOT EXISTS deleted_at timestamptz',
            table_name
        );

        -- raw.* tables have no primary key, and the Neon database publishes
        -- deletes for every table (publication_01). Postgres then rejects a
        -- DELETE before the trigger can run: "cannot delete from table ...
        -- because it does not have a replica identity and publishes deletes".
        -- FULL gives the DELETE a replica identity; the trigger still returns
        -- NEW and cancels the delete, so the row stays with deleted_at set.
        EXECUTE format(
            'ALTER TABLE raw.%I REPLICA IDENTITY FULL',
            table_name
        );

        EXECUTE format(
            'DROP TRIGGER IF EXISTS trg_%s_soft_delete ON raw.%I',
            table_name, table_name
        );

        EXECUTE format(
            'CREATE TRIGGER trg_%s_soft_delete
             BEFORE DELETE ON raw.%I
             FOR EACH ROW
             EXECUTE FUNCTION raw.set_deleted_at()',
            table_name, table_name
        );
    END LOOP;
END;
$$;

COMMIT;
