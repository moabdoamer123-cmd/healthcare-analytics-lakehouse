-- Migration: soft delete for every raw source table.
--
-- A hard DELETE in the source never reached the lakehouse: Bronze only sees
-- INSERT / UPDATE rows through `updated_at`, and there was no tombstone.
-- This migration turns a DELETE into an UPDATE that the incremental window can
-- see:
--
--   raw.<table>.deleted_at  timestamptz NULL  -> set by the trigger below
--   trigger raw.set_deleted_at()  BEFORE DELETE:
--       * sets deleted_at = now() when it is not set yet
--       * bumps updated_at = now() so the next Bronze extract sees the row
--       * returns NEW, which cancels the DELETE (the row stays in the table)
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
    NEW.deleted_at := COALESCE(NEW.deleted_at, now());
    NEW.updated_at := now();
    RETURN NEW;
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
