-- Migration: incremental Bronze extraction watermark.
--
-- Adds the watermark column the incremental Bronze extract needs.
--
--   raw.<table>.updated_at  timestamptz NOT NULL DEFAULT now()
--   trigger raw.set_updated_at()  -> bumps updated_at on every UPDATE
--
-- Both statements are idempotent, so this file can be re-applied safely:
--   python scripts/apply_neon_migrations.py
--
-- Notes
--   * DEFAULT now() backfills every existing row with the migration time, so the
--     first incremental run starts from a defined point instead of NULL.
--   * The trigger is what makes the column a *change* marker: an application
--     UPDATE that does not mention updated_at still moves it forward.
--   * raw.* is the ingestion source only. Gold writes the public.* serving
--     tables, so nothing in this file touches what Power BI reads.

BEGIN;

CREATE OR REPLACE FUNCTION raw.set_updated_at()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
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
            'ALTER TABLE raw.%I ADD COLUMN IF NOT EXISTS updated_at timestamptz NOT NULL DEFAULT now()',
            table_name
        );

        EXECUTE format(
            'DROP TRIGGER IF EXISTS trg_%s_set_updated_at ON raw.%I',
            table_name, table_name
        );

        EXECUTE format(
            'CREATE TRIGGER trg_%s_set_updated_at
             BEFORE UPDATE ON raw.%I
             FOR EACH ROW
             EXECUTE FUNCTION raw.set_updated_at()',
            table_name, table_name
        );
    END LOOP;
END;
$$;

COMMIT;
