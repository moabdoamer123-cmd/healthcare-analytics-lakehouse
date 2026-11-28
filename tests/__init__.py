"""
Test suite for Healthcare Analytics Lakehouse.

Tests are organized by concern:
- test_schema_contracts.py: Verify table schemas match expected structure
- test_data_quality_rules.py: Validate data quality rules (NULL/invalid enum/future dates/costs)
- test_reconciliation.py: Test key-level + financial reconciliation checks
- test_deterministic_dedup.py: Ensure idempotent deduplication across runs

All tests use local PySpark and `tmp_path` fixtures — no MinIO/Docker required.
"""

__version__ = "1.0.0"