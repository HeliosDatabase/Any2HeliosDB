"""TEST: structural parity between the source schema and the HeliosDB target.

Mirrors Ora2Pg's ``-t TEST`` object-existence check, scoped to tables: for each
source :class:`Table`, confirm the target has that table and that it carries the
same number of columns.

Catalog support (information_schema / pg_catalog) varies across HeliosDB
editions, so existence + column count are read via the driver's catalog-free
``describe_columns`` (``SELECT * ... LIMIT 0`` + result description), which works
on any PG-wire target. A missing table or a column-count mismatch is a BLOCKER.
"""
from __future__ import annotations

from typing import List, Optional

from ..constants import Severity
from ..core.catalog_model import Schema, Table
from ..target.base import TargetDriver
from .model import ValidationResult, ValidationType


def _target_columns(target: TargetDriver, table: Table, preserve_case: bool) -> Optional[List[str]]:
    """Target column names, or ``None`` if the table is absent/unreadable."""
    try:
        return target.describe_columns(table.target_name(preserve_case))
    except Exception:  # noqa: BLE001
        return None


def _target_pk_columns(
    target: TargetDriver, table: Table, preserve_case: bool
) -> Optional[List[str]]:
    """Return target PK column names (lowercased), or ``None`` if unavailable."""
    if not hasattr(target, "query"):
        return None
    dialect = str(getattr(target, "dialect", "postgres") or "postgres").lower()
    tn = table.target_name(preserve_case).split(".")[-1].replace("'", "''")
    try:
        if dialect == "mysql":
            rows = target.query(
                "SELECT t.table_name, k.column_name "
                "FROM information_schema.tables t "
                "LEFT JOIN information_schema.key_column_usage k "
                "  ON k.table_schema = t.table_schema AND k.table_name = t.table_name "
                " AND k.constraint_name = 'PRIMARY' "
                "WHERE t.table_schema = DATABASE() AND t.table_name = '{}' "
                "ORDER BY k.ordinal_position".format(tn)
            )
            if not rows:
                return None
            return [str(r[1]).lower() for r in rows if len(r) >= 2 and r[1]]
        if dialect == "postgres":
            rows = target.query(
                "SELECT c.relname, a.attname "
                "FROM pg_catalog.pg_class c "
                "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
                "LEFT JOIN pg_catalog.pg_index i ON i.indrelid = c.oid AND i.indisprimary "
                "LEFT JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid AND a.attnum = ANY(i.indkey) "
                "WHERE n.nspname = current_schema() AND c.relname = '{}' "
                "ORDER BY array_position(i.indkey, a.attnum)".format(tn)
            )
            if not rows:
                return None
            return [str(r[1]).lower() for r in rows if len(r) >= 2 and r[1]]
    except Exception:  # noqa: BLE001 - thin target or mock without catalog view
        return None
    return None


def run_test(
    source_schema: Schema, target: TargetDriver, preserve_case: bool = False
) -> ValidationResult:
    """Check every source table exists on the target with the same column count and PK."""
    result = ValidationResult(validation_type=ValidationType.TEST)
    excluded_internal = list(getattr(source_schema, "excluded_internal_tables", ()) or ())
    if excluded_internal:
        result.metrics["excluded_internal_tables"] = excluded_internal
    tables_ok = 0
    for table in source_schema.tables:
        tgt_cols = _target_columns(target, table, preserve_case)
        if tgt_cols is None:
            result.add_error(Severity.BLOCKER, table.fqn, "missing table on target")
            continue
        src_cols = len(table.columns)
        if src_cols != len(tgt_cols):
            result.add_error(
                Severity.BLOCKER,
                table.fqn,
                "column count differs (source={}, target={})".format(src_cols, len(tgt_cols)),
            )
            continue
        # Verify primary key parity when the target exposes catalog PK metadata (A2H-23).
        if table.primary_key and table.primary_key.columns:
            tgt_pk = _target_pk_columns(target, table, preserve_case)
            if tgt_pk is not None:
                src_pk = [c.lower() for c in table.primary_key.columns]
                if tgt_pk != src_pk:
                    result.add_error(
                        Severity.BLOCKER,
                        table.fqn,
                        "primary key mismatch (source={}, target={})".format(
                            src_pk, tgt_pk or "<none>"
                        ),
                    )
                    continue
        tables_ok += 1
    result.metrics["tables_checked"] = len(source_schema.tables)
    result.metrics["tables_ok"] = tables_ok
    return result
