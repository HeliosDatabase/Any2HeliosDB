"""Standalone cross-database diff & idempotent SQL repair generator (``a2h diff``).

Works across any Any2HeliosDB source dialect (Oracle, MySQL, PostgreSQL, MSSQL,
SQLite) and any target (HeliosDB-Nano, HeliosProxy, PostgreSQL, MySQL), reusing
the collation-independent, driver-agnostic canonical checksum engine from
:mod:`any2heliosdb.validate.data`.
"""
from __future__ import annotations

import datetime as _dt
import json
import math
import xml.etree.ElementTree as ET
from dataclasses import asdict, dataclass, field
from decimal import Decimal
from typing import TYPE_CHECKING, Any, Dict, List, Optional, Sequence, Tuple

from ..core.catalog_model import DataType, DataTypeKind, Table, order_tables_by_fk
from ..core.identifiers import fold as _fold, quote_table as _quote_table, render_ident as _ident
from ..target.mysql_driver import mysql_ident
from .data import (
    _column_names,
    _pg_array_literal,
    _pk_sort_key,
    _source_rows,
    _target_rows,
    _target_rows_for_keys,
    row_checksum,
)
from .structure import run_test
from .util import effective_preserve_case

if TYPE_CHECKING:  # pragma: no cover - typing only
    from ..config.model import ProjectConfig


@dataclass
class TableDiff:
    """Row-level parity outcome for a single table."""

    table: str
    target_table: str
    source_count: int
    target_count: int
    rows_compared: int
    missing_pks: List[List[Any]] = field(default_factory=list)
    extra_pks: List[List[Any]] = field(default_factory=list)
    mismatched_pks: List[List[Any]] = field(default_factory=list)
    passed: bool = True
    note: str = ""
    repair_statements: int = 0
    truncated: bool = False
    omitted_drifts: int = 0


@dataclass
class DiffReport:
    """Complete structural + data diff report across all source tables."""

    passed: bool
    structure_passed: bool
    structure_errors: List[str] = field(default_factory=list)
    tables: List[TableDiff] = field(default_factory=list)
    repair_sql: str = ""
    excluded_internal_tables: List[str] = field(default_factory=list)


def _json_safe(v: object) -> Any:
    if v is None or isinstance(v, (bool, int, float, str)):
        return v
    if isinstance(v, Decimal):
        return str(v)
    if isinstance(v, (_dt.datetime, _dt.date, _dt.time)):
        return v.isoformat()
    if isinstance(v, (bytes, bytearray, memoryview)):
        raw = v.tobytes() if isinstance(v, memoryview) else bytes(v)
        return "\\x" + raw.hex()
    return str(v)


def _escape_mysql_str(s: str) -> str:
    return (
        s.replace("\\", "\\\\")
        .replace("'", "\\'")
        .replace("\x00", "\\0")
        .replace("\n", "\\n")
        .replace("\r", "\\r")
        .replace("\x1a", "\\Z")
    )


def _q_ident(name: str, preserve_case: bool, dialect: str) -> str:
    if dialect == "mysql":
        return mysql_ident(_fold(name, preserve_case))
    return _ident(name, preserve_case)


def _q_table(table: Table, preserve_case: bool, dialect: str) -> str:
    tn = table.target_name(preserve_case)
    if dialect == "mysql":
        return ".".join(mysql_ident(p) for p in tn.split("."))
    return _quote_table(tn)


def _sql_literal(
    v: object,
    col_type: Optional[DataType] = None,
    dialect: str = "postgres",
) -> str:
    if v is None:
        return "NULL"
    if isinstance(v, bool):
        return "TRUE" if v else "FALSE"
    if isinstance(v, float):
        if math.isnan(v) or math.isinf(v):
            tok = "NaN" if math.isnan(v) else ("Infinity" if v > 0 else "-Infinity")
            if dialect == "mysql":
                raise ValueError("MySQL does not support non-finite float literal {}".format(tok))
            cast = col_type.sql() if (col_type and col_type.kind in (DataTypeKind.REAL, DataTypeKind.DOUBLE_PRECISION, DataTypeKind.NUMERIC, DataTypeKind.DECIMAL)) else "double precision"
            return "'{}'::{}".format(tok, cast.lower())
        return str(v)
    if isinstance(v, Decimal):
        if not v.is_finite():
            tok = "NaN" if v.is_nan() else ("Infinity" if v > 0 else "-Infinity")
            if dialect == "mysql":
                raise ValueError("MySQL does not support non-finite Decimal literal {}".format(tok))
            cast = col_type.sql() if (col_type and col_type.kind in (DataTypeKind.NUMERIC, DataTypeKind.DECIMAL, DataTypeKind.REAL, DataTypeKind.DOUBLE_PRECISION)) else "numeric"
            return "'{}'::{}".format(tok, cast.lower())
        return str(v)
    if isinstance(v, int):
        return str(v)
    if isinstance(v, (bytes, bytearray, memoryview)):
        raw = v.tobytes() if isinstance(v, memoryview) else bytes(v)
        if dialect == "mysql":
            return "X'{}'".format(raw.hex())
        return "E'\\\\x{}'::bytea".format(raw.hex())
    if isinstance(v, dict):
        s = json.dumps(v)
        if dialect == "mysql":
            return "'{}'".format(_escape_mysql_str(s))
        esc = s.replace("'", "''")
        if col_type and col_type.kind is DataTypeKind.JSONB:
            return "'{}'::jsonb".format(esc)
        if col_type and col_type.kind is DataTypeKind.JSON:
            return "'{}'::json".format(esc)
        return "'{}'".format(esc)
    if isinstance(v, (list, tuple)):
        if col_type and col_type.kind in (DataTypeKind.JSON, DataTypeKind.JSONB):
            s = json.dumps(v)
            if dialect == "mysql":
                return "'{}'".format(_escape_mysql_str(s))
            return "'{}'::{}".format(s.replace("'", "''"), col_type.kind.value)
        if dialect == "mysql":
            return "'{}'".format(_escape_mysql_str(json.dumps(v)))
        arr = _pg_array_literal(v).replace("'", "''")
        if col_type and col_type.kind is DataTypeKind.ARRAY:
            return "'{}'::{}".format(arr, col_type.sql().lower())
        return "'{}'".format(arr)
    if isinstance(v, _dt.datetime):
        s = v.isoformat(sep=" ")
        return "'{}'".format(_escape_mysql_str(s) if dialect == "mysql" else s.replace("'", "''"))
    if isinstance(v, (_dt.date, _dt.time)):
        s = v.isoformat()
        return "'{}'".format(_escape_mysql_str(s) if dialect == "mysql" else s.replace("'", "''"))
    s = str(v)
    if dialect == "mysql":
        return "'{}'".format(_escape_mysql_str(s))
    esc = s.replace("'", "''")
    if col_type and col_type.kind is DataTypeKind.JSONB:
        return "'{}'::jsonb".format(esc)
    if col_type and col_type.kind is DataTypeKind.JSON:
        return "'{}'::json".format(esc)
    return "'{}'".format(esc)


def _col_types(table: Table) -> Dict[str, DataType]:
    return {c.name: c.data_type for c in table.columns}


def _render_upsert(
    table: Table,
    columns: Sequence[str],
    pk_cols: Sequence[str],
    row: Sequence[object],
    preserve_case: bool,
    dialect: str = "postgres",
) -> str:
    ctypes = _col_types(table)
    qt = _q_table(table, preserve_case, dialect)
    col_sql = ", ".join(_q_ident(c, preserve_case, dialect) for c in columns)
    val_sql = ", ".join(_sql_literal(v, ctypes.get(c), dialect=dialect) for c, v in zip(columns, row))
    pk_set = set(pk_cols)
    non_pk = [c for c in columns if c not in pk_set]
    if dialect == "mysql":
        if non_pk:
            sets = ", ".join(
                "{0} = VALUES({0})".format(_q_ident(c, preserve_case, dialect)) for c in non_pk
            )
            return "INSERT INTO {} ({}) VALUES ({}) ON DUPLICATE KEY UPDATE {};".format(
                qt, col_sql, val_sql, sets
            )
        return "INSERT IGNORE INTO {} ({}) VALUES ({});".format(qt, col_sql, val_sql)
    pk_sql = ", ".join(_q_ident(c, preserve_case, dialect) for c in pk_cols)
    if non_pk:
        sets = ", ".join(
            "{0} = EXCLUDED.{0}".format(_q_ident(c, preserve_case, dialect)) for c in non_pk
        )
        return "INSERT INTO {} ({}) VALUES ({}) ON CONFLICT ({}) DO UPDATE SET {};".format(
            qt, col_sql, val_sql, pk_sql, sets
        )
    return "INSERT INTO {} ({}) VALUES ({}) ON CONFLICT ({}) DO NOTHING;".format(
        qt, col_sql, val_sql, pk_sql
    )


def _render_update(
    table: Table,
    columns: Sequence[str],
    pk_cols: Sequence[str],
    row: Sequence[object],
    preserve_case: bool,
    dialect: str = "postgres",
) -> str:
    ctypes = _col_types(table)
    qt = _q_table(table, preserve_case, dialect)
    pk_set = set(pk_cols)
    val_by_col = dict(zip(columns, row))
    non_pk = [c for c in columns if c not in pk_set]
    if not non_pk:
        return _render_upsert(table, columns, pk_cols, row, preserve_case, dialect=dialect)
    sets = ", ".join(
        "{} = {}".format(
            _q_ident(c, preserve_case, dialect),
            _sql_literal(val_by_col[c], ctypes.get(c), dialect=dialect),
        )
        for c in non_pk
    )
    where = " AND ".join(
        "{} = {}".format(
            _q_ident(kc, preserve_case, dialect),
            _sql_literal(val_by_col[kc], ctypes.get(kc), dialect=dialect),
        )
        for kc in pk_cols
    )
    return "UPDATE {} SET {} WHERE {};".format(qt, sets, where)


def _render_delete(
    table: Table,
    pk_cols: Sequence[str],
    pk_vals: Sequence[object],
    preserve_case: bool,
    dialect: str = "postgres",
) -> str:
    ctypes = _col_types(table)
    qt = _q_table(table, preserve_case, dialect)
    where = " AND ".join(
        "{} = {}".format(
            _q_ident(kc, preserve_case, dialect),
            _sql_literal(val, ctypes.get(kc), dialect=dialect),
        )
        for kc, val in zip(pk_cols, pk_vals)
    )
    return "DELETE FROM {} WHERE {};".format(qt, where)


def _diff_one_table(
    src,
    tgt,
    table: Table,
    *,
    sample_rows: int,
    max_errors: int,
    batch_size: int,
    preserve_case: bool,
    emit_repair_sql: bool,
    target_dialect: str = "postgres",
) -> Tuple[TableDiff, List[str], List[str]]:
    tgt_name = table.target_name(preserve_case)
    src_cnt = int(src.exact_row_count(table))
    qt = _q_table(table, preserve_case, target_dialect)
    try:
        cnt_rows = tgt.query("SELECT count(*) FROM {}".format(qt))
        tgt_cnt = int(cnt_rows[0][0]) if cnt_rows and cnt_rows[0] else 0
    except Exception as exc:  # noqa: BLE001
        td = TableDiff(
            table=table.fqn,
            target_table=tgt_name,
            source_count=src_cnt,
            target_count=0,
            rows_compared=0,
            passed=False,
            note="target table missing or unreadable: {}".format(exc),
        )
        return td, [], []

    columns = _column_names(table)
    pk = table.primary_key
    upserts_updates: List[str] = []
    deletes: List[str] = []

    if pk is None or not pk.columns:
        src_hashes = sorted(row_checksum(r) for r in src.stream_rows(table, columns))
        tcols = ", ".join(_q_ident(c, preserve_case, target_dialect) for c in columns)
        tgt_rows = tgt.query("SELECT {} FROM {}".format(tcols, qt))
        tgt_hashes = sorted(row_checksum(r) for r in tgt_rows)
        mism = abs(len(src_hashes) - len(tgt_hashes)) + sum(
            1 for a, b in zip(src_hashes, tgt_hashes) if a != b
        )
        td = TableDiff(
            table=table.fqn,
            target_table=tgt_name,
            source_count=src_cnt,
            target_count=tgt_cnt,
            rows_compared=min(len(src_hashes), len(tgt_hashes)),
            passed=(src_cnt == tgt_cnt and mism == 0),
            note="no primary key (multiset checksum diff={})".format(mism) if mism else "no primary key",
        )
        return td, upserts_updates, deletes

    is_sample = sample_rows > 0
    limit = sample_rows if is_sample else 1_000_000_000
    bs = batch_size if batch_size and batch_size > 0 else 1000
    src_rows = _source_rows(src, table, columns, pk.columns, limit, bs)
    pk_idx = [columns.index(c) for c in pk.columns]
    if is_sample:
        sampled_keys = [tuple(r[idx] for idx in pk_idx) for r in src_rows]
        tgt_rows = _target_rows_for_keys(
            tgt,
            table,
            columns,
            pk.columns,
            sampled_keys,
            preserve_case,
            render_literal=lambda val, ctype: _sql_literal(val, ctype, dialect=target_dialect),
            quote_ident_fn=lambda c: _q_ident(c, preserve_case, target_dialect),
            quote_table_fn=lambda _tn: qt,
        )
    else:
        tgt_rows = _target_rows(tgt, table, columns, pk.columns, limit, preserve_case)

    missing: List[List[Any]] = []
    extra: List[List[Any]] = []
    mismatched: List[List[Any]] = []
    total_drifts = 0
    omitted_drifts = 0
    compared = 0
    cap = max(1, int(max_errors)) if max_errors and max_errors > 0 else 1_000_000_000

    i = j = 0
    while i < len(src_rows) or j < len(tgt_rows):
        under_cap = total_drifts < cap
        if i < len(src_rows) and j < len(tgt_rows):
            sk = _pk_sort_key(src_rows[i], pk_idx)
            tk = _pk_sort_key(tgt_rows[j], pk_idx)
            if sk == tk:
                if row_checksum(src_rows[i]) != row_checksum(tgt_rows[j]):
                    total_drifts += 1
                    if under_cap:
                        pk_vals = [src_rows[i][idx] for idx in pk_idx]
                        mismatched.append([_json_safe(v) for v in pk_vals])
                        if emit_repair_sql:
                            upserts_updates.append(
                                _render_update(
                                    table, columns, pk.columns, src_rows[i], preserve_case, dialect=target_dialect
                                )
                            )
                    else:
                        omitted_drifts += 1
                compared += 1
                i += 1
                j += 1
                continue
            if sk < tk:
                total_drifts += 1
                if under_cap:
                    pk_vals = [src_rows[i][idx] for idx in pk_idx]
                    missing.append([_json_safe(v) for v in pk_vals])
                    if emit_repair_sql:
                        upserts_updates.append(
                            _render_upsert(
                                table, columns, pk.columns, src_rows[i], preserve_case, dialect=target_dialect
                            )
                        )
                else:
                    omitted_drifts += 1
                i += 1
                continue
            # Extra target row: never record/DELETE in sample mode (only looked up sampled source keys).
            if not is_sample:
                total_drifts += 1
                if under_cap:
                    pk_vals = [tgt_rows[j][idx] for idx in pk_idx]
                    extra.append([_json_safe(v) for v in pk_vals])
                    if emit_repair_sql:
                        deletes.append(
                            _render_delete(
                                table, pk.columns, pk_vals, preserve_case, dialect=target_dialect
                            )
                        )
                else:
                    omitted_drifts += 1
            j += 1
        elif i < len(src_rows):
            total_drifts += 1
            if under_cap:
                pk_vals = [src_rows[i][idx] for idx in pk_idx]
                missing.append([_json_safe(v) for v in pk_vals])
                if emit_repair_sql:
                    upserts_updates.append(
                        _render_upsert(
                            table, columns, pk.columns, src_rows[i], preserve_case, dialect=target_dialect
                        )
                    )
            else:
                omitted_drifts += 1
            i += 1
        else:
            if not is_sample:
                total_drifts += 1
                if under_cap:
                    pk_vals = [tgt_rows[j][idx] for idx in pk_idx]
                    extra.append([_json_safe(v) for v in pk_vals])
                    if emit_repair_sql:
                        deletes.append(
                            _render_delete(
                                table, pk.columns, pk_vals, preserve_case, dialect=target_dialect
                            )
                        )
                else:
                    omitted_drifts += 1
            j += 1

    truncated = omitted_drifts > 0
    note = ""
    if truncated:
        note = "truncated at max_errors={}; {} additional difference(s) omitted".format(
            cap, omitted_drifts
        )
    count_mismatch = (not is_sample) and (src_cnt != tgt_cnt)
    passed = (total_drifts == 0) and (not count_mismatch)
    td = TableDiff(
        table=table.fqn,
        target_table=tgt_name,
        source_count=src_cnt,
        target_count=tgt_cnt,
        rows_compared=compared,
        missing_pks=missing,
        extra_pks=extra,
        mismatched_pks=mismatched,
        passed=passed,
        note=note,
        repair_statements=len(upserts_updates) + len(deletes),
        truncated=truncated,
        omitted_drifts=omitted_drifts,
    )
    return td, upserts_updates, deletes


def run_diff(
    cfg: "ProjectConfig",
    *,
    sample_rows: int = 0,
    max_errors: int = 50,
    emit_repair_sql: bool = False,
    target_driver: Optional[Any] = None,
) -> DiffReport:
    """Compare source and target across structure, row counts, and canonical SHA-256 hashes."""
    from ..config.store import build_source_adapter, build_target_driver, connect_both

    src = build_source_adapter(cfg)
    tgt = target_driver if target_driver is not None else build_target_driver(cfg)
    connect_both(src, tgt)
    try:
        schema = src.introspect_schema(cfg.source.schema)
        pc = effective_preserve_case(cfg, tgt)
        struct_res = run_test(schema, tgt, pc)
        struct_errs = ["{}: {}".format(e.table, e.message) for e in struct_res.errors]

        target_dialect = str(getattr(tgt, "dialect", "postgres") or "postgres").lower()
        ordered = order_tables_by_fk(schema.tables)
        table_diffs: List[TableDiff] = []
        upserts_in_order: List[str] = []
        deletes_per_table: List[List[str]] = []

        for tbl in ordered:
            td, ups, dels = _diff_one_table(
                src,
                tgt,
                tbl,
                sample_rows=sample_rows,
                max_errors=max_errors,
                batch_size=cfg.options.batch_size,
                preserve_case=pc,
                emit_repair_sql=emit_repair_sql,
                target_dialect=target_dialect,
            )
            table_diffs.append(td)
            upserts_in_order.extend(ups)
            deletes_per_table.append(dels)

        repair_stmts: List[str] = []
        # Deletes must run child-before-parent to satisfy FK constraints; inserts/updates parent-first.
        for dels in reversed(deletes_per_table):
            repair_stmts.extend(dels)
        repair_stmts.extend(upserts_in_order)

        repair_sql = ""
        if emit_repair_sql and repair_stmts:
            headers = ["-- Any2HeliosDB idempotent drift repair SQL"]
            for td in table_diffs:
                if td.truncated:
                    headers.append(
                        "-- WARNING: {} truncated ({} additional difference(s) omitted; "
                        "re-run with higher --max-errors)".format(td.table, td.omitted_drifts)
                    )
            if sample_rows > 0:
                headers.append(
                    "-- NOTE: generated in --sample={} mode (DELETE statements suppressed).".format(
                        sample_rows
                    )
                )
            if target_dialect == "mysql":
                headers.append("SET sql_mode = REPLACE(@@sql_mode, 'NO_BACKSLASH_ESCAPES', '');")
                headers.append("START TRANSACTION;")
            else:
                headers.append("BEGIN;")
            repair_sql = "\n".join(headers + repair_stmts + ["COMMIT;", ""])

        all_ok = struct_res.passed and all(td.passed for td in table_diffs)
        return DiffReport(
            passed=bool(all_ok),
            structure_passed=bool(struct_res.passed),
            structure_errors=struct_errs,
            tables=table_diffs,
            repair_sql=repair_sql,
            excluded_internal_tables=list(getattr(schema, "excluded_internal_tables", ()) or ()),
        )
    finally:
        src.close()
        tgt.close()


def render_diff_text(report: DiffReport) -> str:
    lines = [
        "Any2HeliosDB Cross-Database Diff: {}".format("PASS" if report.passed else "DRIFT DETECTED"),
        "Structure: {}".format("PASS" if report.structure_passed else "FAIL"),
    ]
    for err in report.structure_errors:
        lines.append("  [structure] {}".format(err))
    for t in report.tables:
        status = "OK" if t.passed else "DRIFT"
        lines.append(
            "  [{status}] {tbl}: src={src} tgt={tgt} compared={cmp} missing={m} extra={e} changed={c}".format(
                status=status,
                tbl=t.table,
                src=t.source_count,
                tgt=t.target_count,
                cmp=t.rows_compared,
                m=len(t.missing_pks),
                e=len(t.extra_pks),
                c=len(t.mismatched_pks),
            )
        )
        if t.note:
            lines.append("      note: {}".format(t.note))
    if any(t.truncated for t in report.tables):
        lines.append("  [warning] one or more tables were truncated by --max-errors")
    if report.excluded_internal_tables:
        lines.append(
            "  [note] omitted HeliosDB-Nano internal table(s): {}".format(
                ", ".join(report.excluded_internal_tables)
            )
        )
    return "\n".join(lines)


def render_diff_json(report: DiffReport) -> str:
    return json.dumps(asdict(report), indent=2, sort_keys=True)


def render_diff_markdown(report: DiffReport) -> str:
    badge = "PASS" if report.passed else "DRIFT DETECTED"
    lines = [
        "## Any2HeliosDB Cross-Database Diff ({})".format(badge),
        "",
        "| Table | Source Rows | Target Rows | Missing | Extra | Changed | Status |",
        "|---|---:|---:|---:|---:|---:|---|",
    ]
    for t in report.tables:
        lines.append(
            "| `{tbl}` | {src} | {tgt} | {m} | {e} | {c} | {st} |".format(
                tbl=t.table,
                src=t.source_count,
                tgt=t.target_count,
                m=len(t.missing_pks),
                e=len(t.extra_pks),
                c=len(t.mismatched_pks),
                st="OK" if t.passed else "DRIFT",
            )
        )
    if any(t.truncated for t in report.tables):
        lines.append("")
        lines.append("### Truncation Warnings")
        for t in report.tables:
            if t.truncated:
                lines.append("- `{}`: {}".format(t.table, t.note))
    if report.structure_errors:
        lines.append("")
        lines.append("### Structure Errors")
        for err in report.structure_errors:
            lines.append("- {}".format(err))
    if report.excluded_internal_tables:
        lines.append("")
        lines.append(
            "> Omitted HeliosDB-Nano internal table(s): {}".format(
                ", ".join("`{}`".format(t) for t in report.excluded_internal_tables)
            )
        )
    return "\n".join(lines) + "\n"


def render_diff_junit(report: DiffReport) -> str:
    failures = sum(1 for t in report.tables if not t.passed) + (0 if report.structure_passed else 1)
    tests = len(report.tables) + 1
    suite = ET.Element(
        "testsuite",
        attrib={
            "name": "any2heliosdb-diff",
            "tests": str(tests),
            "failures": str(failures),
        },
    )
    sc = ET.SubElement(suite, "testcase", attrib={"classname": "any2heliosdb.diff", "name": "_structure"})
    if not report.structure_passed:
        fail = ET.SubElement(sc, "failure", attrib={"message": "structure mismatch"})
        fail.text = "\n".join(report.structure_errors)

    for t in report.tables:
        tc = ET.SubElement(
            suite,
            "testcase",
            attrib={"classname": "any2heliosdb.diff", "name": t.table},
        )
        if not t.passed:
            fail = ET.SubElement(
                tc,
                "failure",
                attrib={
                    "message": "src={} tgt={} missing={} extra={} changed={}".format(
                        t.source_count,
                        t.target_count,
                        len(t.missing_pks),
                        len(t.extra_pks),
                        len(t.mismatched_pks),
                    )
                },
            )
            fail.text = json.dumps(
                {
                    "missing_pks": t.missing_pks,
                    "extra_pks": t.extra_pks,
                    "mismatched_pks": t.mismatched_pks,
                }
            )
    return ET.tostring(suite, encoding="unicode")
