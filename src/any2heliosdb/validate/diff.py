"""Standalone cross-database diff & idempotent SQL repair generator (``a2h diff``).

Works across any Any2HeliosDB source dialect (Oracle, MySQL, PostgreSQL, MSSQL,
SQLite) and any target (HeliosDB-Nano, HeliosProxy, PostgreSQL, MySQL), reusing
the collation-independent, driver-agnostic canonical checksum engine from
:mod:`any2heliosdb.validate.data`.
"""
from __future__ import annotations

import datetime as _dt
import json
import xml.etree.ElementTree as ET
from dataclasses import asdict, dataclass, field
from decimal import Decimal
from typing import TYPE_CHECKING, Any, List, Optional, Sequence, Tuple

from ..core.catalog_model import Table, order_tables_by_fk
from ..core.identifiers import quote_table as _quote_table, render_ident as _ident
from .data import (
    _column_names,
    _pk_sort_key,
    _source_rows,
    _table,
    _target_rows,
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


@dataclass
class DiffReport:
    """Complete structural + data diff report across all source tables."""

    passed: bool
    structure_passed: bool
    structure_errors: List[str] = field(default_factory=list)
    tables: List[TableDiff] = field(default_factory=list)
    repair_sql: str = ""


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


def _sql_literal(v: object) -> str:
    if v is None:
        return "NULL"
    if isinstance(v, bool):
        return "TRUE" if v else "FALSE"
    if isinstance(v, (int, float, Decimal)):
        return str(v)
    if isinstance(v, (bytes, bytearray, memoryview)):
        raw = v.tobytes() if isinstance(v, memoryview) else bytes(v)
        return "E'\\\\x{}'::bytea".format(raw.hex())
    if isinstance(v, _dt.datetime):
        return "'{}'".format(v.isoformat(sep=" ").replace("'", "''"))
    if isinstance(v, (_dt.date, _dt.time)):
        return "'{}'".format(v.isoformat().replace("'", "''"))
    return "'{}'".format(str(v).replace("'", "''"))


def _render_upsert(
    table: Table,
    columns: Sequence[str],
    pk_cols: Sequence[str],
    row: Sequence[object],
    preserve_case: bool,
) -> str:
    qt = _table(table, preserve_case)
    col_sql = ", ".join(_ident(c, preserve_case) for c in columns)
    val_sql = ", ".join(_sql_literal(v) for v in row)
    pk_sql = ", ".join(_ident(c, preserve_case) for c in pk_cols)
    pk_set = set(pk_cols)
    non_pk = [c for c in columns if c not in pk_set]
    if non_pk:
        sets = ", ".join(
            "{0} = EXCLUDED.{0}".format(_ident(c, preserve_case)) for c in non_pk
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
) -> str:
    qt = _table(table, preserve_case)
    pk_set = set(pk_cols)
    val_by_col = dict(zip(columns, row))
    non_pk = [c for c in columns if c not in pk_set]
    if not non_pk:
        return _render_upsert(table, columns, pk_cols, row, preserve_case)
    sets = ", ".join(
        "{} = {}".format(_ident(c, preserve_case), _sql_literal(val_by_col[c]))
        for c in non_pk
    )
    where = " AND ".join(
        "{} = {}".format(_ident(kc, preserve_case), _sql_literal(val_by_col[kc]))
        for kc in pk_cols
    )
    return "UPDATE {} SET {} WHERE {};".format(qt, sets, where)


def _render_delete(
    table: Table,
    pk_cols: Sequence[str],
    pk_vals: Sequence[object],
    preserve_case: bool,
) -> str:
    qt = _table(table, preserve_case)
    where = " AND ".join(
        "{} = {}".format(_ident(kc, preserve_case), _sql_literal(val))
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
) -> Tuple[TableDiff, List[str], List[str]]:
    tgt_name = table.target_name(preserve_case)
    src_cnt = int(src.exact_row_count(table))
    qt = _quote_table(tgt_name)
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
        tcols = ", ".join(_ident(c, preserve_case) for c in columns)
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

    limit = sample_rows if sample_rows > 0 else 1_000_000_000
    bs = batch_size if batch_size and batch_size > 0 else 1000
    src_rows = _source_rows(src, table, columns, pk.columns, limit, bs)
    tgt_rows = _target_rows(tgt, table, columns, pk.columns, limit, preserve_case)
    pk_idx = [columns.index(c) for c in pk.columns]

    missing: List[List[Any]] = []
    extra: List[List[Any]] = []
    mismatched: List[List[Any]] = []
    total_drifts = 0
    compared = 0
    cap = max(1, int(max_errors)) if max_errors and max_errors > 0 else 1_000_000_000

    i = j = 0
    while (i < len(src_rows) or j < len(tgt_rows)) and total_drifts < cap:
        if i < len(src_rows) and j < len(tgt_rows):
            sk = _pk_sort_key(src_rows[i], pk_idx)
            tk = _pk_sort_key(tgt_rows[j], pk_idx)
            if sk == tk:
                if row_checksum(src_rows[i]) != row_checksum(tgt_rows[j]):
                    total_drifts += 1
                    pk_vals = [src_rows[i][idx] for idx in pk_idx]
                    mismatched.append([_json_safe(v) for v in pk_vals])
                    if emit_repair_sql:
                        upserts_updates.append(
                            _render_update(table, columns, pk.columns, src_rows[i], preserve_case)
                        )
                compared += 1
                i += 1
                j += 1
                continue
            if sk < tk:
                total_drifts += 1
                pk_vals = [src_rows[i][idx] for idx in pk_idx]
                missing.append([_json_safe(v) for v in pk_vals])
                if emit_repair_sql:
                    upserts_updates.append(
                        _render_upsert(table, columns, pk.columns, src_rows[i], preserve_case)
                    )
                i += 1
                continue
            total_drifts += 1
            pk_vals = [tgt_rows[j][idx] for idx in pk_idx]
            extra.append([_json_safe(v) for v in pk_vals])
            if emit_repair_sql:
                deletes.append(_render_delete(table, pk.columns, pk_vals, preserve_case))
            j += 1
        elif i < len(src_rows):
            total_drifts += 1
            pk_vals = [src_rows[i][idx] for idx in pk_idx]
            missing.append([_json_safe(v) for v in pk_vals])
            if emit_repair_sql:
                upserts_updates.append(
                    _render_upsert(table, columns, pk.columns, src_rows[i], preserve_case)
                )
            i += 1
        else:
            total_drifts += 1
            pk_vals = [tgt_rows[j][idx] for idx in pk_idx]
            extra.append([_json_safe(v) for v in pk_vals])
            if emit_repair_sql:
                deletes.append(_render_delete(table, pk.columns, pk_vals, preserve_case))
            j += 1

    count_mismatch = (sample_rows <= 0) and (src_cnt != tgt_cnt)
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
        repair_statements=len(upserts_updates) + len(deletes),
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
            repair_sql = "\n".join(
                ["-- Any2HeliosDB idempotent drift repair SQL", "BEGIN;"]
                + repair_stmts
                + ["COMMIT;", ""]
            )

        all_ok = struct_res.passed and all(td.passed for td in table_diffs)
        return DiffReport(
            passed=bool(all_ok),
            structure_passed=bool(struct_res.passed),
            structure_errors=struct_errs,
            tables=table_diffs,
            repair_sql=repair_sql,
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
    if report.structure_errors:
        lines.append("")
        lines.append("### Structure Errors")
        for err in report.structure_errors:
            lines.append("- {}".format(err))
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
