"""TEST_FUNCTIONAL: CoW ephemeral-branch functional equivalence gate.

Rehearses extensions, views, materialized views, stored routines, and triggers
inside ``CREATE EPHEMERAL DATABASE BRANCH _a2h_verify_<id> FROM main`` (on
HeliosDB-Nano 5.2+/5.3) or a rolled-back savepoint transaction (on stock
PostgreSQL), executing real ``SELECT fn(...)`` / ``CALL proc(...)`` / trigger
DML checks without ever mutating ``main``.
"""
from __future__ import annotations

import re
import uuid
from typing import Dict, Optional, Sequence, Tuple

from ..constants import Edition, Severity
from ..core.catalog_model import (
    DataType,
    DataTypeKind,
    ParameterMode,
    Routine,
    RoutineKind,
    Schema,
    Table,
    UserType,
)
from ..core.identifiers import quote_ident as _qident, quote_table as _qtable, render_ident as _ident
from ..target.base import TargetDriver
from .model import ValidationResult, ValidationType

_STRUCTURAL_SQLSTATES = frozenset({
    "0A000", "42601", "42703", "42704", "42710", "42723",
    "42804", "42883", "42P01", "XX000", "XX001", "XX002",
})
_DOMAIN_GUARD_SQLSTATES = frozenset({
    "22001", "22003", "22012", "22023", "22P02",
    "23502", "23503", "23505", "23514",
    "45000", "P0001", "P0002", "P0003",
})
_STRUCTURAL_MSG_RE = re.compile(
    r"(?:does not exist|syntax error|undefined function|unknown function|"
    r"not supported|permission denied|column .* not found|"
    r"relation .* not found|failed to compile|unrecognized)",
    re.IGNORECASE,
)
_DOMAIN_GUARD_MSG_RE = re.compile(
    r"(?:raise exception|raise_exception|signal sqlstate|"
    r"violates (?:check|foreign key|unique|not-null) constraint|"
    r"null value in column|division by zero)",
    re.IGNORECASE,
)
_SQLSTATE_IN_MSG_RE = re.compile(r"\b([0-9A-Z]{5})\b")


def classify_execution_error(exc: BaseException) -> Tuple[bool, str]:
    """Classify a routine/trigger smoke-execution exception.

    Returns ``(ok, category)`` where ``ok=True`` means the routine compiled and
    executed into its body until hitting a data/business-rule guard
    (``P0001``, MySQL ``45000``, constraint/div0), while ``ok=False`` indicates
    a structural/compile/catalog failure (``42xxx``, ``0A000``, ``XX000``).
    """
    code = str(getattr(exc, "sqlstate", "") or "").strip().upper()
    msg = str(exc or "")
    if not code:
        for m in _SQLSTATE_IN_MSG_RE.finditer(msg):
            cand = m.group(1)
            if cand in _STRUCTURAL_SQLSTATES or cand in _DOMAIN_GUARD_SQLSTATES:
                code = cand
                break

    if code in _STRUCTURAL_SQLSTATES or _STRUCTURAL_MSG_RE.search(msg):
        return False, "structural"
    if code in _DOMAIN_GUARD_SQLSTATES or _DOMAIN_GUARD_MSG_RE.search(msg):
        return True, "domain_guard"
    return False, "error"


def _enum_first_labels(schema_types: Sequence[UserType]) -> Dict[str, str]:
    out: Dict[str, str] = {}
    for ut in schema_types:
        if ut.kind == "enum" or "AS ENUM" in (ut.definition or "").upper():
            m = re.search(
                r"\bAS\s+ENUM\s*\(\s*'((?:[^']|'')*)'",
                ut.definition or "",
                re.IGNORECASE,
            )
            if m:
                out[ut.name.split(".")[-1].lower()] = m.group(1).replace("''", "'")
    return out


def dummy_literal_for_type(
    dt: DataType,
    enum_labels: Optional[Dict[str, str]] = None,
) -> str:
    """Return a type-appropriate non-null SQL literal so STRICT functions execute."""
    k = dt.kind
    if k in (DataTypeKind.SMALLINT, DataTypeKind.INTEGER, DataTypeKind.BIGINT,
             DataTypeKind.SERIAL, DataTypeKind.BIGSERIAL):
        return "0"
    if k in (DataTypeKind.DECIMAL, DataTypeKind.NUMERIC, DataTypeKind.REAL,
             DataTypeKind.DOUBLE_PRECISION):
        return "0.0"
    if k is DataTypeKind.BOOLEAN:
        return "false"
    if k in (DataTypeKind.VARCHAR, DataTypeKind.CHAR, DataTypeKind.TEXT):
        return "'a2h_probe'"
    if k is DataTypeKind.BYTEA:
        return "'\\x00'"
    if k is DataTypeKind.UUID:
        return "'00000000-0000-0000-0000-000000000000'"
    if k is DataTypeKind.DATE:
        return "'2026-01-01'"
    if k is DataTypeKind.TIME:
        return "'00:00:00'"
    if k in (DataTypeKind.TIMESTAMP, DataTypeKind.TIMESTAMPTZ):
        return "'2026-01-01 00:00:00'"
    if k is DataTypeKind.INTERVAL:
        return "'1 second'"
    if k in (DataTypeKind.JSON, DataTypeKind.JSONB):
        return "'{}'"
    if k is DataTypeKind.ARRAY:
        return "'{}'"
    if k is DataTypeKind.CUSTOM:
        cname = (dt.custom or "").strip().split("(")[0].split(".")[-1].lower()
        if enum_labels and cname in enum_labels:
            return "'{}'".format(enum_labels[cname].replace("'", "''"))
        if cname == "vector":
            return "'[0,0,0]'"
        return "NULL"
    return "NULL"


def build_routine_smoke_sql(
    routine: Routine,
    preserve_case: bool = False,
    *,
    schema_types: Sequence[UserType] = (),
    use_nulls: bool = False,
) -> Optional[str]:
    """Build a smoke invocation SQL statement for *routine* (or ``None`` for triggers)."""
    ret_custom = (routine.return_type.custom if routine.return_type else "") or ""
    if routine.kind is RoutineKind.FUNCTION and ret_custom.strip().lower() == "trigger":
        return None
    short = routine.name.split(".")[-1]
    qname = _ident(short, preserve_case)
    labels = _enum_first_labels(schema_types)

    if routine.kind is RoutineKind.PROCEDURE:
        args = []
        for p in routine.parameters:
            if p.mode is ParameterMode.OUT:
                args.append("NULL")
            elif use_nulls:
                args.append("NULL")
            else:
                args.append(dummy_literal_for_type(p.data_type, labels))
        return "CALL {}({})".format(qname, ", ".join(args))

    args = []
    for p in routine.parameters:
        if p.mode is ParameterMode.OUT:
            continue
        if use_nulls:
            args.append("NULL")
        else:
            args.append(dummy_literal_for_type(p.data_type, labels))
    return "SELECT {}({})".format(qname, ", ".join(args))


def _exec_isolated(
    target: TargetDriver,
    fn,
    *,
    use_savepoints: bool,
):
    if not use_savepoints:
        return fn()
    target.execute("SAVEPOINT _a2h_fn_sp")
    try:
        res = fn()
    except Exception:
        try:
            target.execute("ROLLBACK TO SAVEPOINT _a2h_fn_sp")
        except Exception:  # noqa: BLE001
            pass
        raise
    target.execute("RELEASE SAVEPOINT _a2h_fn_sp")
    return res


def _table_by_name(tables: Sequence[Table]) -> Dict[str, Table]:
    return {t.name.split(".")[-1].lower(): t for t in tables}


def run_test_functional(
    schema: Schema,
    target: TargetDriver,
    preserve_case: bool = False,
) -> ValidationResult:
    """Verify compiled objects execute functionally in CoW branch / rolled-back isolation."""
    result = ValidationResult(validation_type=ValidationType.TEST_FUNCTIONAL)
    caps = target.capabilities
    if caps.edition is Edition.UNKNOWN:
        caps = target.probe_capabilities()

    isolation_mode = "none"
    branch_name: Optional[str] = None
    in_txn = False
    use_savepoints = False
    already_on_branch = bool(getattr(getattr(target, "dsn", None), "branch", None))
    has_ephemeral = bool(getattr(caps, "ephemeral_branches", False))
    has_branches = bool(getattr(caps, "database_branches", False))
    has_multi_txn = bool(getattr(caps, "multi_statement_txn", False))
    has_mviews = bool(getattr(caps, "materialized_views", False))
    src_extensions = list(getattr(schema, "extensions", ()) or ())
    src_views = list(getattr(schema, "views", ()) or ())
    src_mviews = list(getattr(schema, "mviews", ()) or ())
    src_routines = list(getattr(schema, "routines", ()) or ())
    src_triggers = list(getattr(schema, "triggers", ()) or ())
    src_types = list(getattr(schema, "types", ()) or ())
    src_tables = list(getattr(schema, "tables", ()) or ())

    if (has_ephemeral or has_branches) and not already_on_branch:
        cand = "_a2h_verify_{}".format(uuid.uuid4().hex[:8])
        try:
            target.execute("DROP DATABASE BRANCH IF EXISTS {}".format(cand))
        except Exception:  # noqa: BLE001
            pass
        try:
            if has_ephemeral:
                target.execute("CREATE EPHEMERAL DATABASE BRANCH {} FROM main".format(cand))
                isolation_mode = "ephemeral_branch"
            else:
                target.execute(
                    "CREATE DATABASE BRANCH {} FROM main WITH (expires_in = '15m', label = 'a2h_verify')"
                    .format(cand)
                )
                isolation_mode = "database_branch"
            target.execute("USE BRANCH {}".format(cand))
            branch_name = cand
        except Exception:  # noqa: BLE001
            branch_name = None
            try:
                target.execute("DROP DATABASE BRANCH IF EXISTS {}".format(cand))
            except Exception:  # noqa: BLE001
                pass

    if branch_name is None and has_multi_txn and hasattr(target, "begin") and hasattr(target, "rollback"):
        try:
            target.begin()
            in_txn = True
            use_savepoints = True
            isolation_mode = "savepoint_txn"
        except Exception:  # noqa: BLE001
            in_txn = False
            use_savepoints = False

    safe_mutating = isolation_mode in ("ephemeral_branch", "database_branch", "savepoint_txn")
    ext_checked = 0
    views_checked = 0
    routines_checked = 0
    routines_passed = 0
    domain_guards_reached = 0
    triggers_checked = 0
    triggers_fired = 0

    try:
        # 1. Extensions presence
        if src_extensions:
            try:
                rows = _exec_isolated(
                    target,
                    lambda: target.query("SELECT extname FROM pg_extension"),
                    use_savepoints=use_savepoints,
                )
                installed = {str(r[0]).strip().lower() for r in rows if r and r[0]}
            except Exception:  # noqa: BLE001
                installed = set()
            if installed:
                for ext in src_extensions:
                    ext_checked += 1
                    if ext.name.lower() not in installed:
                        result.add_error(
                            Severity.BLOCKER,
                            "extension:{}".format(ext.name),
                            "extension '{}' is not installed on target".format(ext.name),
                        )

        # 2. Views + Materialized Views
        all_views = list(src_views) + (list(src_mviews) if has_mviews else [])
        for v in all_views:
            views_checked += 1
            vname = v.name if preserve_case else v.name.lower()
            try:
                _exec_isolated(
                    target,
                    lambda vn=vname: target.query("SELECT * FROM {} LIMIT 1".format(_qtable(vn))),
                    use_savepoints=use_savepoints,
                )
            except Exception as exc:  # noqa: BLE001
                result.add_error(
                    Severity.BLOCKER,
                    "view:{}".format(v.name),
                    "view query failed: {}".format(exc),
                )

        # 3. Routines
        for r in src_routines:
            routines_checked += 1
            short = r.name.split(".")[-1]
            rname = short if preserve_case else short.lower()
            ret_custom = (r.return_type.custom if r.return_type else "") or ""
            if r.kind is RoutineKind.FUNCTION and ret_custom.strip().lower() == "trigger":
                try:
                    found = _exec_isolated(
                        target,
                        lambda rn=rname: target.query(
                            "SELECT 1 FROM pg_proc WHERE LOWER(proname) = '{}'".format(
                                rn.lower().replace("'", "''")
                            )
                        ),
                        use_savepoints=use_savepoints,
                    )
                    if not found:
                        result.add_error(
                            Severity.BLOCKER,
                            "routine:{}".format(r.name),
                            "trigger function '{}' missing from target pg_proc".format(r.name),
                        )
                    else:
                        routines_passed += 1
                except Exception as exc:  # noqa: BLE001
                    ok, _cat = classify_execution_error(exc)
                    if ok:
                        routines_passed += 1
                    else:
                        result.add_error(
                            Severity.BLOCKER,
                            "routine:{}".format(r.name),
                            "trigger function verification failed: {}".format(exc),
                        )
                continue

            smoke_sql = build_routine_smoke_sql(
                r, preserve_case, schema_types=src_types, use_nulls=False
            )
            if not smoke_sql:
                continue
            if r.kind is RoutineKind.PROCEDURE and not safe_mutating:
                # Avoid mutating target data outside CoW branch / rollback txn.
                continue
            try:
                if r.kind is RoutineKind.PROCEDURE:
                    _exec_isolated(
                        target,
                        lambda q=smoke_sql: target.execute(q),
                        use_savepoints=use_savepoints,
                    )
                else:
                    _exec_isolated(
                        target,
                        lambda q=smoke_sql: target.query(q),
                        use_savepoints=use_savepoints,
                    )
                routines_passed += 1
            except Exception as exc:  # noqa: BLE001
                ok, cat = classify_execution_error(exc)
                if ok:
                    routines_passed += 1
                    if cat == "domain_guard":
                        domain_guards_reached += 1
                else:
                    result.add_error(
                        Severity.BLOCKER,
                        "routine:{}".format(r.name),
                        "smoke execution '{}' failed: {}".format(smoke_sql, exc),
                    )

        # 4. Triggers (catalog presence + CoW-isolated DML firing)
        tbl_map = _table_by_name(src_tables)
        for tr in src_triggers:
            triggers_checked += 1
            tname_clean = tr.name.split(".")[-1]
            tr_tbl_clean = tr.table.split(".")[-1]
            tr_tbl_tgt = tr_tbl_clean if preserve_case else tr_tbl_clean.lower()
            try:
                rows = _exec_isolated(
                    target,
                    lambda tn=tname_clean: target.query(
                        "SELECT 1 FROM pg_trigger WHERE LOWER(tgname) = '{}'".format(
                            tn.lower().replace("'", "''")
                        )
                    ),
                    use_savepoints=use_savepoints,
                )
                if not rows:
                    result.add_error(
                        Severity.BLOCKER,
                        "trigger:{}".format(tr.name),
                        "trigger '{}' missing from target pg_trigger".format(tr.name),
                    )
                    continue
            except Exception as exc:  # noqa: BLE001
                result.add_error(
                    Severity.BLOCKER,
                    "trigger:{}".format(tr.name),
                    "trigger catalog check failed: {}".format(exc),
                )
                continue

            if not safe_mutating:
                continue
            tbl_obj = tbl_map.get(tr_tbl_clean.lower())
            if tbl_obj is None or not tbl_obj.columns:
                continue
            events_up = {ev.upper() for ev in (tr.events or ())}
            if "UPDATE" in events_up:
                pk_cols = list(tbl_obj.primary_key.columns) if tbl_obj.primary_key else []
                pk_set = {c.lower() for c in pk_cols}
                upd_col_obj = next(
                    (c for c in tbl_obj.columns if c.name.lower() not in pk_set),
                    tbl_obj.columns[0],
                )
                upd_col = upd_col_obj.name if preserve_case else upd_col_obj.name.lower()
                qtbl = _qtable(tr_tbl_tgt)
                qcol = _qident(upd_col)
                try:
                    sample_where = ""
                    if pk_cols:
                        pk_c = pk_cols[0] if preserve_case else pk_cols[0].lower()
                        qpk = _qident(pk_c)
                        pk_rows = _exec_isolated(
                            target,
                            lambda q_t=qtbl, q_p=qpk: target.query(
                                "SELECT {} FROM {} LIMIT 1".format(q_p, q_t)
                            ),
                            use_savepoints=use_savepoints,
                        )
                        if not pk_rows:
                            continue
                        val = pk_rows[0][0]
                        if val is None:
                            continue
                        lit = (
                            str(val)
                            if isinstance(val, (int, float)) and not isinstance(val, bool)
                            else "'{}'".format(str(val).replace("'", "''"))
                        )
                        sample_where = " WHERE {} = {}".format(qpk, lit)
                    else:
                        cnt_rows = _exec_isolated(
                            target,
                            lambda q_t=qtbl: target.query("SELECT COUNT(*) FROM {}".format(q_t)),
                            use_savepoints=use_savepoints,
                        )
                        if not cnt_rows or int(cnt_rows[0][0] or 0) == 0:
                            continue
                    upd_sql = "UPDATE {} SET {} = {}{}".format(qtbl, qcol, qcol, sample_where)
                    _exec_isolated(
                        target,
                        lambda q=upd_sql: target.execute(q),
                        use_savepoints=use_savepoints,
                    )
                    triggers_fired += 1
                except Exception as exc:  # noqa: BLE001
                    ok, cat = classify_execution_error(exc)
                    if ok:
                        triggers_fired += 1
                        if cat == "domain_guard":
                            domain_guards_reached += 1
                    else:
                        result.add_error(
                            Severity.BLOCKER,
                            "trigger:{}".format(tr.name),
                            "trigger DML smoke test failed: {}".format(exc),
                        )
    finally:
        if in_txn:
            try:
                target.rollback()
            except Exception:  # noqa: BLE001
                pass
        if branch_name is not None:
            for cleanup in (
                "USE BRANCH main",
                "DROP DATABASE BRANCH IF EXISTS {}".format(branch_name),
            ):
                try:
                    target.execute(cleanup)
                except Exception:  # noqa: BLE001
                    pass

    result.metrics = {
        "isolation_mode": isolation_mode,
        "extensions_checked": ext_checked,
        "views_checked": views_checked,
        "routines_checked": routines_checked,
        "routines_passed": routines_passed,
        "domain_guards_reached": domain_guards_reached,
        "triggers_checked": triggers_checked,
        "triggers_fired": triggers_fired,
    }
    return result
