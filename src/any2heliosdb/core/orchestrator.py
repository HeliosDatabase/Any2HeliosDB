"""End-to-end migration orchestrator (sequential reference path).

Drives: introspect source → emit + apply DDL → stream + load data (COPY fast
path when the capability probe allows it, else INSERT) → add foreign keys last
→ create views. Parallelism, chunking, and resume layer on top of this in the
data engine (manifest-driven); this sequential path is the correctness baseline
and is what the smoke/integration tests exercise.
"""
from __future__ import annotations

import logging
import os
import re
import secrets
from dataclasses import dataclass, field, replace
from typing import Callable, Dict, List, Optional, Set, Tuple

from ..constants import Edition
from ..core.catalog_model import DataTypeKind, Routine, Trigger
from ..errors import Any2HeliosError, ConfigError
from ..emit import mysql_ddl, oracle_ddl
from ..emit.ddl import (
    render_create_table,
    render_drop_foreign_keys,
    render_extension,
    render_foreign_keys,
    render_index,
    render_materialized_view,
    render_primary_key,
    render_sequence,
    render_view,
)
from ..plsql.deps import (
    detect_routine_overloads,
    order_procedural_objects,
    partition_routines_for_tables,
)
from ..plsql.mysql_psm import (
    has_vendor_plugin_or_dynamic_sql,
    render_events_cron_manifest,
    strip_mysql_definer_and_delimiters,
    transpile_mysql_psm_to_plpgsql,
)
from ..plsql.rewrite import rewrite_sql
from ..sandbox.ephemeral import split_sql_statements
from ..sources.base import SourceAdapter
from ..target.base import TargetDriver, is_nano_internal_table
from ..target.mysql_driver import mysql_ident
from ..target.psycopg_driver import quote_table
from ..typemap.registry import TypeRegistry

_LOG = logging.getLogger("any2heliosdb.orchestrator")


def _canon_host(host: Optional[str]) -> str:
    h = (host or "").strip().lower().strip("[]")
    if h in ("localhost", "127.0.0.1", "::1", ""):
        return "localhost"
    return h


def _split_db_branch(dbname: Optional[str], branch: Optional[str]) -> Tuple[str, str]:
    db = (dbname or "").strip()
    br = (branch or "").strip()
    if not br and "@" in db:
        db, br = db.split("@", 1)
    return db, br


def _dialect_str(obj: object, default: str = "") -> str:
    raw = getattr(obj, "dialect", None)
    if raw is None:
        return default
    return str(getattr(raw, "value", raw)).strip().lower()


def _query_one_optional(target: object, sql: str) -> Optional[Tuple]:
    if not hasattr(target, "query"):
        return None
    rows = target.query(sql)
    if rows:
        return tuple(rows[0])
    return None


def _is_local_target_dsn(tgt_dsn: object) -> bool:
    if tgt_dsn is None:
        return False
    host = str(getattr(tgt_dsn, "host", "") or "").strip().lower()
    driver = str(getattr(getattr(tgt_dsn, "driver", None), "value", getattr(tgt_dsn, "driver", "")) or "").lower()
    return host == "local" or driver == "nano_embedded"


def assert_distinct_config_targets(cfg) -> None:
    """Pure-config check catching obvious same-database source/target configs without I/O."""
    src = getattr(cfg, "source", None)
    tgt = getattr(cfg, "target", None)
    if src is None or tgt is None:
        return
    src_d = _dialect_str(src)
    tgt_drv = str(getattr(getattr(tgt, "driver", None), "value", getattr(tgt, "driver", "")) or "").lower()
    if src_d == "sqlite" or tgt_drv == "nano_embedded":
        src_path = getattr(src, "database", None) or getattr(src, "service_name", None)
        tgt_path = getattr(tgt, "dbname", None)
        if src_path and tgt_path and src_path != ":memory:" and tgt_path != ":memory:":
            if (
                (src_d == "sqlite" and tgt_drv == "nano_embedded")
                or (src_d == "sqlite" and str(getattr(tgt, "host", "") or "").lower() == "local")
            ):
                if os.path.realpath(str(src_path)) == os.path.realpath(str(tgt_path)):
                    raise ConfigError(
                        "refusing to migrate: source and target point to the same local path ({})".format(
                            os.path.realpath(str(src_path))
                        )
                    )
    if src_d == "postgresql" and tgt_drv == "psycopg":
        src_db, src_br = _split_db_branch(
            getattr(src, "database", None) or getattr(src, "service_name", None) or "postgres",
            None,
        )
        tgt_db, tgt_br = _split_db_branch(getattr(tgt, "dbname", None) or "postgres", getattr(tgt, "branch", None))
        src_schema = (getattr(src, "schema", None) or "public").strip().lower()
        tgt_schema = "public"
        if (
            _canon_host(getattr(src, "host", None)) == _canon_host(getattr(tgt, "host", None))
            and int(getattr(src, "port", 0) or 0) == int(getattr(tgt, "port", 0) or 0)
            and src_db == tgt_db
            and src_br == tgt_br
            and src_schema == tgt_schema
        ):
            raise ConfigError(
                "refusing to migrate: source and target point to the same PostgreSQL database "
                "'{}' and schema '{}' ({}:{})".format(
                    tgt_db, tgt_schema, getattr(tgt, "host", ""), getattr(tgt, "port", "")
                )
            )
    if src_d == "mysql" and tgt_drv == "mysql":
        src_db = (getattr(src, "schema", None) or getattr(src, "database", None) or "").strip()
        tgt_db = (getattr(tgt, "dbname", None) or "").strip()
        if (
            src_db
            and tgt_db
            and _canon_host(getattr(src, "host", None)) == _canon_host(getattr(tgt, "host", None))
            and int(getattr(src, "port", 0) or 0) == int(getattr(tgt, "port", 0) or 0)
            and src_db.lower() == tgt_db.lower()
        ):
            raise ConfigError(
                "refusing to migrate: source and target point to the same MySQL database '{}' ({}:{})".format(
                    tgt_db, getattr(tgt, "host", ""), getattr(tgt, "port", "")
                )
            )


def assert_distinct_source_and_target(
    source: object,
    target: object,
    *,
    source_schema: Optional[str] = None,
    target_schema: Optional[str] = None,
) -> None:
    """Prove *source* and *target* do not write into the same database and schema (A2H-X01).

    PostgreSQL-wire / HeliosDB-Nano: acquires a random advisory lock on target and
    attempts the same lock on source; refused only when both hit the same DB and
    same target schema (copying between two schemas of the same DB remains allowed).
    MySQL: acquires a random ``GET_LOCK`` on target, checks ``IS_USED_LOCK`` on
    source, and compares database names.
    SQLite / embedded ``.nano``: compares ``os.path.realpath``.
    """
    src_d = _dialect_str(source)
    tgt_d = _dialect_str(target, default="postgres")
    src_dsn = getattr(source, "dsn", None)
    tgt_dsn = getattr(target, "dsn", None)

    # 1. Local file / embedded DB path check (SQLite / .nano)
    if src_d == "sqlite" or tgt_d == "sqlite" or _is_local_target_dsn(tgt_dsn):
        src_path = getattr(src_dsn, "database", None) or getattr(src_dsn, "service_name", None)
        tgt_path = getattr(tgt_dsn, "dbname", None)
        if src_path and tgt_path and src_path != ":memory:" and tgt_path != ":memory:":
            both_local = (
                src_d == "sqlite"
                or tgt_d == "sqlite"
                or _is_local_target_dsn(tgt_dsn)
            )
            if both_local and os.path.realpath(str(src_path)) == os.path.realpath(str(tgt_path)):
                raise ConfigError(
                    "refusing to run: source and target resolve to the same database file/path ({})".format(
                        os.path.realpath(str(src_path))
                    )
                )

    # 2. PostgreSQL-wire / HeliosDB-Nano check
    if src_d == "postgresql" and tgt_d == "postgres" and not _is_local_target_dsn(tgt_dsn):
        src_db, src_br = _split_db_branch(
            getattr(src_dsn, "database", None) or getattr(src_dsn, "service_name", None), None
        )
        tgt_db, tgt_br = _split_db_branch(
            getattr(tgt_dsn, "dbname", None), getattr(tgt_dsn, "branch", None)
        )
        if tgt_br and tgt_br != src_br:
            return  # isolated CoW rehearsal branch

        def _resolve_pg_schemas() -> Tuple[str, str]:
            ss = source_schema or getattr(src_dsn, "schema", None)
            if not ss and hasattr(source, "_q1"):
                try:
                    row = source._q1("SELECT current_schema()")
                    if row and row[0]:
                        ss = str(row[0])
                except Exception:  # noqa: BLE001
                    pass
            ts = target_schema
            if not ts and hasattr(target, "query"):
                try:
                    row = _query_one_optional(target, "SELECT current_schema()")
                    if row and row[0]:
                        ts = str(row[0])
                except Exception:  # noqa: BLE001
                    pass
            return (ss or "public").strip(), (ts or "public").strip()

        lock_proven_distinct = False
        lock_probe_attempted = False
        if hasattr(target, "query") and hasattr(source, "_q1"):
            lock_probe_attempted = True
            lock_key = secrets.randbelow((1 << 62) - 1) + 1
            tgt_locked = False
            src_locked = False
            try:
                trow = _query_one_optional(
                    target, "SELECT pg_try_advisory_lock({})".format(lock_key)
                )
                if trow and bool(trow[0]):
                    tgt_locked = True
                    srow = source._q1("SELECT pg_try_advisory_lock({})".format(lock_key))
                    if srow and srow[0] is not None:
                        if bool(srow[0]):
                            src_locked = True
                            lock_proven_distinct = True
                        else:
                            ss, ts = _resolve_pg_schemas()
                            if ss.lower() == ts.lower():
                                raise ConfigError(
                                    "refusing to run: source and target are the same PostgreSQL "
                                    "database (schema '{}'). Copying between different schemas of "
                                    "the same database is allowed, or point [target] at a "
                                    "different database.".format(ts)
                                )
                            lock_proven_distinct = True
            except ConfigError:
                raise
            except Exception:  # noqa: BLE001
                lock_probe_attempted = False
            finally:
                if src_locked:
                    try:
                        source._q1("SELECT pg_advisory_unlock({})".format(lock_key))
                    except Exception:  # noqa: BLE001
                        pass
                if tgt_locked:
                    try:
                        _query_one_optional(
                            target, "SELECT pg_advisory_unlock({})".format(lock_key)
                        )
                    except Exception:  # noqa: BLE001
                        pass

        if not lock_proven_distinct and not lock_probe_attempted and src_dsn and tgt_dsn:
            ss, ts = _resolve_pg_schemas()
            s_db = src_db or "postgres"
            t_db = tgt_db or "postgres"
            if (
                _canon_host(getattr(src_dsn, "host", None)) == _canon_host(getattr(tgt_dsn, "host", None))
                and int(getattr(src_dsn, "port", 0) or 0) == int(getattr(tgt_dsn, "port", 0) or 0)
                and s_db == t_db
                and ss.lower() == ts.lower()
            ):
                raise ConfigError(
                    "refusing to run: source and target point to the same PostgreSQL database "
                    "'{}' and schema '{}' ({}:{})".format(
                        t_db, ts, getattr(tgt_dsn, "host", ""), getattr(tgt_dsn, "port", "")
                    )
                )

    # 3. MySQL check
    if src_d == "mysql" and tgt_d == "mysql":
        src_db = (
            source_schema
            or getattr(src_dsn, "schema", None)
            or getattr(src_dsn, "database", None)
            or ""
        ).strip()
        tgt_db = (target_schema or getattr(tgt_dsn, "dbname", None) or "").strip()

        def _resolve_mysql_dbs() -> Tuple[str, str]:
            sdb = src_db
            tdb = tgt_db
            if not sdb and hasattr(source, "_q1"):
                try:
                    row = source._q1("SELECT DATABASE()")
                    if row and row[0]:
                        sdb = str(row[0]).strip()
                except Exception:  # noqa: BLE001
                    pass
            if not tdb and hasattr(target, "query"):
                try:
                    row = _query_one_optional(target, "SELECT DATABASE()")
                    if row and row[0]:
                        tdb = str(row[0]).strip()
                except Exception:  # noqa: BLE001
                    pass
            return sdb, tdb

        lock_proven_distinct = False
        lock_probe_attempted = False
        if hasattr(target, "query") and hasattr(source, "_q1"):
            lock_probe_attempted = True
            lock_name = "a2h_same_db_{}".format(secrets.token_hex(8))
            tgt_locked = False
            try:
                trow = _query_one_optional(
                    target, "SELECT GET_LOCK('{}', 0)".format(lock_name)
                )
                if trow and trow[0] is not None and int(trow[0]) == 1:
                    tgt_locked = True
                    srow = source._q1("SELECT IS_USED_LOCK('{}')".format(lock_name))
                    if srow and srow[0] is not None:
                        sdb, tdb = _resolve_mysql_dbs()
                        if sdb and tdb and sdb.lower() == tdb.lower():
                            raise ConfigError(
                                "refusing to run: source and target are the same MySQL "
                                "database ('{}')".format(tdb)
                            )
                    lock_proven_distinct = True
            except ConfigError:
                raise
            except Exception:  # noqa: BLE001
                lock_probe_attempted = False
            finally:
                if tgt_locked:
                    try:
                        _query_one_optional(
                            target, "SELECT RELEASE_LOCK('{}')".format(lock_name)
                        )
                    except Exception:  # noqa: BLE001
                        pass

        if not lock_proven_distinct and not lock_probe_attempted and src_dsn and tgt_dsn:
            sdb, tdb = _resolve_mysql_dbs()
            if (
                sdb
                and tdb
                and _canon_host(getattr(src_dsn, "host", None)) == _canon_host(getattr(tgt_dsn, "host", None))
                and int(getattr(src_dsn, "port", 0) or 0) == int(getattr(tgt_dsn, "port", 0) or 0)
                and sdb.lower() == tdb.lower()
            ):
                raise ConfigError(
                    "refusing to run: source and target point to the same MySQL database '{}' ({}:{})".format(
                        tdb, getattr(tgt_dsn, "host", ""), getattr(tgt_dsn, "port", "")
                    )
                )


def _describe_drop_targets(
    target: TargetDriver,
    tables,
    tname_fn: Callable[[str], str],
    qtable_fn: Callable[[str], str],
) -> Tuple[str, str, List[Tuple[str, Optional[int]]]]:
    """Return ``(host, dbname, [(table_name, row_count_or_None), ...])`` before DROP."""
    dsn = getattr(target, "dsn", None)
    host = str(getattr(dsn, "host", "") or "<unknown>")
    dbname = str(getattr(dsn, "dbname", "") or "<unknown>")
    counts: List[Tuple[str, Optional[int]]] = []
    has_query = hasattr(target, "query")
    for t in tables:
        tn = tname_fn(t.name)
        cnt: Optional[int] = None
        if has_query:
            try:
                rows = target.query("SELECT count(*) FROM {}".format(qtable_fn(tn)))
                if rows and rows[0] and rows[0][0] is not None:
                    cnt = int(rows[0][0])
            except Exception:  # noqa: BLE001
                cnt = None
        counts.append((tn, cnt))
    return host, dbname, counts


def _parse_enum_labels(defn: str) -> Optional[List[str]]:
    m = re.search(r"\bENUM\s*\((.*)\)", defn, re.IGNORECASE | re.DOTALL)
    if not m:
        return None
    inner = m.group(1)
    labels: List[str] = []
    i = 0
    n = len(inner)
    while i < n:
        while i < n and inner[i] in " \t\r\n,":
            i += 1
        if i >= n:
            break
        if inner[i] != "'":
            return None
        i += 1
        buf: List[str] = []
        while i < n:
            ch = inner[i]
            if ch == "'":
                if i + 1 < n and inner[i + 1] == "'":
                    buf.append("'")
                    i += 2
                    continue
                i += 1
                break
            buf.append(ch)
            i += 1
        else:
            return None
        labels.append("".join(buf))
    return labels


def _norm_sql_frag(s: Optional[str]) -> str:
    return re.sub(r"\s+", " ", (s or "").strip()).lower()


def _parse_domain_spec(defn: str) -> Optional[Tuple[str, bool, Optional[str], List[str]]]:
    m = re.search(r"\bCREATE\s+DOMAIN\s+.+?\s+AS\s+(.+?)\s*;?\s*$", defn, re.IGNORECASE | re.DOTALL)
    if not m:
        return None
    body = m.group(1).strip()
    checks: List[str] = []
    for cm in re.finditer(r"\bCHECK\s*\(([^()]*(?:\([^()]*\)[^()]*)*)\)", body, re.IGNORECASE):
        checks.append(_norm_sql_frag("CHECK ({})".format(cm.group(1))))
    not_null = bool(re.search(r"\bNOT\s+NULL\b", body, re.IGNORECASE))
    dm = re.search(r"\bDEFAULT\s+(.+?)(?=\s+\b(?:NOT\s+NULL|NULL|CONSTRAINT|CHECK)\b|$)", body, re.IGNORECASE)
    default_expr = _norm_sql_frag(dm.group(1)) if dm else None
    base_part = re.split(r"\s+\b(?:DEFAULT|NOT\s+NULL|NULL|CONSTRAINT|CHECK)\b", body, maxsplit=1, flags=re.IGNORECASE)[0]
    return _norm_sql_frag(base_part), not_null, default_expr, sorted(checks)


def _split_schema_and_name(raw_name: str) -> Tuple[Optional[str], str]:
    parts = raw_name.split(".")
    if len(parts) >= 2:
        return parts[-2].strip('"'), parts[-1].strip('"')
    return None, raw_name.strip('"')


def _query_optional_ddl(target: TargetDriver, sql: str, *, in_txn: bool) -> List[Tuple]:
    if not in_txn:
        return list(target.query(sql))
    target.execute("SAVEPOINT _a2h_ddl_probe_sp")
    try:
        rows = list(target.query(sql))
    except Exception:
        target.execute("ROLLBACK TO SAVEPOINT _a2h_ddl_probe_sp")
        raise
    else:
        target.execute("RELEASE SAVEPOINT _a2h_ddl_probe_sp")
        return rows


def _reconcile_user_type(
    target: TargetDriver,
    ut,
    *,
    tname_fn: Callable[[str], str],
    src_table_names: Set[str],
    in_txn: bool,
) -> str:
    """Create *ut* if absent, reuse if identical, or fail listing external dependents (A2H-X07).

    Never runs ``DROP TYPE ... CASCADE`` or ``DROP DOMAIN ... CASCADE``.
    """
    if not hasattr(target, "query"):
        _exec_optional_ddl(target, ut.definition, in_txn=in_txn)
        return "created"
    schema_part, bare_name = _split_schema_and_name(tname_fn(ut.name))
    esc_name = bare_name.replace("'", "''")
    try:
        if schema_part:
            esc_schema = schema_part.replace("'", "''")
            ns_cond = "n.nspname = '{}'".format(esc_schema)
        else:
            ns_cond = "n.nspname = current_schema()"
        rows = _query_optional_ddl(
            target,
            "SELECT t.oid, t.typtype, t.typnotnull, t.typdefault, "
            "CASE WHEN t.typbasetype <> 0 THEN pg_catalog.format_type(t.typbasetype, t.typtypmod) ELSE '' END "
            "FROM pg_catalog.pg_type t "
            "JOIN pg_catalog.pg_namespace n ON n.oid = t.typnamespace "
            "WHERE {} AND t.typname = '{}'".format(ns_cond, esc_name),
            in_txn=in_txn,
        )
    except Exception:  # noqa: BLE001 - target lacks pg_type catalog
        _exec_optional_ddl(target, ut.definition, in_txn=in_txn)
        return "created"

    if not rows or len(rows[0]) < 5:
        _exec_optional_ddl(target, ut.definition, in_txn=in_txn)
        return "created"

    type_oid, typtype, typnotnull, typdefault, base_fmt = rows[0]
    typtype_s = str(typtype or "").strip().lower()
    if typtype_s == "e":
        src_labels = _parse_enum_labels(ut.definition)
        try:
            label_rows = _query_optional_ddl(
                target,
                "SELECT enumlabel FROM pg_catalog.pg_enum "
                "WHERE enumtypid = {} ORDER BY enumsortorder".format(int(type_oid)),
                in_txn=in_txn,
            )
            existing_labels = [str(r[0]) for r in label_rows]
        except Exception:  # noqa: BLE001
            existing_labels = []
        if src_labels is not None and existing_labels == src_labels:
            return "reused"
        diff_desc = "existing enum labels {} differ from source {}".format(
            existing_labels, src_labels
        )
    elif typtype_s == "d":
        src_spec = _parse_domain_spec(ut.definition)
        try:
            chk_rows = _query_optional_ddl(
                target,
                "SELECT pg_catalog.pg_get_constraintdef(oid) FROM pg_catalog.pg_constraint "
                "WHERE contypid = {} ORDER BY conname".format(int(type_oid)),
                in_txn=in_txn,
            )
            existing_checks = sorted(_norm_sql_frag(str(r[0])) for r in chk_rows)
        except Exception:  # noqa: BLE001
            existing_checks = []
        existing_spec = (
            _norm_sql_frag(str(base_fmt)),
            bool(typnotnull),
            _norm_sql_frag(str(typdefault)) if typdefault is not None else None,
            existing_checks,
        )
        if src_spec is not None and existing_spec == src_spec:
            return "reused"
        diff_desc = "existing domain {} differs from source {}".format(existing_spec, src_spec)
    else:
        diff_desc = "existing type '{}' (typtype={}) conflicts with source definition".format(
            ut.name, typtype_s
        )

    deps: List[str] = []
    try:
        dep_rows = _query_optional_ddl(
            target,
            "SELECT DISTINCT n.nspname, c.relname, a.attname, c.relkind "
            "FROM pg_catalog.pg_depend d "
            "JOIN pg_catalog.pg_class c ON c.oid = d.objid "
            "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
            "LEFT JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid AND a.attnum = d.objsubid AND d.objsubid > 0 "
            "WHERE d.refclassid = 'pg_catalog.pg_type'::regclass "
            "  AND d.refobjid = {} "
            "  AND d.classid = 'pg_catalog.pg_class'::regclass "
            "  AND d.deptype IN ('n', 'a', 'i') "
            "  AND c.relkind IN ('r', 'p', 'v', 'm', 'f')".format(int(type_oid)),
            in_txn=in_txn,
        )
        for nsp, rel, att, _rk in dep_rows:
            rel_fqn = "{}.{}".format(nsp, rel) if nsp else str(rel)
            if str(rel).lower() in src_table_names or rel_fqn.lower() in src_table_names:
                continue
            deps.append("{}.{}".format(rel_fqn, att) if att else rel_fqn)
    except Exception:  # noqa: BLE001
        pass

    kind_label = "domain" if ut.kind == "domain" else "type"
    dep_msg = (
        "; external dependent objects: {}".format(", ".join(sorted(set(deps))))
        if deps
        else ""
    )
    raise Any2HeliosError(
        "refusing to DROP {} '{}' CASCADE ({}){}. Resolve or align the existing {} "
        "explicitly before migrating.".format(kind_label, ut.name, diff_desc, dep_msg, kind_label)
    )


def _quote_table_for(dialect: str, name: str) -> str:
    """Quote a (possibly schema-qualified) table name in the target's dialect."""
    if dialect == "oracle":
        return ".".join(oracle_ddl.oracle_ident(p) for p in name.split("."))
    if dialect == "mysql":
        return ".".join(mysql_ident(p) for p in name.split("."))
    return quote_table(name)  # postgres / HeliosDB PG-wire


def _dedup_index_name(name: str, table_name: str, seen: set) -> str:
    """Return a schema-unique index name. Oracle/MySQL allow the same index name
    on different tables, but PostgreSQL-family targets require it unique within
    the schema; on a collision, prefix with the table name, then a counter."""
    if name not in seen:
        return name
    cand = "{}_{}".format(table_name, name)
    n = 2
    while cand in seen:
        cand = "{}_{}_{}".format(table_name, name, n)
        n += 1
    return cand


def _translate_bool_comparisons(sql: str, bool_cols) -> str:
    """Rewrite ``<boolcol> = 1`` / ``= 0`` (and ``'1'``/``'0'``) to ``= true`` /
    ``= false`` for the named BOOLEAN columns.

    A MySQL view over a ``TINYINT(1)`` (mapped to BOOLEAN) compares it to an int,
    e.g. ``WHERE employees.active = 1``; strict PostgreSQL rejects ``boolean =
    integer``. Only the schema's actual boolean columns are touched, optionally
    table-qualified, so a same-named non-boolean column elsewhere is left alone.
    """
    out = sql
    for c in bool_cols:
        ref = r"((?:\b\w+\.)?\b" + re.escape(c) + r"\b)\s*=\s*'?{}'?(?!\d)"
        out = re.sub(ref.format("1"), r"\1 = true", out)
        out = re.sub(ref.format("0"), r"\1 = false", out)
    return out


def _portable_view(view, dialect, capabilities, bool_cols=()):
    """Make a source view's body portable for the target; return (view, notes).

    On the PG-wire path (``dialect`` is neither oracle nor mysql) the source-
    dialect body is translated toward PostgreSQL via the dialect rewriter
    (seq.NEXTVAL->nextval, SYS_GUID, FROM DUAL strip, ROWNUM->LIMIT, NVL/DECODE/
    SYSDATE, with (+)-outer-join detection) and boolean comparisons against the
    schema's BOOLEAN columns are normalized, so an Oracle/MySQL view doesn't reach
    the target as raw source SQL. The native-Oracle and MySQL targets keep the
    source body verbatim (their own surface accepts it).
    """
    if dialect in ("oracle", "mysql"):
        return view, []
    body, _passes, gaps = rewrite_sql(view.definition, capabilities)
    body = _translate_bool_comparisons(body, bool_cols)
    notes = [g.recommendation or g.feature for g in gaps]
    if body != view.definition:
        view = replace(view, definition=body)
    return view, notes


def _order_views(views):
    """Order views so each is emitted AFTER every other view it references.

    Both PostgreSQL and HeliosDB require a view's referents to exist at CREATE
    time, so a view that selects from another view must be created after it.
    Dependencies are detected by a whole-word, case-insensitive occurrence of one
    view's name in another's definition (a schema-qualified ``schema.v`` reference
    still contains the bare name as a word); table references are ignored because
    only view names are in the graph, and a view's reference to its own name (a
    self/recursive view) is not a dependency. Views in a reference cycle — which
    no engine accepts anyway — keep their original relative order. Stable:
    independent views stay in source order.
    """
    n = len(views)
    if n < 2:
        return list(views)
    lname = [v.name.lower() for v in views]
    bodies = [(v.definition or "") for v in views]
    patterns = [re.compile(r"\b" + re.escape(nm) + r"\b", re.IGNORECASE) for nm in lname]
    # deps[i] = indices of the OTHER views that view i references
    deps = []
    for i in range(n):
        d = set()
        for j in range(n):
            if j == i or lname[j] == lname[i]:
                continue
            if patterns[j].search(bodies[i]):
                d.add(j)
        deps.append(d)
    # Kahn-style passes in original order (stable). Emit any view whose deps are
    # all already emitted; repeat until no progress.
    emitted: set = set()
    resolved: List[int] = []
    remaining = list(range(n))
    progress = True
    while remaining and progress:
        progress = False
        still = []
        for i in remaining:
            if deps[i] <= emitted:
                resolved.append(i)
                emitted.add(i)
                progress = True
            else:
                still.append(i)
        remaining = still
    resolved.extend(remaining)  # any cycle: fall back to original relative order
    return [views[i] for i in resolved]


@dataclass
class MigrateStats:
    tables: int = 0
    rows: Dict[str, int] = field(default_factory=dict)
    rows_loaded_this_run: Dict[str, int] = field(default_factory=dict)
    rows_skipped: Dict[str, int] = field(default_factory=dict)
    load_mode: str = ""
    warnings: List[str] = field(default_factory=list)
    failed_chunks: int = 0  # >0 means the data load is INCOMPLETE (not a clean migrate)
    failed_pks: int = 0     # >0 means deferred/post-load PRIMARY KEY creation failed (A2H-23)
    extensions: int = 0
    types: int = 0
    mviews: int = 0
    routines_applied: int = 0
    routines_deferred: int = 0
    triggers_applied: int = 0
    triggers_deferred: int = 0
    deferred_routines: List[Routine] = field(default_factory=list)
    deferred_triggers: List[Trigger] = field(default_factory=list)
    excluded_internal_tables: List[str] = field(default_factory=list)

    @property
    def total_rows(self) -> int:
        return sum(self.rows.values())

    @property
    def total_rows_loaded(self) -> int:
        return sum(self.rows_loaded_this_run.values())

    @property
    def total_rows_skipped(self) -> int:
        return sum(self.rows_skipped.values())


def _exec_optional_ddl(
    target: TargetDriver,
    sql: str,
    *,
    in_txn: bool,
) -> None:
    """Execute one non-fatal DDL statement, using a SAVEPOINT when inside a txn."""
    if not in_txn:
        target.execute(sql)
        return
    target.execute("SAVEPOINT _a2h_ddl_sp")
    try:
        target.execute(sql)
    except Exception:
        target.execute("ROLLBACK TO SAVEPOINT _a2h_ddl_sp")
        raise
    else:
        target.execute("RELEASE SAVEPOINT _a2h_ddl_sp")


def _installed_extensions(target: TargetDriver) -> Set[str]:
    if not hasattr(target, "query"):
        return set()
    try:
        rows = target.query("SELECT extname FROM pg_extension")
    except Exception:  # noqa: BLE001
        return set()
    return {str(r[0]).strip().lower() for r in rows if r and r[0]}


def _deploy_routine_on_pg_target(
    routine: Routine,
    target: TargetDriver,
    caps,
    *,
    src_dialect: str,
    keep_source_case: bool,
    in_txn: bool = False,
) -> Tuple[bool, Optional[str], Optional[str]]:
    """Attempt native/deterministic deployment of *routine* onto a PG-wire target.

    Returns ``(applied, warning_msg, defer_reason)``.
    """
    eff_dialect = (routine.source_dialect or src_dialect or "").lower()
    lang = (routine.language or "plpgsql").lower()

    if eff_dialect == "postgresql":
        if lang not in ("sql", "plpgsql"):
            return False, None, "non-SQL/PLpgSQL language ({})".format(lang)
        stmts = split_sql_statements(routine.body or "")
        if not stmts:
            return False, None, "empty routine body"
        try:
            for st in stmts:
                _exec_optional_ddl(target, st, in_txn=in_txn)
            return True, None, None
        except Exception as exc:  # noqa: BLE001
            return False, "routine {}: {}".format(routine.name, exc), str(exc)

    if eff_dialect == "mysql":
        reason = has_vendor_plugin_or_dynamic_sql(routine.body or "")
        if reason:
            return False, "routine {}: {}".format(routine.name, reason), reason
        cleaned = strip_mysql_definer_and_delimiters(
            routine.body or "", source_schema=routine.schema
        )
        warn_note: Optional[str] = None
        if routine.returns_result_set:
            warn_note = (
                "routine {}: MySQL procedure emits an unbound SELECT result set; "
                "deployed natively for MySQL-wire, or convert to RETURNS TABLE for PG-wire apps"
            ).format(routine.name)

        if caps.mysql_psm_native:
            try:
                for st in split_sql_statements(cleaned):
                    _exec_optional_ddl(target, st, in_txn=in_txn)
                return True, warn_note, None
            except Exception as native_exc:  # noqa: BLE001
                fb = transpile_mysql_psm_to_plpgsql(
                    routine, preserve_case=keep_source_case, source_schema=routine.schema
                )
                if fb:
                    try:
                        for st in split_sql_statements(fb):
                            _exec_optional_ddl(target, st, in_txn=in_txn)
                        return True, warn_note, None
                    except Exception as fb_exc:  # noqa: BLE001
                        err_msg = "native ({}) & deterministic fallback ({}) failed".format(
                            native_exc, fb_exc
                        )
                        return False, "routine {}: {}".format(routine.name, err_msg), err_msg
                return False, "routine {}: {}".format(routine.name, native_exc), str(native_exc)

        fb = transpile_mysql_psm_to_plpgsql(
            routine, preserve_case=keep_source_case, source_schema=routine.schema
        )
        if fb:
            try:
                for st in split_sql_statements(fb):
                    _exec_optional_ddl(target, st, in_txn=in_txn)
                return True, warn_note, None
            except Exception as fb_exc:  # noqa: BLE001
                return False, "routine {}: {}".format(routine.name, fb_exc), str(fb_exc)
        return False, None, "requires --ai-rewrite or manual PL/pgSQL translation"

    return False, None, "source dialect {} requires --ai-rewrite or manual porting".format(
        eff_dialect or "unknown"
    )


def _deploy_trigger_on_pg_target(
    trigger: Trigger,
    target: TargetDriver,
    caps,
    *,
    src_dialect: str,
    keep_source_case: bool,
    drop_existing: bool,
    qtable_fn,
    tname_fn,
    in_txn: bool = False,
) -> Tuple[bool, Optional[str]]:
    low_body = (trigger.body or "").lower()
    is_pg = src_dialect == "postgresql" or (
        "execute function" in low_body or "execute procedure" in low_body
    )
    if is_pg:
        stmts = split_sql_statements(trigger.body or "")
        if not stmts:
            return False, "empty trigger definition"
        if drop_existing:
            try:
                _exec_optional_ddl(
                    target,
                    "DROP TRIGGER IF EXISTS {} ON {}".format(
                        qtable_fn(tname_fn(trigger.name)), qtable_fn(tname_fn(trigger.table))
                    ),
                    in_txn=in_txn,
                )
            except Exception:  # noqa: BLE001
                pass
        try:
            for st in stmts:
                _exec_optional_ddl(target, st, in_txn=in_txn)
            return True, None
        except Exception as exc:  # noqa: BLE001
            return False, "trigger {}: {}".format(trigger.name, exc)

    if src_dialect == "mysql":
        reason = has_vendor_plugin_or_dynamic_sql(trigger.body or "")
        if reason:
            return False, "trigger {}: {}".format(trigger.name, reason)
        cleaned = strip_mysql_definer_and_delimiters(
            trigger.body or "", source_schema=trigger.schema
        )
        if drop_existing:
            try:
                _exec_optional_ddl(
                    target,
                    "DROP TRIGGER IF EXISTS {} ON {}".format(
                        qtable_fn(tname_fn(trigger.name)), qtable_fn(tname_fn(trigger.table))
                    ),
                    in_txn=in_txn,
                )
            except Exception:  # noqa: BLE001
                pass
        if caps.mysql_psm_native and cleaned:
            try:
                for st in split_sql_statements(cleaned):
                    _exec_optional_ddl(target, st, in_txn=in_txn)
                return True, None
            except Exception as native_exc:  # noqa: BLE001
                fb = transpile_mysql_psm_to_plpgsql(
                    trigger, preserve_case=keep_source_case, source_schema=trigger.schema
                )
                if fb:
                    try:
                        for st in split_sql_statements(fb):
                            _exec_optional_ddl(target, st, in_txn=in_txn)
                        return True, None
                    except Exception as fb_exc:  # noqa: BLE001
                        return False, "trigger {}: {} / {}".format(
                            trigger.name, native_exc, fb_exc
                        )
                return False, "trigger {}: {}".format(trigger.name, native_exc)
        fb = transpile_mysql_psm_to_plpgsql(
            trigger, preserve_case=keep_source_case, source_schema=trigger.schema
        )
        if fb:
            try:
                for st in split_sql_statements(fb):
                    _exec_optional_ddl(target, st, in_txn=in_txn)
                return True, None
            except Exception as fb_exc:  # noqa: BLE001
                return False, "trigger {}: {}".format(trigger.name, fb_exc)
        return False, "requires --ai-rewrite or manual PL/pgSQL translation"

    return False, None


def _find_existing_target_conflicts(
    target: TargetDriver,
    dialect: str,
    tables,
    views,
    mviews,
    routines,
    tname_fn: Callable[[str], str],
) -> List[str]:
    """List existing target tables, views, materialized views, or routines that
    collide with source objects when ``drop_existing = false`` (A2H-X12)."""
    if not hasattr(target, "query"):
        return []
    conflicts: List[str] = []

    def _esc(s: str) -> str:
        return s.replace("'", "''")

    table_names = {tname_fn(t.name).split(".")[-1].lower(): t.name for t in tables}
    view_names = {tname_fn(v.name).split(".")[-1].lower(): v.name for v in views}
    mview_names = {tname_fn(mv.name).split(".")[-1].lower(): mv.name for mv in mviews}
    routine_names = {tname_fn(r.name).split(".")[-1].lower(): r.name for r in routines}

    if dialect == "postgres":
        if table_names or view_names or mview_names:
            found_tables: Set[str] = set()
            pg_class_ok = False
            try:
                rows = target.query(
                    "SELECT c.relname, c.relkind FROM pg_catalog.pg_class c "
                    "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
                    "WHERE n.nspname = current_schema() AND c.relkind IN ('r', 'p', 'f', 'v', 'm')"
                )
                pg_class_ok = True
                for row in rows or ():
                    if not row or not row[0]:
                        continue
                    rn = str(row[0]).lower()
                    rk = str(row[1] or "").lower()
                    if rk in ("r", "p", "f") and rn in table_names and rn not in found_tables:
                        found_tables.add(rn)
                        conflicts.append("table {}".format(table_names[rn]))
                    elif rk == "v" and rn in view_names:
                        conflicts.append("view {}".format(view_names[rn]))
                    elif rk == "m" and rn in mview_names:
                        conflicts.append("materialized view {}".format(mview_names[rn]))
            except Exception:  # noqa: BLE001 - thin/mock target without pg_catalog
                pg_class_ok = False
            if table_names and not found_tables and not pg_class_ok:
                try:
                    rows = target.query(
                        "SELECT table_name FROM information_schema.tables "
                        "WHERE table_schema = current_schema()"
                    )
                    for row in rows or ():
                        if not row or not row[0]:
                            continue
                        rn = str(row[0]).lower()
                        if rn in table_names and rn not in found_tables:
                            found_tables.add(rn)
                            conflicts.append("table {}".format(table_names[rn]))
                except Exception:  # noqa: BLE001
                    pass
        if routine_names:
            try:
                rows = target.query(
                    "SELECT p.proname FROM pg_catalog.pg_proc p "
                    "JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace "
                    "WHERE n.nspname = current_schema()"
                )
                seen_r = set()
                for row in rows or ():
                    if not row or not row[0]:
                        continue
                    rn = str(row[0]).lower()
                    if rn in routine_names and rn not in seen_r:
                        seen_r.add(rn)
                        conflicts.append("routine {}".format(routine_names[rn]))
            except Exception:  # noqa: BLE001
                pass
    elif dialect == "mysql":
        for low, orig in table_names.items():
            try:
                rows = target.query(
                    "SELECT 1 FROM information_schema.tables "
                    "WHERE table_schema = DATABASE() AND LOWER(table_name) = '{}'".format(_esc(low))
                )
                if rows:
                    conflicts.append("table {}".format(orig))
            except Exception:  # noqa: BLE001
                pass
        for low, orig in view_names.items():
            try:
                rows = target.query(
                    "SELECT 1 FROM information_schema.views "
                    "WHERE table_schema = DATABASE() AND LOWER(table_name) = '{}'".format(_esc(low))
                )
                if rows:
                    conflicts.append("view {}".format(orig))
            except Exception:  # noqa: BLE001
                pass
        for low, orig in routine_names.items():
            try:
                rows = target.query(
                    "SELECT 1 FROM information_schema.routines "
                    "WHERE routine_schema = DATABASE() AND LOWER(routine_name) = '{}'".format(_esc(low))
                )
                if rows:
                    conflicts.append("routine {}".format(orig))
            except Exception:  # noqa: BLE001
                pass
    elif dialect == "oracle" and table_names:
        try:
            rows = target.query("SELECT table_name FROM user_tables")
            for row in rows or ():
                if not row or not row[0]:
                    continue
                rn = str(row[0]).lower()
                if rn in table_names:
                    conflicts.append("table {}".format(table_names[rn]))
        except Exception:  # noqa: BLE001
            pass
    return sorted(conflicts)


def _manifest_backend_for(cfg, manifest_path: str) -> str:
    from .manifest import SQLITE, detect_backend

    if os.path.exists(manifest_path):
        return detect_backend(manifest_path)
    return getattr(getattr(cfg, "options", None), "manifest_backend", SQLITE) or SQLITE


def _is_pk_already_exists_error(exc: Exception) -> bool:
    msg = str(exc).lower()
    return (
        "multiple primary keys" in msg
        or (
            "already exists" in msg
            and ("primary key" in msg or "constraint" in msg or "pkey" in msg)
        )
    )


def migrate(
    source: SourceAdapter,
    target: TargetDriver,
    schema: Optional[str] = None,
    registry: Optional[TypeRegistry] = None,
    drop_existing: bool = False,
    preserve_case: bool = False,
    batch_size: int = 1000,
    prefer_copy: bool = True,
    cfg=None,                # ProjectConfig: enables the resumable/parallel loader
    manifest_path: Optional[str] = None,
    run_id: Optional[str] = None,
    parallelism: int = 1,
    chunks_per_worker: int = 2,
    do_schema: bool = True,  # False on resume: skip DDL, continue the data load
    allow_empty: bool = False,  # False: refuse 0-table schemas unless opted in (A2H-X23)
    on_before_drop: Optional[Callable[[str, str, List[Tuple[str, Optional[int]]]], None]] = None,
) -> MigrateStats:
    assert_distinct_source_and_target(source, target, source_schema=schema)
    stats = MigrateStats()
    src = source.introspect_schema(schema)
    stats.excluded_internal_tables = list(getattr(src, "excluded_internal_tables", ()) or ())
    if not src.tables and not allow_empty:
        omitted_note = (
            " (omitted HeliosDB-Nano internal table(s): {})".format(
                ", ".join(stats.excluded_internal_tables)
            )
            if stats.excluded_internal_tables
            else ""
        )
        raise ValueError(
            "source schema {!r} contains 0 tables{} (pass --allow-empty to permit)".format(
                schema or getattr(src, "name", ""),
                omitted_note,
            )
        )
    if registry is not None and hasattr(registry, "unmatched_modify_type_keys"):
        unmatched_ovr = registry.unmatched_modify_type_keys(src)
        if unmatched_ovr:
            raise ValueError(
                "unmatched [modify_type] override key(s): {}".format(", ".join(unmatched_ovr))
            )
    # Probe only if the caller hasn't already (respects a forced capability set).
    if target.capabilities.edition == Edition.UNKNOWN:
        target.probe_capabilities()
    caps = target.capabilities
    use_copy = bool(prefer_copy and caps.copy_from_stdin)
    stats.load_mode = "copy" if use_copy else "insert"
    # Dialect dispatch: each target driver advertises its SQL dialect via the
    # ``dialect`` attribute. ``oracle``/``mysql`` are heterogeneous targets that
    # want their own DDL spelling and quoting; the default (``postgres``, the
    # psycopg/HeliosDB PG-wire path) is unaffected.
    #   * oracle: source-case identifiers (HeliosDB does the translation),
    #     Oracle-dialect DDL, inline INSERT load (no COPY, no chunked loader yet).
    #   * mysql:  lowercased identifiers, MySQL-dialect DDL, INSERT load (no COPY);
    #     the chunked/resumable loader works since it is driver-agnostic.
    #   * postgres: lowercased identifiers, PG-dialect DDL, COPY fast path.
    dialect = getattr(target, "dialect", "postgres")
    is_oracle = dialect == "oracle"
    is_mysql = dialect == "mysql"
    # Oracle preserves the source (upper) case; PG and MySQL lowercase by default.
    keep_source_case = preserve_case or is_oracle
    src_routines = list(getattr(src, "routines", ()) or ())
    src_triggers = list(getattr(src, "triggers", ()) or ())
    src_types = list(getattr(src, "types", ()) or ())
    src_mviews = list(getattr(src, "mviews", ()) or ())
    src_extensions = list(getattr(src, "extensions", ()) or ())
    src_events = list(getattr(src, "events", ()) or ())
    src_dep_edges = list(getattr(src, "dep_edges", ()) or ())
    src_dialect = (
        getattr(getattr(source, "dialect", None), "value", None)
        or next((r.source_dialect for r in src_routines if r.source_dialect), "")
        or ""
    ).lower()
    on_branch = bool(getattr(getattr(target, "dsn", None), "branch", None))
    use_tx_ddl = bool(
        not is_oracle
        and not is_mysql
        and getattr(caps, "transactional_ddl", False)
        and not on_branch
        and hasattr(target, "begin")
        and hasattr(target, "commit")
        and hasattr(target, "rollback")
    )
    defer_pk = bool(
        not is_oracle
        and not is_mysql
        and caps.edition is Edition.NANO
        and getattr(caps, "alter_add_pk", False)
        and getattr(caps, "bulk_load_mode", False)
        and not getattr(caps, "proxy_sharded", False)
        and not on_branch
        and do_schema
    )

    def tname(name: str) -> str:
        return name if keep_source_case else name.lower()

    if caps.edition is Edition.NANO and do_schema:
        tgt_schema = getattr(getattr(target, "dsn", None), "schema", None)
        protected = [
            t.name for t in src.tables
            if is_nano_internal_table(tname(t.name))
            or is_nano_internal_table(tname(t.name), tgt_schema)
        ]
        if protected:
            raise Any2HeliosError(
                "refusing to drop or overwrite HeliosDB-Nano internal table(s) on target: {}".format(
                    ", ".join(protected)
                )
            )

    # Per-dialect DDL emitters (closures so the per-statement loops stay readable).
    if is_oracle:
        def render_table(t):
            return oracle_ddl.render_create_table_oracle(t)

        def render_seq(seq):
            return oracle_ddl.render_sequence_oracle(seq)

        def render_idx(t, idx):
            return oracle_ddl.render_index_oracle(t, idx)

        def render_fks(t):
            return oracle_ddl.render_foreign_keys_oracle(t)

        def render_drop_fks(t):
            return []  # native Oracle path doesn't run the chunked loader
    elif is_mysql:
        def render_table(t):
            return mysql_ddl.render_create_table(t, registry, preserve_case)

        def render_seq(seq):
            return None  # MySQL has no CREATE SEQUENCE (use AUTO_INCREMENT)

        def render_idx(t, idx):
            return mysql_ddl.render_index(t, idx, preserve_case)

        def render_fks(t):
            return mysql_ddl.render_foreign_keys(t, preserve_case)

        def render_drop_fks(t):
            return mysql_ddl.render_drop_foreign_keys(t, preserve_case)
    else:
        def render_table(t):
            return render_create_table(
                t,
                registry,
                preserve_case,
                prefer_uuidv7=bool(getattr(caps, "uuidv7", False) and not getattr(caps, "gen_random_uuid", False)),
                include_pk=not defer_pk,
            )

        def render_seq(seq):
            return render_sequence(seq, preserve_case)

        def render_idx(t, idx):
            return render_index(t, idx, preserve_case)

        def render_fks(t):
            return render_foreign_keys(t, preserve_case)

        def render_drop_fks(t):
            return render_drop_foreign_keys(t, preserve_case)

    def qtable(name: str) -> str:
        return _quote_table_for(dialect, name)

    ordered_routines, ordered_triggers = order_procedural_objects(
        src_routines, src_triggers, src_dep_edges
    )
    overloads = detect_routine_overloads(ordered_routines)
    overload_keys = set(overloads.keys())
    pre_routines, post_routines = partition_routines_for_tables(ordered_routines, src.tables)
    deferred_overload_warned: Set[str] = set()

    # --- pre-data schema: extensions, types, sequences, pre-table routines, tables ---
    # Secondary indexes are deferred AFTER data load (alongside FKs) so Wave 5C
    # SstFileWriter bulk COPY runs with zero secondary ART indexes during load.
    if do_schema:
        src_table_names = {tname(t.name).lower() for t in src.tables} | {
            t.fqn.lower() for t in src.tables
        }
        if drop_existing:
            drop_host, drop_db, drop_counts = _describe_drop_targets(
                target, src.tables, tname, qtable
            )
            if on_before_drop is not None:
                on_before_drop(drop_host, drop_db, drop_counts)
            _LOG.info(
                "dropping existing target objects on host=%s db=%s: %s",
                drop_host,
                drop_db,
                ", ".join(
                    "{} ({} rows)".format(tn, "?" if c is None else c)
                    for tn, c in drop_counts
                ),
            )
            for t in reversed(src.tables):
                if caps.edition is Edition.NANO and is_nano_internal_table(tname(t.name)):
                    continue
                cascade = "" if is_mysql else " CASCADE"
                target.execute("DROP TABLE IF EXISTS {}{}".format(qtable(tname(t.name)), cascade))
            if not is_mysql:
                for seq in src.sequences:
                    try:
                        target.execute(
                            "DROP SEQUENCE IF EXISTS {}".format(qtable(tname(seq.name))))
                    except Exception:  # noqa: BLE001
                        break
        else:
            conflicts = _find_existing_target_conflicts(
                target,
                dialect,
                src.tables,
                src.views,
                src_mviews if (not is_oracle and not is_mysql and getattr(caps, "materialized_views", False)) else (),
                src_routines if (not is_oracle and not is_mysql) else (),
                tname,
            )
            if conflicts:
                raise Any2HeliosError(
                    "refusing to overwrite existing target object(s) while options.drop_existing = false: {}. "
                    "Set drop_existing = true to drop and recreate them, or run `a2h resume` to continue an interrupted load."
                    .format(", ".join(conflicts))
                )

        if use_tx_ddl:
            target.begin()
        try:
            if not is_oracle and not is_mysql and src_extensions:
                installed = _installed_extensions(target)
                for ext in src_extensions:
                    if ext.name.lower() in installed:
                        stats.extensions += 1
                        continue
                    try:
                        _exec_optional_ddl(target, render_extension(ext), in_txn=use_tx_ddl)
                        stats.extensions += 1
                    except Exception as e:  # noqa: BLE001
                        stats.warnings.append("extension {}: {}".format(ext.name, e))

            if not is_oracle and not is_mysql:
                for ut in src_types:
                    try:
                        _reconcile_user_type(
                            target,
                            ut,
                            tname_fn=tname,
                            src_table_names=src_table_names,
                            in_txn=use_tx_ddl,
                        )
                        stats.types += 1
                    except Any2HeliosError:
                        raise
                    except Exception as e:  # noqa: BLE001
                        stats.warnings.append("type {}: {}".format(ut.name, e))

            for seq in src.sequences:
                stmt = render_seq(seq)
                if not stmt:
                    continue
                try:
                    _exec_optional_ddl(target, stmt, in_txn=use_tx_ddl)
                except Exception as e:  # noqa: BLE001
                    stats.warnings.append("sequence {}: {}".format(seq.name, e))

            if not is_oracle and not is_mysql:
                plpgsql_overloads = bool(getattr(caps, "plpgsql_overloads", False))
                for r in pre_routines:
                    rkey = "{}:{}".format(r.kind.value, r.name.split(".")[-1].lower())
                    if rkey in overload_keys and not plpgsql_overloads:
                        stats.routines_deferred += 1
                        stats.deferred_routines.append(r)
                        if rkey not in deferred_overload_warned:
                            deferred_overload_warned.add(rkey)
                            stats.warnings.append(
                                "routine {}: overloaded signatures quarantined (target plpgsql_overloads=False)".format(
                                    r.name
                                )
                            )
                        continue
                    applied, warn, _reason = _deploy_routine_on_pg_target(
                        r, target, caps, src_dialect=src_dialect,
                        keep_source_case=keep_source_case, in_txn=use_tx_ddl,
                    )
                    if warn:
                        stats.warnings.append(warn)
                    if applied:
                        stats.routines_applied += 1
                    else:
                        stats.routines_deferred += 1
                        stats.deferred_routines.append(r)

            for t in src.tables:
                target.execute(render_table(t))
                stats.tables += 1
            if use_tx_ddl:
                target.commit()
            if defer_pk and manifest_path and run_id:
                try:
                    from .manifest import Manifest

                    deferred_names = [
                        t.name for t in src.tables if render_primary_key(t, preserve_case)
                    ]
                    m = Manifest(manifest_path, backend=_manifest_backend_for(cfg, manifest_path))
                    try:
                        m.set_deferred_pk_tables(run_id, deferred_names)
                    finally:
                        m.close()
                except Exception as e:  # noqa: BLE001
                    stats.warnings.append("persist deferred PK list: {}".format(e))
        except Exception:
            if use_tx_ddl:
                try:
                    target.rollback()
                except Exception:  # noqa: BLE001
                    pass
            raise
    else:
        stats.tables = len(src.tables)

    # --- data ---
    # The chunked/resumable loader drives any non-Oracle target (its driver calls
    # are dialect-agnostic). The native Oracle path uses the inline INSERT load
    # below (resumable native is future work).
    if cfg is not None and manifest_path and run_id and not is_oracle:
        from .loader import ResumableLoader

        for t in src.tables:
            for stmt in render_drop_fks(t):
                try:
                    target.execute(stmt)
                except Exception:  # noqa: BLE001
                    pass
        loader = ResumableLoader(cfg, src, manifest_path, run_id, parallelism=parallelism,
                                 use_copy=use_copy, preserve_case=preserve_case,
                                 fresh=do_schema,
                                 concurrent_writes=caps.concurrent_writes,
                                 batch_size=batch_size, chunks_per_worker=chunks_per_worker,
                                 capabilities=caps)
        ls = loader.run()
        by_fqn = {t.fqn: t.name for t in src.tables}
        for fqn, n in ls.rows.items():
            stats.rows[by_fqn.get(fqn, fqn)] = n
        loaded_map = getattr(ls, "rows_loaded_this_run", None)
        skipped_map = getattr(ls, "rows_skipped", None)
        if loaded_map is not None:
            for fqn, n in loaded_map.items():
                stats.rows_loaded_this_run[by_fqn.get(fqn, fqn)] = n
        else:
            stats.rows_loaded_this_run = dict(stats.rows)
        if skipped_map is not None:
            for fqn, n in skipped_map.items():
                stats.rows_skipped[by_fqn.get(fqn, fqn)] = n
        stats.warnings.extend(ls.warnings)
        stats.failed_chunks = max(0, ls.chunks_total - ls.chunks_loaded)
    else:
        for t in src.tables:
            src_cols = [c.name for c in t.columns]
            tgt_cols = [tname(c.name) for c in t.columns]
            rows = source.stream_rows(t, src_cols, arraysize=batch_size)
            if use_copy:
                try:
                    n = target.copy_rows(tname(t.name), tgt_cols, rows)
                except Exception as e:  # noqa: BLE001
                    stats.warnings.append("COPY {} failed ({}); retrying via INSERT".format(t.name, e))
                    try:
                        target.close()
                        target.connect()
                    except Exception:  # noqa: BLE001
                        pass
                    rows = source.stream_rows(t, src_cols, arraysize=batch_size)
                    n = target.insert_rows(tname(t.name), tgt_cols, rows)
            else:
                n = target.insert_rows(tname(t.name), tgt_cols, rows)
            stats.rows[t.name] = n
            stats.rows_loaded_this_run[t.name] = n

    # --- post-data DDL: deferred PKs, secondary indexes, FKs, routines, views, mviews, triggers ---
    resumed_deferred_pks: List[str] = []
    if not do_schema and manifest_path and run_id and stats.failed_chunks == 0:
        try:
            from .manifest import Manifest

            if os.path.exists(manifest_path):
                m = Manifest(manifest_path, backend=_manifest_backend_for(cfg, manifest_path))
                try:
                    resumed_deferred_pks = m.get_deferred_pk_tables(run_id)
                finally:
                    m.close()
        except Exception:  # noqa: BLE001
            resumed_deferred_pks = []

    if use_tx_ddl:
        target.begin()
    try:
        pk_targets = []
        if defer_pk:
            pk_targets = [t for t in src.tables if render_primary_key(t, preserve_case)]
        elif resumed_deferred_pks and stats.failed_chunks == 0:
            wanted = {n.lower() for n in resumed_deferred_pks}
            pk_targets = [
                t for t in src.tables
                if t.name.lower() in wanted and render_primary_key(t, preserve_case)
            ]

        if pk_targets:
            for t in pk_targets:
                pk_stmt = render_primary_key(t, preserve_case)
                if not pk_stmt:
                    continue
                try:
                    _exec_optional_ddl(target, pk_stmt, in_txn=use_tx_ddl)
                except Exception as e:  # noqa: BLE001
                    if _is_pk_already_exists_error(e):
                        continue
                    stats.failed_pks += 1
                    stats.warnings.append("primary key on {}: {}".format(t.name, e))
            if manifest_path and run_id and stats.failed_chunks == 0 and stats.failed_pks == 0:
                try:
                    from .manifest import Manifest

                    m = Manifest(manifest_path, backend=_manifest_backend_for(cfg, manifest_path))
                    try:
                        m.set_deferred_pk_tables(run_id, [])
                    finally:
                        m.close()
                except Exception:  # noqa: BLE001
                    pass

        seen_idx: set = set()
        for t in src.tables:
            for idx in t.indexes:
                stmt = render_idx(t, idx)
                if not stmt:
                    continue
                base = tname(idx.name)
                name = _dedup_index_name(base, tname(t.name), seen_idx)
                if name != base:
                    stmt = render_idx(t, replace(idx, name=name))
                seen_idx.add(name)
                try:
                    _exec_optional_ddl(target, stmt, in_txn=use_tx_ddl)
                except Exception as e:  # noqa: BLE001
                    stats.warnings.append("index {}: {}".format(name, e))

        for t in src.tables:
            for stmt in render_fks(t):
                try:
                    _exec_optional_ddl(target, stmt, in_txn=use_tx_ddl)
                except Exception as e:  # noqa: BLE001
                    stats.warnings.append("fk on {}: {}".format(t.name, e))

        if not is_oracle and not is_mysql:
            plpgsql_overloads = bool(getattr(caps, "plpgsql_overloads", False))
            for r in post_routines:
                rkey = "{}:{}".format(r.kind.value, r.name.split(".")[-1].lower())
                if rkey in overload_keys and not plpgsql_overloads:
                    stats.routines_deferred += 1
                    stats.deferred_routines.append(r)
                    if rkey not in deferred_overload_warned:
                        deferred_overload_warned.add(rkey)
                        stats.warnings.append(
                            "routine {}: overloaded signatures quarantined (target plpgsql_overloads=False)".format(
                                r.name
                            )
                        )
                    continue
                applied, warn, _reason = _deploy_routine_on_pg_target(
                    r, target, caps, src_dialect=src_dialect,
                    keep_source_case=keep_source_case, in_txn=use_tx_ddl,
                )
                if warn:
                    stats.warnings.append(warn)
                if applied:
                    stats.routines_applied += 1
                else:
                    stats.routines_deferred += 1
                    stats.deferred_routines.append(r)

        bool_cols = {c.name for t in src.tables for c in t.columns
                     if c.data_type.kind is DataTypeKind.BOOLEAN}
        for v in _order_views(src.views):
            if drop_existing:
                try:
                    cascade = "" if is_mysql else " CASCADE"
                    _exec_optional_ddl(
                        target,
                        "DROP VIEW IF EXISTS {}{}".format(qtable(tname(v.name)), cascade),
                        in_txn=use_tx_ddl,
                    )
                except Exception:  # noqa: BLE001
                    pass
            try:
                view, notes = _portable_view(v, dialect, target.capabilities, bool_cols)
                for note in notes:
                    stats.warnings.append("view {}: {}".format(v.name, note))
                _exec_optional_ddl(
                    target, render_view(view, keep_source_case), in_txn=use_tx_ddl
                )
            except Exception as e:  # noqa: BLE001
                stats.warnings.append("view {}: {}".format(v.name, e))

        if not is_oracle and not is_mysql and getattr(caps, "materialized_views", False):
            for mv in _order_views(src_mviews):
                if drop_existing:
                    try:
                        _exec_optional_ddl(
                            target,
                            "DROP MATERIALIZED VIEW IF EXISTS {} CASCADE".format(qtable(tname(mv.name))),
                            in_txn=use_tx_ddl,
                        )
                    except Exception:  # noqa: BLE001
                        pass
                try:
                    pmv, notes = _portable_view(mv, dialect, target.capabilities, bool_cols)
                    for note in notes:
                        stats.warnings.append("materialized view {}: {}".format(mv.name, note))
                    _exec_optional_ddl(
                        target,
                        render_materialized_view(pmv, keep_source_case),
                        in_txn=use_tx_ddl,
                    )
                    stats.mviews += 1
                except Exception as e:  # noqa: BLE001
                    stats.warnings.append("materialized view {}: {}".format(mv.name, e))

        if not is_oracle and not is_mysql:
            for tr in ordered_triggers:
                applied, warn = _deploy_trigger_on_pg_target(
                    tr, target, caps, src_dialect=src_dialect,
                    keep_source_case=keep_source_case, drop_existing=drop_existing,
                    qtable_fn=qtable, tname_fn=tname, in_txn=use_tx_ddl,
                )
                if warn:
                    stats.warnings.append(warn)
                if applied:
                    stats.triggers_applied += 1
                else:
                    stats.triggers_deferred += 1
                    stats.deferred_triggers.append(tr)

        if use_tx_ddl:
            target.commit()
    except Exception:
        if use_tx_ddl:
            try:
                target.rollback()
            except Exception:  # noqa: BLE001
                pass
        raise

    if src_events and cfg is not None:
        out_dir = getattr(getattr(cfg, "options", None), "output_dir", None)
        if out_dir:
            try:
                os.makedirs(out_dir, exist_ok=True)
                cron_path = os.path.join(
                    out_dir, "{}.events.cron".format(src.name or "migration")
                )
                with open(cron_path, "w") as cf:
                    cf.write(render_events_cron_manifest(src_events, src.name))
            except Exception as e:  # noqa: BLE001
                stats.warnings.append("events cron manifest: {}".format(e))

    return stats
