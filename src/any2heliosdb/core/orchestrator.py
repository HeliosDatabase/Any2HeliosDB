"""End-to-end migration orchestrator (sequential reference path).

Drives: introspect source → emit + apply DDL → stream + load data (COPY fast
path when the capability probe allows it, else INSERT) → add foreign keys last
→ create views. Parallelism, chunking, and resume layer on top of this in the
data engine (manifest-driven); this sequential path is the correctness baseline
and is what the smoke/integration tests exercise.
"""
from __future__ import annotations

import os
import re
from dataclasses import dataclass, field, replace
from typing import Dict, List, Optional, Set, Tuple

from ..constants import Edition
from ..core.catalog_model import DataTypeKind, Routine, Trigger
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
from ..target.base import TargetDriver
from ..target.mysql_driver import mysql_ident
from ..target.psycopg_driver import quote_table
from ..typemap.registry import TypeRegistry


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
    load_mode: str = ""
    warnings: List[str] = field(default_factory=list)
    failed_chunks: int = 0  # >0 means the data load is INCOMPLETE (not a clean migrate)
    extensions: int = 0
    types: int = 0
    mviews: int = 0
    routines_applied: int = 0
    routines_deferred: int = 0
    triggers_applied: int = 0
    triggers_deferred: int = 0
    deferred_routines: List[Routine] = field(default_factory=list)
    deferred_triggers: List[Trigger] = field(default_factory=list)

    @property
    def total_rows(self) -> int:
        return sum(self.rows.values())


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


def migrate(
    source: SourceAdapter,
    target: TargetDriver,
    schema: Optional[str] = None,
    registry: Optional[TypeRegistry] = None,
    drop_existing: bool = True,
    preserve_case: bool = False,
    batch_size: int = 1000,
    prefer_copy: bool = True,
    cfg=None,                # ProjectConfig: enables the resumable/parallel loader
    manifest_path: Optional[str] = None,
    run_id: Optional[str] = None,
    parallelism: int = 1,
    chunks_per_worker: int = 2,
    do_schema: bool = True,  # False on resume: skip DDL, continue the data load
) -> MigrateStats:
    stats = MigrateStats()
    src = source.introspect_schema(schema)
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
        and drop_existing
    )

    def tname(name: str) -> str:
        return name if keep_source_case else name.lower()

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
        if drop_existing:
            for t in reversed(src.tables):
                cascade = "" if is_mysql else " CASCADE"
                target.execute("DROP TABLE IF EXISTS {}{}".format(qtable(tname(t.name)), cascade))
            if not is_mysql:
                for seq in src.sequences:
                    try:
                        target.execute(
                            "DROP SEQUENCE IF EXISTS {}".format(qtable(tname(seq.name))))
                    except Exception:  # noqa: BLE001
                        break
                if not is_oracle:
                    for ut in reversed(src_types):
                        kind_kw = "DOMAIN" if ut.kind == "domain" else "TYPE"
                        try:
                            target.execute(
                                "DROP {} IF EXISTS {} CASCADE".format(
                                    kind_kw, qtable(tname(ut.name))
                                )
                            )
                        except Exception:  # noqa: BLE001
                            break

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
                        _exec_optional_ddl(target, ut.definition, in_txn=use_tx_ddl)
                        stats.types += 1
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
                                 fresh=drop_existing,
                                 concurrent_writes=caps.concurrent_writes,
                                 batch_size=batch_size, chunks_per_worker=chunks_per_worker,
                                 capabilities=caps)
        ls = loader.run()
        by_fqn = {t.fqn: t.name for t in src.tables}
        for fqn, n in ls.rows.items():
            stats.rows[by_fqn.get(fqn, fqn)] = n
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

    # --- post-data DDL: deferred PKs, secondary indexes, FKs, routines, views, mviews, triggers ---
    if use_tx_ddl:
        target.begin()
    try:
        if defer_pk:
            for t in src.tables:
                pk_stmt = render_primary_key(t, preserve_case)
                if not pk_stmt:
                    continue
                try:
                    _exec_optional_ddl(target, pk_stmt, in_txn=use_tx_ddl)
                except Exception as e:  # noqa: BLE001
                    stats.warnings.append("primary key on {}: {}".format(t.name, e))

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
