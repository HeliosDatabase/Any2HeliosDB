"""Render an introspected schema to HeliosDB target DDL — the single engine path
behind both ``a2h export`` (CLI, writes files) and the ``export`` MCP tool
(returns the text). Keeping the builder here is the only guard against the two
surfaces drifting: the CLI would write one DDL while an agent got another.

Pure text: it opens NO target connection. The target driver is built only to read
its dialect + capabilities so the view translator can render each view toward the
target (backtick identifiers -> PG quoting, MySQL ``IF()`` -> ``CASE``, NVL/DECODE,
…), exactly as ``migrate`` does.
"""
from __future__ import annotations

from typing import TYPE_CHECKING, Optional

if TYPE_CHECKING:  # pragma: no cover - typing only
    from ..config.model import ProjectConfig
    from .catalog_model import Schema


def _hydrate_caps(cfg: "ProjectConfig", view_caps):
    from ..constants import Edition
    from ..target.base import CapabilityMatrix

    cap = getattr(cfg, "capability", None) or {}
    if isinstance(cap, dict) and cap:
        if view_caps is None:
            view_caps = CapabilityMatrix()
        ed_raw = cap.get("target_edition")
        if ed_raw:
            try:
                view_caps.edition = Edition(str(ed_raw).strip().lower())
            except ValueError:
                pass
        for attr in (
            "copy_from_stdin",
            "copy_binary",
            "batch_upsert",
            "enforces_check",
            "enforces_fk",
            "uuidv7",
            "gen_random_uuid",
            "json_table",
            "database_branches",
            "ephemeral_branches",
            "pg18_extensions",
            "plpgsql_overloads",
            "mysql_psm_native",
            "transactional_ddl",
            "bulk_load_mode",
            "materialized_views",
        ):
            if attr in cap:
                setattr(view_caps, attr, bool(cap[attr]))
        if isinstance(cap.get("available_extensions"), list):
            view_caps.available_extensions = [str(x).lower() for x in cap["available_extensions"]]
    return view_caps


def _render_native_routine_sql(r, view_caps, pc: bool) -> Optional[str]:
    from ..plsql.mysql_psm import (
        has_vendor_plugin_or_dynamic_sql,
        strip_mysql_definer_and_delimiters,
        transpile_mysql_psm_to_plpgsql,
    )

    src_d = (r.source_dialect or "").lower()
    if src_d == "postgresql":
        if (r.language or "plpgsql").lower() in ("sql", "plpgsql") and r.body:
            return r.body.rstrip(";") + ";"
        return None
    if src_d == "mysql":
        if has_vendor_plugin_or_dynamic_sql(r.body or ""):
            return None
        if view_caps is not None and view_caps.mysql_psm_native:
            cleaned = strip_mysql_definer_and_delimiters(r.body or "", source_schema=r.schema)
            return (cleaned.rstrip(";") + ";") if cleaned else None
        fb = transpile_mysql_psm_to_plpgsql(r, preserve_case=pc, source_schema=r.schema)
        if fb:
            return fb
    return None


def _render_native_trigger_sql(
    tr, schema_src_dialect: Optional[str], view_caps, pc: bool
) -> Optional[str]:
    from ..plsql.mysql_psm import (
        has_vendor_plugin_or_dynamic_sql,
        strip_mysql_definer_and_delimiters,
        transpile_mysql_psm_to_plpgsql,
    )

    low_body = (tr.body or "").lower()
    if schema_src_dialect == "postgresql" or ("execute function" in low_body or "execute procedure" in low_body):
        return (tr.body.rstrip(";") + ";") if tr.body else None
    if schema_src_dialect == "mysql":
        if has_vendor_plugin_or_dynamic_sql(tr.body or ""):
            return None
        if view_caps is not None and view_caps.mysql_psm_native:
            cleaned = strip_mysql_definer_and_delimiters(tr.body or "", source_schema=tr.schema)
            return (cleaned.rstrip(";") + ";") if cleaned else None
        return transpile_mysql_psm_to_plpgsql(tr, preserve_case=pc, source_schema=tr.schema)
    return None


def build_ddl(cfg: "ProjectConfig", schema: "Schema") -> str:
    """Return the full target DDL for *schema* (extensions, types, sequences,
    tables, indexes, FKs, views, materialized views, and natively supported
    PG/MySQL routines/triggers) — byte-identical to what ``a2h export`` writes
    to ``schema.sql``.
    """
    from ..config.store import build_target_driver, build_type_registry
    from ..core.catalog_model import DataTypeKind
    from ..core.orchestrator import _order_views, _portable_view
    from ..emit import ddl
    from ..plsql.deps import (
        detect_routine_overloads,
        order_procedural_objects,
        partition_routines_for_tables,
    )

    pc = cfg.options.preserve_case
    reg = build_type_registry(cfg)
    try:
        _tgt = build_target_driver(cfg)
        view_dialect = getattr(_tgt, "dialect", "postgres")
        view_caps = _tgt.capabilities
    except Exception:  # noqa: BLE001 -- no/incomplete [target]: PG-wire default
        view_dialect, view_caps = "postgres", None

    view_caps = _hydrate_caps(cfg, view_caps)
    _src_dial = getattr(getattr(cfg, "source", None), "dialect", None)
    _src_routines = list(getattr(schema, "routines", ()) or ())
    _src_triggers = list(getattr(schema, "triggers", ()) or ())
    _src_types = list(getattr(schema, "types", ()) or ())
    _src_mviews = list(getattr(schema, "mviews", ()) or ())
    _src_extensions = list(getattr(schema, "extensions", ()) or ())
    _src_dep_edges = list(getattr(schema, "dep_edges", ()) or ())
    src_dialect = str(
        _src_dial.value
        if _src_dial is not None
        else (next((r.source_dialect for r in _src_routines if r.source_dialect), "") or "")
    ).lower()

    prefer_uuidv7 = bool(
        view_caps
        and getattr(view_caps, "uuidv7", False)
        and not getattr(view_caps, "gen_random_uuid", True)
    )

    ordered_r, ordered_t = order_procedural_objects(
        _src_routines, _src_triggers, _src_dep_edges
    )
    overload_keys = set(detect_routine_overloads(ordered_r).keys())
    pre_r, post_r = partition_routines_for_tables(ordered_r, schema.tables)

    parts = []
    for ext in _src_extensions:
        parts.append(ddl.render_extension(ext))
    for ut in _src_types:
        parts.append(ut.definition.rstrip(";") + ";")
    for s in schema.sequences:
        parts.append(ddl.render_sequence(s, pc))
    for r in pre_r:
        rkey = "{}:{}".format(r.kind.value, r.name.split(".")[-1].lower())
        if rkey in overload_keys and view_caps is not None and not getattr(view_caps, "plpgsql_overloads", False):
            continue
        sql_txt = _render_native_routine_sql(r, view_caps, pc)
        if sql_txt:
            parts.append(sql_txt)
    for t in schema.tables:
        parts.append(ddl.render_create_table(t, reg, pc, prefer_uuidv7=prefer_uuidv7))
    for t in schema.tables:
        for idx in t.indexes:
            stmt = ddl.render_index(t, idx, pc)
            if stmt:
                parts.append(stmt)
    for t in schema.tables:
        parts.extend(ddl.render_foreign_keys(t, pc))
    for r in post_r:
        rkey = "{}:{}".format(r.kind.value, r.name.split(".")[-1].lower())
        if rkey in overload_keys and view_caps is not None and not getattr(view_caps, "plpgsql_overloads", False):
            continue
        sql_txt = _render_native_routine_sql(r, view_caps, pc)
        if sql_txt:
            parts.append(sql_txt)
    bool_cols = {c.name for t in schema.tables for c in t.columns
                 if c.data_type.kind is DataTypeKind.BOOLEAN}
    # Dependency order so a view referencing another view is written after it.
    for v in _order_views(schema.views):
        pv, _notes = _portable_view(v, view_dialect, view_caps, bool_cols)
        parts.append(ddl.render_view(pv, pc))
    if view_caps is not None and getattr(view_caps, "materialized_views", False):
        for mv in _order_views(_src_mviews):
            pmv, _notes = _portable_view(mv, view_dialect, view_caps, bool_cols)
            parts.append(ddl.render_materialized_view(pmv, pc))
    for tr in ordered_t:
        tr_sql = _render_native_trigger_sql(tr, src_dialect or None, view_caps, pc)
        if tr_sql:
            parts.append(tr_sql)
    return "\n\n".join(parts) + ("\n" if parts else "")
