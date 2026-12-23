"""Procedural & advanced-object surfacing — the v1.0.0 "Option A" bar.

Oracle stored routines (PROCEDURE/FUNCTION/PACKAGE), triggers, materialized
views, and partitioned tables are NOT auto-translated by a2h v1.0.0 — PL/SQL ->
PL/pgSQL translation is the v2.0.0 roadmap. Instead they are made *visible* so a
migration never silently drops them:

* :func:`build_procedural_gaps` turns each into a de-duplicated
  :class:`~any2heliosdb.plsql.gap.TargetGap`, so ``a2h assess`` / SHOW_REPORT
  counts them, scores their cost, and recommends manual porting.
* :func:`render_review` emits their verbatim source into a ``.review.sql``
  companion so a human can port them by hand.

This keeps the tool thin (the governing principle) while surfacing exactly what
needs human attention.
"""
from __future__ import annotations

from typing import TYPE_CHECKING, List, Optional, Set

from ..constants import Edition, Severity
from ..core.catalog_model import Routine, Schema, Trigger
from .deps import detect_routine_overloads
from .gap import GapReport, TargetGap
from .mysql_psm import has_vendor_plugin_or_dynamic_sql, transpile_mysql_psm_to_plpgsql

if TYPE_CHECKING:  # pragma: no cover - typing only
    from ..target.base import CapabilityMatrix

_V2_NOTE = "auto-translation to PL/pgSQL is on the v2.0.0 roadmap"
_REVIEW_WORKAROUND = "emitted to the .review.sql companion for manual porting"


def _can_native_replay_routine(
    r: Routine,
    edition: Edition,
    capabilities: Optional["CapabilityMatrix"],
    overload_keys: Set[str],
) -> bool:
    dialect = (r.source_dialect or "").lower()
    if not dialect or dialect in ("oracle", "mssql"):
        return False
    key = "{}:{}".format(r.kind.value, r.name.split(".")[-1].lower())
    if dialect == "postgresql":
        lang = (r.language or "plpgsql").lower()
        if lang not in ("sql", "plpgsql"):
            return False
        if key in overload_keys and capabilities is not None and not capabilities.plpgsql_overloads:
            return False
        return True
    if dialect == "mysql":
        if has_vendor_plugin_or_dynamic_sql(r.body or ""):
            return False
        if capabilities is not None and capabilities.mysql_psm_native:
            return True
        if capabilities is None and edition is Edition.NANO:
            return True
        return transpile_mysql_psm_to_plpgsql(r) is not None
    return False


def _can_native_replay_trigger(
    t: Trigger,
    source_dialect: Optional[str],
    edition: Edition,
    capabilities: Optional["CapabilityMatrix"],
) -> bool:
    dialect = (source_dialect or "").lower()
    low_body = (t.body or "").lower()
    if dialect == "postgresql" or ("execute function" in low_body or "execute procedure" in low_body):
        return True
    if dialect == "mysql":
        if has_vendor_plugin_or_dynamic_sql(t.body or ""):
            return False
        if capabilities is not None and capabilities.mysql_psm_native:
            return True
        if capabilities is None and edition is Edition.NANO:
            return True
        return transpile_mysql_psm_to_plpgsql(t) is not None
    return False


def build_procedural_gaps(
    schema: Schema,
    edition: Edition = Edition.UNKNOWN,
    capabilities: Optional["CapabilityMatrix"] = None,
) -> GapReport:
    """Surface procedural/extension/advanced gaps requiring manual review or AI rewrite.

    Native PG/MySQL objects supported directly by the target capability matrix
    (e.g. Nano 5.3 pure-Rust extensions, PL/pgSQL, native MySQL PSM/triggers,
    and materialized views when supported) are NOT flagged as degraded gaps;
    overload collisions on non-overloading targets, unsupported C plugins, and
    scheduled events stay surfaced cleanly.
    """
    report = GapReport()
    overloads = detect_routine_overloads(schema.routines)
    overload_keys = set(overloads.keys())
    avail_exts = (
        {e.lower() for e in capabilities.available_extensions}
        if capabilities is not None and capabilities.available_extensions
        else set()
    )

    for ext in getattr(schema, "extensions", ()):
        if avail_exts and ext.name.lower() not in avail_exts:
            report.add(TargetGap(
                feature="PostgreSQL extension",
                edition=edition,
                object_ref=ext.name,
                occurrences=1,
                severity=Severity.DEGRADED,
                workaround="skipped or failed on target; verify equivalent pure-Rust/SQL support",
                recommendation="extension '{}' is not reported in target pg_available_extensions".format(ext.name),
            ))

    for r in schema.routines:
        if _can_native_replay_routine(r, edition, capabilities, overload_keys):
            if (r.source_dialect or "").lower() == "mysql" and r.returns_result_set:
                report.add(TargetGap(
                    feature="MySQL result-set procedure",
                    edition=edition,
                    object_ref=r.name,
                    occurrences=1,
                    severity=Severity.DEGRADED,
                    workaround="deployed natively for MySQL-wire; convert to RETURNS TABLE for PG-wire apps",
                    recommendation="PG-wire callers expecting rows from CALL {}() need a RETURNS TABLE function (--ai-rewrite)".format(r.name),
                ))
            continue
        key = "{}:{}".format(r.kind.value, r.name.split(".")[-1].lower())
        if (r.source_dialect or "").lower() == "postgresql" and key in overload_keys and capabilities is not None and not capabilities.plpgsql_overloads:
            report.add(TargetGap(
                feature="PL/pgSQL overload",
                edition=edition,
                object_ref=r.signature or r.name,
                occurrences=1,
                severity=Severity.DEGRADED,
                workaround="quarantined colliding overload to prevent silent clobber on target",
                recommendation="target lacks signature-keyed overloading; disambiguate {} or merge into a DEFAULT-arg dispatcher".format(r.name),
            ))
            continue
        plugin_reason = has_vendor_plugin_or_dynamic_sql(r.body or "")
        if (r.source_dialect or "").lower() == "mysql" and plugin_reason:
            report.add(TargetGap(
                feature="MySQL plugin/dynamic SQL",
                edition=edition,
                object_ref=r.name,
                occurrences=1,
                severity=Severity.DEGRADED,
                workaround=_REVIEW_WORKAROUND,
                recommendation=plugin_reason,
            ))
            continue
        report.add(TargetGap(
            feature="PL/SQL {}".format(r.kind.value),
            edition=edition, object_ref=r.name, occurrences=1, severity=Severity.DEGRADED,
            workaround=_REVIEW_WORKAROUND,
            recommendation="port the {} body to PL/pgSQL by hand ({})".format(r.kind.value, _V2_NOTE),
        ))

    schema_src_dialect = next((r.source_dialect for r in schema.routines if r.source_dialect), None)
    for t in schema.triggers:
        if _can_native_replay_trigger(t, schema_src_dialect, edition, capabilities):
            continue
        report.add(TargetGap(
            feature="trigger", edition=edition, object_ref=t.name, occurrences=1,
            severity=Severity.DEGRADED, workaround=_REVIEW_WORKAROUND,
            recommendation="recreate as a PL/pgSQL trigger function + CREATE TRIGGER on {} ({})".format(
                t.table, _V2_NOTE),
        ))

    if not (capabilities is not None and capabilities.materialized_views):
        for m in schema.mviews:
            report.add(TargetGap(
                feature="materialized view", edition=edition, object_ref=m.name, occurrences=1,
                severity=Severity.DEGRADED,
                workaround="defining query emitted to the .review.sql companion",
                recommendation="recreate with CREATE MATERIALIZED VIEW (+ a refresh strategy) on the target",
            ))

    for ev in getattr(schema, "events", ()):
        report.add(TargetGap(
            feature="MySQL scheduled event",
            edition=edition,
            object_ref=ev.name,
            occurrences=1,
            severity=Severity.DEGRADED,
            workaround="deterministic cron entry emitted to .events.cron manifest",
            recommendation="schedule '{}' ({}) via cron/systemd/pg_cron on target".format(ev.name, ev.schedule),
        ))

    for tbl in schema.tables:
        part = getattr(tbl.options, "partition", None)
        if part is not None:
            cols = ", ".join(part.columns) or "?"
            report.add(TargetGap(
                feature="partitioned table", edition=edition, object_ref=tbl.name, occurrences=1,
                severity=Severity.DEGRADED,
                workaround="data migrates into a single (non-partitioned) target table",
                recommendation="recreate {ptype} partitioning (key: {cols}) on the target if the "
                               "scheme is needed".format(ptype=part.partition_type.value, cols=cols),
            ))
    return report


def render_review(
    schema: Schema,
    capabilities: Optional["CapabilityMatrix"] = None,
) -> str:
    """Render procedural/advanced objects NOT auto-migrated into a review SQL file.

    Returns ``''`` when there is nothing left requiring manual review.
    """
    edition = capabilities.edition if capabilities is not None else Edition.UNKNOWN
    overloads = detect_routine_overloads(schema.routines)
    overload_keys = set(overloads.keys())
    schema_src_dialect = next((r.source_dialect for r in schema.routines if r.source_dialect), None)

    blocks: List[str] = []
    for r in schema.routines:
        if _can_native_replay_routine(r, edition, capabilities, overload_keys):
            continue
        if r.body:
            src_label = (r.source_dialect or "Oracle").upper()
            blocks.append(
                "-- ===== {src} {kind}: {name} =====\n"
                "-- REVIEW: not auto-translated by a2h ({note}). Port to PL/pgSQL or run --ai-rewrite.\n"
                "/*\n{body}\n*/".format(
                    src=src_label if r.source_dialect else "PL/SQL",
                    kind=r.kind.value.upper(),
                    name=r.signature or r.name,
                    note=_V2_NOTE,
                    body=r.body,
                )
            )
    for t in schema.triggers:
        if _can_native_replay_trigger(t, schema_src_dialect, edition, capabilities):
            continue
        if t.body:
            blocks.append(
                "-- ===== TRIGGER: {name} ON {table} ({timing} {events}) =====\n"
                "-- REVIEW: not auto-translated ({note}). Recreate as a trigger function + CREATE TRIGGER.\n"
                "/*\n{body}\n*/".format(
                    name=t.name,
                    table=t.table,
                    timing=t.timing,
                    events=" OR ".join(t.events),
                    note=_V2_NOTE,
                    body=t.body,
                )
            )
    if not (capabilities is not None and capabilities.materialized_views):
        for m in schema.mviews:
            if m.definition:
                blocks.append(
                    "-- ===== MATERIALIZED VIEW: {name} =====\n"
                    "-- REVIEW: recreate with CREATE MATERIALIZED VIEW + a refresh strategy.\n"
                    "-- Defining query:\n/*\n{body}\n*/".format(name=m.name, body=m.definition)
                )
    from ..emit.ddl import render_partition_ddl

    for tbl in schema.tables:
        pddl = render_partition_ddl(tbl)
        if pddl:
            blocks.append(
                "-- ===== PARTITIONED TABLE: {name} =====\n"
                "-- REVIEW: data migrates into a flat table; recreate partitioning using:\n"
                "/*\n{body}\n*/".format(name=tbl.name, body=pddl)
            )
    if not blocks:
        return ""
    header = (
        "-- a2h review file: procedural & advanced objects NOT auto-migrated.\n"
        "-- Surfaced from the source for MANUAL porting or --ai-rewrite. a2h v1.7.0\n"
        "-- natively replays PG/MySQL routines when supported by the target; v2.0.0 handles Oracle.\n\n"
    )
    return header + "\n\n".join(blocks) + "\n"
