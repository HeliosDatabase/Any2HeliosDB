"""The assessment report — Ora2Pg ``SHOW_REPORT --estimate_cost`` analogue.

:func:`build_report` combines:

* the schema **inventory** (object/column counts, per-table columns),
* **type provenance** — for every table column, what the :class:`TypeRegistry`
  resolved the verbatim source type to, and whether that came from a default
  mapping or a user ``DATA_TYPE`` / ``MODIFY_TYPE`` override, and
* a coarse **migration-cost** estimate in person-days.

The real PL/SQL translation cost is produced by the ``plsql`` module and arrives
as ``gap_report``; here we apply only a deliberately simple placeholder
heuristic (routines + triggers) so the report is useful before that lands.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional

from ..constants import Edition, TargetDriverKind
from ..core.catalog_model import DataTypeKind, IndexType, Schema
from ..plsql.cost import score_routine, to_person_days
from ..typemap.registry import TypeRegistry
from .inventory import schema_inventory

# Base effort weights (person-days). Routine complexity adds weighted construct
# cost from plsql.cost.score_routine / to_person_days.
_COST_PER_ROUTINE = 0.25
_COST_PER_TRIGGER = 0.1
_COST_PER_MVIEW = 0.1
_COST_PER_PARTITIONED = 0.1


@dataclass
class AssessmentReport:
    """Structured result of assessing one schema against a target edition."""

    source_dialect: str
    edition: Edition
    inventory: Dict[str, Any]
    type_provenance: List[Dict[str, Any]] = field(default_factory=list)
    cost_person_days: float = 0.0
    gaps: List[Dict[str, Any]] = field(default_factory=list)
    routine_costs: List[Dict[str, Any]] = field(default_factory=list)
    readiness_pct: float = 100.0
    table_readiness: List[Dict[str, Any]] = field(default_factory=list)
    licensing_flags: List[Dict[str, Any]] = field(default_factory=list)
    sharding_plan: Optional[Dict[str, Any]] = None


def cached_target_edition(cfg: Any) -> Edition:
    """Resolve target edition from cached ``[capability]`` metadata or driver kind."""
    cap = getattr(cfg, "capability", None) or {}
    raw = cap.get("target_edition") if isinstance(cap, dict) else None
    if raw:
        try:
            return Edition(str(raw).strip().lower())
        except ValueError:
            pass
    driver = getattr(getattr(cfg, "target", None), "driver", None)
    if (
        driver == TargetDriverKind.NANO_EMBEDDED
        or getattr(driver, "value", driver) == TargetDriverKind.NANO_EMBEDDED.value
    ):
        return Edition.NANO
    return Edition.UNKNOWN


def _gaps_to_list(gap_report: Optional[Any]) -> List[Dict[str, Any]]:
    """Coerce an optional gap report into a JSON-serializable list of dicts.

    Tolerant of shapes because the producing ``plsql`` module is developed in
    parallel: accepts ``None``, an object exposing a ``.gaps`` iterable, or a
    bare iterable. Each item is normalized to a dict; items already dict-like or
    dataclass-like are passed through, others are stringified.
    """
    if gap_report is None:
        return []
    items = getattr(gap_report, "gaps", gap_report)
    out: List[Dict[str, Any]] = []
    try:
        iterator = iter(items)
    except TypeError:
        return out
    for item in iterator:
        out.append(_gap_item_to_dict(item))
    return out


def _gap_item_to_dict(item: Any) -> Dict[str, Any]:
    if isinstance(item, dict):
        return dict(item)
    as_dict = getattr(item, "__dict__", None)
    if as_dict:
        result: Dict[str, Any] = {}
        for key, value in as_dict.items():
            # Unwrap str-Enums (e.g. Severity) to their plain string value.
            result[key] = getattr(value, "value", value)
        return result
    return {"detail": str(item)}


def build_report(
    schema: Schema,
    registry: TypeRegistry,
    edition: Edition = Edition.UNKNOWN,
    gap_report: Optional[Any] = None,
) -> AssessmentReport:
    """Build an :class:`AssessmentReport` for *schema* against *edition*.

    For every table column, ``registry.resolve`` is consulted (keyed by the
    verbatim ``source_type`` when present, else the column's resolved target
    SQL) and the resulting (source type -> target SQL + provenance) mapping is
    recorded in ``type_provenance``.
    """
    inventory = schema_inventory(schema)

    type_provenance: List[Dict[str, Any]] = []
    for table in schema.tables:
        for column in table.columns:
            source_type = column.source_type or column.data_type.sql()
            resolved = registry.resolve(
                source_type,
                table=table.name,
                column=column.name,
                schema=table.schema,
            )
            type_provenance.append(
                {
                    "table": table.fqn,
                    "column": column.name,
                    "source_type": source_type,
                    "target_sql": resolved.data_type.sql(),
                    "provenance": resolved.provenance.value,
                }
            )

    routine_costs: List[Dict[str, Any]] = []
    routine_days_total = 0.0
    for routine in schema.routines:
        units = score_routine(routine.body or "")
        days = round(_COST_PER_ROUTINE + to_person_days(units), 2)
        routine_days_total += days
        routine_costs.append(
            {
                "name": routine.name,
                "kind": getattr(routine.kind, "value", str(routine.kind)),
                "units": units,
                "person_days": days,
            }
        )

    partitioned = sum(
        1 for t in schema.tables if getattr(t.options, "partition", None) is not None)
    cost_person_days = round(
        routine_days_total
        + _COST_PER_TRIGGER * len(schema.triggers)
        + _COST_PER_MVIEW * len(schema.mviews)
        + _COST_PER_PARTITIONED * partitioned,
        2,
    )
    gaps = _gaps_to_list(gap_report)

    table_readiness: List[Dict[str, Any]] = []
    total_custom_cols = 0
    bitmap_indexes = 0
    for table in schema.tables:
        custom_cols = 0
        for column in table.columns:
            source_type = column.source_type or column.data_type.sql()
            resolved = registry.resolve(
                source_type,
                table=table.name,
                column=column.name,
                schema=table.schema,
            )
            if resolved.data_type.kind is DataTypeKind.CUSTOM:
                custom_cols += 1
        total_custom_cols += custom_cols
        bitmap_indexes += sum(
            1 for idx in table.indexes if idx.index_type is IndexType.BITMAP
        )
        tbl_triggers = sum(
            1 for tr in schema.triggers if tr.table.lower() == table.name.lower()
        )
        is_part = getattr(table.options, "partition", None) is not None
        tbl_gap_count = sum(
            1
            for g in gaps
            if str(g.get("object_ref", "")).lower().endswith(table.name.lower())
        )
        tbl_pct = round(
            max(
                0.0,
                100.0
                - 15.0 * custom_cols
                - 10.0 * tbl_triggers
                - (10.0 if is_part else 0.0)
                - 15.0 * tbl_gap_count,
            ),
            1,
        )
        table_readiness.append(
            {
                "table": table.fqn,
                "columns": len(table.columns),
                "has_pk": bool(table.primary_key and table.primary_key.columns),
                "custom_types": custom_cols,
                "triggers": tbl_triggers,
                "partitioned": is_part,
                "readiness_pct": tbl_pct,
            }
        )

    licensing_flags: List[Dict[str, Any]] = []
    if partitioned:
        licensing_flags.append(
            {
                "feature": "Table Partitioning",
                "count": partitioned,
                "severity": "medium",
                "recommendation": "Oracle Partitioning / Enterprise feature -> native declarative PG partitioning or HeliosProxy sharding.",
            }
        )
    if schema.mviews:
        licensing_flags.append(
            {
                "feature": "Materialized Views",
                "count": len(schema.mviews),
                "severity": "low",
                "recommendation": "Materialized views -> review refresh schedule and port to CREATE MATERIALIZED VIEW.",
            }
        )
    if schema.routines:
        licensing_flags.append(
            {
                "feature": "Procedural Routines / Packages",
                "count": len(schema.routines),
                "severity": "high" if routine_days_total >= 3.0 else "medium",
                "recommendation": "Stored procedures/packages -> run `a2h migrate --ai-rewrite` with sandbox verification.",
            }
        )
    if schema.triggers:
        licensing_flags.append(
            {
                "feature": "Database Triggers",
                "count": len(schema.triggers),
                "severity": "low",
                "recommendation": "Triggers -> PL/pgSQL trigger functions + CREATE TRIGGER via `--ai-rewrite`.",
            }
        )
    if bitmap_indexes:
        licensing_flags.append(
            {
                "feature": "Bitmap Indexes",
                "count": bitmap_indexes,
                "severity": "low",
                "recommendation": "Oracle Enterprise bitmap indexes -> B-tree / GIN indexes.",
            }
        )
    if total_custom_cols:
        licensing_flags.append(
            {
                "feature": "Custom / Vendor-Specific Column Types",
                "count": total_custom_cols,
                "severity": "high",
                "recommendation": "Add [data_type] / [modify_type] overrides in config.toml.",
            }
        )

    total_objs = max(
        1,
        len(schema.tables)
        + len(schema.views)
        + len(schema.sequences)
        + len(schema.routines)
        + len(schema.triggers)
        + len(schema.mviews),
    )
    readiness_pct = round(max(0.0, 100.0 * (1.0 - min(len(gaps), total_objs) / total_objs)), 1)

    return AssessmentReport(
        source_dialect=registry.dialect.value,
        edition=edition,
        inventory=inventory,
        type_provenance=type_provenance,
        cost_person_days=cost_person_days,
        gaps=gaps,
        routine_costs=routine_costs,
        readiness_pct=readiness_pct,
        table_readiness=table_readiness,
        licensing_flags=licensing_flags,
    )
