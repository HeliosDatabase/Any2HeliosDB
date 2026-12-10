"""Markdown Refactoring Estimation Review builder (static & AI-fallback)."""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import List, Optional, Sequence

from ..core.catalog_model import Schema
from ..plsql.cost import score_routine, to_person_days


@dataclass
class AdaptationResult:
    """Outcome of translating and sandbox-verifying a single routine or trigger."""

    kind: str  # "function" | "procedure" | "trigger"
    name: str
    verified: bool
    attempts: int
    complexity_units: int = 0
    estimated_person_days: float = 0.0
    target_sql: str = ""
    last_error: Optional[str] = None
    notes: List[str] = field(default_factory=list)


def estimate_schema_refactoring(schema: Schema) -> str:
    """Render a static Markdown Refactoring Estimation Review from schema metadata."""
    synthetic: List[AdaptationResult] = []
    for r in schema.routines:
        units = score_routine(r.body or "")
        days = round(0.25 + to_person_days(units), 2)
        synthetic.append(
            AdaptationResult(
                kind=r.kind.value,
                name=r.name,
                verified=False,
                attempts=0,
                complexity_units=units,
                estimated_person_days=days,
                last_error="Not yet ported (static assessment only).",
            )
        )
    for tr in schema.triggers:
        units = score_routine(tr.body or "")
        days = round(0.1 + to_person_days(units), 2)
        synthetic.append(
            AdaptationResult(
                kind="trigger",
                name=tr.name,
                verified=False,
                attempts=0,
                complexity_units=units,
                estimated_person_days=days,
                last_error="Requires trigger function + CREATE TRIGGER porting.",
            )
        )
    return build_estimation_review(synthetic, schema)


def build_estimation_review(
    results: Sequence[AdaptationResult],
    schema: Schema,
) -> str:
    """Render a Markdown Refactoring Estimation Review report."""
    verified_cnt = sum(1 for r in results if r.verified)
    deferred = [r for r in results if not r.verified]
    total_days = round(sum(r.estimated_person_days for r in deferred), 2)

    lines: List[str] = [
        "# Procedural Refactoring Estimation Review ({})".format(schema.name or "(default)"),
        "",
        "- **Total procedural objects:** {}".format(len(results)),
        "- **Auto-verified on target:** {}".format(verified_cnt),
        "- **Needs manual refactoring:** {}".format(len(deferred)),
        "- **Estimated manual effort:** {} person-days".format(total_days),
        "",
    ]

    if not results:
        lines.append("No stored routines or triggers found in schema.")
        return "\n".join(lines) + "\n"

    lines.extend(
        [
            "| Object | Kind | Status | Complexity Units | Est. Person-Days | Attempts |",
            "|---|---|---|---:|---:|---:|",
        ]
    )
    for r in results:
        status = "verified" if r.verified else "manual_refactor"
        lines.append(
            "| `{}` | {} | {} | {} | {} | {} |".format(
                r.name,
                r.kind,
                status,
                r.complexity_units,
                r.estimated_person_days,
                r.attempts,
            )
        )

    if deferred:
        lines.extend(["", "## Deferred Objects Requiring Manual Attention", ""])
        for r in deferred:
            lines.append("### `{}` ({})".format(r.name, r.kind))
            lines.append("- **Complexity units:** {} ({} person-days)".format(r.complexity_units, r.estimated_person_days))
            if r.last_error:
                lines.append("- **Last error / diagnosis:** `{}`".format(r.last_error))
            if r.target_sql:
                lines.append("- **Last candidate PL/pgSQL draft:**")
                lines.append("```sql\n{}\n```".format(r.target_sql.strip()))
            lines.append("")

    return "\n".join(lines).rstrip() + "\n"
