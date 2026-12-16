"""AI-assisted PL/SQL -> PL/pgSQL analyze -> adapt -> test -> iterate engine."""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING, List, Optional, Sequence

from ..assess.estimation import AdaptationResult, build_estimation_review
from ..core.catalog_model import Routine, RoutineKind, Schema, Table, UserType
from ..llm.backend import LLMBackend, build_llm_backend, extract_sql_block
from ..sandbox.ephemeral import EphemeralProceduralSandbox, split_sql_statements
from ..target.base import TargetDriver
from ..typemap.registry import TypeRegistry
from ..validate.functional import build_routine_smoke_sql
from .cost import score_routine, to_person_days
from .deps import order_procedural_objects

if TYPE_CHECKING:  # pragma: no cover - typing only
    from ..config.model import ProjectConfig


@dataclass
class ProceduralMigrationReport:
    """Summary returned by :func:`adapt_procedural_schema`."""

    sandbox_mode: str = ""
    routines_verified: int = 0
    routines_deferred: int = 0
    results: List[AdaptationResult] = field(default_factory=list)
    estimation_markdown: str = ""


def _table_context_summary(tables: Sequence[Table], body: str, preserve_case: bool) -> str:
    low_body = (body or "").lower()
    hints: List[str] = []
    for t in tables:
        if t.name.lower() in low_body or len(tables) <= 5:
            cols = ", ".join(
                "{} {}".format(
                    c.name if preserve_case else c.name.lower(),
                    c.data_type.sql(),
                )
                for c in t.columns
            )
            hints.append("{} ({})".format(t.target_name(preserve_case), cols))
    return "\n".join(hints[:12])


def _smoke_query_for_routine(
    r: Routine,
    preserve_case: bool,
    schema_types: Sequence[UserType] = (),
) -> Optional[str]:
    low_body = (r.body or "").lower()
    use_non_null = (
        r.kind is RoutineKind.PROCEDURE
        or " strict" in low_body
        or "returns null on null input" in low_body
    )
    return build_routine_smoke_sql(
        r,
        preserve_case,
        schema_types=schema_types,
        use_nulls=not use_non_null,
    )


def _build_prompt(
    cfg: "ProjectConfig",
    obj_kind: str,
    name: str,
    source_sql: str,
    table_ctx: str,
    target_edition: str,
    attempt: int,
    last_error: Optional[str],
    prev_sql: Optional[str],
) -> tuple[str, str]:
    system_prompt = (
        "You are migrating database procedural objects from {src} to {tgt}. "
        "Emit ONLY valid, executable PostgreSQL / PL/pgSQL DDL (e.g. CREATE OR REPLACE "
        "FUNCTION ... LANGUAGE plpgsql or CREATE TRIGGER ...) inside a single ```sql block. "
        "Do not invent tables or explain outside the code fence."
    ).format(src=cfg.source.dialect.value, tgt=target_edition)

    user_parts = [
        "Object kind: {}".format(obj_kind),
        "Object name: {}".format(name),
    ]
    if table_ctx:
        user_parts.append("Relevant target tables:\n{}".format(table_ctx))
    user_parts.append("Source definition:\n```sql\n{}\n```".format(source_sql))
    if attempt > 1 and last_error:
        user_parts.append(
            "Previous attempt {} failed verification on the target sandbox with error:\n{}\n"
            "Previous candidate SQL:\n```sql\n{}\n```\n"
            "Fix the error and return corrected PL/pgSQL DDL only.".format(
                attempt - 1, last_error, prev_sql or ""
            )
        )
    return system_prompt, "\n\n".join(user_parts)


def adapt_procedural_schema(
    cfg: "ProjectConfig",
    schema: Schema,
    registry: TypeRegistry,
    target: TargetDriver,
    *,
    llm: Optional[LLMBackend] = None,
) -> ProceduralMigrationReport:
    """Translate, sandbox-verify, and deploy routines/triggers onto *target*."""
    ordered_routines, ordered_triggers = order_procedural_objects(
        schema.routines, schema.triggers
    )
    if not ordered_routines and not ordered_triggers:
        return ProceduralMigrationReport()

    backend = llm or build_llm_backend(cfg.llm)
    max_attempts = max(1, int(cfg.llm.max_attempts))
    pc = bool(cfg.options.preserve_case)
    target_edition = getattr(target.capabilities.edition, "value", "postgres")

    results: List[AdaptationResult] = []
    verified_ddl: List[str] = []

    with EphemeralProceduralSandbox(cfg, schema, registry, target) as sandbox:
        sandbox_mode = sandbox.mode

        def _process(kind: str, name: str, body: str, smoke_sql: Optional[str]) -> AdaptationResult:
            units = score_routine(body)
            days = round((0.25 if kind != "trigger" else 0.1) + to_person_days(units), 2)
            tctx = _table_context_summary(schema.tables, body, pc)
            last_error: Optional[str] = None
            last_sql = ""
            attempts_done = 0

            for attempt in range(1, max_attempts + 1):
                attempts_done = attempt
                sys_p, usr_p = _build_prompt(
                    cfg, kind, name, body, tctx, target_edition, attempt, last_error, last_sql
                )
                raw_resp = backend.complete(sys_p, usr_p)
                candidate = extract_sql_block(raw_resp)
                last_sql = candidate
                if not candidate:
                    last_error = "model returned empty SQL"
                    continue
                ok, err = sandbox.verify_sql(candidate, smoke_sql=smoke_sql)
                if ok:
                    verified_ddl.append(candidate)
                    return AdaptationResult(
                        kind=kind,
                        name=name,
                        verified=True,
                        attempts=attempt,
                        complexity_units=units,
                        estimated_person_days=days,
                        target_sql=candidate,
                    )
                last_error = err or "verification failed"

            return AdaptationResult(
                kind=kind,
                name=name,
                verified=False,
                attempts=attempts_done,
                complexity_units=units,
                estimated_person_days=days,
                target_sql=last_sql,
                last_error=last_error,
            )

        for r in ordered_routines:
            smoke = _smoke_query_for_routine(r, pc, schema.types)
            results.append(_process(r.kind.value, r.name, r.body, smoke))
        for tr in ordered_triggers:
            tr_src = (
                "-- TRIGGER {name} ON {table} ({timing} {events})\n{body}".format(
                    name=tr.name,
                    table=tr.table,
                    timing=tr.timing,
                    events=" OR ".join(tr.events),
                    body=tr.body,
                )
            )
            results.append(_process("trigger", tr.name, tr_src, None))

    # Apply every sandbox-verified object to the real target (main branch / schema).
    for res in results:
        if not res.verified or not res.target_sql:
            continue
        try:
            for stmt in split_sql_statements(res.target_sql):
                target.execute(stmt)
        except Exception as exc:  # noqa: BLE001
            res.verified = False
            res.last_error = "target deploy failed after sandbox verification: {}".format(exc)

    verified_cnt = sum(1 for r in results if r.verified)
    deferred_cnt = len(results) - verified_cnt
    estimation_md = build_estimation_review(results, schema) if deferred_cnt else ""
    return ProceduralMigrationReport(
        sandbox_mode=sandbox_mode,
        routines_verified=verified_cnt,
        routines_deferred=deferred_cnt,
        results=results,
        estimation_markdown=estimation_md,
    )
