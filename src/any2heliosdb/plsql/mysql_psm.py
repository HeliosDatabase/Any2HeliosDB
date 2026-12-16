"""Deterministic MySQL/MariaDB PSM normalization, fallback PL/pgSQL transpiler, and event cron manifest."""
from __future__ import annotations

import re
from typing import List, Optional, Sequence, Tuple, Union

from ..core.catalog_model import Routine, RoutineKind, ScheduledEvent, Trigger
from ..core.identifiers import render_ident as _ident
from ..sandbox.ephemeral import split_sql_statements

_RE_DEFINER = re.compile(
    r"\bDEFINER\s*=\s*(?:`[^`]+`|'[^']+'|\"[^\"]+\"|[A-Za-z0-9_.$]+)"
    r"(?:\s*@\s*(?:`[^`]+`|'[^']+'|\"[^\"]+\"|[A-Za-z0-9_.%$]+))?\s*",
    re.IGNORECASE,
)
_RE_SQL_SECURITY_DEFINER = re.compile(r"\bSQL\s+SECURITY\s+DEFINER\b", re.IGNORECASE)
_RE_SONAME = re.compile(r"\bSONAME\s+['\"][^'\"]+['\"]", re.IGNORECASE)
_RE_DYNAMIC_SQL = re.compile(r"\bPREPARE\s+[A-Za-z0-9_`]+\s+FROM\b", re.IGNORECASE)


def strip_mysql_definer_and_delimiters(
    sql: str,
    source_schema: Optional[str] = None,
) -> str:
    """Strip client-only ``DELIMITER`` wrappers and ``DEFINER=...`` clauses from MySQL DDL."""
    raw = (sql or "").strip()
    if not raw:
        return ""
    stmts = split_sql_statements(raw)
    cleaned_stmts: List[str] = []
    for st in stmts:
        s = _RE_DEFINER.sub("", st)
        s = _RE_SQL_SECURITY_DEFINER.sub("SQL SECURITY INVOKER", s)
        if source_schema:
            s = re.sub(
                r"(?:`" + re.escape(source_schema) + r"`|\b" + re.escape(source_schema) + r")\s*\.",
                "",
                s,
                flags=re.IGNORECASE,
            )
        cleaned_stmts.append(s.strip())
    return "\n".join(cleaned_stmts).strip()


def has_unbound_result_set(proc_sql: str) -> bool:
    """Return True when a MySQL PROCEDURE body executes an unbound ``SELECT ...`` without ``INTO``."""
    low = (proc_sql or "").lower()
    if "procedure" not in low:
        return False
    # Inspect statements after BEGIN if present
    begin_idx = low.find("begin")
    body = proc_sql[begin_idx:] if begin_idx >= 0 else proc_sql
    for m in re.finditer(r"(?:^|;|\bbegin\b|\bthen\b|\belse\b|\bdo\b)\s*(SELECT\b[^;]+)", body, re.IGNORECASE | re.DOTALL):
        stmt = m.group(1)
        # SELECT ... INTO <var> assigns variables rather than returning a client result set.
        if re.search(r"\bINTO\s+[@A-Za-z_]", stmt, re.IGNORECASE):
            continue
        return True
    return False


def has_vendor_plugin_or_dynamic_sql(sql: str) -> Optional[str]:
    """Detect vendor C plugins (``SONAME``) or dynamic prepared SQL needing manual/AI porting."""
    txt = sql or ""
    if _RE_SONAME.search(txt):
        return "MySQL external C UDF plugin (SONAME) has no direct SQL equivalent"
    if _RE_DYNAMIC_SQL.search(txt):
        return "MySQL PREPARE ... FROM dynamic SQL requires PL/pgSQL EXECUTE rewrite"
    return None


def _replace_backticks(sql: str, preserve_case: bool = False) -> str:
    return re.sub(
        r"`([^`]+)`",
        lambda m: _ident(m.group(1), preserve_case),
        sql,
    )


def _rewrite_psm_body_to_plpgsql(
    body: str,
    preserve_case: bool = False,
    *,
    is_trigger: bool = False,
    events: Sequence[str] = (),
) -> Tuple[str, str]:
    """Translate a deterministic MySQL PSM BEGIN...END or single statement into ``(decl, plpgsql_body)``."""
    txt = _replace_backticks(body.strip(), preserve_case)
    txt = re.sub(r"\bIFNULL\s*\(", "COALESCE(", txt, flags=re.IGNORECASE)
    txt = re.sub(r"\bELSEIF\b", "ELSIF", txt, flags=re.IGNORECASE)
    txt = re.sub(r"\bWHILE\b(.+?)\bDO\b", r"WHILE\1LOOP", txt, flags=re.IGNORECASE)
    txt = re.sub(r"\bEND\s+WHILE\b", "END LOOP", txt, flags=re.IGNORECASE)

    # Extract MySQL DECLARE statements inside outer BEGIN ... END into PG DECLARE block.
    decls: List[str] = []
    inner = txt
    m_block = re.match(r"^\s*BEGIN\b(.*)\bEND\s*;?\s*$", txt, re.IGNORECASE | re.DOTALL)
    if m_block:
        inner = m_block.group(1).strip()

    decl_lines: List[str] = []
    body_lines: List[str] = []
    for raw_line in inner.splitlines():
        line_s = raw_line.strip()
        m_d = re.match(
            r"^DECLARE\s+(.+?)\s+DEFAULT\s+(.+?);?\s*$",
            line_s,
            re.IGNORECASE,
        )
        if m_d and not body_lines:
            decl_lines.append("    {} := {};".format(m_d.group(1).strip(), m_d.group(2).strip()))
            continue
        m_d2 = re.match(r"^DECLARE\s+(.+?);?\s*$", line_s, re.IGNORECASE)
        if m_d2 and not body_lines:
            decl_lines.append("    {};".format(m_d2.group(1).strip()))
            continue
        body_lines.append(raw_line)

    decls.extend(decl_lines)
    rewritten_inner = "\n".join(body_lines).strip()
    rewritten_inner = re.sub(
        r"(^|[;\s])SET\s+([A-Za-z_\"][A-Za-z0-9_.\"]*)\s*=\s*",
        r"\1\2 := ",
        rewritten_inner,
        flags=re.IGNORECASE | re.MULTILINE,
    )
    if rewritten_inner and not rewritten_inner.rstrip().endswith(";"):
        rewritten_inner += ";"

    if is_trigger:
        ret_var = "OLD" if [e.upper() for e in events] == ["DELETE"] else "NEW"
        if not re.search(r"\bRETURN\s+(?:NEW|OLD|NULL)\b", rewritten_inner, re.IGNORECASE):
            rewritten_inner = "{}\n    RETURN {};".format(rewritten_inner, ret_var).strip()

    decl_block = "DECLARE\n{}\n".format("\n".join(decls)) if decls else ""
    return decl_block, rewritten_inner


def transpile_mysql_psm_to_plpgsql(
    obj: Union[Routine, Trigger],
    preserve_case: bool = False,
    source_schema: Optional[str] = None,
) -> Optional[str]:
    """Deterministic fallback transpiler from MySQL routine/trigger to PL/pgSQL DDL.

    Used only when the target lacks native MySQL PSM support (e.g. stock
    PostgreSQL) or native MySQL-syntax compilation fails. Returns ``None`` when
    the body contains constructs requiring AI rewrite or manual review (``SONAME``,
    ``PREPARE ... FROM``, handlers/cursors, or multi-resultset procedures).
    """
    cleaned = strip_mysql_definer_and_delimiters(obj.body or "", source_schema=source_schema)
    if not cleaned:
        return None
    if has_vendor_plugin_or_dynamic_sql(cleaned):
        return None
    low = cleaned.lower()
    if any(kw in low for kw in ("declare continue handler", "declare exit handler", "declare cursor", "signal sqlstate", "leave ", "iterate ")):
        return None

    if isinstance(obj, Trigger):
        raw_body = cleaned
        m_trig = re.search(
            r"\bFOR\s+EACH\s+(?:ROW|STATEMENT)\s+(.+)$",
            cleaned,
            re.IGNORECASE | re.DOTALL,
        )
        if m_trig:
            raw_body = m_trig.group(1).strip()
        decl_block, pl_body = _rewrite_psm_body_to_plpgsql(
            raw_body, preserve_case, is_trigger=True, events=obj.events
        )
        tname = obj.name.split(".")[-1]
        tbl = obj.table.split(".")[-1]
        fn_name = "_a2h_trg_{}".format(tname if preserve_case else tname.lower())
        ev_sql = " OR ".join(obj.events or ["INSERT"])
        return (
            "CREATE OR REPLACE FUNCTION {fn}() RETURNS trigger LANGUAGE plpgsql AS $$\n"
            "{decl}BEGIN\n    {body}\nEND;\n$$;\n"
            "CREATE TRIGGER {trg} {timing} {ev} ON {tbl} FOR EACH ROW EXECUTE FUNCTION {fn}();"
        ).format(
            fn=_ident(fn_name, preserve_case),
            decl=decl_block,
            body=pl_body,
            trg=_ident(tname, preserve_case),
            timing=(obj.timing or "BEFORE").upper(),
            ev=ev_sql,
            tbl=_ident(tbl, preserve_case),
        )

    if obj.kind is RoutineKind.PROCEDURE and has_unbound_result_set(cleaned):
        return None

    # Extract header args and body
    m_hdr = re.match(
        r"^\s*CREATE\s+(?:OR\s+REPLACE\s+)?(?:FUNCTION|PROCEDURE)\s+([^\s(]+)\s*\((.*?)\)"
        r"(?:\s+RETURNS\s+([^\s]+(?:\([^)]*\))?))?"
        r".*?\b(BEGIN\b.*|RETURN\b.*)$",
        cleaned,
        re.IGNORECASE | re.DOTALL,
    )
    if not m_hdr:
        return None
    raw_args = _replace_backticks(m_hdr.group(2).strip(), preserve_case)
    raw_ret = m_hdr.group(3)
    raw_body = m_hdr.group(4).strip()
    decl_block, pl_body = _rewrite_psm_body_to_plpgsql(raw_body, preserve_case, is_trigger=False)
    rname = _ident(obj.name.split(".")[-1], preserve_case)

    if obj.kind is RoutineKind.PROCEDURE:
        return (
            "CREATE OR REPLACE PROCEDURE {name}({args}) LANGUAGE plpgsql AS $$\n"
            "{decl}BEGIN\n    {body}\nEND;\n$$;"
        ).format(name=rname, args=raw_args, decl=decl_block, body=pl_body)

    ret_sql = (
        obj.return_type.sql()
        if obj.return_type is not None
        else (_replace_backticks(raw_ret, preserve_case) if raw_ret else "TEXT")
    )
    return (
        "CREATE OR REPLACE FUNCTION {name}({args}) RETURNS {ret} LANGUAGE plpgsql AS $$\n"
        "{decl}BEGIN\n    {body}\nEND;\n$$;"
    ).format(name=rname, args=raw_args, ret=ret_sql, decl=decl_block, body=pl_body)


def mysql_schedule_to_cron(schedule: str) -> Optional[str]:
    """Deterministically translate MySQL ``EVERY <n> <unit>`` event schedules to 5-field cron."""
    s = (schedule or "").strip().upper()
    m = re.match(r"^EVERY\s+(\d+)\s+(SECOND|MINUTE|HOUR|DAY|WEEK|MONTH|YEAR)S?\b", s)
    if not m:
        return None
    val = max(1, int(m.group(1)))
    unit = m.group(2)
    if unit == "MINUTE":
        return "* * * * *" if val == 1 else "*/{} * * * *".format(val)
    if unit == "HOUR":
        return "0 * * * *" if val == 1 else "0 */{} * * *".format(val)
    if unit == "DAY":
        return "0 0 * * *" if val == 1 else "0 0 */{} * *".format(val)
    if unit == "WEEK":
        return "0 0 * * 0"
    if unit == "MONTH":
        return "0 0 1 * *" if val == 1 else "0 0 1 */{} *".format(val)
    if unit == "YEAR":
        return "0 0 1 1 *"
    if unit == "SECOND":
        return "* * * * *  # sub-minute ({}s) clamped to every 1m".format(val)
    return None


def render_events_cron_manifest(events: Sequence[ScheduledEvent], schema_name: str) -> str:
    """Render deterministic cron manifest entries for MySQL ``CREATE EVENT`` objects."""
    if not events:
        return ""
    lines: List[str] = [
        "# Any2HeliosDB Event Schedule Manifest (source schema: {})".format(schema_name),
        "# MySQL CREATE EVENT jobs translated deterministically to external cron entries.",
        "",
    ]
    for ev in events:
        cron = ev.cron_expr or mysql_schedule_to_cron(ev.schedule)
        status = "ENABLED" if ev.enabled else "DISABLED"
        lines.append("# EVENT: {} [{}] schedule={}".format(ev.name, status, ev.schedule))
        sql_one_line = " ".join((ev.body or "").split())
        if cron:
            lines.append('{} psql "$TARGET_DSN" -c {}'.format(
                cron if ev.enabled else "# " + cron,
                "'{}'".format(sql_one_line.replace("'", "'\\''")),
            ))
        else:
            lines.append("# One-time / custom schedule ({}):".format(ev.schedule))
            lines.append("# {}".format(sql_one_line))
        lines.append("")
    return "\n".join(lines).rstrip() + "\n"
