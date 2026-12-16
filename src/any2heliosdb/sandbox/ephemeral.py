"""Ephemeral metadata-only sandbox for verifying LLM-adapted PL/pgSQL DDL."""
from __future__ import annotations

import re
import uuid
from typing import TYPE_CHECKING, List, Optional, Sequence, Tuple

from ..constants import Edition
from ..core.catalog_model import Schema
from ..emit import ddl
from ..target.base import TargetDriver
from ..typemap.registry import TypeRegistry

if TYPE_CHECKING:  # pragma: no cover - typing only
    from ..config.model import ProjectConfig


_RE_CREATE_ROUTINE = re.compile(
    r"^\s*CREATE\s+(?:OR\s+REPLACE\s+)?(FUNCTION|PROCEDURE)\s+"
    r'("[^"]+"|[A-Za-z_][A-Za-z0-9_$.]*)',
    re.IGNORECASE,
)
_RE_CREATE_TRIGGER = re.compile(
    r"^\s*CREATE\s+(?:OR\s+REPLACE\s+)?TRIGGER\s+"
    r'("[^"]+"|[A-Za-z_][A-Za-z0-9_$]*)\b.*?\bON\s+'
    r'("[^"]+"|[A-Za-z_][A-Za-z0-9_$.]*)',
    re.IGNORECASE | re.DOTALL,
)


_RE_DELIM_DIRECTIVE = re.compile(r"^[ \t]*DELIMITER[ \t]+(\S+)[ \t]*(?:\r?\n|$)", re.IGNORECASE)
_RE_COMPOUND_CREATE = re.compile(
    r"^\s*CREATE\s+(?:OR\s+REPLACE\s+)?"
    r"(?:DEFINER\s*=\s*(?:`[^`]+`|'[^']+'|\"[^\"]+\"|[A-Za-z0-9_.$]+)"
    r"(?:\s*@\s*(?:`[^`]+`|'[^']+'|\"[^\"]+\"|[A-Za-z0-9_.%$]+))?\s+)?"
    r"(?:PROCEDURE|FUNCTION|TRIGGER|EVENT)\b",
    re.IGNORECASE,
)


def _next_word_after(sql: str, pos: int) -> str:
    m = re.match(r"\s*([A-Za-z_][A-Za-z0-9_]*)", sql[pos:])
    return m.group(1).upper() if m else ""


def split_sql_statements(sql: str) -> List[str]:
    """Split *sql* on top-level delimiters outside quotes, dollar-quotes, comments,
    and MySQL compound ``CREATE PROCEDURE|FUNCTION|TRIGGER|EVENT ... BEGIN ... END`` blocks.

    Recognizes client-only ``DELIMITER <tok>`` directives (without emitting them),
    backtick-quoted identifiers, and ``#`` single-line comments.
    """
    out: List[str] = []
    buf: List[str] = []
    i = 0
    n = len(sql)
    in_sq = False
    in_dq = False
    in_bq = False
    in_line_comment = False
    block_depth = 0
    dollar_tag: Optional[str] = None
    active_delim = ";"
    compound_create = False
    compound_depth = 0
    last_word = ""

    def _flush() -> None:
        nonlocal compound_create, compound_depth, last_word
        stmt = "".join(buf).strip()
        if stmt:
            out.append(stmt)
        buf.clear()
        compound_create = False
        compound_depth = 0
        last_word = ""

    while i < n:
        ch = sql[i]
        nxt = sql[i + 1] if i + 1 < n else ""

        if in_line_comment:
            buf.append(ch)
            if ch == "\n":
                in_line_comment = False
            i += 1
            continue

        if block_depth > 0:
            buf.append(ch)
            if ch == "/" and nxt == "*":
                buf.append("*")
                block_depth += 1
                i += 2
                continue
            if ch == "*" and nxt == "/":
                buf.append("/")
                block_depth -= 1
                i += 2
                continue
            i += 1
            continue

        if dollar_tag is not None:
            if sql.startswith(dollar_tag, i):
                buf.append(dollar_tag)
                i += len(dollar_tag)
                dollar_tag = None
                continue
            buf.append(ch)
            i += 1
            continue

        if in_sq:
            buf.append(ch)
            if ch == "'":
                if nxt == "'":
                    buf.append("'")
                    i += 2
                    continue
                in_sq = False
            i += 1
            continue

        if in_dq:
            buf.append(ch)
            if ch == '"':
                if nxt == '"':
                    buf.append('"')
                    i += 2
                    continue
                in_dq = False
            i += 1
            continue

        if in_bq:
            buf.append(ch)
            if ch == "`":
                if nxt == "`":
                    buf.append("`")
                    i += 2
                    continue
                in_bq = False
            i += 1
            continue

        # Client-side MySQL DELIMITER directive when starting a fresh statement/line
        if not "".join(buf).strip():
            m_del = _RE_DELIM_DIRECTIVE.match(sql[i:])
            if m_del:
                active_delim = m_del.group(1)
                buf.clear()
                i += m_del.end()
                continue

        if ch == "-" and nxt == "-":
            in_line_comment = True
            buf.append("--")
            i += 2
            continue

        if ch == "#":
            in_line_comment = True
            buf.append("#")
            i += 1
            continue

        if ch == "/" and nxt == "*":
            block_depth = 1
            buf.append("/*")
            i += 2
            continue

        if ch == "'":
            in_sq = True
            buf.append(ch)
            i += 1
            continue

        if ch == '"':
            in_dq = True
            buf.append(ch)
            i += 1
            continue

        if ch == "`":
            in_bq = True
            buf.append(ch)
            i += 1
            continue

        if ch == "$":
            m = re.match(r"^\$(?:[A-Za-z_][A-Za-z0-9_]*)?\$", sql[i:])
            if m:
                dollar_tag = m.group(0)
                buf.append(dollar_tag)
                i += len(dollar_tag)
                continue

        if active_delim != ";" and sql.startswith(active_delim, i):
            _flush()
            i += len(active_delim)
            continue

        if ch.isalpha() or ch == "_":
            m_w = re.match(r"[A-Za-z_][A-Za-z0-9_$]*", sql[i:])
            word = m_w.group(0) if m_w else ch
            up_word = word.upper()
            buf.append(word)
            i += len(word)
            if active_delim == ";":
                if not compound_create and up_word in ("PROCEDURE", "FUNCTION", "TRIGGER", "EVENT"):
                    cur_txt = "".join(buf)
                    if _RE_COMPOUND_CREATE.match(cur_txt):
                        compound_create = True
                if compound_create:
                    if up_word in ("BEGIN", "CASE") and last_word != "END":
                        compound_depth += 1
                    elif up_word == "END":
                        nw = _next_word_after(sql, i)
                        if nw not in ("IF", "LOOP", "WHILE", "REPEAT"):
                            compound_depth = max(0, compound_depth - 1)
            last_word = up_word
            continue

        if active_delim == ";" and ch == ";":
            if not compound_create or compound_depth == 0:
                _flush()
                i += 1
                continue

        if not ch.isspace():
            last_word = ch
        buf.append(ch)
        i += 1

    _flush()
    return out


def _extract_created_objects(stmt: str) -> List[Tuple[str, str, Optional[str]]]:
    """Identify CREATE FUNCTION/PROCEDURE/TRIGGER objects in *stmt* for cleanup."""
    m = _RE_CREATE_ROUTINE.match(stmt)
    if m:
        return [(m.group(1).lower(), m.group(2), None)]
    tm = _RE_CREATE_TRIGGER.match(stmt)
    if tm:
        return [("trigger", tm.group(1), tm.group(2))]
    return []


class EphemeralProceduralSandbox:
    """Isolated verification sandbox for candidate functions, procedures, and triggers.

    On HeliosDB-Nano 5.0+ (``capabilities.database_branches == True``), spins up an
    expiring CoW branch via ``CREATE DATABASE BRANCH ... WITH (expires_in = '30m')``
    and probes whether ``CREATE FUNCTION`` runs directly on the branch
    (``nano_branch`` mode) or requires hybrid schema compilation + branch smoke
    execution (``nano_branch_hybrid`` mode, matching Nano 5.0's branch catalog
    scope). On stock PostgreSQL, isolates verification inside a disposable
    temporary schema ``_a2h_ai_<id>``.
    """

    def __init__(
        self,
        cfg: "ProjectConfig",
        schema: Schema,
        registry: TypeRegistry,
        target: TargetDriver,
    ) -> None:
        self.cfg = cfg
        self.schema = schema
        self.registry = registry
        self.target = target
        self.sandbox_id = "_a2h_ai_{}".format(uuid.uuid4().hex[:8])
        self.mode: str = "schema"
        self._opened = False
        self._hybrid_created: List[Tuple[str, str, Optional[str]]] = []

    def open(self) -> None:
        caps = self.target.capabilities
        if caps.database_branches or caps.edition is Edition.NANO:
            try:
                self.target.execute("DROP DATABASE BRANCH IF EXISTS {}".format(self.sandbox_id))
            except Exception:  # noqa: BLE001
                pass
            branch_created = False
            try:
                self.target.execute(
                    "CREATE DATABASE BRANCH {} FROM main "
                    "WITH (expires_in = '30m', label = 'a2h_ai_sandbox')".format(self.sandbox_id)
                )
                branch_created = True
                self.target.execute("USE BRANCH {}".format(self.sandbox_id))
                probe_fn = "{}_p".format(self.sandbox_id)
                try:
                    self.target.execute(
                        "CREATE OR REPLACE FUNCTION {}() RETURNS integer "
                        "LANGUAGE plpgsql AS $$ BEGIN RETURN 1; END; $$".format(probe_fn)
                    )
                except Exception as exc:  # noqa: BLE001
                    if "not supported on a branch" in str(exc).lower():
                        self.target.execute("USE BRANCH main")
                        self.target.execute("CREATE SCHEMA IF NOT EXISTS {}".format(self.sandbox_id))
                        self.target.execute("SET search_path TO {}, public".format(self.sandbox_id))
                        self.mode = "nano_branch_hybrid"
                        self._opened = True
                        self._seed_metadata(skip_existing=True)
                        return
                    raise
                else:
                    try:
                        self.target.execute("DROP FUNCTION IF EXISTS {}".format(probe_fn))
                    except Exception:  # noqa: BLE001
                        pass
                    self.mode = "nano_branch"
                    self._opened = True
                    self._seed_metadata()
                    return
            except Exception:  # noqa: BLE001 - fall back to schema isolation if unavailable
                if branch_created:
                    for stmt in (
                        "USE BRANCH main",
                        "DROP DATABASE BRANCH IF EXISTS {}".format(self.sandbox_id),
                    ):
                        try:
                            self.target.execute(stmt)
                        except Exception:  # noqa: BLE001
                            pass

        self.mode = "schema"
        self.target.execute("CREATE SCHEMA IF NOT EXISTS {}".format(self.sandbox_id))
        self.target.execute("SET search_path TO {}, public".format(self.sandbox_id))
        self._opened = True
        self._seed_metadata()

    def _relation_exists(self, ident_name: str) -> bool:
        try:
            self.target.query("SELECT 1 FROM {} LIMIT 0".format(ident_name))
            return True
        except Exception:  # noqa: BLE001
            return False

    def _seed_metadata(self, skip_existing: bool = False) -> None:
        pc = bool(self.cfg.options.preserve_case)
        for seq in self.schema.sequences:
            stmt = ddl.render_sequence(seq, pc)
            if stmt:
                try:
                    self.target.execute(stmt)
                except Exception:  # noqa: BLE001 - already present on branch/main
                    pass
        missing_table_ddls: List[str] = []
        for tbl in self.schema.tables:
            tname = ddl.ident(tbl.name, pc)
            if skip_existing and self.mode == "nano_branch_hybrid" and self._relation_exists(tname):
                continue
            stmt = ddl.render_create_table(tbl, self.registry, pc)
            if self.mode == "nano_branch_hybrid":
                missing_table_ddls.append(stmt)
            try:
                self.target.execute(stmt)
            except Exception:  # noqa: BLE001 - already present on branch/main
                pass
        if missing_table_ddls and self.mode == "nano_branch_hybrid":
            # Ensure standalone verification (where tables weren't migrated to main yet)
            # also sees those sandbox tables during CoW branch smoke queries.
            try:
                self.target.execute("USE BRANCH {}".format(self.sandbox_id))
                for stmt in missing_table_ddls:
                    try:
                        self.target.execute(stmt)
                    except Exception:  # noqa: BLE001
                        pass
            finally:
                try:
                    self.target.execute("USE BRANCH main")
                except Exception:  # noqa: BLE001
                    pass

    def _drop_created(self, objects: Sequence[Tuple[str, str, Optional[str]]]) -> None:
        for kind, name, tbl in reversed(objects):
            if kind == "trigger" and tbl:
                stmt = "DROP TRIGGER IF EXISTS {} ON {}".format(name, tbl)
            elif kind == "procedure":
                stmt = "DROP PROCEDURE IF EXISTS {}".format(name)
            else:
                stmt = "DROP FUNCTION IF EXISTS {}".format(name)
            try:
                self.target.execute(stmt)
            except Exception:  # noqa: BLE001
                pass

    def verify_sql(
        self,
        candidate_sql: str,
        smoke_sql: Optional[str] = None,
    ) -> Tuple[bool, Optional[str]]:
        """Execute *candidate_sql* and optional CoW/rollback-scoped *smoke_sql*."""
        stmts = split_sql_statements(candidate_sql)
        if not stmts:
            return False, "empty SQL statement"

        created_this_call: List[Tuple[str, str, Optional[str]]] = []
        try:
            for stmt in stmts:
                self.target.execute(stmt)
                if self.mode == "nano_branch_hybrid":
                    objs = _extract_created_objects(stmt)
                    for obj in objs:
                        if obj not in created_this_call:
                            created_this_call.append(obj)
                        if obj not in self._hybrid_created:
                            self._hybrid_created.append(obj)
        except Exception as exc:  # noqa: BLE001
            if self.mode == "nano_branch_hybrid" and created_this_call:
                self._drop_created(created_this_call)
            return False, str(exc)

        if smoke_sql:
            switched_branch = False
            is_call = smoke_sql.strip().upper().startswith("CALL ")
            try:
                if self.mode == "nano_branch_hybrid":
                    self.target.execute("USE BRANCH {}".format(self.sandbox_id))
                    switched_branch = True
                if self.target.capabilities.multi_statement_txn:
                    self.target.begin()
                    try:
                        if is_call:
                            self.target.execute(smoke_sql)
                        else:
                            self.target.query(smoke_sql)
                    except Exception as exc:  # noqa: BLE001
                        self.target.rollback()
                        raise exc
                    self.target.rollback()
                else:
                    if is_call:
                        self.target.execute(smoke_sql)
                    else:
                        self.target.query(smoke_sql)
            except Exception as exc:  # noqa: BLE001
                if switched_branch:
                    try:
                        self.target.execute("USE BRANCH main")
                    except Exception:  # noqa: BLE001
                        pass
                if self.mode == "nano_branch_hybrid" and created_this_call:
                    self._drop_created(created_this_call)
                return False, str(exc)
            finally:
                if switched_branch:
                    try:
                        self.target.execute("USE BRANCH main")
                    except Exception:  # noqa: BLE001
                        pass

        return True, None

    def close(self) -> None:
        if not self._opened:
            return
        self._opened = False
        if self.mode == "nano_branch":
            for stmt in (
                "USE BRANCH main",
                "DROP DATABASE BRANCH IF EXISTS {}".format(self.sandbox_id),
            ):
                try:
                    self.target.execute(stmt)
                except Exception:  # noqa: BLE001
                    pass
        elif self.mode == "nano_branch_hybrid":
            try:
                self.target.execute("USE BRANCH main")
            except Exception:  # noqa: BLE001
                pass
            if self._hybrid_created:
                self._drop_created(self._hybrid_created)
                self._hybrid_created.clear()
            for stmt in (
                "SET search_path TO public",
                "DROP SCHEMA IF EXISTS {} CASCADE".format(self.sandbox_id),
                "DROP DATABASE BRANCH IF EXISTS {}".format(self.sandbox_id),
            ):
                try:
                    self.target.execute(stmt)
                except Exception:  # noqa: BLE001
                    pass
        else:
            for stmt in (
                "SET search_path TO public",
                "DROP SCHEMA IF EXISTS {} CASCADE".format(self.sandbox_id),
            ):
                try:
                    self.target.execute(stmt)
                except Exception:  # noqa: BLE001
                    pass

    def __enter__(self) -> "EphemeralProceduralSandbox":
        self.open()
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()
