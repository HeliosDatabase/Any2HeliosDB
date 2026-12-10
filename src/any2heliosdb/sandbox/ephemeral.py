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


def split_sql_statements(sql: str) -> List[str]:
    """Split *sql* on top-level semicolons outside quotes, dollar-quotes, and comments."""
    out: List[str] = []
    buf: List[str] = []
    i = 0
    n = len(sql)
    in_sq = False
    in_dq = False
    in_line_comment = False
    block_depth = 0
    dollar_tag: Optional[str] = None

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

        if ch == "-" and nxt == "-":
            in_line_comment = True
            buf.append("--")
            i += 2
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

        if ch == "$":
            m = re.match(r"^\$(?:[A-Za-z_][A-Za-z0-9_]*)?\$", sql[i:])
            if m:
                dollar_tag = m.group(0)
                buf.append(dollar_tag)
                i += len(dollar_tag)
                continue

        if ch == ";":
            stmt = "".join(buf).strip()
            if stmt:
                out.append(stmt)
            buf.clear()
            i += 1
            continue

        buf.append(ch)
        i += 1

    tail = "".join(buf).strip()
    if tail:
        out.append(tail)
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
            try:
                if self.mode == "nano_branch_hybrid":
                    self.target.execute("USE BRANCH {}".format(self.sandbox_id))
                    switched_branch = True
                if self.target.capabilities.multi_statement_txn:
                    self.target.begin()
                    try:
                        self.target.query(smoke_sql)
                    except Exception as exc:  # noqa: BLE001
                        self.target.rollback()
                        raise exc
                    self.target.rollback()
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
