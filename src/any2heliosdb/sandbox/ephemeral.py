"""Ephemeral metadata-only sandbox for verifying LLM-adapted PL/pgSQL DDL."""
from __future__ import annotations

import uuid
from typing import TYPE_CHECKING, Optional, Tuple

from ..constants import Edition
from ..core.catalog_model import Schema
from ..emit import ddl
from ..target.base import TargetDriver
from ..typemap.registry import TypeRegistry

if TYPE_CHECKING:  # pragma: no cover - typing only
    from ..config.model import ProjectConfig


class EphemeralProceduralSandbox:
    """Isolated verification sandbox for candidate functions, procedures, and triggers.

    On HeliosDB-Nano 5.0+ (``capabilities.database_branches == True``), spins up an
    expiring CoW branch via ``CREATE DATABASE BRANCH ... WITH (expires_in = '30m')``
    and binds the session with ``USE BRANCH``. On stock PostgreSQL, isolates
    verification inside a disposable temporary schema ``_a2h_ai_<id>``.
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

    def open(self) -> None:
        caps = self.target.capabilities
        if caps.database_branches or caps.edition is Edition.NANO:
            try:
                self.target.execute("DROP DATABASE BRANCH IF EXISTS {}".format(self.sandbox_id))
            except Exception:  # noqa: BLE001
                pass
            try:
                self.target.execute(
                    "CREATE DATABASE BRANCH {} FROM main "
                    "WITH (expires_in = '30m', label = 'a2h_ai_sandbox')".format(self.sandbox_id)
                )
                self.target.execute("USE BRANCH {}".format(self.sandbox_id))
                self.mode = "nano_branch"
                self._opened = True
                self._seed_metadata()
                return
            except Exception:  # noqa: BLE001 - fall back to schema isolation if unavailable
                pass

        self.mode = "schema"
        self.target.execute("CREATE SCHEMA IF NOT EXISTS {}".format(self.sandbox_id))
        self.target.execute("SET search_path TO {}, public".format(self.sandbox_id))
        self._opened = True
        self._seed_metadata()

    def _seed_metadata(self) -> None:
        pc = bool(self.cfg.options.preserve_case)
        for seq in self.schema.sequences:
            stmt = ddl.render_sequence(seq, pc)
            if stmt:
                try:
                    self.target.execute(stmt)
                except Exception:  # noqa: BLE001 - already present on branch
                    pass
        for tbl in self.schema.tables:
            stmt = ddl.render_create_table(tbl, self.registry, pc)
            try:
                self.target.execute(stmt)
            except Exception:  # noqa: BLE001 - already present on branch
                pass

    def verify_sql(
        self,
        candidate_sql: str,
        smoke_sql: Optional[str] = None,
    ) -> Tuple[bool, Optional[str]]:
        """Execute *candidate_sql* and optional rollback-scoped *smoke_sql*."""
        try:
            self.target.execute(candidate_sql)
        except Exception as exc:  # noqa: BLE001
            return False, str(exc)

        if smoke_sql:
            if self.target.capabilities.multi_statement_txn:
                self.target.begin()
                try:
                    self.target.query(smoke_sql)
                except Exception as exc:  # noqa: BLE001
                    self.target.rollback()
                    return False, str(exc)
                self.target.rollback()
            else:
                try:
                    self.target.query(smoke_sql)
                except Exception as exc:  # noqa: BLE001
                    return False, str(exc)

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
