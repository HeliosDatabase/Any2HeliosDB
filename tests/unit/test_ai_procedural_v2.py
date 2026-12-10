"""Hermetic unit tests for Phase 4 v2.0 AI procedural branch rewrite & deps."""
from __future__ import annotations

import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import List

from any2heliosdb.assess.estimation import estimate_schema_refactoring
from any2heliosdb.config.model import LlmConfig, ProjectConfig, SourceConfig
from any2heliosdb.constants import Edition, SourceDialect
from any2heliosdb.core.catalog_model import (
    Column,
    DataType,
    Parameter,
    ParameterMode,
    Routine,
    RoutineKind,
    Schema,
    Table,
    Trigger,
)
from any2heliosdb.llm.backend import (
    CallableLLMBackend,
    OllamaBackend,
    OpenAIBackend,
    extract_sql_block,
)
from any2heliosdb.plsql.adapt import adapt_procedural_schema
from any2heliosdb.plsql.deps import order_procedural_objects
from any2heliosdb.sandbox.ephemeral import EphemeralProceduralSandbox, split_sql_statements
from any2heliosdb.target.base import CapabilityMatrix, TargetDriver, TargetDsn
from any2heliosdb.typemap.registry import TypeRegistry


def test_order_procedural_objects_callee_before_caller():
    r_caller = Routine(
        name="PKG.COMPUTE_TAX",
        kind=RoutineKind.FUNCTION,
        body="BEGIN RETURN get_rate(1) * 100; END;",
    )
    r_callee = Routine(
        name="PKG.GET_RATE",
        kind=RoutineKind.FUNCTION,
        body="BEGIN RETURN 0.1; END;",
    )
    r_cyc_a = Routine(name="cyc_a", kind=RoutineKind.PROCEDURE, body="BEGIN cyc_b(); END;")
    r_cyc_b = Routine(name="cyc_b", kind=RoutineKind.PROCEDURE, body="BEGIN cyc_a(); END;")
    trig = Trigger(name="trg_audit", table="orders", timing="AFTER", events=["INSERT"], body="BEGIN NULL; END;")

    ordered_r, ordered_t = order_procedural_objects(
        [r_caller, r_callee, r_cyc_a, r_cyc_b],
        [trig],
    )
    names = [r.name for r in ordered_r]
    assert names.index("PKG.GET_RATE") < names.index("PKG.COMPUTE_TAX")
    assert set(names) == {"PKG.COMPUTE_TAX", "PKG.GET_RATE", "cyc_a", "cyc_b"}
    assert ordered_t == [trig]


def test_extract_sql_block_and_http_backends():
    wrapped = "Here you go:\n```sql\nCREATE FUNCTION f() RETURNS int AS $$ SELECT 1; $$ LANGUAGE sql;\n```"
    assert extract_sql_block(wrapped).startswith("CREATE FUNCTION f()")
    assert extract_sql_block("SELECT 1;") == "SELECT 1;"

    class _LLMHandler(BaseHTTPRequestHandler):
        def log_message(self, fmt, *a):
            return

        def do_POST(self):
            ln = int(self.headers.get("Content-Length", "0") or 0)
            _ = json.loads(self.rfile.read(ln).decode("utf-8"))
            if self.path == "/api/chat":
                out = {"message": {"content": "```sql\nSELECT 42;\n```"}}
            elif self.path == "/v1/chat/completions":
                out = {"choices": [{"message": {"content": "SELECT 99;"}}]}
            else:
                self.send_response(404)
                self.end_headers()
                return
            raw = json.dumps(out).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

    srv = ThreadingHTTPServer(("127.0.0.1", 0), _LLMHandler)
    th = threading.Thread(target=srv.serve_forever, daemon=True)
    th.start()
    try:
        base = "http://127.0.0.1:{}".format(srv.server_port)
        assert OllamaBackend(base_url=base).complete("sys", "usr") == "```sql\nSELECT 42;\n```"
        assert OpenAIBackend(base_url=base, api_key="k").complete("sys", "usr") == "SELECT 99;"
    finally:
        srv.shutdown()
        srv.server_close()


class _FakeSandboxTarget(TargetDriver):
    dialect = "postgres"

    def __init__(self, *, edition: Edition, branches: bool, fail_pattern: str = "BAD_SYNTAX") -> None:
        super().__init__(TargetDsn())
        self.capabilities = CapabilityMatrix(
            edition=edition,
            database_branches=branches,
            multi_statement_txn=True,
        )
        self.fail_pattern = fail_pattern
        self.executed: List[str] = []
        self.queried: List[str] = []
        self.active_branch = "main"

    def connect(self): pass
    def close(self): pass
    def server_banner(self): return "HeliosDB Nano 5.0.1"
    def probe_capabilities(self): return self.capabilities
    def describe_columns(self, target_table): return []
    def begin(self): pass
    def commit(self): pass
    def rollback(self): pass
    def copy_rows(self, t, c, r): return 0
    def insert_rows(self, t, c, r, on_conflict_do_nothing=False): return 0
    def load_range(self, t, c, r, where=None, use_copy=True): return 0
    def upsert(self, t, k, c, r): return 0
    def update_columns(self, t, k, s, r): return 0
    def delete_keys(self, t, k, ks): return 0
    def truncate(self, t): pass

    def execute(self, sql: str, params=None) -> None:
        self.executed.append(sql)
        if sql.startswith("USE BRANCH "):
            self.active_branch = sql.split()[-1]
            return
        if self.fail_pattern and self.fail_pattern in sql:
            raise RuntimeError("syntax error near RETURN_BAD")

    def query(self, sql: str, params=None):
        self.queried.append(sql)
        return [(1,)]


def test_adapt_procedural_schema_nano_branch_retry_and_fallback_estimation():
    schema = Schema(
        name="hr",
        tables=[Table(name="emp", columns=[Column("id", DataType.of(DataType.varchar(10).kind))])],
        routines=[
            Routine(
                name="calc_bonus",
                kind=RoutineKind.FUNCTION,
                parameters=[Parameter("p_id", DataType.of(DataType.varchar(10).kind), ParameterMode.IN)],
                body="BEGIN DBMS_OUTPUT.PUT_LINE('x'); RETURN 10; END;",
            )
        ],
    )
    cfg = ProjectConfig(
        source=SourceConfig(dialect=SourceDialect.ORACLE),
        llm=LlmConfig(max_attempts=3),
    )
    reg = TypeRegistry(SourceDialect.ORACLE)

    # 1. Attempt 1 fails with compiler error; error is fed into Attempt 2 which succeeds on Nano branch.
    seen_prompts: List[str] = []

    def _retry_llm(_sys: str, user: str) -> str:
        seen_prompts.append(user)
        if len(seen_prompts) == 1:
            return "```sql\nCREATE OR REPLACE FUNCTION calc_bonus() RETURNS int AS $$ BAD_SYNTAX $$ LANGUAGE plpgsql;\n```"
        return "```sql\nCREATE OR REPLACE FUNCTION calc_bonus(p_id text) RETURNS int AS $$ BEGIN RETURN 10; END; $$ LANGUAGE plpgsql;\n```"

    tgt = _FakeSandboxTarget(edition=Edition.NANO, branches=True)
    rep = adapt_procedural_schema(cfg, schema, reg, tgt, llm=CallableLLMBackend(_retry_llm))
    assert rep.sandbox_mode == "nano_branch"
    assert rep.routines_verified == 1
    assert rep.routines_deferred == 0
    assert len(seen_prompts) == 2
    assert "syntax error near RETURN_BAD" in seen_prompts[1]
    assert any(s.startswith("CREATE DATABASE BRANCH _a2h_ai_") for s in tgt.executed)
    assert any(s == "USE BRANCH main" for s in tgt.executed)
    assert any(s.startswith("DROP DATABASE BRANCH IF EXISTS _a2h_ai_") for s in tgt.executed)
    assert tgt.active_branch == "main"
    assert tgt.queried == ["SELECT calc_bonus(NULL)"]

    # 2. Exhausted retries emit Refactoring Estimation Review without raising.
    cfg_fail = ProjectConfig(source=SourceConfig(dialect=SourceDialect.ORACLE), llm=LlmConfig(max_attempts=2))
    tgt_pg = _FakeSandboxTarget(edition=Edition.POSTGRES, branches=False)
    rep_fail = adapt_procedural_schema(
        cfg_fail,
        schema,
        reg,
        tgt_pg,
        llm=CallableLLMBackend(lambda _s, _u: "BAD_SYNTAX"),
    )
    assert rep_fail.sandbox_mode == "schema"
    assert rep_fail.routines_deferred == 1
    assert "calc_bonus" in rep_fail.estimation_markdown
    assert "manual_refactor" in rep_fail.estimation_markdown
    assert "calc_bonus" in estimate_schema_refactoring(schema)


def test_split_sql_statements_dollar_quotes_and_comments():
    sql = """
    -- semi; in line comment
    CREATE OR REPLACE FUNCTION f1() RETURNS int AS $$
    BEGIN
        /* multi; line */
        RETURN 1;
    END;
    $$ LANGUAGE plpgsql;
    CREATE OR REPLACE FUNCTION f2() RETURNS text AS $body$
    BEGIN
        RETURN 'a;b';
    END;
    $body$ LANGUAGE plpgsql;
    """
    stmts = split_sql_statements(sql)
    assert len(stmts) == 2
    assert "CREATE OR REPLACE FUNCTION f1()" in stmts[0]
    assert "CREATE OR REPLACE FUNCTION f2()" in stmts[1]


class _FakeNanoHybridTarget(_FakeSandboxTarget):
    """Simulates Nano 5.0 where CREATE FUNCTION fails on a branch (0A000) but succeeds on main."""

    def execute(self, sql: str, params=None) -> None:
        self.executed.append(sql)
        if sql.startswith("USE BRANCH "):
            self.active_branch = sql.split()[-1]
            return
        up = sql.strip().upper()
        if self.active_branch != "main" and up.startswith(("CREATE FUNCTION", "CREATE OR REPLACE FUNCTION")):
            raise RuntimeError("SQLSTATE 0A000: CREATE FUNCTION is not supported on a branch")
        if self.fail_pattern and self.fail_pattern in sql:
            raise RuntimeError("syntax error near BAD_SYNTAX")


def test_adapt_procedural_schema_nano_branch_hybrid_fallback_and_cleanup():
    schema = Schema(
        name="hr",
        tables=[Table(name="emp", columns=[Column("id", DataType.of(DataType.varchar(10).kind))])],
        routines=[
            Routine(
                name="calc_ok",
                kind=RoutineKind.FUNCTION,
                parameters=[Parameter("p_id", DataType.of(DataType.varchar(10).kind), ParameterMode.IN)],
                body="BEGIN RETURN 1; END;",
            ),
            Routine(
                name="calc_bad",
                kind=RoutineKind.FUNCTION,
                parameters=[Parameter("p_id", DataType.of(DataType.varchar(10).kind), ParameterMode.IN)],
                body="BEGIN BAD_SYNTAX; END;",
            ),
        ],
    )
    cfg = ProjectConfig(
        source=SourceConfig(dialect=SourceDialect.ORACLE),
        llm=LlmConfig(max_attempts=1),
    )
    reg = TypeRegistry(SourceDialect.ORACLE)
    tgt = _FakeNanoHybridTarget(edition=Edition.NANO, branches=True)

    def _llm(_sys: str, user: str) -> str:
        if "Object name: calc_ok" in user:
            return "```sql\nCREATE OR REPLACE FUNCTION calc_ok(p_id text) RETURNS int LANGUAGE plpgsql AS $$ BEGIN RETURN 1; END; $$;\n```"
        return "```sql\nCREATE OR REPLACE FUNCTION calc_bad(p_id text) RETURNS int LANGUAGE plpgsql AS $$ BAD_SYNTAX; $$;\n```"

    assert EphemeralProceduralSandbox is not None
    rep = adapt_procedural_schema(cfg, schema, reg, tgt, llm=CallableLLMBackend(_llm))
    assert rep.sandbox_mode == "nano_branch_hybrid"
    assert rep.routines_verified == 1
    assert rep.routines_deferred == 1
    assert tgt.active_branch == "main"
    assert any(s.startswith("CREATE SCHEMA IF NOT EXISTS _a2h_ai_") for s in tgt.executed)
    assert any(s.startswith("DROP FUNCTION IF EXISTS calc_ok") for s in tgt.executed)
    assert any(s.startswith("DROP SCHEMA IF EXISTS _a2h_ai_") for s in tgt.executed)
    assert any(s.startswith("DROP DATABASE BRANCH IF EXISTS _a2h_ai_") for s in tgt.executed)
    # Verified routine redeployed onto main after sandbox closed
    assert tgt.executed[-1].startswith("CREATE OR REPLACE FUNCTION calc_ok")
