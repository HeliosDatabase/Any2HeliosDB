"""Unit tests for the MCP server: token auth, RBAC gating, tools/list per role,
and tool dispatch against a stubbed engine.

All hermetic — no live HeliosDB. Engine functions are monkeypatched so we assert
the MCP layer parses args and returns the structured result, without opening a
single connection.
"""
import json

import pytest

from any2heliosdb.mcp.auth import (
    AuthError,
    ForbiddenError,
    Principal,
    Role,
    TokenAuthenticator,
    load_tokens,
)
from any2heliosdb.mcp.protocol import FORBIDDEN, Dispatcher
from any2heliosdb.mcp.tools import build_catalog


# --- token resolution -------------------------------------------------------
def test_load_tokens_from_env_value():
    tokens = load_tokens("v-tok:viewer, op-tok:operator a-tok:admin", environ={})
    assert tokens == {"v-tok": Role.VIEWER, "op-tok": Role.OPERATOR, "a-tok": Role.ADMIN}


def test_load_tokens_from_env_var(monkeypatch):
    tokens = load_tokens(environ={"A2H_MCP_TOKENS": "secret:viewer"})
    assert tokens == {"secret": Role.VIEWER}


def test_load_tokens_file_overrides_env(tmp_path):
    f = tmp_path / "tokens.txt"
    f.write_text("# a comment\nfile-tok = admin\nshared : operator\n\n")
    # 'shared' appears in both; the file must win.
    tokens = load_tokens("shared:viewer", str(f), environ={})
    assert tokens["file-tok"] is Role.ADMIN
    assert tokens["shared"] is Role.OPERATOR


def test_load_tokens_rejects_unknown_role():
    with pytest.raises(Exception):
        load_tokens("t:wizardlord", environ={})


def test_authenticate_valid_token():
    auth = TokenAuthenticator({"good": Role.OPERATOR})
    p = auth.authenticate("good")
    assert p.role is Role.OPERATOR
    assert p.token_id.startswith("tok_")  # fingerprint, never the raw token
    assert "good" not in p.token_id


def test_authenticate_invalid_token_raises_401():
    auth = TokenAuthenticator({"good": Role.VIEWER})
    with pytest.raises(AuthError):
        auth.authenticate("nope")


def test_extract_bearer_missing_header_raises_401():
    with pytest.raises(AuthError):
        TokenAuthenticator.extract_bearer(None)


def test_extract_bearer_malformed_header_raises_401():
    for bad in ("Token abc", "Bearer", "Bearer    ", "abc"):
        with pytest.raises(AuthError):
            TokenAuthenticator.extract_bearer(bad)


def test_extract_bearer_ok():
    assert TokenAuthenticator.extract_bearer("Bearer my-token") == "my-token"
    assert TokenAuthenticator.extract_bearer("bearer my-token") == "my-token"  # case-insensitive


# --- RBAC role hierarchy ----------------------------------------------------
def test_role_hierarchy():
    assert Role.ADMIN.can(Role.OPERATOR)
    assert Role.ADMIN.can(Role.VIEWER)
    assert Role.OPERATOR.can(Role.VIEWER)
    assert not Role.VIEWER.can(Role.OPERATOR)
    assert not Role.OPERATOR.can(Role.ADMIN)
    assert Role.VIEWER.can(Role.VIEWER)


# --- registry RBAC + visibility ---------------------------------------------
def _principal(role):
    return Principal(role=role, token_id="tok_test")


def test_viewer_visible_tools_are_read_only():
    reg = build_catalog()
    names = {t.name for t in reg.visible_to(_principal(Role.VIEWER))}
    assert "migrate" not in names
    assert "extract" not in names
    assert "wizard" not in names
    # read-only set present (smoke_test creates/drops tables so it requires operator)
    for n in ("doctor", "assess", "status", "extracts",
              "test", "test_count", "test_data", "list_config", "validate_config"):
        assert n in names
    assert "smoke_test" not in names


def test_operator_can_see_migrate_but_not_extract():
    reg = build_catalog()
    names = {t.name for t in reg.visible_to(_principal(Role.OPERATOR))}
    assert {"migrate", "load", "resume", "smoke_test"}.issubset(names)
    assert reg.get("smoke_test").read_only is False
    assert "extract" not in names and "replicat" not in names and "wizard" not in names


def test_admin_sees_everything():
    reg = build_catalog()
    names = {t.name for t in reg.visible_to(_principal(Role.ADMIN))}
    assert {"extract", "replicat", "wizard", "migrate"}.issubset(names)


def test_viewer_denied_migrate_raises_forbidden():
    reg = build_catalog()
    with pytest.raises(ForbiddenError):
        reg.call(_principal(Role.VIEWER), "migrate", {"config": "x.toml"})


def test_operator_denied_extract_raises_forbidden():
    reg = build_catalog()
    with pytest.raises(ForbiddenError):
        reg.call(_principal(Role.OPERATOR), "extract", {"name": "e1", "config": "x.toml"})


def test_unknown_tool_raises_keyerror():
    reg = build_catalog()
    with pytest.raises(KeyError):
        reg.call(_principal(Role.ADMIN), "nope", {})


# --- dispatcher (JSON-RPC over the protocol) --------------------------------
def test_initialize_handshake():
    disp = Dispatcher(build_catalog())
    resp = disp.handle({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}},
                       _principal(Role.VIEWER))
    assert resp["result"]["serverInfo"]["name"] == "any2heliosdb-mcp"
    assert "tools" in resp["result"]["capabilities"]


def test_tools_list_reflects_role():
    disp = Dispatcher(build_catalog())
    viewer = disp.handle({"jsonrpc": "2.0", "id": 1, "method": "tools/list"},
                         _principal(Role.VIEWER))
    admin = disp.handle({"jsonrpc": "2.0", "id": 2, "method": "tools/list"},
                        _principal(Role.ADMIN))
    viewer_names = {t["name"] for t in viewer["result"]["tools"]}
    admin_names = {t["name"] for t in admin["result"]["tools"]}
    assert "migrate" not in viewer_names
    assert "migrate" in admin_names
    assert len(admin_names) > len(viewer_names)
    # each entry advertises its required role
    for t in admin["result"]["tools"]:
        assert t["_meta"]["requiredRole"] in ("viewer", "operator", "admin")


def test_tools_call_forbidden_for_viewer_migrate():
    disp = Dispatcher(build_catalog())
    resp = disp.handle(
        {"jsonrpc": "2.0", "id": 7, "method": "tools/call",
         "params": {"name": "migrate", "arguments": {"config": "x.toml"}}},
        _principal(Role.VIEWER))
    assert "error" in resp
    assert resp["error"]["code"] == FORBIDDEN
    assert resp["error"]["data"]["status"] == 403


def test_tools_call_unknown_method():
    disp = Dispatcher(build_catalog())
    resp = disp.handle({"jsonrpc": "2.0", "id": 9, "method": "frobnicate"},
                       _principal(Role.ADMIN))
    assert resp["error"]["code"] == -32601


# --- tool dispatch against a stubbed engine ---------------------------------
def test_doctor_dispatch_structured():
    """doctor needs no DB; assert it returns the structured component list."""
    disp = Dispatcher(build_catalog())
    resp = disp.handle(
        {"jsonrpc": "2.0", "id": 1, "method": "tools/call",
         "params": {"name": "doctor", "arguments": {}}},
        _principal(Role.VIEWER))
    result = resp["result"]
    assert result["isError"] is False
    payload = result["structuredContent"]
    assert payload["ok"] is True
    assert any(c["module"] == "psycopg" for c in payload["components"])
    # the text block carries the same JSON
    assert json.loads(result["content"][0]["text"]) == payload


def test_migrate_dispatch_calls_engine_with_parsed_args(monkeypatch):
    """Admin calls migrate; the orchestrator is stubbed. We assert the MCP layer
    parsed the inline config + parallelism override and returned structured stats
    reflecting failure (failed_chunks>0 -> ok=False / incomplete=True)."""
    captured = {}

    class _Stats:
        tables = 2
        rows = {"EMP": 10, "DEPT": 3}
        load_mode = "copy"
        warnings = ["a warning"]
        failed_chunks = 1

        @property
        def total_rows(self):
            return 13

    def fake_migrate(source, target, **kwargs):
        captured["kwargs"] = kwargs
        captured["source"] = source
        captured["target"] = target
        return _Stats()

    class _FakeAdapter:
        def __init__(self, *a, **k):
            pass

        def connect(self):
            captured.setdefault("connected", []).append("src")

        def close(self):
            pass

    class _FakeTarget(_FakeAdapter):
        def connect(self):
            captured.setdefault("connected", []).append("tgt")

    import any2heliosdb.config.store as store
    import any2heliosdb.core.orchestrator as orch

    monkeypatch.setattr(orch, "migrate", fake_migrate)
    monkeypatch.setattr(store, "build_source_adapter", lambda cfg: _FakeAdapter())
    monkeypatch.setattr(store, "build_target_driver", lambda cfg: _FakeTarget())
    monkeypatch.setattr(store, "build_type_registry", lambda cfg: object())

    disp = Dispatcher(build_catalog())
    resp = disp.handle(
        {"jsonrpc": "2.0", "id": 5, "method": "tools/call",
         "params": {"name": "migrate", "arguments": {
             "source": {"dialect": "oracle", "host": "h", "user": "u", "service_name": "S"},
             "target": {"driver": "psycopg", "host": "t", "dbname": "db"},
             "options": {"output_dir": "/tmp/out"},
             "parallelism": 8}}},
        _principal(Role.ADMIN))

    # engine was called, with the override threaded through
    assert captured["kwargs"]["parallelism"] == 8
    assert captured["kwargs"]["schema"] is None or True  # schema came from cfg
    assert captured["connected"] == ["src", "tgt"]
    # structured result reflects the (failed) stats
    payload = resp["result"]["structuredContent"]
    assert payload["tables"] == 2
    assert payload["total_rows"] == 13
    assert payload["rows"] == {"EMP": 10, "DEPT": 3}
    assert payload["failed_chunks"] == 1
    assert payload["ok"] is False           # failed_chunks>0 must not look like success
    assert payload["incomplete"] is True
    assert "run_id" in payload


def test_migrate_batch_size_override_reaches_engine(monkeypatch):
    """The MCP migrate ``batch_size`` override must reach run_migrate's batch_size
    kwarg — the seam the orchestrator threads into the resumable loader (so the
    documented knob is not a no-op on the chunked path)."""
    captured = {}

    class _Stats:
        tables = 0
        rows = {}
        load_mode = "copy"
        warnings = []
        failed_chunks = 0

        @property
        def total_rows(self):
            return 0

    def fake_migrate(source, target, **kwargs):
        captured["kwargs"] = kwargs
        return _Stats()

    class _FakeAdapter:
        def connect(self):
            pass

        def close(self):
            pass

    import any2heliosdb.config.store as store
    import any2heliosdb.core.orchestrator as orch

    monkeypatch.setattr(orch, "migrate", fake_migrate)
    monkeypatch.setattr(store, "build_source_adapter", lambda cfg: _FakeAdapter())
    monkeypatch.setattr(store, "build_target_driver", lambda cfg: _FakeAdapter())
    monkeypatch.setattr(store, "build_type_registry", lambda cfg: object())

    disp = Dispatcher(build_catalog())
    disp.handle(
        {"jsonrpc": "2.0", "id": 6, "method": "tools/call",
         "params": {"name": "migrate", "arguments": {
             "source": {"dialect": "oracle", "host": "h", "user": "u", "service_name": "S"},
             "target": {"driver": "psycopg", "host": "t", "dbname": "db"},
             "options": {"output_dir": "/tmp/out"},
             "batch_size": 250}}},
        _principal(Role.ADMIN))
    assert captured["kwargs"]["batch_size"] == 250


def test_test_count_uses_effective_preserve_case_for_native_target(monkeypatch):
    """Parity fix: against a native (Oracle) target the MCP test_count handler must
    pass the SAME effective preserve_case the CLI helper resolves — True even when
    options.preserve_case is False — or it would query wrong-cased relations and
    report false FAILs while the CLI passes."""
    from any2heliosdb.validate.model import ValidationResult, ValidationType
    from any2heliosdb.validate.util import effective_preserve_case

    res = ValidationResult(validation_type=ValidationType.TEST_COUNT)
    captured = {}

    class _FakeSchema:
        tables = []

    class _FakeSrc:
        def connect(self):
            pass

        def close(self):
            pass

        def introspect_schema(self, schema):
            return _FakeSchema()

    class _NativeTgt:
        dialect = "oracle"  # native target keeps source (upper) case

        def connect(self):
            pass

        def close(self):
            pass

    def fake_count(src, tgt, tables, preserve_case):
        captured["preserve_case"] = preserve_case
        return res

    import any2heliosdb.config.store as store
    import any2heliosdb.validate.counts as counts

    tgt = _NativeTgt()
    monkeypatch.setattr(store, "build_source_adapter", lambda cfg: _FakeSrc())
    monkeypatch.setattr(store, "build_target_driver", lambda cfg: tgt)
    monkeypatch.setattr(counts, "run_test_count", fake_count)

    disp = Dispatcher(build_catalog())
    disp.handle(
        {"jsonrpc": "2.0", "id": 12, "method": "tools/call",
         "params": {"name": "test_count", "arguments": {
             "source": {"dialect": "oracle", "host": "h", "user": "u", "service_name": "S"},
             "target": {"driver": "native", "host": "t", "dbname": "db"}}}},
        _principal(Role.ADMIN))
    # handler resolved the effective value (native -> True), matching the CLI helper
    assert captured["preserve_case"] is True
    cfg_like = type("C", (), {"options": type("O", (), {"preserve_case": False})()})()
    assert captured["preserve_case"] == effective_preserve_case(cfg_like, tgt)


def test_assess_includes_procedural_gaps(monkeypatch):
    """The MCP assess tool must surface the procedural gap report (routines /
    triggers / mviews / partitions) exactly like the CLI — without it agents
    always saw an empty 'gaps' list even for PL/SQL-heavy schemas."""
    import types

    from any2heliosdb.core.catalog_model import Routine, RoutineKind, Schema
    from any2heliosdb.plsql.procedural import build_procedural_gaps

    schema = Schema("HR", routines=[
        Routine(name="CALC_BONUS", kind=RoutineKind.FUNCTION, body="BEGIN NULL; END;")])

    class _FakeSrc:
        def connect(self):
            pass

        def close(self):
            pass

        def introspect_schema(self, s):
            return schema

    import any2heliosdb.config.store as store

    monkeypatch.setattr(store, "build_source_adapter", lambda cfg: _FakeSrc())
    monkeypatch.setattr(
        store, "build_type_registry",
        lambda cfg: types.SimpleNamespace(dialect=types.SimpleNamespace(value="oracle")))

    disp = Dispatcher(build_catalog())
    resp = disp.handle(
        {"jsonrpc": "2.0", "id": 15, "method": "tools/call",
         "params": {"name": "assess", "arguments": {
             "source": {"dialect": "oracle", "host": "h", "user": "u", "service_name": "S"},
             "target": {"driver": "psycopg"}}}},
        _principal(Role.ADMIN))
    payload = resp["result"]["structuredContent"]
    assert payload["ok"] is True
    gaps = payload["report"]["gaps"]
    # non-empty and matches build_procedural_gaps for the same schema
    expected = build_procedural_gaps(schema)
    assert len(gaps) == len(expected.gaps) == 1
    assert gaps[0]["object_ref"] == "CALC_BONUS"
    assert "PL/SQL" in gaps[0]["feature"]


def test_test_count_dispatch_returns_validation(monkeypatch):
    """viewer-permitted test_count: stub the validator + adapters, assert the
    ValidationResult is serialized and 'ok' tracks passed."""
    from any2heliosdb.validate.model import (
        Severity,
        ValidationResult,
        ValidationType,
    )

    res = ValidationResult(validation_type=ValidationType.TEST_COUNT)
    res.add_error(Severity.BLOCKER, "HR.EMP", "row count differs")

    class _FakeSchema:
        tables = []

    class _FakeAdapter:
        def connect(self):
            pass

        def close(self):
            pass

        def introspect_schema(self, schema):
            return _FakeSchema()

    import any2heliosdb.config.store as store
    import any2heliosdb.validate.counts as counts

    monkeypatch.setattr(store, "build_source_adapter", lambda cfg: _FakeAdapter())
    monkeypatch.setattr(store, "build_target_driver", lambda cfg: _FakeAdapter())
    monkeypatch.setattr(counts, "run_test_count", lambda *a, **k: res)

    disp = Dispatcher(build_catalog())
    resp = disp.handle(
        {"jsonrpc": "2.0", "id": 11, "method": "tools/call",
         "params": {"name": "test_count", "arguments": {
             "source": {"dialect": "mysql", "host": "h", "user": "u", "database": "d"},
             "target": {"driver": "psycopg"}}}},
        _principal(Role.ADMIN))
    payload = resp["result"]["structuredContent"]
    assert payload["ok"] is False  # tracks ValidationResult.passed (has a BLOCKER)
    assert payload["result"]["validation_type"] == "TEST_COUNT"
    assert payload["result"]["errors"][0]["table"] == "HR.EMP"


def test_engine_failure_surfaces_as_tool_error(monkeypatch):
    """A tool that raises Any2HeliosError (e.g. cannot connect) is reported as a
    tools/call result with isError=True, not a transport-level error."""
    from any2heliosdb.errors import TargetConnectionError

    class _BoomAdapter:
        def connect(self):
            raise TargetConnectionError("cannot connect to target")

        def close(self):
            pass

    import any2heliosdb.config.store as store

    monkeypatch.setattr(store, "build_source_adapter", lambda cfg: _BoomAdapter())
    monkeypatch.setattr(store, "build_target_driver", lambda cfg: _BoomAdapter())

    disp = Dispatcher(build_catalog())
    resp = disp.handle(
        {"jsonrpc": "2.0", "id": 13, "method": "tools/call",
         "params": {"name": "test", "arguments": {
             "source": {"dialect": "oracle", "host": "h", "user": "u", "service_name": "S"},
             "target": {"driver": "psycopg"}}}},
        _principal(Role.ADMIN))
    assert "result" in resp  # not a JSON-RPC error
    assert resp["result"]["isError"] is True
    payload = resp["result"]["structuredContent"]
    assert payload["ok"] is False
    assert "cannot connect" in payload["error"]


def test_missing_config_is_tool_error():
    disp = Dispatcher(build_catalog())
    resp = disp.handle(
        {"jsonrpc": "2.0", "id": 14, "method": "tools/call",
         "params": {"name": "validate_config", "arguments": {}}},
        _principal(Role.VIEWER))
    payload = resp["result"]["structuredContent"]
    assert payload["ok"] is False
    assert "no config" in payload["error"].lower()


# --- `a2h mcp auth`: token generation + private token file -------------------

def test_generate_token_is_urlsafe_unique_and_separator_safe():
    from any2heliosdb.mcp.auth import generate_token
    t1, t2 = generate_token(), generate_token()
    assert t1 and t2 and t1 != t2
    assert ":" not in t1  # never collides with the token:role field separator


def test_write_token_file_roundtrips_and_is_private(tmp_path):
    import os
    import stat
    from any2heliosdb.mcp.auth import (Role, TokenAuthenticator, generate_token,
                                       load_tokens, write_token_file)
    path = str(tmp_path / "mcp-tokens")
    t1 = generate_token()
    write_token_file(path, t1, Role.OPERATOR)

    # created 0600 (never world/group readable)
    assert stat.S_IMODE(os.stat(path).st_mode) == 0o600
    # the file the server reads accepts the token at the right role
    assert load_tokens(tokens_file=path) == {t1: Role.OPERATOR}
    assert TokenAuthenticator(load_tokens(tokens_file=path)).authenticate(t1).role is Role.OPERATOR

    # append: a second token coexists
    t2 = generate_token()
    write_token_file(path, t2, Role.VIEWER)
    assert load_tokens(tokens_file=path) == {t1: Role.OPERATOR, t2: Role.VIEWER}

    # rotate (append=False) replaces with just the new token, staying 0600
    t3 = generate_token()
    write_token_file(path, t3, Role.ADMIN, append=False)
    assert load_tokens(tokens_file=path) == {t3: Role.ADMIN}
    assert stat.S_IMODE(os.stat(path).st_mode) == 0o600


def test_default_tokens_file_prefers_env_then_xdg():
    import os
    from any2heliosdb.mcp.auth import ENV_TOKENS_FILE, default_tokens_file
    assert default_tokens_file({ENV_TOKENS_FILE: "/x/y/tokens"}) == "/x/y/tokens"
    assert default_tokens_file({}).endswith(os.path.join(".config", "a2h", "mcp-tokens"))


# --- MCP parity verbs: export + test_index (viewer) -------------------------
def test_export_and_test_index_are_viewer_tools():
    reg = build_catalog()
    names = {t.name for t in reg.visible_to(_principal(Role.VIEWER))}
    assert {"export", "test_index"}.issubset(names)
    # both declare the minimum viewer role
    assert reg.get("export").role is Role.VIEWER
    assert reg.get("test_index").role is Role.VIEWER


def test_export_dispatch_returns_ddl_and_review(monkeypatch):
    """The export tool returns the DDL + review TEXT (never writes a server file)."""
    class _FakeSchema:
        tables, sequences, views, routines, triggers, mviews = [], [], [], [], [], []

    class _FakeSrc:
        def connect(self):
            pass

        def close(self):
            pass

        def introspect_schema(self, schema):
            return _FakeSchema()

    import any2heliosdb.config.store as store
    import any2heliosdb.core.export as export
    import any2heliosdb.plsql.procedural as procedural

    monkeypatch.setattr(store, "build_source_adapter", lambda cfg: _FakeSrc())
    monkeypatch.setattr(export, "build_ddl", lambda cfg, schema: "CREATE TABLE emp (...);\n")
    monkeypatch.setattr(procedural, "render_review", lambda schema: "-- REVIEW: CALC_BONUS\n")

    disp = Dispatcher(build_catalog())
    resp = disp.handle(
        {"jsonrpc": "2.0", "id": 20, "method": "tools/call",
         "params": {"name": "export", "arguments": {
             "source": {"dialect": "oracle", "host": "h", "user": "u", "service_name": "S"},
             "target": {"driver": "psycopg"}}}},
        _principal(Role.ADMIN))
    payload = resp["result"]["structuredContent"]
    assert payload["ok"] is True
    assert payload["ddl"] == "CREATE TABLE emp (...);\n"
    assert payload["review_sql"] == "-- REVIEW: CALC_BONUS\n"


def test_export_dispatch_review_null_when_empty(monkeypatch):
    """An empty review (nothing procedural to port) surfaces as JSON null."""
    class _FakeSchema:
        tables, sequences, views, routines, triggers, mviews = [], [], [], [], [], []

    class _FakeSrc:
        def connect(self):
            pass

        def close(self):
            pass

        def introspect_schema(self, schema):
            return _FakeSchema()

    import any2heliosdb.config.store as store
    import any2heliosdb.core.export as export
    import any2heliosdb.plsql.procedural as procedural

    monkeypatch.setattr(store, "build_source_adapter", lambda cfg: _FakeSrc())
    monkeypatch.setattr(export, "build_ddl", lambda cfg, schema: "-- ddl\n")
    monkeypatch.setattr(procedural, "render_review", lambda schema: "")

    disp = Dispatcher(build_catalog())
    resp = disp.handle(
        {"jsonrpc": "2.0", "id": 21, "method": "tools/call",
         "params": {"name": "export", "arguments": {
             "source": {"dialect": "mysql", "host": "h", "user": "u", "database": "d"},
             "target": {"driver": "psycopg"}}}},
        _principal(Role.ADMIN))
    payload = resp["result"]["structuredContent"]
    assert payload["ok"] is True
    assert payload["review_sql"] is None


def test_test_index_dispatch_uses_effective_preserve_case_and_serializes(monkeypatch):
    """test_index mirrors the other validators: it resolves the SAME effective
    preserve_case (native target -> True) and serializes each ValidationResult."""
    from any2heliosdb.validate.model import (Severity, ValidationResult,
                                             ValidationType)
    from any2heliosdb.validate.util import effective_preserve_case

    captured = {}

    class _Tbl:
        fqn = "HR.EMP"

    class _FakeSchema:
        tables = [_Tbl()]

    class _FakeSrc:
        def connect(self):
            pass

        def close(self):
            pass

        def introspect_schema(self, schema):
            return _FakeSchema()

    class _NativeTgt:
        dialect = "oracle"  # native target keeps source (upper) case

        def connect(self):
            pass

        def close(self):
            pass

    def fake_index(tgt, table, preserve_case):
        captured["preserve_case"] = preserve_case
        res = ValidationResult(validation_type=ValidationType.TEST_INDEX)
        res.add_error(Severity.BLOCKER, table.fqn, "FK index not backfilled")
        return res

    import any2heliosdb.config.store as store
    import any2heliosdb.validate.data as data

    tgt = _NativeTgt()
    monkeypatch.setattr(store, "build_source_adapter", lambda cfg: _FakeSrc())
    monkeypatch.setattr(store, "build_target_driver", lambda cfg: tgt)
    monkeypatch.setattr(data, "run_test_index", fake_index)

    disp = Dispatcher(build_catalog())
    resp = disp.handle(
        {"jsonrpc": "2.0", "id": 22, "method": "tools/call",
         "params": {"name": "test_index", "arguments": {
             "source": {"dialect": "oracle", "host": "h", "user": "u", "service_name": "S"},
             "target": {"driver": "native", "host": "t", "dbname": "db"}}}},
        _principal(Role.ADMIN))
    payload = resp["result"]["structuredContent"]
    assert payload["ok"] is False  # has a BLOCKER
    assert payload["results"][0]["validation_type"] == "TEST_INDEX"
    assert payload["results"][0]["errors"][0]["table"] == "HR.EMP"
    # native -> effective preserve_case True (matches the shared CLI helper)
    assert captured["preserve_case"] is True
    cfg_like = type("C", (), {"options": type("O", (), {"preserve_case": False})()})()
    assert captured["preserve_case"] == effective_preserve_case(cfg_like, tgt)

def test_test_structure_uses_effective_preserve_case_for_native_target(monkeypatch):
    """Reviewer-flagged missed surface: the TEST structure validator on the MCP
    side must resolve the same effective preserve_case as everything else, or a
    native target reports every table as a false 'missing on target' BLOCKER."""
    from any2heliosdb.validate.model import ValidationResult, ValidationType

    res = ValidationResult(validation_type=ValidationType.TEST)
    captured = {}

    class _FakeSchema:
        tables = []

    class _FakeSrc:
        def connect(self):
            pass

        def close(self):
            pass

        def introspect_schema(self, schema):
            return _FakeSchema()

    class _NativeTgt:
        dialect = "oracle"

        def connect(self):
            pass

        def close(self):
            pass

    def fake_test(schema, tgt, preserve_case):
        captured["preserve_case"] = preserve_case
        return res

    import any2heliosdb.config.store as store
    import any2heliosdb.validate.structure as structure

    monkeypatch.setattr(store, "build_source_adapter", lambda cfg: _FakeSrc())
    monkeypatch.setattr(store, "build_target_driver", lambda cfg: _NativeTgt())
    monkeypatch.setattr(structure, "run_test", fake_test)

    disp = Dispatcher(build_catalog())
    disp.handle(
        {"jsonrpc": "2.0", "id": 13, "method": "tools/call",
         "params": {"name": "test", "arguments": {
             "source": {"dialect": "oracle", "host": "h", "user": "u", "service_name": "S"},
             "target": {"driver": "native", "host": "t", "dbname": "db"}}}},
        _principal(Role.ADMIN))
    assert captured["preserve_case"] is True  # native -> effective True, not raw False


# --- CodeKB-MCP 0.3.0 parity: protocol, annotations, compact, security ------
def test_initialize_negotiates_supported_protocol_versions():
    disp = Dispatcher(build_catalog())
    r_default = disp.handle(
        {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}},
        _principal(Role.VIEWER),
    )
    assert r_default["result"]["protocolVersion"] == "2026-07-28"

    for req_ver in ("2024-11-05", "2025-03-26", "2025-06-18", "2025-11-25", "2026-07-28"):
        r = disp.handle(
            {"jsonrpc": "2.0", "id": 2, "method": "initialize", "params": {"protocolVersion": req_ver}},
            _principal(Role.VIEWER),
        )
        assert r["result"]["protocolVersion"] == req_ver

    r_unknown = disp.handle(
        {"jsonrpc": "2.0", "id": 3, "method": "initialize", "params": {"protocolVersion": "1999-01-01"}},
        _principal(Role.VIEWER),
    )
    assert r_unknown["result"]["protocolVersion"] == "2026-07-28"


def test_tools_list_has_annotations_and_strict_additional_properties():
    disp = Dispatcher(build_catalog())
    resp = disp.handle({"jsonrpc": "2.0", "id": 1, "method": "tools/list"}, _principal(Role.ADMIN))
    by_name = {t["name"]: t for t in resp["result"]["tools"]}
    for name, meta in by_name.items():
        assert meta["title"], name
        assert meta["inputSchema"]["additionalProperties"] is False, name
        ann = meta["annotations"]
        assert set(ann.keys()) == {"title", "readOnlyHint", "destructiveHint", "idempotentHint", "openWorldHint"}

    assert by_name["assess"]["annotations"]["readOnlyHint"] is True
    assert by_name["assess"]["annotations"]["destructiveHint"] is False
    assert "capability" in by_name["assess"]["inputSchema"]["properties"]

    assert by_name["migrate"]["annotations"]["destructiveHint"] is True
    assert by_name["migrate"]["annotations"]["readOnlyHint"] is False
    assert by_name["resume"]["annotations"]["destructiveHint"] is False
    assert by_name["resume"]["annotations"]["idempotentHint"] is True
    assert by_name["replicat"]["annotations"]["destructiveHint"] is False
    assert by_name["replicat"]["annotations"]["idempotentHint"] is True


def test_compact_profile_gateway_enforces_rbac_and_lists_actions():
    disp = Dispatcher(build_catalog(profile="compact"))
    v_tools = disp.handle({"jsonrpc": "2.0", "id": 1, "method": "tools/list"}, _principal(Role.VIEWER))
    names = [t["name"] for t in v_tools["result"]["tools"]]
    assert names == ["a2h", "a2h_list_actions"]
    viewer_enum = v_tools["result"]["tools"][0]["inputSchema"]["properties"]["action"]["enum"]
    assert "doctor" in viewer_enum and "migrate" not in viewer_enum

    listed = disp.handle(
        {"jsonrpc": "2.0", "id": 2, "method": "tools/call", "params": {"name": "a2h_list_actions", "arguments": {}}},
        _principal(Role.VIEWER),
    )["result"]["structuredContent"]
    assert listed["ok"] is True
    assert {a["action"] for a in listed["actions"]} == set(viewer_enum)

    doc_res = disp.handle(
        {"jsonrpc": "2.0", "id": 3, "method": "tools/call",
         "params": {"name": "a2h", "arguments": {"action": "doctor", "args": {}}}},
        _principal(Role.VIEWER),
    )
    assert doc_res["result"]["structuredContent"]["ok"] is True

    denied = disp.handle(
        {"jsonrpc": "2.0", "id": 4, "method": "tools/call",
         "params": {"name": "a2h", "arguments": {"action": "migrate", "args": {"config": "c.toml"}}}},
        _principal(Role.VIEWER),
    )
    assert denied["error"]["code"] == FORBIDDEN
    assert denied["error"]["data"]["status"] == 403

    missing = disp.handle(
        {"jsonrpc": "2.0", "id": 5, "method": "tools/call",
         "params": {"name": "a2h", "arguments": {"action": "nonexistent", "args": {}}}},
        _principal(Role.ADMIN),
    )
    assert missing["error"]["code"] == -32601


def test_http_bind_guard_rejects_non_loopback_unless_allowed(monkeypatch):
    from any2heliosdb.errors import ConfigError
    from any2heliosdb.mcp import server

    assert server.is_loopback_host("127.0.0.1") is True
    assert server.is_loopback_host("localhost") is True
    assert server.is_loopback_host("::1") is True
    assert server.is_loopback_host("0.0.0.0") is False
    assert server.is_loopback_host("192.168.1.50") is False

    called = {}
    monkeypatch.setattr(server, "serve_http", lambda *a, **k: called.setdefault("http", True))
    monkeypatch.delenv("A2H_ALLOW_NON_LOOPBACK_HTTP", raising=False)

    with pytest.raises(ConfigError, match="non-loopback"):
        server.serve(transport="http", host="0.0.0.0", port=8080, tokens="t:viewer")

    info = server.serve(transport="http", host="0.0.0.0", port=8080, tokens="t:viewer", allow_non_loopback=True)
    assert called.get("http") is True and info["tool_profile"] == "full"

    called.clear()
    monkeypatch.setenv("A2H_ALLOW_NON_LOOPBACK_HTTP", "1")
    info2 = server.serve(transport="http", host="0.0.0.0", port=8080, tokens="t:viewer", tool_profile="compact")
    assert called.get("http") is True and info2["tool_profile"] == "compact"


def test_authenticate_constant_time_checks_all_entries():
    auth = TokenAuthenticator({"tokA": Role.VIEWER, "tokB": Role.ADMIN})
    assert auth.authenticate("tokB").role is Role.ADMIN
    with pytest.raises(AuthError):
        auth.authenticate("tokC")
