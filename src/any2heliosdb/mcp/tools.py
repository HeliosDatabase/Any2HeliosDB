"""The MCP tool catalog.

Each :class:`Tool` wraps one Any2HeliosDB *engine* function (never the CLI) and
returns structured JSON — the shapes an AI agent can branch on — rather than the
human-formatted text the CLI prints. Every tool declares the **minimum role**
required to call it (see :mod:`any2heliosdb.mcp.auth`); the dispatcher refuses a
caller whose role is below that bar with :class:`ForbiddenError` (→ 403 / MCP
error).

Heavy imports (psycopg, oracledb, the orchestrator, …) stay lazy inside each
handler so ``tools/list`` and the auth/RBAC path work with only the core deps
installed and never touch a database.
"""
from __future__ import annotations

import contextvars
import os
import tempfile
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Optional, Tuple

from ..errors import Any2HeliosError
from .auth import ForbiddenError, Principal, Role

# Per-invocation request context (set by ToolRegistry._call_direct) so handlers
# keep their plain ``(args) -> dict`` signature while enforcing caller-role
# restrictions on inline configs, config directories, and env var resolution (A2H-42).
_CURRENT_PRINCIPAL: contextvars.ContextVar[Optional[Principal]] = contextvars.ContextVar(
    "_a2h_mcp_principal", default=None
)
_CURRENT_CONFIG_DIR: contextvars.ContextVar[Optional[str]] = contextvars.ContextVar(
    "_a2h_mcp_config_dir", default=None
)
_CURRENT_ALLOWED_ENV: contextvars.ContextVar[Optional[frozenset[str]]] = contextvars.ContextVar(
    "_a2h_mcp_allowed_env", default=None
)
_FORBIDDEN_ENV_VARS = frozenset({"A2H_MCP_TOKENS", "A2H_MCP_TOKENS_FILE"})
_INLINE_KEYS = (
    "source", "target", "options", "cdc", "proxy", "llm",
    "data_type", "modify_type", "mask", "capability",
)

# A handler takes the parsed argument dict and returns a JSON-serializable result.
Handler = Callable[[Dict[str, Any]], Dict[str, Any]]


@dataclass
class Tool:
    """One callable MCP tool."""

    name: str
    role: Role  # minimum role required to call it
    description: str
    handler: Handler
    # JSON-Schema (object) describing the arguments, surfaced via tools/list.
    properties: Dict[str, Any] = field(default_factory=dict)
    required: List[str] = field(default_factory=list)
    title: str = ""
    read_only: bool = False
    destructive: bool = False
    idempotent: bool = False
    open_world: bool = False
    ttl_ms: Optional[int] = None
    cache_scope: Optional[str] = None

    def cache_hints(self) -> Tuple[int, str]:
        """Deterministic MCP 2026-07-28 cache metadata (ttlMs, cacheScope)."""
        if self.ttl_ms is not None and self.cache_scope is not None:
            return int(self.ttl_ms), str(self.cache_scope)
        if self.read_only:
            if self.name in ("doctor", "list_config", "validate_config"):
                return (60_000 if self.ttl_ms is None else int(self.ttl_ms),
                        self.cache_scope or "global")
            return (15_000 if self.ttl_ms is None else int(self.ttl_ms),
                    self.cache_scope or "session")
        return (0 if self.ttl_ms is None else int(self.ttl_ms),
                self.cache_scope or "none")

    def input_schema(self) -> Dict[str, Any]:
        return {
            "type": "object",
            "properties": self.properties,
            "required": list(self.required),
            "additionalProperties": False,
        }

    def to_meta(self) -> Dict[str, Any]:
        """The ``tools/list`` entry (MCP wire shape) augmented with annotations, role, and cache hints."""
        title = self.title or self.name
        ttl_ms, cache_scope = self.cache_hints()
        return {
            "name": self.name,
            "title": title,
            "description": self.description,
            "inputSchema": self.input_schema(),
            "annotations": {
                "title": title,
                "readOnlyHint": bool(self.read_only),
                "destructiveHint": bool(self.destructive),
                "idempotentHint": bool(self.idempotent),
                "openWorldHint": bool(self.open_world),
            },
            "ttlMs": ttl_ms,
            "cacheScope": cache_scope,
            # Non-standard hint so agents can pre-filter by role.
            "_meta": {
                "requiredRole": self.role.value,
                "ttlMs": ttl_ms,
                "cacheScope": cache_scope,
            },
        }


# --- config resolution -------------------------------------------------------
# Every tool accepts EITHER a ``config`` path OR an inline ``source`` / ``target``
# / ``options`` block (+ optional ``data_type`` / ``modify_type`` / ``capability``).
# Inline config is serialized to a throwaway TOML file and fed through the very
# same ``load_config`` the CLI uses, so parsing/validation can't drift.
_CONFIG_PROP: Dict[str, Dict[str, Any]] = {
    "config": {
        "type": "string",
        "description": "Path to a project config TOML on the server.",
    },
    "source": {"type": "object", "description": "Inline [source] config block."},
    "target": {"type": "object", "description": "Inline [target] config block."},
    "options": {"type": "object", "description": "Inline [options] config block."},
    "cdc": {"type": "object", "description": "Inline [cdc] tuning block (mode, capture_batch, "
            "apply_batch, poison_retries, poison_max_per_run, trail_rotate_mb, txn_apply)."},
    "proxy": {"type": "object", "description": "Inline [proxy] HeliosProxy admin & sharding block."},
    "llm": {"type": "object", "description": "Inline [llm] procedural rewrite model block."},
    "data_type": {"type": "object", "description": "Ora2Pg-style DATA_TYPE overrides."},
    "modify_type": {"type": "object", "description": "Ora2Pg-style MODIFY_TYPE overrides."},
    "mask": {"type": "object", "description": "PII column masking rules (table.column -> strategy)."},
    "capability": {"type": "object", "description": "Inline [capability] metadata block."},
}


def _check_cfg_env_vars(
    cfg,
    *,
    is_admin: bool,
    allowed_env: Optional[frozenset[str]],
) -> None:
    """Block token/secret env vars from ever being resolved through MCP configs (A2H-42)."""
    env_refs = (
        ("source.password_env", getattr(getattr(cfg, "source", None), "password_env", None)),
        ("target.password_env", getattr(getattr(cfg, "target", None), "password_env", None)),
        ("proxy.admin_token_env", getattr(getattr(cfg, "proxy", None), "admin_token_env", None)),
        ("llm.api_key_env", getattr(getattr(cfg, "llm", None), "api_key_env", None)),
    )
    for label, var_name in env_refs:
        if not var_name:
            continue
        cleaned = str(var_name).strip()
        if cleaned in _FORBIDDEN_ENV_VARS:
            raise ForbiddenError(
                "refusing to resolve restricted token variable {!r} via {}".format(cleaned, label)
            )
        if not is_admin:
            if cleaned.startswith("A2H_MCP_"):
                raise ForbiddenError(
                    "non-admin callers may not resolve MCP server env var {!r} via {}".format(
                        cleaned, label
                    )
                )
            if allowed_env is not None and cleaned not in allowed_env:
                raise ForbiddenError(
                    "env var {!r} (via {}) is not in the server allowlist".format(cleaned, label)
                )


def _resolve_named_config(name_raw: object, config_dir: Optional[str]) -> str:
    """Resolve a non-admin caller's named config strictly inside *config_dir*."""
    if not config_dir:
        raise ForbiddenError(
            "non-admin MCP calls require a server-configured config directory "
            "(set A2H_MCP_CONFIG_DIR or pass config_dir)"
        )
    name = str(name_raw or "").strip()
    if not name or os.path.isabs(name) or "/" in name or "\\" in name or ".." in name:
        raise ForbiddenError(
            "non-admin MCP calls accept only a plain named config inside the server config "
            "directory (got {!r})".format(name_raw)
        )
    real_dir = os.path.realpath(config_dir)
    candidates = [name] if name.endswith(".toml") else [name, name + ".toml"]
    for cand in candidates:
        full = os.path.realpath(os.path.join(real_dir, cand))
        try:
            if os.path.commonpath([real_dir, full]) != real_dir:
                raise ForbiddenError("config path escapes the server config directory")
        except ValueError as e:
            raise ForbiddenError("config path escapes the server config directory") from e
        if os.path.isfile(full):
            return full
    raise Any2HeliosError("named config {!r} not found in server config directory".format(name))


def _load_cfg(args: Dict[str, Any]):
    """Resolve a ProjectConfig from a named server config (viewer/operator) or path/inline (admin)."""
    from ..config.store import load_config

    principal = _CURRENT_PRINCIPAL.get()
    is_admin = principal is None or principal.role is Role.ADMIN
    allowed_env = _CURRENT_ALLOWED_ENV.get()

    has_inline = any(isinstance(args.get(key), dict) for key in _INLINE_KEYS)
    path = args.get("config")

    if not is_admin:
        if has_inline:
            raise ForbiddenError(
                "inline configuration (including custom output_dir/password_env) requires "
                "the 'admin' role; use a server-configured named config"
            )
        if not path:
            raise Any2HeliosError(
                "no config: non-admin callers must pass a named 'config' from the server config directory"
            )
        eff_dir = _CURRENT_CONFIG_DIR.get() or os.environ.get("A2H_MCP_CONFIG_DIR")
        resolved = _resolve_named_config(path, eff_dir)
        cfg = load_config(resolved)
        _check_cfg_env_vars(cfg, is_admin=False, allowed_env=allowed_env)
        return cfg

    if path:
        cfg = load_config(str(path))
        _check_cfg_env_vars(cfg, is_admin=True, allowed_env=allowed_env)
        return cfg

    inline: Dict[str, Any] = {}
    for key in _INLINE_KEYS:
        if isinstance(args.get(key), dict):
            inline[key] = args[key]
    if not inline:
        raise Any2HeliosError(
            "no config: pass a 'config' path or an inline 'source'/'target'/'options' block"
        )
    import tomli_w

    fd, tmp = tempfile.mkstemp(prefix="a2h_mcp_", suffix=".toml")
    try:
        with os.fdopen(fd, "wb") as f:
            tomli_w.dump(inline, f)
        cfg = load_config(tmp)
        _check_cfg_env_vars(cfg, is_admin=True, allowed_env=allowed_env)
        return cfg
    finally:
        try:
            os.remove(tmp)
        except OSError:
            pass


def _run_context(cfg):
    """Deterministic (manifest_path, run_id) — identical to the CLI's, so the MCP
    ``status``/``resume`` tools find the same ledger a CLI ``migrate`` created."""
    import hashlib

    branch = getattr(cfg.target, "branch", None)
    tgt_db = "{}@{}".format(cfg.target.dbname, branch) if branch else cfg.target.dbname
    key = "{}:{}/{}->{}:{}/{}".format(
        cfg.source.host, cfg.source.port, cfg.source.schema or "",
        cfg.target.host, cfg.target.port, tgt_db)
    run_id = "run_" + hashlib.sha1(key.encode("utf-8")).hexdigest()[:10]
    from ..core.manifest import manifest_path_for
    backend = getattr(cfg.options, "manifest_backend", "sqlite")
    return manifest_path_for(cfg.options.output_dir, backend), run_id


def _validation_to_dict(res) -> Dict[str, Any]:
    return {
        "validation_type": res.validation_type.value,
        "passed": bool(res.passed),
        "errors": [
            {"severity": e.severity.value, "table": e.table, "message": e.message}
            for e in res.errors
        ],
        "metrics": dict(res.metrics),
    }


def _stats_to_dict(stats) -> Dict[str, Any]:
    failed = int(stats.failed_chunks)
    failed_pks = int(getattr(stats, "failed_pks", 0) or 0)
    rows_loaded_run = dict(getattr(stats, "rows_loaded_this_run", None) or {})
    rows_skipped = dict(getattr(stats, "rows_skipped", None) or {})
    out: Dict[str, Any] = {
        "ok": failed == 0 and failed_pks == 0,
        "tables": stats.tables,
        "total_rows": stats.total_rows,
        "total_rows_loaded": sum(rows_loaded_run.values()) if rows_loaded_run else stats.total_rows,
        "total_rows_skipped": sum(rows_skipped.values()),
        "rows": dict(stats.rows),
        "rows_loaded_this_run": rows_loaded_run,
        "rows_skipped": rows_skipped,
        "load_mode": stats.load_mode,
        "failed_chunks": failed,
        "failed_pks": failed_pks,
        "warnings": list(stats.warnings),
        "incomplete": failed > 0 or failed_pks > 0,
        "extensions": int(getattr(stats, "extensions", 0)),
        "types": int(getattr(stats, "types", 0)),
        "mviews": int(getattr(stats, "mviews", 0)),
        "routines_applied": int(getattr(stats, "routines_applied", 0)),
        "routines_deferred": int(getattr(stats, "routines_deferred", 0)),
        "triggers_applied": int(getattr(stats, "triggers_applied", 0)),
        "triggers_deferred": int(getattr(stats, "triggers_deferred", 0)),
    }
    excluded_internal = list(getattr(stats, "excluded_internal_tables", ()) or ())
    if excluded_internal:
        out["excluded_internal_tables"] = excluded_internal
    return out


# --- handlers ----------------------------------------------------------------
# Read-only / environment ------------------------------------------------------
def _h_doctor(args: Dict[str, Any]) -> Dict[str, Any]:
    import importlib.util

    checks = [
        ("psycopg", "psycopg (v3)", "target: PG-wire driver [core]"),
        ("sqlite3", "sqlite3", "source: SQLite [stdlib]"),
        ("oracledb", "oracledb", "source: Oracle / native target [extra: oracle]"),
        ("pymysql", "pymysql", "source: MySQL / mysql target [extra: mysql]"),
        ("pymysqlreplication", "mysql-replication", "CDC: MySQL binlog capture [extra: mysql-cdc]"),
        ("pyodbc", "pyodbc", "source: SQL Server [extra: mssql]"),
        ("heliosdb_nano", "heliosdb_nano", "target/manifest: embedded Nano [extra: nano-embedded]"),
        ("typer", "typer", "CLI [core]"),
        ("rich", "rich", "CLI UX [core]"),
    ]
    components = []
    for mod, label, role in checks:
        available = importlib.util.find_spec(mod) is not None
        ver = ""
        if available:
            try:
                ver = getattr(__import__(mod), "__version__", "") or ""
            except Exception:  # noqa: BLE001
                ver = ""
        components.append(
            {"component": label, "module": mod, "available": available,
             "version": ver, "role": role}
        )
    return {"ok": True, "components": components}


def _h_smoke_test(args: Dict[str, Any]) -> Dict[str, Any]:
    from ..config.wizard import smoke_test

    cfg = _load_cfg(args)
    report = smoke_test(cfg)
    return {"ok": True, "report": report}


def _h_assess(args: Dict[str, Any]) -> Dict[str, Any]:
    from dataclasses import asdict

    from ..assess.report import build_report, cached_target_edition
    from ..config.store import build_source_adapter, build_type_registry
    from ..core.export import _hydrate_caps
    from ..plsql.procedural import build_procedural_gaps

    cfg = _load_cfg(args)
    src = build_source_adapter(cfg)
    src.connect()
    try:
        schema = src.introspect_schema(cfg.source.schema)
        ed = cached_target_edition(cfg)
        caps = _hydrate_caps(cfg, None)
        try:
            gaps = build_procedural_gaps(schema, edition=ed, capabilities=caps)
        except TypeError:
            gaps = build_procedural_gaps(schema)
        report = build_report(
            schema,
            build_type_registry(cfg),
            edition=ed,
            gap_report=gaps,
        )
        if args.get("sharding"):
            from ..assess.sharding import recommend_sharding

            shards = int(args.get("shards") or 2)
            plan = recommend_sharding(schema, shards=shards, preserve_case=cfg.options.preserve_case)
            report.sharding_plan = plan.to_dict()
        data = asdict(report)
        # ``asdict`` keeps the Edition Enum instance; normalize to its value so
        # the result is plain JSON (mirrors assess.render).
        data["edition"] = getattr(report.edition, "value", report.edition)
        out: Dict[str, Any] = {"ok": True, "report": data}
        if args.get("estimate_refactor"):
            from ..assess.estimation import estimate_schema_refactoring

            out["estimation_markdown"] = estimate_schema_refactoring(schema)
        return out
    finally:
        src.close()


def _h_status(args: Dict[str, Any]) -> Dict[str, Any]:
    from ..core.manifest import Manifest

    cfg = _load_cfg(args)
    manifest_path, run_id = _run_context(cfg)
    if not os.path.exists(manifest_path):
        return {"ok": False, "exists": False, "manifest_path": manifest_path,
                "message": "no manifest (run migrate first)"}
    man = Manifest.open_readonly(manifest_path)
    try:
        summary = man.summary(run_id)
        pending = man.pending_chunks(run_id)
        return {
            "ok": True,
            "exists": True,
            "run_id": run_id,
            "manifest_path": manifest_path,
            "chunk_states": summary["chunk_states"],
            "rows_loaded": summary["rows_loaded"],
            "rows_by_table": man.rows_by_table(run_id),
            "pending_chunks": len(pending),
            "complete": not pending,
        }
    finally:
        man.close()


def _h_extracts(args: Dict[str, Any]) -> Dict[str, Any]:
    from ..cdc.engine import dead_letter_count, extract_lag, list_extracts

    cfg = _load_cfg(args)
    want_lag = bool(args.get("lag"))
    rows = list_extracts(cfg)
    out = []
    for e in rows:
        entry: Dict[str, Any] = {
            "name": e.name, "schema": e.schema, "tables": len(e.tables),
            "watermark": e.watermark, "apply_cursor": e.apply_cursor, "state": e.state,
            "dead_letters": dead_letter_count(cfg, e.name),
        }
        if want_lag:
            entry["lag"] = extract_lag(cfg, e)  # None when the source is unreachable
        out.append(entry)
    return {"ok": True, "extracts": out}


def _h_list_config(args: Dict[str, Any]) -> Dict[str, Any]:
    """Echo back the resolved config (passwords and tokens redacted) — read-only inspection."""
    from ..config.store import to_toml_dict

    cfg = _load_cfg(args)
    d = to_toml_dict(cfg)
    for side in ("source", "target"):
        if isinstance(d.get(side), dict):
            d[side].pop("password", None)  # never echo a literal secret
    if isinstance(d.get("proxy"), dict):
        d["proxy"].pop("admin_token", None)
    if isinstance(d.get("llm"), dict):
        d["llm"].pop("api_key", None)
    return {"ok": True, "config": d}


def _h_validate_config(args: Dict[str, Any]) -> Dict[str, Any]:
    """Validate that a config loads and its runtime objects can be built (no I/O)."""
    from ..config.store import (build_source_adapter, build_target_driver,
                                build_type_registry)
    from ..core.orchestrator import assert_distinct_config_targets

    try:
        cfg = _load_cfg(args)
        build_source_adapter(cfg)
        build_target_driver(cfg)
        build_type_registry(cfg)
        assert_distinct_config_targets(cfg)
    except ForbiddenError:
        raise
    except Any2HeliosError as e:
        return {"ok": False, "valid": False, "error": str(e)}
    return {
        "ok": True,
        "valid": True,
        "source_dialect": cfg.source.dialect.value,
        "target_driver": cfg.target.driver.value,
    }


def _h_test(args: Dict[str, Any]) -> Dict[str, Any]:
    from ..config.store import build_source_adapter, build_target_driver, connect_both
    from ..validate.structure import run_test
    from ..validate.util import effective_preserve_case

    cfg = _load_cfg(args)
    src = build_source_adapter(cfg)
    tgt = build_target_driver(cfg)
    connect_both(src, tgt)
    try:
        res = run_test(src.introspect_schema(cfg.source.schema), tgt,
                       effective_preserve_case(cfg, tgt))
        return {"ok": res.passed, "result": _validation_to_dict(res)}
    finally:
        src.close()
        tgt.close()


def _h_test_count(args: Dict[str, Any]) -> Dict[str, Any]:
    from ..config.store import build_source_adapter, build_target_driver, connect_both
    from ..validate.counts import run_test_count
    from ..validate.util import effective_preserve_case

    cfg = _load_cfg(args)
    src = build_source_adapter(cfg)
    tgt = build_target_driver(cfg)
    connect_both(src, tgt)
    try:
        schema = src.introspect_schema(cfg.source.schema)
        res = run_test_count(src, tgt, schema.tables, effective_preserve_case(cfg, tgt))
        return {"ok": res.passed, "result": _validation_to_dict(res)}
    finally:
        src.close()
        tgt.close()


def _h_test_data(args: Dict[str, Any]) -> Dict[str, Any]:
    from ..config.store import build_source_adapter, build_target_driver, connect_both
    from ..validate.data import run_test_data
    from ..validate.util import effective_preserve_case

    cfg = _load_cfg(args)
    sample = int(args.get("sample", 1000))
    src = build_source_adapter(cfg)
    tgt = build_target_driver(cfg)
    connect_both(src, tgt)
    results = []
    passed = True
    try:
        pc = effective_preserve_case(cfg, tgt)
        for t in src.introspect_schema(cfg.source.schema).tables:
            res = run_test_data(src, tgt, t, sample_rows=sample,
                                max_errors=cfg.options.test_data_max_errors,
                                batch_size=cfg.options.batch_size,
                                preserve_case=pc)
            results.append(_validation_to_dict(res))
            passed = passed and res.passed
        return {"ok": passed, "results": results}
    finally:
        src.close()
        tgt.close()


def _h_test_index(args: Dict[str, Any]) -> Dict[str, Any]:
    from ..config.store import build_source_adapter, build_target_driver, connect_both
    from ..validate.data import run_test_index
    from ..validate.util import effective_preserve_case

    cfg = _load_cfg(args)
    src = build_source_adapter(cfg)
    tgt = build_target_driver(cfg)
    connect_both(src, tgt)
    results = []
    passed = True
    try:
        pc = effective_preserve_case(cfg, tgt)
        # The source schema supplies the FK metadata; the probe runs on the target.
        for t in src.introspect_schema(cfg.source.schema).tables:
            res = run_test_index(tgt, t, preserve_case=pc)
            results.append(_validation_to_dict(res))
            passed = passed and res.passed
        return {"ok": passed, "results": results}
    finally:
        src.close()
        tgt.close()


def _h_test_functional(args: Dict[str, Any]) -> Dict[str, Any]:
    from ..config.store import build_source_adapter, build_target_driver, connect_both
    from ..validate.functional import run_test_functional
    from ..validate.util import effective_preserve_case

    cfg = _load_cfg(args)
    src = build_source_adapter(cfg)
    tgt = build_target_driver(cfg)
    connect_both(src, tgt)
    try:
        schema = src.introspect_schema(cfg.source.schema)
        res = run_test_functional(schema, tgt, effective_preserve_case(cfg, tgt))
        return {"ok": res.passed, "result": _validation_to_dict(res)}
    finally:
        src.close()
        tgt.close()


def _h_export(args: Dict[str, Any]) -> Dict[str, Any]:
    """Render the source schema to target DDL and return the TEXT (never writes a
    server-side file — agents want the string). ``review_sql`` is the verbatim
    procedural source for manual porting, or null when there is nothing to review."""
    from ..config.store import build_source_adapter
    from ..core.export import _hydrate_caps, build_ddl
    from ..plsql.mysql_psm import render_events_cron_manifest
    from ..plsql.procedural import render_review

    cfg = _load_cfg(args)
    caps = _hydrate_caps(cfg, None)
    src = build_source_adapter(cfg)
    src.connect()
    try:
        schema = src.introspect_schema(cfg.source.schema)
        try:
            review = render_review(schema, capabilities=caps)
        except TypeError:
            review = render_review(schema)
        events = getattr(schema, "events", ()) or ()
        events_cron = (
            render_events_cron_manifest(events, getattr(schema, "name", "") or "migration")
            if events
            else ""
        )
        out: Dict[str, Any] = {
            "ok": True,
            "ddl": build_ddl(cfg, schema),
            "review_sql": review or None,
            "events_cron": events_cron or None,
        }
        if args.get("proxy_config"):
            from ..assess.sharding import recommend_sharding, render_proxy_toml

            nodes_arg = args.get("nodes")
            nodes = [str(n) for n in nodes_arg] if isinstance(nodes_arg, list) else None
            shards = int(args.get("shards") or 2)
            plan = recommend_sharding(
                schema,
                nodes=nodes,
                shards=shards,
                preserve_case=cfg.options.preserve_case,
            )
            out["proxy_toml"] = render_proxy_toml(plan)
            out["sharding_plan"] = plan.to_dict()
        return out
    finally:
        src.close()


def _h_sharding_plan(args: Dict[str, Any]) -> Dict[str, Any]:
    from ..assess.sharding import recommend_sharding, render_proxy_toml, sharding_section_dict
    from ..config.store import build_source_adapter
    from ..proxy.client import ProxyAdminClient

    cfg = _load_cfg(args)
    src = build_source_adapter(cfg)
    src.connect()
    try:
        schema = src.introspect_schema(cfg.source.schema)
        nodes_arg = args.get("nodes")
        nodes = [str(n) for n in nodes_arg] if isinstance(nodes_arg, list) else None
        shards = int(args.get("shards") or 2)
        plan = recommend_sharding(
            schema,
            nodes=nodes,
            shards=shards,
            preserve_case=cfg.options.preserve_case,
        )
        out: Dict[str, Any] = {
            "ok": True,
            "plan": plan.to_dict(),
            "proxy_toml": render_proxy_toml(plan),
        }
        if args.get("what_if") and cfg.proxy.admin_url:
            client = ProxyAdminClient(cfg.proxy.admin_url, token=cfg.proxy.resolved_token())
            queries = [str(q) for q in (args.get("queries") or [])]
            out["what_if"] = client.sharding_what_if(sharding_section_dict(plan), queries=queries)
        return out
    finally:
        src.close()


def _h_app_impact(args: Dict[str, Any]) -> Dict[str, Any]:
    from ..assess.impact import build_app_impact
    from ..config.store import build_source_adapter, build_type_registry

    cfg = _load_cfg(args)
    reg = build_type_registry(cfg)
    src = build_source_adapter(cfg)
    src.connect()
    try:
        schema = src.introspect_schema(cfg.source.schema)
        return {"ok": True, "impact": build_app_impact(cfg, schema, reg)}
    finally:
        src.close()


def _h_diff(args: Dict[str, Any]) -> Dict[str, Any]:
    from dataclasses import asdict

    from ..validate.diff import render_diff_markdown, run_diff

    cfg = _load_cfg(args)
    rep = run_diff(
        cfg,
        sample_rows=int(args.get("sample", 0)),
        max_errors=int(args.get("max_errors", 50)),
        emit_repair_sql=bool(args.get("emit_repair_sql")),
    )
    out = asdict(rep)
    out["ok"] = bool(rep.passed)
    out["markdown"] = render_diff_markdown(rep)
    return out


# Operator (write) ------------------------------------------------------------
def _h_migrate(args: Dict[str, Any]) -> Dict[str, Any]:
    from contextlib import nullcontext

    from ..config.store import (build_source_adapter, build_target_driver,
                                build_type_registry, connect_both)
    from ..core.orchestrator import migrate as run_migrate
    from ..proxy.client import maybe_invalidate_proxy_cache
    from ..sandbox.branch import sandbox_branch_session

    cfg = _load_cfg(args)
    if "parallelism" in args:
        cfg.options.parallelism = int(args["parallelism"])
    if "batch_size" in args:
        cfg.options.batch_size = int(args["batch_size"])
    if "drop_existing" in args:
        if not isinstance(args["drop_existing"], bool):
            from ..errors import ConfigError

            raise ConfigError(
                "drop_existing must be a boolean (got {!r} ({}))".format(
                    args["drop_existing"], type(args["drop_existing"]).__name__
                )
            )
        cfg.options.drop_existing = args["drop_existing"]

    sb = args.get("sandbox_branch")
    ctx = (
        sandbox_branch_session(
            cfg,
            str(sb),
            ttl=str(args.get("branch_ttl") or "1h"),
            drop_branch=bool(args.get("drop_branch")),
        )
        if sb
        else nullcontext((cfg, None))
    )
    with ctx as (run_cfg, branch_info):
        reg = build_type_registry(run_cfg)
        src = build_source_adapter(run_cfg)
        tgt = build_target_driver(run_cfg)
        connect_both(src, tgt)
        try:
            manifest_path, run_id = _run_context(run_cfg)
            stats = run_migrate(
                src, tgt, schema=run_cfg.source.schema, registry=reg,
                drop_existing=run_cfg.options.drop_existing, preserve_case=run_cfg.options.preserve_case,
                batch_size=run_cfg.options.batch_size, prefer_copy=run_cfg.options.prefer_copy,
                cfg=run_cfg, manifest_path=manifest_path, run_id=run_id,
                parallelism=run_cfg.options.parallelism,
                chunks_per_worker=run_cfg.options.chunks_per_worker,
            )
            out = _stats_to_dict(stats)
            out["run_id"] = run_id
            if branch_info is not None:
                out["sandbox_branch"] = {
                    "branch": branch_info.branch,
                    "mode": branch_info.mode,
                    "expires_in": branch_info.expires_in,
                }
            if args.get("ai_rewrite") and int(stats.failed_chunks) == 0:
                from dataclasses import replace

                from ..plsql.adapt import adapt_procedural_schema

                def_r = list(getattr(stats, "deferred_routines", []) or [])
                def_t = list(getattr(stats, "deferred_triggers", []) or [])
                had_counts = any(
                    getattr(stats, k, 0)
                    for k in ("routines_applied", "routines_deferred", "triggers_applied", "triggers_deferred")
                )
                if def_r or def_t or not had_counts:
                    schema_ir = src.introspect_schema(run_cfg.source.schema)
                    if had_counts:
                        schema_ir = replace(schema_ir, routines=def_r, triggers=def_t)
                    proc_rep = adapt_procedural_schema(run_cfg, schema_ir, reg, tgt)
                    out["ai_procedural"] = {
                        "sandbox_mode": proc_rep.sandbox_mode,
                        "routines_verified": proc_rep.routines_verified,
                        "routines_deferred": proc_rep.routines_deferred,
                        "estimation_markdown": proc_rep.estimation_markdown or None,
                    }
            if args.get("verify_functional") and int(stats.failed_chunks) == 0:
                from ..validate.functional import run_test_functional
                from ..validate.util import effective_preserve_case

                schema_ir = src.introspect_schema(run_cfg.source.schema)
                fres = run_test_functional(schema_ir, tgt, effective_preserve_case(run_cfg, tgt))
                out["functional"] = _validation_to_dict(fres)
                out["ok"] = bool(out["ok"] and fres.passed)
            maybe_invalidate_proxy_cache(run_cfg)
            return out
        finally:
            src.close()
            tgt.close()


def _h_clone(args: Dict[str, Any]) -> Dict[str, Any]:
    from ..clone import run_clone
    from ..constants import TargetDriverKind

    cfg = _load_cfg(args)
    if args.get("target_nano"):
        cfg.target.driver = TargetDriverKind.NANO_EMBEDDED
        cfg.target.dbname = str(args["target_nano"])
    where = args.get("where") if isinstance(args.get("where"), dict) else None
    masks = args.get("masks") if isinstance(args.get("masks"), dict) else None
    stats = run_clone(
        cfg,
        where_filters=where,
        limit=int(args["limit"]) if args.get("limit") is not None else None,
        sample_pct=float(args["sample_pct"]) if args.get("sample_pct") is not None else None,
        masks=masks,
        seed=str(args.get("seed") or "a2h-clone"),
    )
    return _stats_to_dict(stats)


def _h_cutover(args: Dict[str, Any]) -> Dict[str, Any]:
    from dataclasses import asdict

    from ..proxy.cutover import run_cutover

    cfg = _load_cfg(args)
    rep = run_cutover(
        cfg,
        extract_name=args.get("extract"),
        sample_rows=int(args.get("sample", 100)),
        force=bool(args.get("force")),
        dry_run=bool(args.get("dry_run")),
    )
    return asdict(rep)


def _h_resume(args: Dict[str, Any]) -> Dict[str, Any]:
    from ..config.store import (build_source_adapter, build_target_driver,
                                build_type_registry, connect_both)
    from ..core.orchestrator import migrate as run_migrate

    cfg = _load_cfg(args)
    manifest_path, run_id = _run_context(cfg)
    if not os.path.exists(manifest_path):
        return {"ok": False, "error": "no manifest to resume at {}".format(manifest_path)}
    src = build_source_adapter(cfg)
    tgt = build_target_driver(cfg)
    connect_both(src, tgt)
    try:
        stats = run_migrate(
            src, tgt, schema=cfg.source.schema, registry=build_type_registry(cfg),
            drop_existing=False, preserve_case=cfg.options.preserve_case,
            batch_size=cfg.options.batch_size, prefer_copy=cfg.options.prefer_copy,
            cfg=cfg, manifest_path=manifest_path,
            run_id=run_id, parallelism=cfg.options.parallelism,
            chunks_per_worker=cfg.options.chunks_per_worker, do_schema=False,
        )
        out = _stats_to_dict(stats)
        out["run_id"] = run_id
        return out
    finally:
        src.close()
        tgt.close()


# Admin (CDC capture/apply + config write) ------------------------------------
def _h_extract(args: Dict[str, Any]) -> Dict[str, Any]:
    from ..cdc.engine import drop_extract, purge_applied_segments, run_extract

    cfg = _load_cfg(args)
    name = args.get("name")
    if not name:
        raise Any2HeliosError("extract requires a 'name'")
    name = str(name)
    # Lifecycle verbs mirror the CLI's --drop / --purge-applied / --refresh-tables.
    if args.get("drop"):
        r = drop_extract(cfg, name, purge_trail=bool(args.get("purge_trail")))
        r["ok"] = True
        return r
    if args.get("purge_applied"):
        r = purge_applied_segments(cfg, name)
        r["ok"] = True
        return r
    if args.get("mode") is not None:
        r = run_extract(
            cfg,
            name,
            refresh_tables=bool(args.get("refresh_tables")),
            mode=str(args["mode"]),
        )
    else:
        r = run_extract(cfg, name, refresh_tables=bool(args.get("refresh_tables")))
    r["ok"] = True
    return r


def _h_replicat(args: Dict[str, Any]) -> Dict[str, Any]:
    from ..cdc.engine import run_replicat

    cfg = _load_cfg(args)
    name = args.get("name")
    if not name:
        raise Any2HeliosError("replicat requires a 'name'")
    # Omit `reconcile_deletes` -> None -> engine picks the source-mode-aware default
    # (ON for Oracle SCN, OFF for log-based sources). An explicit value forces it.
    # Present-but-null must also mean "default" — agents commonly send explicit
    # nulls for "no preference", and bool(None) would silently force it OFF.
    _rd = args.get("reconcile_deletes")
    reconcile = None if _rd is None else bool(_rd)
    r = run_replicat(cfg, str(name), reconcile_deletes=reconcile)
    r["ok"] = True
    return r


def _h_wizard(args: Dict[str, Any]) -> Dict[str, Any]:
    """Headless config write: run the smoke test on an inline/parameterized config
    and persist it to ``output`` (the interactive prompts have no place over MCP)."""
    from ..config.store import save_config
    from ..config.wizard import smoke_test

    cfg = _load_cfg(args)
    out_path = args.get("output", "config.toml")
    report: Dict[str, Any] = {}
    smoke_ok = True
    try:
        report = smoke_test(cfg)
        cfg.capability = {
            k: v for k, v in report.items()
            if k.startswith(
                (
                    "copy",
                    "batch_",
                    "enforces",
                    "target_edition",
                    "uuidv7",
                    "gen_random_uuid",
                    "database_branches",
                    "ephemeral_branches",
                    "json_table",
                    "pg18_",
                    "available_extensions",
                    "plpgsql_overloads",
                    "mysql_psm_",
                    "transactional_ddl",
                    "bulk_load_mode",
                    "materialized_views",
                )
            )
        }
    except Any2HeliosError as e:
        smoke_ok = False
        report = {"error": str(e)}
    save_config(cfg, str(out_path))
    return {"ok": True, "written": str(out_path), "smoke_ok": smoke_ok, "report": report}


# --- catalog -----------------------------------------------------------------
def build_catalog(
    profile: str = "full",
    config_dir: Optional[str] = None,
    allowed_env_vars: Optional[frozenset[str]] = None,
) -> "ToolRegistry":
    """Construct the tool registry (``profile='full'|'compact'``) with per-tool RBAC gates."""
    cfg_props = dict(_CONFIG_PROP)
    reg = ToolRegistry(
        profile=profile,
        config_dir=config_dir,
        allowed_env_vars=allowed_env_vars,
    )

    # viewer (read-only)
    reg.add(Tool("doctor", Role.VIEWER,
                 "Report local environment: core deps + available source-DB drivers.",
                 _h_doctor, properties={},
                 title="Environment doctor", read_only=True, destructive=False, idempotent=True))
    reg.add(Tool("smoke_test", Role.OPERATOR,
                 "Connect both ends, detect edition/capabilities, round-trip a tiny COPY (creates/drops _a2h_smoke).",
                 _h_smoke_test, properties=dict(cfg_props),
                 title="Connection smoke test", read_only=False, destructive=False, idempotent=True))
    assess_props = dict(cfg_props)
    assess_props["sharding"] = {"type": "boolean", "description": "Include HeliosProxy sharding plan."}
    assess_props["shards"] = {"type": "integer", "description": "Shard count when sharding=true.", "default": 2}
    assess_props["estimate_refactor"] = {"type": "boolean", "description": "Include Markdown Refactoring Estimation Review."}
    reg.add(Tool("assess", Role.VIEWER,
                 "Inventory + type-mapping + gap/cost assessment of the source schema.",
                 _h_assess, properties=assess_props,
                 title="Assess migration", read_only=True, destructive=False, idempotent=True))
    reg.add(Tool("status", Role.VIEWER,
                 "Progress of the current/last migration run from the manifest.",
                 _h_status, properties=dict(cfg_props),
                 title="Migration status", read_only=True, destructive=False, idempotent=True))
    extracts_props = dict(cfg_props)
    extracts_props["lag"] = {
        "type": "boolean",
        "description": ("Also compute each extract's replication lag by querying the source "
                        "(PG slot vs current WAL LSN, MySQL binlog head, Oracle SCN). Off by "
                        "default so the listing needs no source connection.")}
    reg.add(Tool("extracts", Role.VIEWER,
                 "List registered CDC extracts, their capture/apply positions, dead-letter "
                 "counts, and (optionally) replication lag.",
                 _h_extracts, properties=extracts_props,
                 title="List CDC extracts", read_only=True, destructive=False, idempotent=True))
    reg.add(Tool("test", Role.VIEWER,
                 "TEST: object-inventory diff (source vs target).",
                 _h_test, properties=dict(cfg_props),
                 title="Validate structure", read_only=True, destructive=False, idempotent=True))
    reg.add(Tool("test_count", Role.VIEWER,
                 "TEST_COUNT: row counts on both sides.",
                 _h_test_count, properties=dict(cfg_props),
                 title="Validate row counts", read_only=True, destructive=False, idempotent=True))
    sample_props = dict(cfg_props)
    sample_props["sample"] = {"type": "integer",
                              "description": "Rows per table to compare (0 = all).",
                              "default": 1000}
    reg.add(Tool("test_data", Role.VIEWER,
                 "TEST_DATA: ordered, sampled row comparison + checksums.",
                 _h_test_data, properties=sample_props,
                 title="Validate row checksums", read_only=True, destructive=False, idempotent=True))
    reg.add(Tool("test_index", Role.VIEWER,
                 "TEST_INDEX: target-side FK-index sanity (catches a stale/unbackfilled "
                 "FK index).",
                 _h_test_index, properties=dict(cfg_props),
                 title="Validate FK indexes", read_only=True, destructive=False, idempotent=True))
    reg.add(Tool("test_functional", Role.VIEWER,
                 "TEST_FUNCTIONAL: verify extensions, views, routines, and triggers inside an ephemeral CoW branch.",
                 _h_test_functional, properties=dict(cfg_props),
                 title="Validate functional equivalence", read_only=True, destructive=False, idempotent=True))
    export_props = dict(cfg_props)
    export_props["proxy_config"] = {"type": "boolean", "description": "Also return a validated HeliosProxy proxy.toml string."}
    export_props["nodes"] = {"type": "array", "items": {"type": "string"}, "description": "Optional shard host:port list."}
    export_props["shards"] = {"type": "integer", "description": "Shard count when nodes is omitted.", "default": 2}
    reg.add(Tool("export", Role.VIEWER,
                 "Render the source schema to target DDL; returns the DDL text plus the "
                 "procedural review SQL (does not write server-side files).",
                 _h_export, properties=export_props,
                 title="Export target DDL", read_only=True, destructive=False, idempotent=True))

    shard_props = dict(cfg_props)
    shard_props["nodes"] = {"type": "array", "items": {"type": "string"}, "description": "Optional shard host:port list."}
    shard_props["shards"] = {"type": "integer", "description": "Shard count when nodes is omitted.", "default": 2}
    shard_props["what_if"] = {"type": "boolean", "description": "Evaluate via Proxy /api/sharding/what_if when configured."}
    shard_props["queries"] = {"type": "array", "items": {"type": "string"}, "description": "Optional sample SQL queries for what_if."}
    reg.add(Tool("sharding_plan", Role.VIEWER,
                 "Analyze schema FKs and keys to generate a HeliosProxy [sharding] plan and proxy.toml.",
                 _h_sharding_plan, properties=shard_props,
                 title="Sharding topology advisor", read_only=True, destructive=False, idempotent=True))

    reg.add(Tool("app_impact", Role.VIEWER,
                 "Analyze identifier/type/idiom changes and emit CodeKB-MCP queries for app refactoring.",
                 _h_app_impact, properties=dict(cfg_props),
                 title="Application impact analysis", read_only=True, destructive=False, idempotent=True))

    diff_props = dict(cfg_props)
    diff_props["sample"] = {"type": "integer", "description": "Rows per table (0 = all).", "default": 0}
    diff_props["max_errors"] = {"type": "integer", "description": "Max drift rows per table.", "default": 50}
    diff_props["emit_repair_sql"] = {"type": "boolean", "description": "Include idempotent repair SQL.", "default": False}
    reg.add(Tool("diff", Role.VIEWER,
                 "Cross-DB structure + row SHA-256 diff with Markdown summary and optional repair SQL.",
                 _h_diff, properties=diff_props,
                 title="Cross-DB diff", read_only=True, destructive=False, idempotent=True))
    reg.add(Tool("list_config", Role.VIEWER,
                 "Echo the resolved config (passwords redacted).",
                 _h_list_config, properties=dict(cfg_props),
                 title="List config", read_only=True, destructive=False, idempotent=True))
    reg.add(Tool("validate_config", Role.VIEWER,
                 "Validate a config loads and its runtime objects build (no I/O).",
                 _h_validate_config, properties=dict(cfg_props),
                 title="Validate config", read_only=True, destructive=False, idempotent=True))

    # operator (+ write/migrate)
    migrate_props = dict(cfg_props)
    migrate_props["parallelism"] = {"type": "integer", "description": "Override parallel workers."}
    migrate_props["batch_size"] = {"type": "integer", "description": "Override fetch/insert batch size."}
    migrate_props["drop_existing"] = {"type": "boolean", "description": "Drop and recreate existing target objects first (default: false)."}
    migrate_props["sandbox_branch"] = {"type": "string", "description": "Rehearse inside an isolated HeliosDB CoW branch."}
    migrate_props["branch_ttl"] = {"type": "string", "description": "Branch lifetime (e.g. '1h')."}
    migrate_props["drop_branch"] = {"type": "boolean", "description": "Drop sandbox branch after migrate."}
    migrate_props["ai_rewrite"] = {"type": "boolean", "description": "Translate & sandbox-verify deferred procedural objects via [llm]."}
    migrate_props["verify_functional"] = {"type": "boolean", "description": "Run CoW ephemeral-branch functional equivalence gate after migration."}
    reg.add(Tool("migrate", Role.OPERATOR,
                 "Run a full schema+data migration; returns structured stats.",
                 _h_migrate, properties=migrate_props,
                 title="Run migration", read_only=False, destructive=True, idempotent=False))
    reg.add(Tool("load", Role.OPERATOR,
                 "Load data (currently runs the full migrate).",
                 _h_migrate, properties=migrate_props,
                 title="Load data", read_only=False, destructive=True, idempotent=False))
    clone_props = dict(cfg_props)
    clone_props["target_nano"] = {"type": "string", "description": "Optional embedded .nano capsule output directory."}
    clone_props["where"] = {"type": "object", "description": "Per-table WHERE filter map."}
    clone_props["limit"] = {"type": "integer", "description": "Max rows per table."}
    clone_props["sample_pct"] = {"type": "number", "description": "Deterministic sampling percentage (0..100)."}
    clone_props["masks"] = {"type": "object", "description": "PII masking map (table.column -> strategy)."}
    clone_props["seed"] = {"type": "string", "description": "Deterministic masking/sampling seed."}
    reg.add(Tool("clone", Role.OPERATOR,
                 "Create a referentially-intact, PII-masked subset in the target or a .nano capsule.",
                 _h_clone, properties=clone_props,
                 title="Clone masked subset", read_only=False, destructive=True, idempotent=False))
    reg.add(Tool("resume", Role.OPERATOR,
                 "Resume an interrupted migration run from its manifest.",
                 _h_resume, properties=dict(cfg_props),
                 title="Resume migration", read_only=False, destructive=False, idempotent=True))

    # admin (+ CDC capture/apply + config write)
    name_props = dict(cfg_props)
    name_props["name"] = {"type": "string", "description": "Extract/replicat process name."}
    extract_props = dict(name_props)
    extract_props["refresh_tables"] = {
        "type": "boolean",
        "description": ("Adopt tables that appeared in the source since registration and "
                        "snapshot-load their current rows into the trail before their CDC "
                        "events apply. Without this, new tables are only reported, not captured.")}
    extract_props["drop"] = {
        "type": "boolean",
        "description": ("Tear the extract down: drop the PG logical slot (stops pinning WAL) "
                        "and remove the registry entry. Keeps the trail unless purge_trail.")}
    extract_props["purge_trail"] = {
        "type": "boolean",
        "description": "With drop, also delete the trail directory (a clean slate)."}
    extract_props["purge_applied"] = {
        "type": "boolean",
        "description": ("Delete fully-applied closed trail segments (never the active one, "
                        "never past the apply cursor) to reclaim disk.")}
    extract_props["mode"] = {
        "type": "string",
        "enum": ["auto", "scn", "logminer", "binlog", "logical", "mssql_cdc", "sqlite_diff"],
        "description": "Optional CDC capture mode override (e.g. 'logminer' for Oracle LogMiner)."}
    reg.add(Tool("extract", Role.ADMIN,
                 "Capture source changes into the named CDC trail, or manage its lifecycle "
                 "(refresh_tables / drop / purge_applied).",
                 _h_extract, properties=extract_props, required=["name"],
                 title="CDC extract", read_only=False, destructive=True, idempotent=False))
    rep_props = dict(name_props)
    rep_props["reconcile_deletes"] = {
        "type": "boolean",
        "description": ("Reconcile deletes via a source/target key-set diff. Omit for the "
                        "mode-aware default: ON for the Oracle SCN source (no delete "
                        "events), OFF for log-based sources (MySQL binlog / PG logical "
                        "carry explicit deletes; reconcile there is redundant and races a "
                        "keymove). Set true/false to force.")}
    reg.add(Tool("replicat", Role.ADMIN,
                 "Apply captured CDC changes from the named trail to the target.",
                 _h_replicat, properties=rep_props, required=["name"],
                 title="CDC replicat", read_only=False, destructive=False, idempotent=True))
    wiz_props = dict(cfg_props)
    wiz_props["output"] = {"type": "string", "description": "Path to write the config TOML.",
                           "default": "config.toml"}
    reg.add(Tool("wizard", Role.ADMIN,
                 "Headless config write: smoke-test a config and persist it.",
                 _h_wizard, properties=wiz_props,
                 title="Write config", read_only=False, destructive=True, idempotent=False))
    cutover_props = dict(cfg_props)
    cutover_props["extract"] = {"type": "string", "description": "Optional CDC extract name to drain during write hold."}
    cutover_props["sample"] = {"type": "integer", "description": "Row sample size per table (-1 skips).", "default": 100}
    cutover_props["force"] = {"type": "boolean", "description": "Proceed past lag/parity warnings.", "default": False}
    cutover_props["dry_run"] = {"type": "boolean", "description": "Check readiness without holding writes.", "default": False}
    reg.add(Tool("cutover", Role.ADMIN,
                 "Orchestrate zero-downtime cutover via HeliosProxy (/api/switchover + parity rollback).",
                 _h_cutover, properties=cutover_props,
                 title="Zero-downtime cutover", read_only=False, destructive=True, idempotent=False))
    return reg


class ToolRegistry:
    """Holds the tools and enforces RBAC on dispatch."""

    def __init__(
        self,
        profile: str = "full",
        config_dir: Optional[str] = None,
        allowed_env_vars: Optional[frozenset[str]] = None,
    ) -> None:
        prof = (profile or "full").strip().lower()
        if prof not in ("full", "compact"):
            raise ValueError("unknown MCP tool profile {!r} (expected 'full' or 'compact')".format(profile))
        self.profile = prof
        self.config_dir = config_dir
        self.allowed_env_vars = allowed_env_vars
        self._tools: "Dict[str, Tool]" = {}

    def add(self, tool: Tool) -> None:
        self._tools[tool.name] = tool

    def get(self, name: str) -> Optional[Tool]:
        return self._tools.get(name)

    def names(self) -> List[str]:
        if self.profile == "compact":
            return ["a2h", "a2h_list_actions"]
        return sorted(self._tools)

    def visible_to(self, principal: Principal) -> List[Tool]:
        """Underlying tools the principal's role is permitted to call."""
        return [t for t in (self._tools[n] for n in sorted(self._tools))
                if principal.role.can(t.role)]

    def list_meta(self, principal: Principal) -> List[Dict[str, Any]]:
        if self.profile == "compact":
            allowed = self.visible_to(principal)
            actions = [t.name for t in allowed]
            return [
                {
                    "name": "a2h",
                    "title": "Any2HeliosDB operations",
                    "description": (
                        "Compact gateway dispatching Any2HeliosDB migration, validation, "
                        "assessment, and CDC actions. Call a2h_list_actions for action schemas."
                    ),
                    "inputSchema": {
                        "type": "object",
                        "properties": {
                            "action": {
                                "type": "string",
                                "enum": actions,
                                "description": "Permitted Any2HeliosDB action name.",
                            },
                            "args": {
                                "type": "object",
                                "description": "Arguments passed to the selected action.",
                            },
                        },
                        "required": ["action"],
                        "additionalProperties": False,
                    },
                    "annotations": {
                        "title": "Any2HeliosDB operations",
                        "readOnlyHint": principal.role is Role.VIEWER,
                        "destructiveHint": principal.role is not Role.VIEWER,
                        "idempotentHint": False,
                        "openWorldHint": False,
                    },
                    "ttlMs": 0,
                    "cacheScope": "none",
                    "_meta": {
                        "requiredRole": Role.VIEWER.value,
                        "profile": "compact",
                        "ttlMs": 0,
                        "cacheScope": "none",
                    },
                },
                {
                    "name": "a2h_list_actions",
                    "title": "List permitted actions",
                    "description": "Return Any2HeliosDB actions and metadata permitted for the caller.",
                    "inputSchema": {
                        "type": "object",
                        "properties": {},
                        "required": [],
                        "additionalProperties": False,
                    },
                    "annotations": {
                        "title": "List permitted actions",
                        "readOnlyHint": True,
                        "destructiveHint": False,
                        "idempotentHint": True,
                        "openWorldHint": False,
                    },
                    "ttlMs": 60_000,
                    "cacheScope": "session",
                    "_meta": {
                        "requiredRole": Role.VIEWER.value,
                        "profile": "compact",
                        "ttlMs": 60_000,
                        "cacheScope": "session",
                    },
                },
            ]
        return [t.to_meta() for t in self.visible_to(principal)]

    def call(self, principal: Principal, name: str, args: Dict[str, Any]) -> Dict[str, Any]:
        """Dispatch a tool call after enforcing RBAC.

        Raises :class:`ForbiddenError` (→403) when the caller's role is below the
        tool's bar, :class:`KeyError` for an unknown tool, and propagates any
        :class:`Any2HeliosError` from the handler.
        """
        if self.profile == "compact":
            if name == "a2h_list_actions":
                return {
                    "ok": True,
                    "actions": [
                        {
                            "action": t.name,
                            "title": t.title or t.name,
                            "role": t.role.value,
                            "description": t.description,
                            "required": list(t.required),
                            "inputSchema": t.input_schema(),
                            "annotations": t.to_meta()["annotations"],
                        }
                        for t in self.visible_to(principal)
                    ],
                }
            if name == "a2h":
                payload = args or {}
                action = payload.get("action")
                if not isinstance(action, str) or not action:
                    raise Any2HeliosError("a2h requires a non-empty string 'action'")
                if action in ("a2h", "a2h_list_actions"):
                    raise KeyError("unknown action: {}".format(action))
                sub_args = payload.get("args") or {}
                if not isinstance(sub_args, dict):
                    raise Any2HeliosError("a2h 'args' must be an object")
                return self._call_direct(principal, action, sub_args)
        return self._call_direct(principal, name, args)

    def cache_hints(self, name: str, args: Optional[Dict[str, Any]] = None) -> Tuple[int, str]:
        """Return deterministic (ttlMs, cacheScope) for a tool call."""
        if self.profile == "compact":
            if name == "a2h_list_actions":
                return (60_000, "session")
            if name == "a2h" and isinstance(args, dict):
                action = args.get("action")
                if isinstance(action, str) and action in self._tools:
                    return self._tools[action].cache_hints()
            return (0, "none")
        tool = self._tools.get(name)
        return tool.cache_hints() if tool is not None else (0, "none")

    def _call_direct(
        self, principal: Principal, name: str, args: Dict[str, Any]
    ) -> Dict[str, Any]:
        tool = self._tools.get(name)
        if tool is None:
            raise KeyError("unknown tool: {}".format(name))
        if not principal.role.can(tool.role):
            raise ForbiddenError(
                "role '{}' may not call '{}' (requires '{}')".format(
                    principal.role.value, name, tool.role.value)
            )
        tok_p = _CURRENT_PRINCIPAL.set(principal)
        tok_d = _CURRENT_CONFIG_DIR.set(self.config_dir)
        tok_e = _CURRENT_ALLOWED_ENV.set(self.allowed_env_vars)
        try:
            return tool.handler(args or {})
        finally:
            _CURRENT_ALLOWED_ENV.reset(tok_e)
            _CURRENT_CONFIG_DIR.reset(tok_d)
            _CURRENT_PRINCIPAL.reset(tok_p)
