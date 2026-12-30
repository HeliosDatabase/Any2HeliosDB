"""Load/save :class:`ProjectConfig` as TOML, and build the runtime objects
(source adapter, target driver, type registry) from a config.
"""
from __future__ import annotations

import difflib
import os
import sys
import tempfile
from dataclasses import asdict, fields
from typing import Any, Dict, Optional

from ..constants import SourceDialect, TargetDriverKind
from ..errors import ConfigError
from ..sources.base import SourceAdapter
from ..target.base import TargetDriver
from ..typemap.registry import TypeRegistry
from .model import (
    CdcConfig,
    LlmConfig,
    Options,
    ProjectConfig,
    ProxyConfig,
    SourceConfig,
    TargetConfig,
)

if sys.version_info >= (3, 11):  # pragma: no cover
    import tomllib as _toml_read
else:
    import tomli as _toml_read
import tomli_w as _toml_write


def _clean(d: Dict[str, Any]) -> Dict[str, Any]:
    """Drop None values (TOML has no null) and unwrap str-Enums."""
    out: Dict[str, Any] = {}
    for k, v in d.items():
        if v is None:
            continue
        if hasattr(v, "value") and not isinstance(v, (str, int, float, bool)):
            v = v.value
        if isinstance(v, dict):
            v = _clean(v)
        out[k] = v
    return out


def to_toml_dict(cfg: ProjectConfig) -> Dict[str, Any]:
    out: Dict[str, Any] = {
        "source": _clean(asdict(cfg.source)),
        "target": _clean(asdict(cfg.target)),
        "options": _clean(asdict(cfg.options)),
        "cdc": _clean(asdict(cfg.cdc)),
        "data_type": dict(cfg.data_type),
        "modify_type": dict(cfg.modify_type),
        "capability": _clean(dict(cfg.capability)),
    }
    if cfg.proxy != ProxyConfig():
        out["proxy"] = _clean(asdict(cfg.proxy))
    if cfg.llm != LlmConfig():
        out["llm"] = _clean(asdict(cfg.llm))
    if cfg.mask:
        out["mask"] = dict(cfg.mask)
    return out


def save_config(cfg: ProjectConfig, path: str) -> None:
    """Atomically write *cfg* to *path* with restrictive 0600 permissions."""
    abs_path = os.path.abspath(path)
    parent = os.path.dirname(abs_path) or "."
    os.makedirs(parent, exist_ok=True)
    fd, tmp_path = tempfile.mkstemp(prefix=".a2h_cfg_", suffix=".tmp", dir=parent)
    try:
        try:
            os.fchmod(fd, 0o600)
        except (AttributeError, OSError):
            pass
        with os.fdopen(fd, "wb") as f:
            _toml_write.dump(to_toml_dict(cfg), f)
            f.flush()
            try:
                os.fsync(f.fileno())
            except OSError:
                pass
        os.replace(tmp_path, abs_path)
        try:
            os.chmod(abs_path, 0o600)
        except OSError:
            pass
    except BaseException:
        try:
            os.unlink(tmp_path)
        except OSError:
            pass
        raise


_STRICT_SECTIONS: Dict[str, frozenset[str]] = {
    "source": frozenset(f.name for f in fields(SourceConfig)),
    "target": frozenset(f.name for f in fields(TargetConfig)),
    "options": frozenset(f.name for f in fields(Options)),
    "cdc": frozenset(f.name for f in fields(CdcConfig)),
    "proxy": frozenset(f.name for f in fields(ProxyConfig)),
    "llm": frozenset(f.name for f in fields(LlmConfig)),
}
_FREE_FORM_SECTIONS = frozenset({"data_type", "modify_type", "mask", "capability"})
_ALLOWED_SECTIONS = frozenset(_STRICT_SECTIONS) | _FREE_FORM_SECTIONS


def _suggest(name: str, allowed: frozenset[str]) -> str:
    matches = difflib.get_close_matches(name, sorted(allowed), n=1, cutoff=0.5)
    return " (did you mean {!r}?)".format(matches[0]) if matches else ""


def _validate_config_keys(d: Dict[str, Any]) -> None:
    """Reject unknown top-level sections and unknown keys in strict sections."""
    for sec_name, sec_val in d.items():
        if sec_name not in _ALLOWED_SECTIONS:
            raise ConfigError(
                "unknown config section [{}]{}".format(
                    sec_name, _suggest(sec_name, _ALLOWED_SECTIONS)
                )
            )
        if not isinstance(sec_val, dict):
            raise ConfigError(
                "config section [{}] must be a TOML table (got {})".format(
                    sec_name, type(sec_val).__name__
                )
            )
        allowed_keys = _STRICT_SECTIONS.get(sec_name)
        if allowed_keys is None:
            continue
        for key in sec_val:
            if key not in allowed_keys:
                raise ConfigError(
                    "unknown config key '{}' in [{}]{}".format(
                        key, sec_name, _suggest(key, allowed_keys)
                    )
                )


def _bool_opt(section: Dict[str, Any], key: str, default: bool, section_name: str) -> bool:
    """Strictly parse a TOML boolean; reject strings such as ``"false"`` or ints."""
    if key not in section:
        return default
    val = section[key]
    if isinstance(val, bool):
        return val
    raise ConfigError(
        "[{}] {} must be a boolean (true/false, unquoted), got {!r} ({})".format(
            section_name, key, val, type(val).__name__
        )
    )


def _opt_bool_opt(section: Dict[str, Any], key: str, section_name: str) -> Optional[bool]:
    if key not in section:
        return None
    val = section[key]
    if isinstance(val, bool):
        return val
    raise ConfigError(
        "[{}] {} must be a boolean (true/false, unquoted), got {!r} ({})".format(
            section_name, key, val, type(val).__name__
        )
    )


def _positive_timeout(value: object, key: str) -> int:
    """Reject 0/negative connect timeouts at config load. 0 is not portable:
    pymysql raises ValueError, other drivers treat it as OS-default/infinite —
    a knob whose meaning flips per driver is worse than no knob. Minimum 1s;
    there is deliberately no infinite option (the audit's original finding was
    sources hanging forever)."""
    t = int(value)  # type: ignore[call-overload]
    if t < 1:
        raise ConfigError(
            "{} must be >= 1 second (got {}). 0/negative is not portable across "
            "drivers (pymysql rejects it; others treat it as no timeout).".format(key, t))
    return t


_CDC_MODES = ("auto", "scn", "logminer", "binlog", "logical", "mssql_cdc", "sqlite_diff")


def _cdc_mode(value: object) -> str:
    mode = str(value or "auto").strip().lower()
    if mode not in _CDC_MODES:
        raise ConfigError(
            "[cdc] mode must be one of {} (got {!r})".format(", ".join(_CDC_MODES), value)
        )
    return mode


def _copy_format(value: object) -> str:
    fmt = str(value or "auto").strip().lower()
    if fmt not in ("auto", "binary", "text"):
        raise ConfigError(
            "[options] copy_format must be 'auto', 'binary', or 'text' (got {!r})".format(value)
        )
    return fmt


def load_config(path: str) -> ProjectConfig:
    try:
        with open(path, "rb") as f:
            d = _toml_read.load(f)
    except FileNotFoundError as e:
        raise ConfigError("config not found: {} (run `a2h wizard`)".format(path)) from e
    except Exception as e:  # noqa: BLE001
        raise ConfigError("could not parse {}: {}".format(path, e)) from e

    _validate_config_keys(d)

    src = d.get("source", {})
    tgt = d.get("target", {})
    opt = d.get("options", {})
    source = SourceConfig(
        dialect=SourceDialect(src.get("dialect", "oracle")),
        host=src.get("host", "127.0.0.1"), port=int(src.get("port", 1521)),
        service_name=src.get("service_name"), sid=src.get("sid"),
        database=src.get("database"), user=src.get("user", ""),
        password_env=src.get("password_env"), password=src.get("password"),
        schema=src.get("schema"),
        thick=_bool_opt(src, "thick", False, "source"), client_dir=src.get("client_dir"),
        sysdba=_bool_opt(src, "sysdba", False, "source"),
        connect_timeout=_positive_timeout(src.get("connect_timeout", 10), "[source] connect_timeout"),
    )
    target = TargetConfig(
        driver=TargetDriverKind(tgt.get("driver", "psycopg")),
        host=tgt.get("host", "127.0.0.1"), port=int(tgt.get("port", 5432)),
        dbname=tgt.get("dbname", "postgres"), user=tgt.get("user", "postgres"),
        password_env=tgt.get("password_env"), password=tgt.get("password"),
        sslmode=tgt.get("sslmode"),
        connect_timeout=_positive_timeout(tgt.get("connect_timeout", 10), "[target] connect_timeout"),
        tenant=tgt.get("tenant"),
        branch=tgt.get("branch"),
    )
    options = Options(
        output_dir=opt.get("output_dir", "./migration_output"),
        batch_size=int(opt.get("batch_size", 1000)),
        parallelism=int(opt.get("parallelism", 4)),
        chunks_per_worker=int(opt.get("chunks_per_worker", 2)),
        prefer_copy=_bool_opt(opt, "prefer_copy", True, "options"),
        preserve_case=_bool_opt(opt, "preserve_case", False, "options"),
        drop_existing=_bool_opt(opt, "drop_existing", False, "options"),
        manifest_backend=str(opt.get("manifest_backend", "sqlite")).lower(),
        native_call_timeout_ms=int(opt.get("native_call_timeout_ms", 300_000)),
        test_data_max_errors=int(opt.get("test_data_max_errors", 10)),
        copy_format=_copy_format(opt.get("copy_format", "auto")),
        bulk_load_gucs=_bool_opt(opt, "bulk_load_gucs", True, "options"),
    )
    cdc_d = d.get("cdc", {})
    cdc = CdcConfig(
        capture_batch=int(cdc_d.get("capture_batch", 50_000)),
        apply_batch=int(cdc_d.get("apply_batch", 10_000)),
        poison_retries=int(cdc_d.get("poison_retries", 3)),
        poison_max_per_run=int(cdc_d.get("poison_max_per_run", 25)),
        trail_rotate_mb=int(cdc_d.get("trail_rotate_mb", 256)),
        txn_apply=str(cdc_d.get("txn_apply", "auto")),
        mode=_cdc_mode(cdc_d.get("mode", "auto")),
    )
    prx_d = d.get("proxy", {})
    proxy = ProxyConfig(
        admin_url=prx_d.get("admin_url"),
        admin_token_env=prx_d.get("admin_token_env"),
        admin_token=prx_d.get("admin_token"),
        hold_ms=int(prx_d.get("hold_ms", 5000)),
        max_lag_bytes=int(prx_d.get("max_lag_bytes", 0)),
        max_lag_seconds=int(prx_d.get("max_lag_seconds", 0)),
        invalidate_cache=_bool_opt(prx_d, "invalidate_cache", False, "proxy"),
        sharded=_opt_bool_opt(prx_d, "sharded", "proxy"),
    )
    llm_d = d.get("llm", {})
    llm_provider = str(llm_d.get("provider", "ollama")).strip().lower()
    if llm_provider not in ("ollama", "openai"):
        raise ConfigError(
            "[llm] provider must be 'ollama' or 'openai' (got {!r})".format(llm_d.get("provider"))
        )
    llm = LlmConfig(
        provider=llm_provider,
        base_url=str(llm_d.get("base_url", "http://127.0.0.1:11434")),
        model=str(llm_d.get("model", "qwen2.5-coder:7b")),
        api_key_env=llm_d.get("api_key_env"),
        api_key=llm_d.get("api_key"),
        max_attempts=max(1, int(llm_d.get("max_attempts", 3))),
        timeout_sec=_positive_timeout(llm_d.get("timeout_sec", 60), "[llm] timeout_sec"),
        temperature=float(llm_d.get("temperature", 0.1)),
    )
    return ProjectConfig(
        source=source, target=target, options=options, cdc=cdc, proxy=proxy, llm=llm,
        data_type=dict(d.get("data_type", {})), modify_type=dict(d.get("modify_type", {})),
        mask=dict(d.get("mask", {})),
        capability=dict(d.get("capability", {})),
    )


# --- runtime object builders -------------------------------------------------
def connect_both(first: SourceAdapter, second: TargetDriver) -> None:
    """Open *first* then *second*, closing *first* if *second*.connect() raises.

    Every two-connection command (validation, migrate/resume, the CDC replicat)
    opens the source, then the target. If the target connect fails, the source is
    already open but the caller's ``try/finally`` — which closes both — has not been
    entered yet, so the source socket leaks. On a long-running MCP server those
    half-open sources accumulate. Centralize the guard so every call site is
    leak-safe by construction.
    """
    first.connect()
    try:
        second.connect()
    except BaseException:
        try:
            first.close()
        except Exception:  # noqa: BLE001 - never mask the real connect error
            pass
        raise


def build_source_adapter(cfg: ProjectConfig) -> SourceAdapter:
    dialect = cfg.source.dialect
    if dialect is SourceDialect.ORACLE:
        from ..sources.oracle.adapter import OracleAdapter

        return OracleAdapter(cfg.source.to_dsn())
    if dialect is SourceDialect.MYSQL:
        from ..sources.mysql.adapter import MySQLAdapter

        return MySQLAdapter(cfg.source.to_dsn())
    if dialect is SourceDialect.MSSQL:
        from ..sources.mssql.adapter import MSSQLAdapter

        return MSSQLAdapter(cfg.source.to_dsn())
    if dialect is SourceDialect.POSTGRESQL:
        from ..sources.postgres.adapter import PostgresAdapter

        return PostgresAdapter(cfg.source.to_dsn())
    if dialect is SourceDialect.SQLITE:
        from ..sources.sqlite.adapter import SQLiteAdapter

        return SQLiteAdapter(cfg.source.to_dsn())
    raise ConfigError("source dialect '{}' not yet available".format(dialect.value))


def build_target_driver(cfg: ProjectConfig) -> TargetDriver:
    if cfg.target.driver is TargetDriverKind.PSYCOPG:
        from ..target.psycopg_driver import PsycopgDriver

        return PsycopgDriver(
            cfg.target.to_dsn(),
            copy_format=getattr(cfg.options, "copy_format", "auto"),
            bulk_load_gucs=getattr(cfg.options, "bulk_load_gucs", True),
            proxy_sharded=getattr(getattr(cfg, "proxy", None), "sharded", None),
        )
    if cfg.target.driver is TargetDriverKind.NANO_EMBEDDED:
        from ..target.nano_embedded import NanoEmbeddedDriver

        return NanoEmbeddedDriver(cfg.target.to_dsn())
    if cfg.target.driver is TargetDriverKind.MYSQL:
        # Heterogeneous / migrate-back: a MySQL server over the MySQL wire.
        from ..target.mysql_driver import MySQLTargetDriver

        return MySQLTargetDriver(cfg.target.to_dsn())
    # native: connect over the same wire protocol as the source so HeliosDB does
    # the dialect translation.
    if cfg.source.dialect is SourceDialect.ORACLE:
        from ..target.native_driver import NativeOracleDriver

        return NativeOracleDriver(
            cfg.target.to_dsn(), call_timeout_ms=cfg.options.native_call_timeout_ms)
    raise ConfigError(
        "native target driver for source dialect '{}' is not implemented yet "
        "(Oracle only); use the psycopg driver".format(cfg.source.dialect.value))


def build_type_registry(cfg: ProjectConfig) -> TypeRegistry:
    reg = TypeRegistry(cfg.source.dialect)
    if cfg.data_type:
        reg.apply_data_type(cfg.data_type)
    if cfg.modify_type:
        reg.apply_modify_type(cfg.modify_type)
    return reg
