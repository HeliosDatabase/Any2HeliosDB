"""Project configuration model (the modern replacement for ora2pg.conf).

Passwords are never stored in the file: each side names an environment variable
(``password_env``) resolved at runtime. A literal ``password`` is accepted only
as a dev convenience (e.g. trust targets) and should stay empty in committed
configs.
"""
from __future__ import annotations

import os
from dataclasses import dataclass, field
from typing import Dict, Optional

from ..constants import SourceDialect, TargetDriverKind
from ..errors import ConfigError
from ..sources.base import SourceDsn
from ..target.base import TargetDsn

_FORBIDDEN_SECRET_ENV_VARS = frozenset({"A2H_MCP_TOKENS", "A2H_MCP_TOKENS_FILE"})


def _resolve_password(password_env: Optional[str], password: Optional[str]) -> Optional[str]:
    if password_env:
        if password_env.strip() in _FORBIDDEN_SECRET_ENV_VARS:
            raise ConfigError(
                "refusing to resolve restricted environment variable {!r} as a database/API credential".format(
                    password_env
                )
            )
        return os.environ.get(password_env)
    return password or None


@dataclass
class SourceConfig:
    dialect: SourceDialect = SourceDialect.ORACLE
    host: str = "127.0.0.1"
    port: int = 1521
    service_name: Optional[str] = None
    sid: Optional[str] = None
    database: Optional[str] = None
    user: str = ""
    password_env: Optional[str] = None
    password: Optional[str] = None  # dev only
    schema: Optional[str] = None
    # Oracle connection options (ignored for other dialects):
    thick: bool = False             # python-oracledb thick mode (Instant Client) — for NNE servers
    client_dir: Optional[str] = None  # Instant Client lib dir (else PATH/LD_LIBRARY_PATH)
    sysdba: bool = False            # connect with SYSDBA privilege (the SYS user)
    # Seconds to wait to establish the source connection (all dialects) before
    # failing — bounds a firewalled/unreachable source instead of hanging forever.
    connect_timeout: int = 10

    def to_dsn(self) -> SourceDsn:
        return SourceDsn(
            host=self.host, port=self.port, service_name=self.service_name, sid=self.sid,
            database=self.database, user=self.user,
            password=_resolve_password(self.password_env, self.password) or "",
            schema=self.schema,
            thick=self.thick, client_dir=self.client_dir, sysdba=self.sysdba,
            connect_timeout=self.connect_timeout,
        )


@dataclass
class TargetConfig:
    driver: TargetDriverKind = TargetDriverKind.PSYCOPG
    host: str = "127.0.0.1"
    port: int = 5432
    dbname: str = "postgres"
    user: str = "postgres"
    password_env: Optional[str] = None
    password: Optional[str] = None
    sslmode: Optional[str] = None
    # Seconds to wait to establish the target connection before failing (consumed
    # by the psycopg conninfo and the native Oracle-wire driver's connect).
    connect_timeout: int = 10
    tenant: Optional[str] = None
    branch: Optional[str] = None

    def to_dsn(self) -> TargetDsn:
        return TargetDsn(
            host=self.host, port=self.port, dbname=self.dbname, user=self.user,
            password=_resolve_password(self.password_env, self.password),
            sslmode=self.sslmode, connect_timeout=self.connect_timeout,
            tenant=self.tenant, branch=self.branch,
        )


@dataclass
class Options:
    output_dir: str = "./migration_output"
    batch_size: int = 1000
    parallelism: int = 4
    # Target chunks per worker: the resumable loader splits each table into
    # ~``parallelism * chunks_per_worker`` PK-range chunks. More chunks smooth
    # per-worker skew (a bigger chunk finishing last) at the cost of more chunk
    # bookkeeping. Plan-affecting: it joins the loader's config hash so changing
    # it resets the run rather than silently mixing two chunk plans.
    chunks_per_worker: int = 2
    prefer_copy: bool = True
    preserve_case: bool = False
    drop_existing: bool = False
    # Native (Oracle-wire) target only: the per-round-trip ``call_timeout`` (ms)
    # set on the oracledb connection — a generous safety net so a bulk array-INSERT
    # never blocks forever on a stalled HeliosDB TTC response. Unused by the
    # psycopg/PG-wire path.
    native_call_timeout_ms: int = 300_000
    # Resumable-load ledger backend: "sqlite" (stdlib, zero-friction default) or
    # "nano" (embedded HeliosDB-Nano via the any2heliosdb[nano-manifest] extra —
    # dogfoods the engine; the manifest becomes a RocksDB directory).
    manifest_backend: str = "sqlite"
    # TEST_DATA row-mismatch budget: run_test_data stops after this many mismatches
    # per table so a badly-diverged table fails fast instead of hashing the whole
    # sample. Honored identically by the CLI `test-data` command and the MCP
    # `test_data` tool.
    test_data_max_errors: int = 10
    # Bulk COPY wire encoding on PG-wire targets:
    # "auto" uses FORMAT binary when the capability probe succeeds and every
    # column OID is in the verified binary-safe set; "binary" forces FORMAT binary;
    # "text" forces text COPY FROM STDIN.
    copy_format: str = "auto"
    # HeliosDB-Nano session optimizations during bulk load (best-effort
    # SET bulk_load_mode = true and SET helios.fk_validation = 'off' outside
    # chunk transactions, reset in finally).
    bulk_load_gucs: bool = True


@dataclass
class CdcConfig:
    """Tunables for the CDC spine (Extract → trail → Replicat).

    Every knob here bounds a resource the CDC pipeline would otherwise let grow
    without limit (the reason tier-2 hardening is a priority after the host OOM):

    * ``capture_batch`` — max change events a single ``extract`` cycle pulls from a
      log-based source (PG logical peek ``LIMIT`` / MySQL binlog event stop). The
      server-side cursor (slot LSN / binlog pos) is only advanced past what was
      captured, so anything beyond the cap is simply picked up next cycle. ``0``
      means "no cap" (the pre-tier-2 unbounded behaviour). The 50k default caps a
      cycle's resident change list at tens of MB rather than a whole backlog.
    * ``apply_batch`` — max trail LINES the ``replicat`` reads and applies per
      bounded chunk, advancing the apply cursor per chunk. The keymove barrier
      composes: each keymove is still flushed alone within its chunk. ``0`` means
      "read the whole slice at once" (pre-tier-2 behaviour).
    * ``poison_retries`` — how many times the replicat retries a single failing
      (non-keymove) record before moving it to ``dead_letter.jsonl`` and advancing
      past it, so one bad record can't wedge replication forever. ``0`` disables
      the dead-letter policy (a failing record raises, as before). Keymoves are
      NEVER dead-lettered — a keymove failure always fails closed. Before parking a
      record the replicat ``ping()``s the target and re-raises (cursor unmoved) if
      it is unreachable, so a transient target outage never dead-letters the whole
      backlog.
    * ``poison_max_per_run`` — a mass-poison circuit breaker: if a single replicat
      run would dead-letter MORE than this many records it raises instead (cursor
      unmoved for the offending chunk). A flood of "poison" almost always means an
      environment problem (wrong target, a schema drift) rather than genuinely bad
      data, so fail closed and let the operator look. ``0`` disables the breaker.
    * ``trail_rotate_mb`` — rotate the active trail segment once it reaches this
      many MB (closed segments become ``trail.NNNNN.jsonl``); the apply cursor
      stays a single global line index across segments, so legacy single-file
      trails keep working unchanged. ``0`` disables rotation (one ``trail.jsonl``).
    * ``txn_apply`` — per-source-transaction atomic apply. Log-based capture tags
      each record with its source-transaction id (``txn_id``); when this is enabled
      AND the target proves it services multi-statement transactions (the
      ``multi_statement_txn`` capability probe), the replicat applies each
      **keymove-free** source transaction inside ONE target ``BEGIN``/``COMMIT`` —
      so a source commit lands all-or-nothing and its intra-transaction ordering
      (e.g. a child re-point that follows a non-key parent change, or cross-table
      insert/delete order under deferrable constraints) is preserved. ``"auto"``
      (default) enables it wherever the probe confirms transactional atomicity and
      the trail carries ``txn_id`` (so pre-upgrade trails, the Oracle SCN source,
      and txn-incapable targets transparently keep the per-record keymove-barrier
      path); ``"on"`` is the same gate stated explicitly; ``"off"`` forces the
      legacy per-record apply everywhere. A source transaction that CONTAINS a
      primary-key move (a re-keyed parent) always stays on the keymove-barrier path
      regardless — atomic supersession of the barrier for keymove transactions is a
      separate, later change. See docs/cdc.md.
    """
    capture_batch: int = 50_000
    apply_batch: int = 10_000
    poison_retries: int = 3
    poison_max_per_run: int = 25
    trail_rotate_mb: int = 256
    txn_apply: str = "auto"
    # Capture mode: "auto" picks the dialect default (Oracle -> scn, MySQL -> binlog,
    # PostgreSQL -> logical, MSSQL -> mssql_cdc, SQLite -> sqlite_diff). Set
    # "logminer" with source.dialect = "oracle" for Oracle LogMiner log-based CDC.
    mode: str = "auto"


@dataclass
class ProxyConfig:
    """Optional HeliosProxy v3.3.2 control-plane and sharding settings."""

    admin_url: Optional[str] = None
    admin_token_env: Optional[str] = None
    admin_token: Optional[str] = None
    hold_ms: int = 5000
    max_lag_bytes: int = 0
    max_lag_seconds: int = 0
    invalidate_cache: bool = False
    sharded: Optional[bool] = None

    def resolved_token(self) -> Optional[str]:
        return _resolve_password(self.admin_token_env, self.admin_token)


@dataclass
class LlmConfig:
    """Optional LLM configuration for procedural migration (``--ai-rewrite``)."""

    provider: str = "ollama"
    base_url: str = "http://127.0.0.1:11434"
    model: str = "qwen2.5-coder:7b"
    api_key_env: Optional[str] = None
    api_key: Optional[str] = None
    max_attempts: int = 3
    timeout_sec: int = 60
    temperature: float = 0.1

    def resolved_api_key(self) -> Optional[str]:
        return _resolve_password(self.api_key_env, self.api_key)


@dataclass
class ProjectConfig:
    source: SourceConfig = field(default_factory=SourceConfig)
    target: TargetConfig = field(default_factory=TargetConfig)
    options: Options = field(default_factory=Options)
    cdc: CdcConfig = field(default_factory=CdcConfig)
    proxy: ProxyConfig = field(default_factory=ProxyConfig)
    llm: LlmConfig = field(default_factory=LlmConfig)
    # Ora2Pg-style overrides & PII masking rules (table.column -> strategy)
    data_type: Dict[str, str] = field(default_factory=dict)
    modify_type: Dict[str, str] = field(default_factory=dict)
    mask: Dict[str, str] = field(default_factory=dict)
    # Cached capability snapshot from the wizard's smoke test (informational).
    capability: Dict[str, object] = field(default_factory=dict)
