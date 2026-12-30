# Changelog

All notable changes to Any2HeliosDB are documented here. This project adheres to
[Semantic Versioning](https://semver.org/).

## [1.7.1] — 2026-12-30

### Changed (Behaviour Change)
- **`[options] drop_existing` now defaults to `false` (was `true`).**
  - Updated across `Options`, `load_config()`, `migrate()`, `a2h wizard`, MCP `migrate` tool docs, guides, and examples.
  - Running `a2h migrate` against a target that already contains matching tables, views, materialized views, or routines now stops **before making any changes**, names the conflicting object(s), and instructs you to set `drop_existing = true` to recreate them or run `a2h resume` to continue an interrupted load.
  - `a2h resume` continues to work with existing tables (`do_schema=False`), and `drop_existing = true` keeps its prior drop-and-recreate behaviour.

### Fixed
- **Data-safety & validation:**
  - Same-database source/target guard before DDL (`PG`, `MySQL`, `SQLite`/embedded `.nano`).
  - Always build a fresh chunk plan on schema-creating or `drop_existing = false` runs (`migrate` no longer skips loading behind stale manifest state).
  - Strict TOML config validation (unknown sections/keys with suggestions, strict booleans, mode `0600` atomic config writes, wizard overwrite prompt).
  - `row_security = off` on PostgreSQL source reads and safer `DROP TYPE/DOMAIN` conflict handling.
  - Persist deferred primary keys in the manifest on Nano bulk loads, re-apply them on `resume`, fail non-zero if PK creation fails, and verify target PK presence in `a2h test`.
  - Refuse empty/nonexistent source schemas in `migrate`, `test`, `test-count`, `test-data`, `diff`, and `cutover` unless `--allow-empty` is passed.
  - Guard `--sandbox-branch` against `main` and existing non-rehearsal branches unless `--replace-branch` is passed.
  - Reject SQLite rows with `NULL` primary keys during chunk planning; make PK comparison/sorting `NULL`-safe.
  - Skip non-numeric `MIN`/`MAX` PK bounds queries on PostgreSQL (`uuid`, `bytea`, etc.) and fall back to a single chunk on non-RLS bounds errors or non-integer SQLite values.
  - Preserve bare `numeric`/`decimal` and `character varying`/`varchar` in `parse_target_type`, accept short `table.column` `[modify_type]` keys, and fail on unmatched override keys.
  - Enforce UTC `time_zone`, strict `sql_mode`, and aware-to-UTC timestamp normalization on the MySQL target driver.
  - Safe `--sample` diff repair SQL, dialect-aware escaping, `bpchar`/JSON/type-map/reserved-word fixes, and Oracle precision handling.
- **Security & CDC v1:**
  - **Security fix:** When the source identifies itself as **HeliosDB-Nano**, `PostgresAdapter` now excludes Nano's internal tables (`_auth_*`, `_hdb_*`, and `hdb_app.*`, including `_auth_users` password hashes and `_auth_refresh_tokens` session tokens) across `migrate`, `load`, `resume`, CDC (`extract`/`replicat`), `diff`, `test`, and `test-count`, and prints which internal tables were left out. Stock PostgreSQL sources with matching table names are copied as before. In addition, `drop_existing = true` now refuses to drop or overwrite `_auth_*`, `_hdb_*`, or `hdb_app.*` in a HeliosDB-Nano target. **Action recommended:** inspect any target database previously populated from HeliosDB-Nano by an earlier version of Any2HeliosDB and remove any copied `_auth_*`, `_hdb_*`, or `hdb_app.*` tables (and rotate exposed sessions/credentials if needed).
  - Hardened MCP named configurations, token handling, and role boundaries.
  - Project-scoped replication slot ownership, quote-aware PostgreSQL logical decoding, whole-transaction SQL Server batches, Oracle LogMiner supplemental-logging checks, `trail_id` cursor tracking, and updated CDC ordering documentation.

### Known Limitations
- **Stock PostgreSQL edition detection (`A2H-20`):** Stock PostgreSQL's wire startup `ParameterStatus` `server_version` omits the `"PostgreSQL"` prefix (e.g. `"18.4 ..."`), so `detect_edition()` currently reports `"unknown"` and safely serializes chunk writes.
- **Oracle SCN-watermark CDC apply to HeliosDB-Nano** is not supported (skipped by design in `tests/integration/test_oracle_to_helios.py:203`); use stock PostgreSQL 14–18 as target for Oracle SCN CDC, or `a2h migrate` + `a2h resume` for Oracle → Nano.
- **Oracle LogMiner & SQL Server native CDC** remain marked **experimental** pending live-server verification.
- Source accounts with limited privileges may hide objects via `information_schema`; run as table/schema owner with required privileges (full privilege check and `--accept-gaps` planned for `v1.7.2`).
- Concurrent overlapping `migrate`/`resume`/`extract` runs against the same run ID or extract are not yet prevented by a per-run lock; run one instance per run ID / extract.
- PostgreSQL `SQL_ASCII` source encoding is not yet supported (`UTF-8` and `LATIN1` are supported).

## [1.7.0] — 2026-12-23

### Added
- **Oracle LogMiner & SQL Server Native CDC (`cdc/sources/oracle_logminer.py`, `cdc/sources/mssql_cdc.py`, `cdc/engine.py`, `config/`, `cli.py`, `mcp/tools.py`):**
  - Added `[cdc] mode` (`auto | scn | logminer | binlog | logical | mssql_cdc | sqlite_diff`), CLI `a2h extract --mode`, and MCP `extract.mode`.
  - Implemented `OracleLogMinerSource` (`DBMS_LOGMNR` / `V$LOGMNR_CONTENTS`) with quote-aware `parse_logminer_redo` (`INSERT`/`UPDATE`/`DELETE`, `TO_DATE`/`TO_TIMESTAMP`/`HEXTORAW`/`EMPTY_CLOB`/`EMPTY_BLOB`, PK-move `before_key`, `ROWID` stripping), `<dbid>:<resetlogs_change#>` `epoch.id` safety, supplemental-logging guard, `txn_id` + `txn_end`, and lag reporting.
  - Implemented `MssqlCdcSource` (`cdc.fn_cdc_get_all_changes_*` with `'all update old'`) pairing before/after update rows (including PK-move `before_key`), merging cross-table transactions in LSN order, persisting `trail/<name>/mssql_lsn.pos` atomically, verifying `is_cdc_enabled = 1`, and reporting `lsn_behind` lag.
  - Updated `_LOG_BASED_DIALECTS` and `_default_reconcile_deletes` to default delete reconciliation OFF for `mssql` and Oracle `logminer`.
- **Materialized View Dependency Ordering & Partition Review DDL (`emit/ddl.py`, `plsql/procedural.py`, `core/export.py`, `core/orchestrator.py`):**
  - Ordered materialized views topologically via `_order_views()` and applied `_portable_view()` before emitting/executing `CREATE MATERIALIZED VIEW`.
  - Added `render_partition_ddl()` and emitted declarative partition blueprints inside `.review.sql` for partitioned source tables.
- **MCP `2026-07-28` Stateless Compliance, Smithery & Ora2Pg Proof Kit (included from `a5ad97a`):**
  - Added `2026-07-28` protocol negotiation and `server/discover`, `smithery.yaml`, `demos/ora2pg-successor/`, `.github/workflows/migration-proof.yml`, and subprocess CLI entrypoint tests.

### Fixed
- Added `PyYAML>=6.0` to `[project.optional-dependencies].dev` in `pyproject.toml`, restoring green `CI` test collection (`tests/unit/test_cli_entrypoints.py`) across Python `3.9`, `3.11`, and `3.13`.
- Upgraded GitHub Actions workflows and the composite diff Action to Node 24-native action releases (`actions/checkout@v6`, `actions/setup-python@v6`, `actions/upload-artifact@v7`, `actions/download-artifact@v8`).

## [1.6.0] — 2026-12-16

### Added
- **HeliosDB-Nano `5.3` Capability Probes (`target/capability.py`, `target/base.py`, `target/nano_embedded.py`):**
  - Added live probes for `pg18_extensions` + `available_extensions` (`pg_available_extensions` + scalar feature canaries for `pgcrypto`, `pg_trgm`, `postgis`), signature-keyed `plpgsql_overloads`, native `mysql_psm_native`, rollback-verified `transactional_ddl`, `ephemeral_branches` (`CREATE EPHEMERAL DATABASE BRANCH`), and `bulk_load_mode`.
  - Synced probed capability caching cleanly through `a2h wizard` and offline `a2h export` (`build_ddl`).
- **Wave 5C `SstFileWriter` Bulk `COPY` & Transactional DDL Pipeline (`core/orchestrator.py`, `emit/ddl.py`, `target/psycopg_driver.py`):**
  - Reordered migration DDL to run secondary `CREATE INDEX`, `ADD FOREIGN KEY`, routines, views, materialized views, and triggers **after** bulk `COPY` data load (and deferred `ADD PRIMARY KEY` on Nano `5.3` when `alter_add_pk` and `bulk_load_mode` are supported) so large loads enter Nano `5.3`'s zero-index `SstFileWriter` path.
  - Enabled autocommit fast-batch `COPY` in `PsycopgDriver.copy_rows()` for Nano `bulk_load_mode` sessions, and wrapped `transactional_ddl` schema phases with savepoint-safe execution.
- **Native PostgreSQL Full-Graph Introspection & Replay (`sources/postgres/adapter.py`, `plsql/deps.py`, `typemap/defaults.py`):**
  - Extracted `pg_extension`, `pg_type` (`ENUM`, `DOMAIN`, standalone `COMPOSITE`), `pg_matviews`, `pg_proc` routines (stock PG `pg_get_functiondef` + Nano `5.3` catalog fallback), `pg_trigger` triggers, and `pg_depend` OID edges while filtering out `deptype = 'e'` extension-owned objects.
  - Preserved `USER-DEFINED` and `ARRAY` column types (with recursive `[]` mapping in `map_postgresql_type`), ordered routines via `pg_depend` OID + body dependency graph + `partition_routines_for_tables`, and quarantined same-name overload collisions cleanly when `plpgsql_overloads = false`.
- **Native MySQL / MariaDB PSM, Trigger & Event Pipeline (`sources/mysql/adapter.py`, `plsql/mysql_psm.py`, `sandbox/ephemeral.py`):**
  - Introspected `information_schema.ROUTINES`, `TRIGGERS`, and `EVENTS` via `SHOW CREATE`.
  - Upgraded `split_sql_statements` with `DELIMITER`, `#` comment, backtick, and `BEGIN ... END` compound block depth tracking.
  - Added deterministic `DEFINER=`/`DELIMITER` stripping, fallback PL/pgSQL transpilation (`transpile_mysql_psm_to_plpgsql`), and `CREATE EVENT` → `.events.cron` schedule manifest emission, reserving `--ai-rewrite` strictly for uncompiled/deferred objects (`SONAME`, `PREPARE ... FROM`, unbound PG-wire result-set procedures).
- **Ephemeral CoW Branch Functional Equivalence Gate (`validate/functional.py`, `proxy/cutover.py`, `cli.py`, `mcp/tools.py`):**
  - Added `run_test_functional` (`ValidationType.TEST_FUNCTIONAL`), `a2h test-functional`, `a2h migrate --verify-functional`, and MCP viewer tool `test_functional` to execute views, materialized views, non-null typed `SELECT fn(...)` / `CALL proc(...)` calls, and trigger DML checks inside `CREATE EPHEMERAL DATABASE BRANCH` (or savepoint-rolled-back txn on stock PG).
  - Integrated `functional_passed` into `a2h cutover` (`run_cutover`), rolling back automatically on parity or functional regression.

## [1.5.0] — 2026-12-11

### Added
- **HeliosDB-Nano `v5.0.1` capability & fast-path support:**
  - Wired `PsycopgDriver` for OID-verified **binary `COPY FROM STDIN`** (`WITH (FORMAT binary)` + `cp.set_types(oids)`) when `copy_binary = true` and `[options].copy_format = "auto"|"binary"`, falling back seamlessly to text `COPY` for non-binary-safe wire types.
  - Added session-scoped Nano bulk-load GUC optimization (`[options].bulk_load_gucs = true`): best-effort `SET bulk_load_mode = true` and `SET helios.fk_validation = 'off'` outside chunk transactions, restoring in `finally`.
  - Added capability-gated multi-row `INSERT ... ON CONFLICT (...) DO UPDATE` and batched `DELETE` in `PsycopgDriver.upsert` / `delete_keys` (250 rows/stmt when `batch_upsert = true`).
  - Expanded live capability probes for `batch_upsert`, `alter_add_pk` (`ALTER TABLE ... ADD PRIMARY KEY`), `uuidv7()`, `JSON_TABLE`, and TTL database branches (`CREATE DATABASE BRANCH ... WITH (expires_in = ..., label = ...)`).
  - Promoted `heliosdb_nano.EmbeddedDatabase` from manifest-only storage into first-class **`TargetDriverKind.NANO_EMBEDDED`** (`target.driver = "nano_embedded"`) for zero-TCP writes into local `.nano` RocksDB directories (`heliosdb-nano-embedded >= 5.0.1`).
- **MCP ecosystem & CodeKB-MCP `v0.3.0` parity:**
  - Updated MCP `initialize` version negotiation (`2025-06-18`, `2025-03-26`, `2024-11-05`), added standard MCP `title` + `annotations` (`readOnlyHint`, `destructiveHint`, `idempotentHint`, `openWorldHint`), and enforced `additionalProperties: false` across all tool schemas.
  - Added `--tool-profile compact|full` (exposing single-tool `a2h(action, args)` + `a2h_list_actions` with per-action RBAC enforcement) and refused non-loopback HTTP binds by default unless `--allow-non-loopback` or `A2H_ALLOW_NON_LOOPBACK_HTTP=1`.
  - Added constant-time Bearer token comparison (`hmac.compare_digest`), Official MCP Registry (`server.json` + `mcp-name` ownership token), `glama.json`, `.claude-plugin/plugin.json` + `skills/any2heliosdb/SKILL.md`, and multi-arch `Dockerfile`.
- **HeliosProxy `v3.3.2` sharding, cutover & branch rehearsal:**
  - Auto-detected Proxy & sharding via `EXPLAIN (HELIOS, FORMAT JSON) SELECT 1`, added `SET helios.tenant` / `USE BRANCH` session pinning, forced `CopySplit` text `COPY` for sharded tables + literal `INSERT` broadcast for `reference`/`local` tables, and prefixed keyless/range `DELETE`s with `/*helios:shard=all*/`.
  - Added `[proxy]` config (`admin_url`, `admin_token_env`, `hold_ms`, `max_lag_bytes`, `max_lag_seconds`, `invalidate_cache`, `sharded`), `ProxyAdminClient`, post-load/CDC cache invalidation, `a2h cutover` + MCP `cutover` with automatic parity-failure rollback, `a2h assess --sharding`, `a2h export --proxy-config`, MCP `sharding_plan`, and `a2h migrate --sandbox-branch` (`--branch-ttl`, `--drop-branch`/`--keep-branch`, `--auto-drop`).
- **SQLite source, community wedges & v2.0 procedural branch rewrite:**
  - Added zero-dependency **`sqlite`** 5th source dialect (`SQLiteAdapter` + `map_sqlite_type` + `SqliteSnapshotSource` CDC `sqlite_diff` + wizard/doctor support) and **`a2h demo`** (<1s zero-setup end-to-end showcase including a live `4I/1U/1D` CDC cycle and final `a2h diff` parity gate).
  - Added standalone **`a2h diff`** (`text|json|markdown|junit`, `--emit-repair-sql`), MCP `diff`, and `.github/actions/any2heliosdb-diff/action.yml`.
  - Added **`a2h clone`** (`--where`, `--limit`, `--sample-pct`/`--sample`, `--mask`, `--target-nano`) + MCP `clone` for referentially-intact PII-masked subset capsules.
  - Added **`a2h app-impact`** (`CodeKB-MCP` query handoff) + MCP `app_impact`, and implemented the v2.0 AI procedural pipeline (`llm/backend.py`, `plsql/deps.py`, `plsql/adapt.py`, `sandbox/ephemeral.py` with `nano_branch_hybrid` verification for Nano `5.0`, `assess/estimation.py`) behind `--ai-rewrite` and `--estimate-refactor`.
- **Assessment & UX improvements:**
  - Wired weighted `plsql.cost` construct scoring into `assess/report.py` (`routine_costs`, schema & per-table `table_readiness` %, enterprise `licensing_flags`), added `cached_target_edition()`, hydrated offline `build_ddl()` from cached `[capability]` (`uuidv7` / `gen_random_uuid` / edition), and upgraded `render_html()` into a self-contained executive migration scorecard.
  - Added `--format / -f` (`text|json|html`) to `a2h report`, `postgresql` source + `mysql` / `nano_embedded` targets + `output_dir` prompt to `a2h wizard`, `mysql-replication` and `heliosdb_nano` checks to `a2h doctor`, and Python `3.13` classifier + `/llms.txt`.
- **Prior unreleased `main` hardening (since `v1.4.0`):**
  - P0 CDC data-loss fixes (atomic binlog posfile, unchanged-TOAST preservation, PK-move barrier + epoch tracking), Tier-2 bounded CDC capture/apply, poison dead-letter policy, trail rotation, slot teardown lifecycle, per-source-transaction atomic apply (`txn_apply = "auto"`), streaming row-hash validation, resume drift + salvage mode, `chunks_per_worker`, timeout tunables, and MCP `export` + `test_index`.

### Fixed
- Anchored Nano version-banner parsing (`parse_nano_version`) explicitly to `HeliosDB Nano <X.Y.Z>` in both `target/base.py` and `cdc/engine.py` so PostgreSQL compatibility prefixes never shadow the Nano version.
- Replaced raw string splitting of `new-tuple:` / `old-key:` in PostgreSQL `test_decoding` `UPDATE` parsing (`cdc/sources/postgres_logical.py`) with quote- and bracket-aware scanning.
- Align public documentation to runnable targets (**HeliosDB-Nano `v5.0.1`**, **Stock PostgreSQL `14–18`**, and **MySQL 8** migrate-back).

## [1.4.0] — 2026-07-04

### Added
- **Topological view ordering on `export` and `migrate`.** Views are now emitted in
  dependency order, so a view that selects from another view is created *after* its
  referent — PostgreSQL and HeliosDB both require the referent to exist at CREATE
  time. Previously views were emitted in source-catalog (typically name) order, so
  a dependent view sorted ahead of its parent failed to create. Detection is by
  whole-word view-name occurrence in each definition (schema-qualified references
  included); self/recursive views aren't treated as a self-dependency, and any
  reference cycle keeps its original order. Independent views stay in source order.
- **Embedded HeliosDB-Nano as an optional manifest backend** (`[options]
  manifest_backend = "nano"`). The resumable-load ledger — runs / tables / chunks /
  watermarks — can now run on an in-process HeliosDB-Nano (RocksDB) store instead
  of the stdlib `sqlite3` default, dogfooding the engine on a2h's own state. Opt in
  with the `any2heliosdb[nano-manifest]` extra (`heliosdb-nano-embedded`); **SQLite
  stays the zero-friction default** (no extra dependency). The SQLite manifest is a
  file (`manifest.db`); the Nano manifest is a directory (`manifest.nano`), so the
  two never collide and the backend is auto-detected on read.
  - The multi-threaded loader opens a fresh ledger handle per chunk; since RocksDB
    is single-writer, all writer handles in a process share one locked, refcounted
    connection, while the target writes still parallelize. `a2h status` / `a2h
    monitor` open read-only (auto-detecting the backend) and re-open per refresh so
    the live monitor sees fresh progress while a migrate holds the writer.
  - Manifest SQL is now portable across both backends (`ON CONFLICT` upserts;
    `total_chunks` maintained by count-then-set rather than a subquery).
  - Validated end-to-end: a real PostgreSQL → PostgreSQL migrate on the Nano
    backend, plus a 1.2 M-row mid-load `SIGKILL` followed by `a2h resume` that
    recovered and finished with zero duplicate rows.

## [1.3.0] — 2026-06-29

### Added
- **Oracle thick-mode + SYSDBA connection options.** `[source] thick = true` (with
  optional `client_dir`, or env `$A2H_ORACLE_THICK` / `$ORACLE_CLIENT_DIR`) connects
  through the Oracle Instant Client — required for servers that mandate **Native
  Network Encryption / Data Integrity**, which thin mode cannot do (`DPY-3001`).
  `[source] sysdba = true` connects with SYSDBA (for the `SYS` user). **Thin mode
  (pure-Python, no client, no external deps) remains the default.** Oracle connect
  failures now print an actionable hint for the NNE and SYS cases.

## [1.2.0] — 2026-06-29

### Added
- **`a2h mcp auth`** — generate a cryptographically-strong Bearer token straight
  into a private (`0600`) token file the MCP server reads (`--tokens-file` /
  `$A2H_MCP_TOKENS_FILE`, default `~/.config/a2h/mcp-tokens`). Keeps the secret off
  the command line and out of the project config; supports `--role`, append vs
  `--rotate`, and `--show`. (The MCP server was already HTTP + Bearer + RBAC and
  refuses to start on HTTP with no tokens.)

## [1.1.0] — 2026-06-28

### Added
- **PostgreSQL logical-decoding CDC source** (`cdc/sources/postgres_logical.py`):
  true log-based change capture via the built-in `test_decoding` plugin, read over
  plain SQL (peek → persist to trail → advance the slot, so a crash re-reads
  rather than loses changes). Emits real INSERT/UPDATE/**DELETE** records, so the
  source-agnostic replicat applies deletes natively — enabling zero-downtime
  PostgreSQL → HeliosDB CDC migration.
- **Parallel data load on HeliosDB-Nano ≥ 3.60.7** — the release that fixes Nano's
  concurrent-write stall. Older Nano and Lite continue to load serially
  automatically.
- asciinema demo casts under `docs/demos/` — Pagila (PostgreSQL) and Oracle, each
  a one-shot migrate and a zero-downtime CDC migration.

### Fixed
- The parallel loader no longer hangs on targets that block concurrent write
  transactions (older Nano / Lite): it serializes the load automatically, with a
  warning, instead of deadlocking.
- `PsycopgDriver.delete_keys` now returns the rows **actually** deleted (summed
  `rowcount`) rather than the number of keys attempted, so a target that silently
  no-ops a delete surfaces as a count shortfall the validation can catch.

### Notes
- Re-validated end-to-end against **HeliosDB-Nano 3.60.7**, which resolves five
  engine issues surfaced by a2h (concurrent-write stall, multi-table DROP,
  timestamptz→TIMESTAMP cast, DECIMAL-PK DELETE, BYTEA NUL handling). a2h's CDC
  timestamp normalization is retained for compatibility with older CDC-capable
  Nano (≥ 3.58.5).

## [1.0.0] — 2026-06-26

First stable release. The v1.0.0 primary target — fully migrate **Oracle →
(PostgreSQL + HeliosDB-Nano)** — is validated end-to-end (schema, data,
sequences, views, PK/FK/CHECK constraints, FK-indexes), including a
million-row chunked/parallel load with crash-resume, and hardened through a
three-round gpt-5.5 (xhigh) adversarial review (final verdict: safe to tag).

### Added
- **Oracle procedural & advanced objects are now visible (v1.0.0 "Option A").**
  The Oracle source adapter introspects stored **routines** (PROCEDURE / FUNCTION
  / PACKAGE), **triggers**, **materialized views**, and detects **partitioned
  tables** — previously none of these were seen, so `a2h assess` under-reported a
  schema (e.g. "0 routines" for a package-heavy DB). They are now:
  - **counted** in `a2h assess` / SHOW_REPORT and folded into the person-day cost,
  - **gap-reported** (one `DEGRADED` gap each — the data migration still succeeds),
  - written verbatim to a **`<schema>.review.sql`** companion by `a2h export` for
    manual porting.
  These objects are **not auto-translated** (the thin-tool bar); PL/SQL →
  PL/pgSQL auto-translation is the **v2.0.0** roadmap (see
  `docs/reference/oracle-object-support.md`). A materialized view's container
  table is excluded from the migrated table set (it's handled as an mview).
  Validated on a rich Oracle HR schema (procedure, function, package, trigger,
  materialized view, range-partitioned table) → PostgreSQL: data tier migrates
  (incl. the partitioned table as a flat table) with TEST_COUNT/TEST_DATA 4/4,
  while the six procedural/advanced objects are surfaced for review.

### Fixed
- **Pre-1.0 hardening from a multi-round adversarial review** (gpt-5.5, xhigh):
  - Oracle chunked load + resume now read **one consistent snapshot** (`AS OF SCN`,
    captured at plan time and reused across resume); falls back to a current read
    (with a warning) if a table's DDL is newer than the snapshot.
  - Oracle `[schema.]seq.NEXTVAL` column defaults translate to `nextval('seq')`
    (preserve-case aware), so Oracle 12c+ sequence-default columns migrate to
    PostgreSQL/Nano with a working auto-increment default.
  - Oracle source identifiers (incl. chunk predicates) double an embedded `"`
    (no invalid-SQL / injection on a legally quoted column name).
  - A real Oracle `CHECK` ending in `IS NOT NULL` is preserved; only a
    system-generated single-column NOT NULL check (confirmed via column-nullability
    metadata) is skipped.
  - `TEST_DATA` row checksums are length-framed (no delimiter-collision false
    negative); native `load_range`/`upsert` are atomic (DELETE+INSERT in one
    transaction); the resume manifest carries a config fingerprint (incl. target
    user) so a reused run can't trust stale chunks; the COPY-file export codec
    encodes `bytea` hex and fail-closes on an embedded NUL.

## [0.9.5] — 2026-06-26

### Added
- **PostgreSQL-source sequence migration.** The PG source adapter now
  introspects sequences (`pg_sequences`, falling back to
  `information_schema.sequences`) and preserves each SERIAL/IDENTITY column's
  `DEFAULT nextval('seq')` (normalized to a bare, schema-unqualified reference).
  Each target sequence's `START` is set to the *next* value the source would
  produce (read from live `last_value`/`is_called`) so post-migration inserts
  resume past the loaded rows instead of colliding. Sequences are now created
  **before** tables so a `DEFAULT nextval` resolves at `CREATE TABLE` time, and
  the emitter carries the source `CACHE` size. The Oracle/MySQL emitters skip a
  PG `nextval()` default (those dialects spell auto-increment differently), so
  migrate-back is unaffected. Validated Pagila → HeliosDB-Nano 3.60.0: all 13
  sequences created with correct resume points and a working `DEFAULT nextval`
  (insert without the PK auto-increments), TEST_COUNT/TEST_DATA/TEST_INDEX 15/15.

### Fixed
- **Native (Oracle-wire) TIMESTAMP fractional seconds dropped.**
  python-oracledb defaults a `datetime` bind to `DB_TYPE_DATE` (7-byte, no
  fractional seconds), truncating sub-second precision client-side before it
  reaches HeliosDB. The native driver now binds datetime positions as
  `DB_TYPE_TIMESTAMP` (`setinputsizes`), so `TIMESTAMP(6)` values round-trip
  exactly. Completes the native Oracle → HeliosDB-Full path (TEST_DATA 0
  mismatches incl. BLOB/RAW/fractional-TIMESTAMP).

## [0.9.4] — 2026-06-25

### Fixed
- **Native (Oracle-wire) target: a successful migration could hang on close.**
  After a native `migrate` finished and committed, the driver's `close()` blocked
  in oracledb's `Protocol._reset` because HeliosDB-Full does not answer the
  graceful logoff/close handshake — the data was already persisted, but the run
  never returned. `close()` is now best-effort (caps the close wait at 5s and
  swallows close-handshake errors), and `connect()` sets a generous per-call
  timeout (300s) so a stalled bulk array-INSERT round-trip fails fast rather than
  blocking forever. A native Oracle → HeliosDB-Full migrate now completes.
- **Validators read zero rows from a native (Oracle-wire) target.** The native
  path keeps source-case identifiers (e.g. `"DEPARTMENTS"`), but `test-count` /
  `test-data` / `test-index` folded names to lowercase and queried a wrong-cased
  relation, reporting an empty target that in fact held the data. They now derive
  the effective identifier case the same way the migration does
  (`keep_source_case = preserve_case OR oracle-dialect`), rendering names exactly
  as the migration created them. TEST_COUNT and TEST_INDEX now pass on a native
  Oracle → HeliosDB-Full migrate. (TEST_DATA on DATE/TIMESTAMP/RAW columns is
  gated on a HeliosDB-Full TTC read-path type-tagging fix, tracked separately —
  the data is stored correctly; only the read-back column metadata is wrong.)
- **`a2h test-index` false positive on HeliosDB-Nano** (and any target that can't
  evaluate a nested scalar subquery with a cast). The check compared an
  index-eligible count against an index-defeated
  `col::text = (SELECT min(col))::text` count, but Nano can't materialise that
  nested cast-subquery and returned NULL — which the check misread as a mismatch
  (it reported a stale FK index where none existed). Rewritten to a portable,
  fail-safe form: ground-truth per-value counts come from a `GROUP BY` (no cast,
  no nested subquery, no bind params), and the most-common value's true count is
  compared against an index-eligible equality lookup; a column whose probe errors
  or whose sample value can't be rendered is skipped (DEGRADED), never failed.
  Validated: Oracle → HeliosDB-Nano 3.58.5 and Oracle → stock PostgreSQL both clean.

## [0.9.3] — 2026-06-24

### Added
- **`a2h test-index` — target-side FK-index sanity check** (`TEST_INDEX`). For
  each foreign-key column it compares an index-eligible equality count
  (`WHERE col = (SELECT min(col) …)`) against an index-defeated full-scan count
  (`WHERE col::text = (…)::text`); a mismatch means the target answered the
  lookup from a stale/empty index — e.g. an FK index auto-created by
  `ADD FOREIGN KEY` but not backfilled from rows loaded before the FK was added
  (the class of bug fixed in HeliosDB-Nano 3.58.5). Standard `test-data` can't
  catch it because it never filters or joins on an FK column. Target-only,
  type-agnostic (`::text` defeat), exits non-zero on a mismatch so it gates CI.
  Validated against Sakila → stock PostgreSQL: real FK columns probed
  (e.g. `film_category.category_id` 64 = 64 over 1,000 rows), no false alarms.

## [0.9.2] — 2026-06-24

### Fixed
- **MySQL → PostgreSQL view-body translation** (reported via Sakila `staff_list`
  / `customer_list`): a backtick-quoted alias containing a space (or a reserved
  word / mixed case) was emitted **unquoted** — ``AS `zip code` `` became the
  invalid `AS zip code` — because the MySQL adapter stripped *all* backticks. The
  adapter now preserves backtick quoting (dropping only the schema qualifier),
  and the view-body translator renders each identifier through the shared quoter
  (`AS "zip code"`; a plain `lower_snake` name stays bare). MySQL scalar
  `IF(c, a, b)` is translated to `CASE WHEN c THEN a ELSE b END` (balanced-paren,
  quote-aware argument split, nested-`IF` safe). And `a2h export` now applies the
  same target-dialect view translation that `migrate` does, so an exported view
  is valid target SQL instead of raw source SQL. Validated end-to-end: Sakila →
  stock PostgreSQL 16, `staff_list` / `customer_list` create and query cleanly.
- **MySQL `GROUP_CONCAT` → PostgreSQL `string_agg`** (Sakila `film_list`,
  `nicer_but_slower_film_list`, `actor_info`): `GROUP_CONCAT([DISTINCT] expr
  [ORDER BY ...] [SEPARATOR s])` now becomes `string_agg((expr)::text, s [ORDER
  BY ...])` — MySQL's default `,` separator is supplied, the value is cast to
  text so non-text columns aggregate, multi-arg forms wrap in `concat(...)`, and a
  nested `GROUP_CONCAT` in a subquery (with its own ORDER BY / SEPARATOR) is
  translated too. Where MySQL combines `DISTINCT` with an `ORDER BY` over a
  different column (which PostgreSQL rejects), a2h orders by the aggregated value
  instead (valid + deterministic). Validated: Sakila → stock PostgreSQL 16 — all
  three views create and query (997 / 997 / 200 rows).
- **Loose MySQL `GROUP BY` → strict PostgreSQL `GROUP BY`** (Sakila
  `sales_by_store`): MySQL (with `ONLY_FULL_GROUP_BY` off) allows selecting
  columns that are neither aggregated nor grouped; PostgreSQL rejects them. a2h
  now appends each qualified, non-aggregate SELECT column reference to the
  `GROUP BY` (aggregated columns skipped, already-grouped columns not duplicated,
  only the outermost query touched). With this, **all 8 Sakila views migrate to
  stock PostgreSQL**.

### Changed
- **Minimum HeliosDB-Nano version pinned to 3.58.5** (was 3.58.3). Nano 3.58.5
  fixes a silent data-correctness bug where the index auto-created by `ALTER
  TABLE … ADD FOREIGN KEY` was not backfilled from existing rows — so an
  index-driven lookup or join on an FK column (after the load-then-add-FK
  migration order) could return too few rows while a full scan returned the
  correct data. The capability gate and compatibility doc now require ≥ 3.58.5.

## [0.9.1] — 2026-06-24

### Added
- **`a2h monitor` — live full-screen migration dashboard.** A new command that
  reads the run manifest READ-ONLY (sqlite WAL allows a concurrent reader) and
  renders a Rich full-screen view of an in-progress (or finished) run: per-table
  status, chunks loaded/total, rows loaded, a progress bar, and **volume left**,
  plus roll-up totals (tables done, overall %, aggregate volume left, elapsed,
  ETA). `a2h monitor -c <cfg>` attaches to the exact run a concurrent
  `a2h migrate -c <cfg>` is writing; `--once` renders a single frame for
  non-TTY/CI. The loader now records a source row estimate (one `count(*)` per
  table at plan time, guarded) so volume-left and ETA are meaningful.
  Demonstrated live on a 49,636-row PostgreSQL → PostgreSQL Pagila migration
  (done-counter climbing, volume-left counting down, in-flight tables shown).
- **Stock PostgreSQL as a first-class target.** The `psycopg` driver already
  speaks the PostgreSQL wire protocol, so pointing `[target]` at a real
  PostgreSQL server migrates Oracle/MySQL/SQL-Server → PostgreSQL (a2h as a
  straight Ora2Pg replacement, not only → HeliosDB). The capability probe now
  recognises a stock-PostgreSQL banner (`Edition.POSTGRES`) instead of
  `unknown`, and the wizard names PostgreSQL as a valid target. Validated
  **Oracle → PostgreSQL 16** end-to-end (migrate + test-count + test-data,
  including the Oracle sequence — which real PostgreSQL creates natively).
- **View translation on the PG-wire path** (#36). A source view's body is run
  through the dialect rewriter (NVL/DECODE/SYSDATE/ROWNUM/seq.NEXTVAL/`(+)`) so an
  Oracle/MySQL view doesn't reach the target as raw source SQL (native-Oracle and
  MySQL targets keep the source body).

### Fixed (hardening against stock PostgreSQL — HeliosDB's leniency had masked these)
- **BOOLEAN column defaults** translate to boolean literals: a MySQL
  `TINYINT(1)`→`BOOLEAN` column with `DEFAULT 1/0` was emitted as `BOOLEAN
  DEFAULT 1`, which strict PostgreSQL rejects → now `DEFAULT true/false`.
- **Boolean comparisons in views** (`WHERE <boolcol> = 1`) are normalized to
  `= true/false` for the schema's actual BOOLEAN columns, so a MySQL view migrates
  to strict PostgreSQL.
- **Schema-unique index names**: Oracle/MySQL allow the same index name on
  different tables; PostgreSQL-family targets require it unique, so the second
  index was skipped — now deduped (table-prefixed, then a counter).
- **Sequence idempotency**: `drop_existing` now drops sequences too, so a re-run
  re-creates them cleanly instead of warning "already exists".
- **Silent data loss on `drop_existing` re-migrate** (data correctness): a
  re-migration recreated the tables empty, but the resume manifest still marked
  the chunks `LOADED`, so the loader skipped them and reported stale success.
  `drop_existing` now resets the run's chunk state (while `resume` still
  continues from the manifest), so the recreated tables are always reloaded.
- **CDC Nano gate → 3.58.3** (the `E'…'` literal fix makes bytea `ON CONFLICT`
  upserts correct).

### Validated
- **The HeliosDB-Full target gaps surfaced in v0.9.0 are now fixed in Full
  `main` and confirmed end-to-end through a2h** (Full rebuilt from `main`,
  PG-wire): an Oracle sequence (`EMP_SEQ`) migrates as a real `CREATE SEQUENCE`
  with its value preserved — `nextval` returns 100, no degrade-to-warning
  (**#44**); `sum(<const>)` is correct on a multi-row table — `sum(1)` = row
  count, `sum(5)` = 5×rows (**#42**); and the psycopg3 extended-protocol path
  (PK-sampled parameterized `TEST_DATA`) runs with no SELECT desync (**#22**).
  Oracle HR → Full end-to-end: `TEST_COUNT` 3/3 matched, `TEST_DATA` 0
  mismatches across all tables.

## [0.9.0] — 2026-06-23

Migration-correctness milestone: the HeliosDB-Full composite-PK count bug is
fixed (so row-count validation is trustworthy), a full adversarial review
hardened the tool end-to-end, and AI-agent administration (MCP) shipped.

### Added
- **Log-based CDC — MySQL binlog**: a `mysql-replication` ROW-binlog capture
  source producing real `I`/`U`/`D` change records (**including deletes**) with
  the binlog coordinate as the cursor; new `[mysql-cdc]` extra. The CDC engine
  dispatches capture by source dialect (Oracle SCN-watermark vs MySQL binlog).
- **MCP server** (`a2h mcp serve`): JSON-RPC server exposing 16 engine tools for
  AI-agent administration, with Bearer-token auth + viewer/operator/admin RBAC
  over HTTP and stdio (stdlib JSON-RPC fallback on Python 3.9). New `[mcp]` extra.
- **CLI reference + worked-examples** docs (`docs/reference/cli.md`,
  `docs/guides/examples.md`).

### Fixed (correctness — from the v0.9.0 adversarial review)
- **Identifier quoting unified** across DDL / loader / validators via
  `core.identifiers`: reserved words and `preserve_case` render byte-identically,
  so a reserved/mixed-case table or column can no longer be created under one
  name and then loaded/validated under another.
- **TEST_DATA** no longer false-fails on `timestamptz` (compares the UTC instant
  regardless of tz-aware vs naive wire form) or `ARRAY` columns (serializes a
  source list to the exact PG array literal the target stores).
- **PostgreSQL source**: pins `search_path` to the source schema (unqualified
  reads can't hit a same-named table in another schema); reserved-aware reads;
  composite-FK columns paired by ordinal via `pg_catalog` conkey/confkey;
  `numeric_pk_bounds` floors so a negative fractional PK can't skip rows.
- **Declarative-partition children** excluded from the PostgreSQL source (no
  duplicate data; parent table carries all rows).
- **Chunking** range-DELETE predicate uses the shared quoter (reserved/mixed PK).
- **`a2h resume`** exits non-zero on remaining failed chunks, like `migrate`.
- **CDC apply** preserves trail order (a `DELETE`→`INSERT` leaves the row present).
- **CDC MySQL binlog** fails closed unless `binlog_format=ROW`,
  `binlog_row_metadata=FULL`, and `binlog_row_image=FULL`.
- **Type map**: `timestamp without time zone` no longer promoted to timestamptz;
  bare Oracle `NUMBER` → `NUMERIC`; PG `USER-DEFINED`/`ARRAY`/tsvector/… → `TEXT`.
- **Oracle source**: FK referenced columns read from the referenced constraint;
  sequence `START WITH` from `LAST_NUMBER`; floor()-based PK bounds.

### Validated
- End-to-end against **HeliosDB-Full rebuilt with the composite-PK count fix**
  (issue #37, merged to Full `main`): **Pagila (real PostgreSQL — 65k rows with
  `timestamptz`, arrays, composite PKs, declarative partitions), Oracle, and
  MySQL → Full** all green (migrate + `test-count` + `test-data`, 0 mismatches).
  SQL Server 2022 → Full validated previously. HeliosDB-Lite (PG-compat batch)
  and Nano 3.58.2 (`ON CONFLICT`) validated when those target fixes were
  committed; a fresh Lite/Nano re-run is deferred (a `heliosdb-lite start`
  headless-daemon defect, tracked target-side).

### Target gaps surfaced (fix-in-HeliosDB, not tool bugs)
- HeliosDB-Full: `CREATE SEQUENCE` / `nextval` unimplemented over PG-wire (a2h
  emits standard PG sequence DDL and degrades to a warning); `sum(<const>)`
  wrong on composite-PK tables (the count(*)/count(1) sibling of #37).

## [0.9.0-rc2] — 2026-06-23

Heterogeneous targets, migrate-back, and CDC deletes — the engine is now
any-to-any, not just any-to-HeliosDB.

### Added
- **MySQL target driver** (`[target] driver="mysql"`, PyMySQL; `INSERT` +
  `ON DUPLICATE KEY UPDATE`) and a **PostgreSQL-wire source adapter** (read a
  HeliosDB/PostgreSQL server *out*), plus an orchestrator **dialect dispatch**
  (postgres / oracle / mysql) for DDL + identifiers. Validated **Oracle→MySQL**
  and **HeliosDB→MySQL** (migrate-back, the GoldenGate-reverse direction).
- **CDC delete reconciliation** (`replicat --reconcile-deletes/--no-deletes`):
  a source/target key-set diff removes rows deleted at the source; battle-tested
  and CI-asserted.
- Validation normalization (numeric trailing-zero, boolean, bytea-hex) so row
  checksums agree across drivers, editions, and heterogeneous targets.

### Found (filed against HeliosDB, per the governing principle)
- **#35** — PG-wire catalog/introspection gaps (no PK/FK/index or precision
  metadata; catalog queries reject bind parameters) that limit HeliosDB as a
  *source*; the tool works around them (`test-count` gates migrate-back).

### Suites
- 76 unit + 7 integration tests green: Oracle/MySQL → Lite/Full/Nano,
  Oracle → MySQL, HeliosDB → MySQL, CDC snapshot + incremental + deletes.

## [0.9.0-rc1] — 2026-06-23

First public-shaped release candidate. **Oracle and MySQL → HeliosDB** (Lite,
Full, Nano) via the `psycopg` driver, validated end-to-end against live servers,
plus a full documentation set with a compatibility matrix.

### Added in 0.9.0-rc1
- **MySQL source adapter** — `information_schema` introspection to the canonical
  IR, `SSCursor` streaming, `TINYINT(1)`→`BOOLEAN`; validated migrate + validate
  on Lite, Full, and Nano (Oracle-parity).
- **Native (Oracle-wire) driver** — `NativeOracleDriver` + Oracle-dialect DDL +
  orchestrator integration; code-complete and unit-tested (live parity test
  gated on a HeliosDB TNS-version fix).
- **Documentation** — README compatibility matrix, getting-started + configuration
  guides, per-target migration guides, CDC guide, CLI + type-mapping reference,
  troubleshooting.
- Validation hardening: boolean and BYTEA-hex-string normalization so checksums
  agree across drivers/editions.

### Carried from the pre-v2 core
- **CLI `a2h`** (Typer + Rich): `doctor`, `wizard`, `assess`, `export`,
  `migrate`, `load`, `status`, `resume`, `test`/`test-count`/`test-data`,
  `report`, `extract`/`replicat`/`extracts`.
- **Oracle source adapter** — `ALL_*` introspection to a canonical IR; streamed
  extraction with tuned arraysize; LOB/NULL/empty-string fidelity.
- **Type map + DDL emitters** — data-driven, `DATA_TYPE`/`MODIFY_TYPE`
  overridable; FKs emitted after data; idempotent views.
- **Target drivers** — portable `psycopg` driver with an edition/version
  capability probe (Nano/Lite/Full); `native` (Oracle TNS) on the roadmap.
- **Data engine** — PK-range chunking, parallel `ThreadPoolExecutor` load, and a
  durable SQLite-WAL manifest. Chunks are idempotent (DELETE-range + load in one
  transaction); `resume` continues an interrupted load with no duplicates. A
  serial-retry pass lets parallel loads converge even when a target can't run
  concurrent transactions.
- **Validation** — TEST (structure), TEST_COUNT (row counts), TEST_DATA
  (PK-sampled value + checksum); non-zero exit for CI gating.
- **Wizard + smoke test** — connect both ends, detect edition, probe
  capabilities, and round-trip a tiny COPY to prove NULL-vs-empty-string fidelity.
- **CDC spine (v1)** — Oracle SCN-watermark capture → durable append-only trail
  → idempotent replicat; independent capture watermark and apply cursor.
  Battle-tested end-to-end against HeliosDB-Full (snapshot + incremental capture,
  UPDATE/INSERT propagation, idempotent re-apply).
- **PL/SQL rewrite + gap report** and **assessment** (SHOW_*/SHOW_REPORT) with
  cost scoring.

### Fixed (HeliosDB, via the target-gap workflow)
- Lite: `version()`/`current_setting()`, COPY-FROM-STDIN permission + quoted
  identifiers.
- Full: trust auth without SASL, COPY-FROM-STDIN parsing, binary-param null-byte
  check.

### Known gaps (resolved in current builds)
- Lite (rc1-era): NUMERIC/DECIMAL columns created as type `unknown` (breaks
  numeric comparison), parameterized WHERE matched nothing, ON CONFLICT ignored
  with bind params, concurrent transactions rejected. The tool worked around
  these (literal SQL, serial-retry) and CDC apply is proven on Full; **all are
  resolved in the current Lite build** — see
  [HeliosDB compatibility](docs/heliosdb-compatibility.md).

### Notes
- Python 3.9+. Apache-2.0. Clean-room implementation.
