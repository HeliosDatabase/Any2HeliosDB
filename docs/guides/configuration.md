# Configuration (`config.toml`)

`config.toml` is the modern replacement for `ora2pg.conf`. The
[`wizard`](../reference/cli.md#a2h-wizard) writes it; you can also hand-edit it.
This page documents every field, derived from
[`config/model.py`](../../src/any2heliosdb/config/model.py) and
[`config/store.py`](../../src/any2heliosdb/config/store.py).

The file has up to ten tables: `[source]`, `[target]`, `[options]`, `[cdc]`,
`[proxy]`, `[llm]`, `[mask]`, and the optional `[data_type]`, `[modify_type]`, and `[capability]`.

## `[source]`

| Field | Type | Default | Notes |
|---|---|---|---|
| `dialect` | string | `oracle` | `oracle` \| `mysql` \| `postgresql` \| `mssql` \| `sqlite` — all five validated end-to-end (see the [README compatibility matrix](../../README.md#source-dialect--runnable-target-matrix)). `postgresql` reads a PostgreSQL / HeliosDB-Nano server *out*; `sqlite` uses Python stdlib `sqlite3` (all five dialects are offered by `a2h wizard`). |
| `host` | string | `127.0.0.1` | Source host. |
| `port` | int | `1521` | Source port (Oracle 1521, MySQL 3306, PostgreSQL 5432, MSSQL 1433). |
| `service_name` | string | — | **Oracle**: connect by service name (e.g. `XEPDB1`). |
| `sid` | string | — | **Oracle**: connect by SID (alternative to `service_name`). |
| `database` | string | — | **MySQL / PostgreSQL / MSSQL**: database name; **SQLite**: file path, URI, or `:memory:` (used instead of `service_name`/`sid`). |
| `user` | string | `""` | Login user. Needs read on the `ALL_*` views + `SELECT` on the schema's tables. |
| `password_env` | string | — | **Recommended.** Name of the env var holding the password (resolved at runtime). |
| `password` | string | — | Literal password — dev convenience only; keep empty in committed configs. |
| `schema` | string | — | Schema to migrate. Blank = the connecting user's own schema (upper-cased internally). |
| `thick` | bool | `false` | **Oracle**: use python-oracledb **thick mode** (Oracle Instant Client). Default is **thin mode** — pure-Python, no client, no external deps. Enable only for servers that mandate **Native Network Encryption** (thin mode can't do NNE → `DPY-3001`). |
| `client_dir` | string | — | **Oracle** (thick): Instant Client lib directory. Omit to find it via `PATH` / `LD_LIBRARY_PATH`. |
| `sysdba` | bool | `false` | **Oracle**: connect with SYSDBA privilege (required for the `SYS` user). |
| `connect_timeout` | int | `10` | Seconds to wait to **establish** the source connection before failing — bounds a firewalled/unreachable source so `assess`/`migrate` fail fast instead of hanging forever. Threaded into each driver's own parameter: oracledb `tcp_connect_timeout`, pymysql `connect_timeout`, psycopg `connect_timeout`, pyodbc `timeout` (= `SQL_ATTR_LOGIN_TIMEOUT`). |

For Oracle, set exactly one of `service_name` or `sid`. The DSN built is
`host:port/service_name`, or `makedsn(host, port, sid=…)`, or bare `host:port`.

By default a2h connects in **thin mode** (pure-Python, no Oracle client — the
lightweight, dependency-free path). Set `thick = true` **only** if the server
mandates Native Network Encryption / Data Integrity, which thin mode cannot do;
that path needs the Oracle Instant Client installed (point `client_dir` at it, or
put it on `LD_LIBRARY_PATH`). The env vars `A2H_ORACLE_THICK=1` and
`ORACLE_CLIENT_DIR=…` are honored as an alternative to the config keys.

## `[target]`

| Field | Type | Default | Notes |
|---|---|---|---|
| `driver` | string | `psycopg` | `psycopg` (PG-wire, Nano / Stock PG, default), `nano_embedded` (in-process `.nano` RocksDB store), `mysql` (MySQL-wire migrate-back sink), or `native` (Oracle-wire, experimental) — see [Driver selection](#driver-selection). |
| `host` | string | `127.0.0.1` | HeliosDB host. |
| `port` | int | `5432` | HeliosDB PG-wire port. |
| `dbname` | string | `postgres` | Target database name. |
| `user` | string | `postgres` | Target user. |
| `password_env` | string | — | Env var with the target password; omit for a **trust** target. |
| `password` | string | — | Literal password (dev only). |
| `sslmode` | string | — | e.g. `require`. Omitted when unset. |
| `connect_timeout` | int | `10` | Seconds to wait to **establish** the target connection before failing (psycopg `connect_timeout`; the native Oracle-wire driver's `tcp_connect_timeout`). |
| `tenant` | string | — | Optional multi-tenant isolation variable (`SET helios.tenant = '<tenant>'`) sent on PG-wire connect for `function = "tenant"` sharded tables. |
| `branch` | string | — | Optional Nano database branch (`USE BRANCH <name>`) bound on connect (validated against `^[A-Za-z_][A-Za-z0-9_]*$`). |

## `[options]`

| Field | Type | Default | Notes |
|---|---|---|---|
| `output_dir` | string | `./migration_output` | Holds the resume manifest (`manifest.db`, or `manifest.nano/` — see `manifest_backend`), the CDC registry `cdc.db`, and the per-extract `trail/`. |
| `batch_size` | int | `1000` | Source fetch `arraysize`/`prefetchrows` and the INSERT-fallback batch size. Honored on the default resumable load **and** on `resume`. |
| `parallelism` | int | `4` | Number of parallel load workers; the loader aims for ~`parallelism × chunks_per_worker` chunks per table. |
| `chunks_per_worker` | int | `2` | Target PK-range chunks **per worker**: the loader splits each table into ~`parallelism × chunks_per_worker` chunks. More chunks smooth per-worker skew (one big chunk finishing last) at the cost of more chunk bookkeeping. **Plan-affecting**: it joins the loader's config hash, so changing it resets the run rather than replaying a stale chunk plan (contrast `batch_size`, which does not). |
| `prefer_copy` | bool | `true` | Use COPY when the target's probe reports `copy_from_stdin`; otherwise INSERT. |
| `copy_format` | string | `auto` | COPY wire format: `auto` (use `WITH (FORMAT binary)` + `set_types` when `copy_binary = true` and every column OID is binary-safe, else text `COPY`), `binary`, or `text`. |
| `bulk_load_gucs` | bool | `true` | On HeliosDB-Nano (`edition == nano`), best-effort `SET bulk_load_mode = true` and `SET helios.fk_validation = 'off'` around bulk `COPY` / `load_range` / `insert_rows` calls outside chunk transactions, resetting cleanly in `finally`. |
| `preserve_case` | bool | `false` | `false` lowercases all identifiers (Ora2Pg `PRESERVE_CASE` off) so they stay unquoted; `true` keeps source case (quoted). |
| `drop_existing` | bool | `false` | When `false` (default since v1.7.1), `migrate` stops before making any changes if matching target tables, views, materialized views, or routines already exist. Set `true` to `DROP … CASCADE` and recreate them (ignored by `resume`). |
| `manifest_backend` | string | `sqlite` | Resumable-load ledger store: `sqlite` (stdlib, zero-friction default) or `nano` (embedded HeliosDB-Nano, in-process). See below. |
| `native_call_timeout_ms` | int | `300000` | **Native (Oracle-wire) target only.** Per-round-trip `call_timeout` (milliseconds) on the oracledb connection — a generous safety net so a bulk array-INSERT never blocks forever on a stalled HeliosDB TTC response. Unused by the psycopg/PG-wire path. (The short close-handshake wait stays a fixed internal bound: by close time the data is already committed, so there is nothing to tune.) |
| `test_data_max_errors` | int | `10` | `test-data` stops after this many row mismatches per table so a badly-diverged table fails fast instead of hashing the whole sample. Honored identically by the CLI `test-data` command and the MCP `test_data` tool. `test-data` streams the source in `batch_size` chunks and compares both sides on a **byte-canonical PK** order (collation-stable), so a source/target `ORDER BY` collation disagreement no longer false-fails; for a string PK whose two sides collate differently, use `--sample 0` (full compare) for an exact result. |

### `manifest_backend` — SQLite vs embedded Nano

The crash-safe resume ledger (runs / tables / chunks / watermarks) defaults to a
stdlib **SQLite** file at `<output_dir>/manifest.db` — no extra dependency, works
everywhere. Setting `manifest_backend = "nano"` runs the same ledger on an
**embedded HeliosDB-Nano** (RocksDB) store at `<output_dir>/manifest.nano` (a
directory), which dogfoods the engine on a2h's own state. Install the backend with
the extra:

```bash
pip install 'any2heliosdb[nano-manifest]'   # adds heliosdb-nano-embedded
# NOTE: heliosdb-nano-embedded is not yet on PyPI — this extra needs the wheel
# installed out-of-band / from a private index first. It is deliberately NOT
# part of [all], so [all] installs cleanly from PyPI.
```

Both backends are functionally identical — same resume, status, and live monitor.
The backend is auto-detected on read (file ⇒ sqlite, directory ⇒ nano), so `a2h
status` / `a2h monitor` / `a2h resume` need no extra flag. `migrate`, `status`,
and `monitor` can run concurrently on the Nano backend: the loader holds the single
RocksDB writer while read-only commands open their own read-only view. Keep
`sqlite` unless you specifically want the embedded engine.

## `[cdc]` (change-data-capture tuning)

Tunables for the CDC spine (`a2h extract` / `replicat`). Every one bounds a
resource the pipeline would otherwise let grow without limit — the tier-2
hardening that followed a host OOM. All are optional; omit the whole section to
accept the defaults.

| Field | Type | Default | Notes |
|---|---|---|---|
| `mode` | str | `"auto"` | Capture mode override: `"auto"` (dialect default: Oracle → `scn`, MySQL → `binlog`, PostgreSQL → `logical`, MSSQL → `mssql_cdc`, SQLite → `sqlite_diff`), `"scn"`, `"logminer"`, `"binlog"`, `"logical"`, `"mssql_cdc"`, or `"sqlite_diff"`. |
| `capture_batch` | int | `50000` | Max change events one `extract` cycle pulls from a **log-based** source (PostgreSQL logical peek `upto_nchanges` / MySQL binlog event stop). The server-side cursor (slot LSN / binlog pos) only advances past what was captured, so anything beyond the cap is picked up next cycle. `0` = no cap (the pre-tier-2 unbounded behaviour). Does not apply to the Oracle SCN-watermark scan. **PostgreSQL caveat:** the cap is checked at transaction boundaries, so it bounds the backlog of *committed transactions* — one huge transaction is still materialized whole. |
| `apply_batch` | int | `10000` | Max trail **lines** the `replicat` reads and applies per bounded chunk, advancing the apply cursor per chunk. The keymove barrier composes — each keymove is still flushed alone within its chunk. Also the surplus-key delete batch size for delete reconciliation, and the buffer size for `--refresh-tables` snapshot appends. `0` = read the whole slice at once (pre-tier-2 behaviour). |
| `poison_retries` | int | `3` | How many times the replicat retries a single failing **non-keymove** record before moving it to `dead_letter.jsonl` (beside the trail) and advancing past it, so one bad record can't wedge replication forever. Before parking a record the replicat `ping()`s the target and re-raises (cursor unmoved) if it is unreachable — a transient outage never dead-letters the backlog. `0` disables the policy — a failing record raises, as before. **Keymoves are never dead-lettered** (skipping one diverges key state); a keymove failure always fails closed. |
| `poison_max_per_run` | int | `25` | Mass-poison circuit breaker: if one `replicat` run would dead-letter more than this many records it raises instead (cursor unmoved for the offending chunk). A flood of poison usually means an environment fault, not bad data. `0` disables the breaker. |
| `trail_rotate_mb` | int | `256` | Rotate the active trail segment once it reaches this many MB; closed segments become `trail.NNNNN.jsonl`. The apply cursor stays a single **global line index** across segments, so a legacy single-file trail and its integer cursor keep working unchanged. `0` disables rotation (one `trail.jsonl`). Reclaim applied segments with `a2h extract NAME --purge-applied`. |
| `txn_apply` | str | `"auto"` | Per-source-transaction atomic apply. Log-based capture tags each record with its source-transaction id (`txn_id`); when this is on **and** the target proves it services multi-statement transactions atomically (the `multi_statement_txn` capability probe), the replicat applies each **keymove-free** source transaction inside one target `BEGIN`/`COMMIT` — all-or-nothing per commit, with intra-transaction FK-ordering preserved. `"auto"` (default) enables it wherever the probe confirms atomicity and the trail carries `txn_id`s; `"on"` is the same gate stated explicitly; `"off"` forces the legacy per-record apply. Pre-upgrade trails, the Oracle SCN source, and txn-incapable targets fall back transparently to the keymove-barrier apply. A transaction that **contains a primary-key move** (a re-keyed parent) always stays on the barrier path — see [FK ordering](../cdc.md#fk-ordering-per-source-transaction-atomic-apply). |

```toml
[cdc]
mode = "auto"
capture_batch = 50000
apply_batch = 10000
poison_retries = 3
poison_max_per_run = 25
trail_rotate_mb = 256
txn_apply = "auto"
```

See [Change data capture](../cdc.md) for the operational workflow behind each
knob (bounded capture/apply, the poison dead-letter file, trail rotation +
`--purge-applied`, new-table adoption with `--refresh-tables`, slot teardown
with `--drop`, and lag reporting with `a2h extracts --lag`).

## Type overrides: `[data_type]` & `[modify_type]`

Ora2Pg's two override knobs, applied on top of the
[default type map](../reference/type-mapping.md):

```toml
[data_type]
# Global: source type NAME -> target type. Matches the base name, so this
# remaps every NUMBER (incl. NUMBER(10,2)) to bigint.
NUMBER = "bigint"

[modify_type]
# Per-column: schema.table.column -> target type. Highest precedence.
"hr.emp.salary" = "numeric(12,2)"
"hr.emp.bonus"  = "numeric(10,2)"
```

Resolution precedence is **`MODIFY_TYPE` → `DATA_TYPE` → default mapping**.
`MODIFY_TYPE` keys are matched case-insensitively as `schema.table.column` (or
`table.column` if you omit the schema). Run `a2h assess` to see, per column,
whether the resolved type came from a default or one of your overrides
(`provenance`).

The target-type string you supply is parsed by `parse_target_type` — it
understands `VARCHAR(n)`, `CHAR(n)`, `NUMERIC(p,s)`, `DECIMAL(p,s)`, and the base
types (`INTEGER`, `BIGINT`, `TEXT`, `BYTEA`, `TIMESTAMP`, `TIMESTAMPTZ`,
`BOOLEAN`, `JSON`, `JSONB`, `UUID`, `INTERVAL`, `SERIAL`, `BIGSERIAL`, …). Anything
else is passed through verbatim.

## `[capability]` (cached wizard probe)

The wizard caches probe outputs here (e.g. `target_edition`, `copy_from_stdin`,
`uuidv7`, `gen_random_uuid`, `enforces_check`, `enforces_fk`). Offline
`assess` and `export` consult cached flags when no live target connection is
opened, while `migrate` always runs a fresh probe against the live target.

## `[proxy]` (HeliosProxy v3.3.2 control plane)

Optional settings for sharded routing and zero-downtime `a2h cutover`:

| Field | Type | Default | Notes |
|---|---|---|---|
| `admin_url` | string | — | HeliosProxy admin HTTP URL (e.g. `http://127.0.0.1:9090`). |
| `admin_token_env` | string | — | Env var holding the Bearer admin token. |
| `admin_token` | string | — | Dev literal token (redacted by MCP `list_config`). |
| `hold_ms` | int | `5000` | Cutover write-hold duration passed to `/api/migration/cutover`. |
| `max_lag_bytes` | int | `0` | Optional preflight CDC lag ceiling (`0` = no limit). |
| `max_lag_seconds` | int | `0` | Optional preflight CDC time-lag ceiling in seconds (`0` = no limit). |
| `invalidate_cache` | bool | `false` | Issue best-effort `POST /api/fleet/invalidate` after `migrate` / `replicat` / `cutover`. |
| `sharded` | bool | — | Omit for automatic `EXPLAIN (HELIOS)` detection; set `true`/`false` to force. |

## `[llm]` (procedural branch rewrite for `--ai-rewrite`)

| Field | Type | Default | Notes |
|---|---|---|---|
| `provider` | string | `"ollama"` | `ollama` (`/api/chat`) or `openai` (`/v1/chat/completions`). |
| `base_url` | string | `"http://127.0.0.1:11434"` | Endpoint base URL. |
| `model` | string | `"qwen2.5-coder:7b"` | Model identifier. |
| `api_key_env` | string | — | Env var for Bearer API key (recommended). |
| `api_key` | string | — | Dev literal API key (redacted by MCP `list_config`). |
| `max_attempts` | int | `3` | Retry budget per routine/trigger inside the ephemeral sandbox. |
| `timeout_sec` | int | `60` | HTTP request timeout in seconds. |
| `temperature` | float | `0.1` | Sampling temperature. |

## `[mask]` (deterministic PII masking for `a2h clone`)

Keys map `<table.column>` (case-insensitive) to a masking strategy:
`email`, `name`, `redact`, `sha256`, `null`, or `random_int`.

## Password handling (env vars)

`password_env` names an environment variable resolved at runtime:

```toml
[source]
password_env = "ORACLE_PW"

[target]
password_env = "HELIOS_PW"
```

```bash
export ORACLE_PW='hr'
export HELIOS_PW='heliosdb'
a2h migrate -c config.toml
```

If `password_env` is set but the variable is unset, the resolved password is
empty (you'll get an auth failure). A literal `password` is only consulted when
`password_env` is absent — keep it out of anything committed.

## Driver selection

```toml
[target]
driver = "psycopg"         # default, validated (HeliosDB-Nano v5.0.1-5.3 / Stock PG 14-18)
# driver = "nano_embedded" # in-process HeliosDB-Nano .nano directory
# driver = "mysql"         # validated, MySQL-wire migrate-back / heterogeneous sink
# driver = "native"        # experimental, Oracle-wire
```

| | `psycopg` | `nano_embedded` | `mysql` | `native` |
|---|---|---|---|---|
| Wire protocol | PostgreSQL | In-process FFI (`heliosdb-nano-embedded >= 5.0.1`) | MySQL (`PyMySQL`) | Oracle TNS (`oracledb`) |
| Target | HeliosDB-Nano `v5.0.1–5.3` / stock PostgreSQL 14–18 | Local `.nano` RocksDB directory (`dbname`) | A MySQL 8 server | Experimental Oracle-wire listener |
| Bulk load | Text & Binary `COPY` or INSERT | Batched `execute_many` + `flush` | `INSERT … ON DUPLICATE KEY UPDATE` — no COPY | Array INSERT — no COPY |
| Identifiers | lowercased (unless `preserve_case`) | lowercased (unless `preserve_case`) | backtick-quoted | source (upper) case, quoted |
| Dialect translation | **tool** translates source -> PG | **tool** translates source -> PG | **tool** translates -> MySQL | Oracle SQL passthrough |
| Status | **validated** | **validated** (requires `nano-embedded` extra) | **validated** — migrate-back sink | **experimental** |

## Tuning

- **`parallelism`** — raise for wide PK ranges on HeliosDB-Nano (`>= 3.60.7` / `v5.0.1`)
  and stock PostgreSQL; the loader makes ~`parallelism × chunks_per_worker`
  chunks per table. On older single-writer targets (`concurrent_writes = false`),
  the loader serializes chunks automatically.
- **`chunks_per_worker`** — chunks per worker (default `2`); more chunks smooth
  per-worker skew but add bookkeeping. Because it sets the chunk **count**, it is
  plan-affecting — changing it across a `resume` resets the run (re-plans from
  scratch) rather than replaying the old plan.
- **`prefer_copy`** — leave `true` (and `copy_format = "auto"`). The probe
  enables streaming text and binary `COPY` wherever supported (`v5.0.1` Nano and
  stock PG) and falls back to `INSERT` only on pre-COPY targets.
- **`preserve_case`** — leave `false` unless you specifically need case-sensitive,
  quoted identifiers on the target. With `false`, `EMPLOYEES` becomes `employees`
  and needs no quoting.
- **`batch_size`** — the source-side fetch `arraysize` and the INSERT batch. The
  default of 1000 is a sensible balance; raise it for very wide tables to cut round
  trips.
- **`output_dir`** — keep it on durable local storage; it holds the crash-safe
  manifest (`manifest.db`) and the durable CDC trail.

## A complete example

```toml
[source]
dialect = "oracle"
host = "db.internal"
port = 1521
service_name = "XEPDB1"
user = "hr"
password_env = "ORACLE_PW"
schema = "HR"

[target]
driver = "psycopg"
host = "127.0.0.1"
port = 5432
dbname = "postgres"
user = "postgres"
password_env = "HELIOS_PW"

[options]
output_dir = "/var/lib/a2h/hr"
batch_size = 2000
parallelism = 8
prefer_copy = true
preserve_case = false
drop_existing = false  # set true to drop and recreate existing target objects

[modify_type]
"hr.employees.salary" = "numeric(12,2)"
```
