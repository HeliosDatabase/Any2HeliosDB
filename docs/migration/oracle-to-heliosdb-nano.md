# Oracle → HeliosDB-Nano

**Status: ✅ validated** for schema + bulk `COPY` migrate + validation + resume
via the `psycopg` driver (or in-process via `nano_embedded`), targeting
**HeliosDB-Nano `v5.0.1–5.6`**. Oracle SCN-watermark CDC apply to Nano is not
supported (see [CDC support](#cdc-support)).

## Prerequisites

- **HeliosDB-Nano `v5.0.1`** (recommended). Historically, CDC apply requires
  `>= 3.58.5`, sequences require `>= 3.60.4`, concurrent writes require `>= 3.60.7`,
  and `5.0.1` adds text + binary `COPY FROM STDIN`, `bulk_load_mode`, multi-row
  `ON CONFLICT`, compiled PL/pgSQL register VM, `uuidv7()`, `JSON_TABLE`,
  `ALTER TABLE ... ADD PRIMARY KEY`, and TTL branches.
- An Oracle source you can introspect and read.
- `pip install -e ".[oracle]"`; verify with `a2h doctor`.

Nano's server banner looks like `16.0 (HeliosDB Nano 5.0.1)`; the probe
classifies it as `nano`.

## Driver choice

- **`psycopg`** (recommended for PG-wire server connections) — streams data via
  `COPY ... FROM STDIN` (text or OID-verified `FORMAT binary`), wraps bulk loads
  in `SET bulk_load_mode = true`, and runs concurrent chunk workers automatically
  on Nano `>= 3.60.7`.
- **`nano_embedded`** — opens a local `.nano` RocksDB directory in-process via
  `heliosdb_nano.EmbeddedDatabase` and writes via batched `execute_many()` +
  `flush()` (zero TCP hop; requires `heliosdb-nano-embedded>=5.0.1`).

```toml
[target]
driver = "psycopg"
host = "127.0.0.1"
port = 5432            # your Nano PG-wire port
dbname = "postgres"
user = "postgres"
password_env = "HELIOS_PW"    # omit for a trust Nano
```

Or for an embedded `.nano` directory:

```toml
[target]
driver = "nano_embedded"
dbname = "./helios.nano"
```

## Load mode: streaming `COPY FROM STDIN` + `bulk_load_mode`

On Nano `v5.0.1`, the capability probe reports `copy_from_stdin = true`,
`copy_binary = true`, and `concurrent_writes = true`, so `migrate` loads via
streaming `COPY` (selecting `WITH (FORMAT binary)` automatically when every
column OID is binary-safe under `copy_format = "auto"`) with `SET bulk_load_mode = true`:

```
$ a2h migrate -c config.toml
migrated 2 tables, 8 rows (load_mode=copy)
  DEPARTMENTS -> 3
  EMPLOYEES -> 5
```

If connecting to a historical pre-5.0 Nano without `COPY`, `prefer_copy` still
degrades cleanly to batched `INSERT`.

## Step by step

```bash
export ORACLE_PW='hr'
export HELIOS_PW='heliosdb'

# 1. Configure + smoke-test.
a2h wizard
#   target_edition       nano
#   copy_from_stdin      True OK
#   copy_binary          True
#   null_empty_fidelity  True OK

# 2. Inventory + type mapping (read-only).
a2h assess -c config.toml

# 3. Schema + data (COPY + bulk_load_mode).
a2h migrate -c config.toml
#   migrated 2 tables, 8 rows (load_mode=copy)

# 4. Validate.
a2h test       -c config.toml
a2h test-count -c config.toml
a2h test-data  -c config.toml

# 5. Resume if interrupted.
a2h status -c config.toml
a2h resume -c config.toml
```

## Type mapping

Standard Oracle → HeliosDB-Nano mapping (full table in the
[type-mapping reference](../reference/type-mapping.md)):

| Oracle | HeliosDB-Nano |
|---|---|
| `NUMBER(p,s)` | `DECIMAL(p,s)` |
| `VARCHAR2(n)` | `VARCHAR(n)` |
| `CHAR(n)` | `CHAR(n)` |
| `DATE` | `TIMESTAMP` |
| `TIMESTAMP[TZ]` | `TIMESTAMP` / `TIMESTAMP WITH TIME ZONE` |
| `CLOB` | `TEXT` |
| `BLOB` / `RAW` | `BYTEA` |

All columns round-trip on Nano `v5.0.1` (`NUMBER → numeric`, `VARCHAR2`, `DATE`,
`CLOB`, NULLs vs `''`, and `BLOB` with embedded NUL bytes).

## Edition-specific behaviors

| Behavior | How a2h handles it |
|---|---|
| Binary `COPY` + `bulk_load_mode` | `PsycopgDriver` verifies column OIDs via `LIMIT 0` before calling `WITH (FORMAT binary)` + `set_types(oids)` and runs `SET bulk_load_mode = true` outside the chunk transaction. |
| Batched CDC DML | When `batch_upsert = true`, `upsert` and `delete_keys` batch up to 250 rows/statement instead of 1 row per round-trip. |
| TTL Database Branches | Nano `5.0.1` exposes `CREATE DATABASE BRANCH ... WITH (expires_in = ...)` for copy-on-write migration rehearsals. |

## CDC support

MySQL binlog and SQLite diff CDC apply are validated on **Nano `>= 3.58.5`**
(using batched multi-row `INSERT ... ON CONFLICT DO UPDATE` on `v5.0.1+`; older
Nano builds below `3.58.5` are refused at runtime with a clear error).
**Oracle SCN-watermark CDC apply to HeliosDB-Nano is not supported** and is
skipped by design in `tests/integration/test_oracle_to_helios.py:203`. For
Oracle SCN CDC, target **stock PostgreSQL 14–18**; for Oracle → Nano, use
`a2h migrate` + `a2h resume`. See [docs/cdc.md](../cdc.md).

## See also

- [HeliosDB compatibility](../heliosdb-compatibility.md) — editions, minimum
  builds, and the capability probe.
- [CLI reference](../reference/cli.md) · [Type mapping](../reference/type-mapping.md).
- [Troubleshooting](../troubleshooting.md).
