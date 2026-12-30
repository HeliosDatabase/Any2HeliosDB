# Target compatibility

Any2HeliosDB targets **HeliosDB-Nano (`v5.0.1–5.3`)** and **stock PostgreSQL (14–18)**
over the PostgreSQL wire protocol through the `psycopg` driver, or writes directly
to an embedded `.nano` RocksDB store via `nano_embedded`. It also supports
**MySQL 8** as a heterogeneous migrate-back sink.

## Supported runnable targets and minimum versions

| Target | Recommended version | Bulk load | Notes |
|---|---|---|---|
| **HeliosDB-Nano (PG-wire)** | **`v5.0.1–5.3`** *(CDC floor `≥ 3.58.5`, concurrent writes `≥ 3.60.7`)* | Text & Binary `COPY` + `bulk_load_mode` | Primary Apache target. `v5.0.1` adds text + binary `COPY FROM STDIN`, `SET bulk_load_mode = true`, multi-row `ON CONFLICT`, compiled PL/pgSQL register VM, `uuidv7()`, `JSON_TABLE`, `ALTER TABLE ... ADD PRIMARY KEY`, and TTL database branches. `v5.3` adds pure-Rust Wave 5A extensions (`pgcrypto`, `uuid-ossp`, `citext`, `hstore`, `ltree`, `pg_trgm`, `unaccent`, `vector`), native PG/MySQL routine & trigger introspection, `CREATE EPHEMERAL DATABASE BRANCH`, and Wave 5C `SstFileWriter` bulk `COPY` (requiring deferred `ADD PRIMARY KEY` and secondary index creation after `COPY`). |
| **HeliosProxy (`v3.3.2`)** | **`v3.3.2`** | `CopySplit` text `COPY` (sharded) / `INSERT` (reference broadcast) | Sharded routing across Nano/PG primaries (`EXPLAIN (HELIOS)` auto-detected, `/*helios:shard=all*/` deletes, `/api/switchover` + `/api/migration/cutover`, `/api/sharding/what_if`, `/api/fleet/invalidate`). |
| **HeliosDB-Nano (`nano_embedded`)** | `heliosdb-nano-embedded ≥ 5.0.1` | Batched `execute_many` + `flush` | Zero-TCP in-process writer targeting a local `.nano` directory. |
| **Stock PostgreSQL** | **14+** (validated **16–18**) | Text & Binary `COPY` | Reference PG-wire target; native sequences and full PL/pgSQL. |
| **MySQL 8 (migrate-back)** | **8.0+** | Batched `INSERT` | Heterogeneous target (`driver = "mysql"`). |

All PG-wire targets work with **`pip install any2heliosdb`** and the default
`psycopg` driver — no edition flag needed.

## Runtime capability probing

a2h does **not** assume a target's abilities from a version string. At connect
time it runs a **capability probe**
([`target/capability.py`](../src/any2heliosdb/target/capability.py)) that asks the
live server what it actually accepts — text & binary `COPY FROM STDIN`, `ON CONFLICT`,
multi-row upserts (`batch_upsert`), `RETURNING`, `MERGE`, `ALTER TABLE ... ADD PRIMARY KEY`,
`uuidv7()`, `JSON_TABLE`, PL/pgSQL control flow, materialized views, CHECK / FK
enforcement, TTL branches, and empty-string-vs-NULL fidelity — and the emitters
and data loader adapt automatically.

The practical consequences:

- **One `migrate` works across HeliosDB-Nano `v5.0.1–5.3` and stock PostgreSQL 14–18**
  without edition-specific flags.
- **Fast binary COPY with safe OID fallback.** When the live probe detects
  `copy_binary = true`, `PsycopgDriver` inspects column wire OIDs (`SELECT ... LIMIT 0`)
  and uses `COPY ... FROM STDIN WITH (FORMAT binary)` (`cp.set_types(oids)`) for
  supported column types, falling back cleanly to text `COPY` for exotic types (e.g.
  `ARRAY`/`JSONB`).
- **Nano bulk-load session optimization.** When `edition == nano` and
  `[options].bulk_load_gucs = true` (default), bulk loads wrap `COPY`/`load_range`
  in `SET bulk_load_mode = true` and `SET helios.fk_validation = 'off'`, restoring
  both cleanly in `finally`.
- **Multi-row CDC batching.** When `batch_upsert = true`, CDC `replicat` sends
  multi-row `INSERT ... VALUES (...), (...) ON CONFLICT (...) DO UPDATE` and
  batched `DELETE` statements rather than 1 row per network round-trip.
- **HeliosProxy sharding awareness.** When `EXPLAIN (HELIOS, FORMAT JSON) SELECT 1`
  reports `via_proxy = true` and `proxy_sharded = true`, `PsycopgDriver` uses text
  `COPY` for `copy_split` tables, literal `INSERT`s for `reference` / `local`
  broadcast tables, and `/*helios:shard=all*/ DELETE` for chunk range reloads.

## Feature support per runnable target

| Capability | HeliosDB-Nano (`v5.0.1–5.3`, `psycopg`) | HeliosDB-Nano (`nano_embedded`) | Stock PostgreSQL (14–18, `psycopg`) |
|---|---|---|---|
| Schema DDL (tables, indexes, FKs, views, sequences) | ✅ (with Wave 5C post-data PK & indexes) | ✅ | ✅ |
| Extensions, PG/MySQL routines & triggers | ✅ (`v5.3` pure-Rust extensions, PG/MySQL routines, deterministic PSM→PL/pgSQL) | ✅ (probed & capability-gated) | ✅ |
| Bulk load | ✅ Text & Binary `COPY` + `bulk_load_mode` (`SstFileWriter` on `5.3`) | ✅ Batched `execute_many` + `flush` | ✅ Text & Binary `COPY` |
| Parallel + resumable load | ✅ (`>= 3.60.7`) | ✅ (serialized shared writer) | ✅ |
| Validation (`test` / `test-count` / `test-data` / `test-functional`) | ✅ | ✅ | ✅ |
| CDC apply (`replicat`) | ✅ MySQL binlog / SQLite diff (`>= 3.58.5`); Oracle SCN apply not supported¹ | ✅ | ✅ (batched upsert) |

¹ Oracle SCN-watermark CDC apply to HeliosDB-Nano is not supported and is
skipped by design in `tests/integration/test_oracle_to_helios.py:203`; use
stock PostgreSQL 14–18 as target for Oracle SCN CDC, or `a2h migrate` +
`a2h resume` for Oracle → Nano.


## Coordination Contracts: Oracle TNS (`HeliosDB-Full`) & Concurrent Transactions (`HeliosDB-Lite`)

Cross-repository behavioral requirements are tracked in the coordination contract
`HDB-CONTRACT-A2H-2026-12` (`/home/admin/HDB/sprint/coordination/contracts/a2h_tns_and_lite_tx.md`):

- **HeliosDB-Full Native Oracle TNS/TTC (`--driver native`):** `NativeOracleDriver` (`python-oracledb` thin mode) classifies TNS/TTC connection failures across `tcp-connect`, `tns-accept-vsnnum` (`>= 0x013B` / `315`), `tns-packet-framing` (4-byte large-SDU framing after `ACCEPT`), and `ttc-authentication` (including clean TTC logoff within `_CLOSE_CALL_TIMEOUT_MS`). Thick mode (`thick = true`) and `sysdba = true` options are configured in `[source]` for Oracle Instant Client / NNE servers.
- **HeliosDB-Lite Concurrent Transactions & Retry:** `CapabilityMatrix` treats `Edition.LITE` (`3.x`) as serialized-write by default until `Lite` verifies non-blocking MVCC concurrency with explicit `lock_timeout` and `SQLSTATE 40001` (`serialization_failure`) / `40P01` (`deadlock_detected`). `_exec_with_retry` applies bounded exponential backoff + jitter on `40001` / `40P01` without duplicating committed rows.

## See also

- [Troubleshooting](troubleshooting.md) — common errors and minimum builds.
- [Compatibility matrix](../README.md#source-dialect--runnable-target-matrix) — source dialect × runnable target matrix.
- Target guides:
  [Oracle → HeliosDB-Nano](migration/oracle-to-heliosdb-nano.md) ·
  [→ PostgreSQL](migration/to-postgresql.md) ·
  [MySQL & SQL Server](migration/mysql-and-mssql.md).
