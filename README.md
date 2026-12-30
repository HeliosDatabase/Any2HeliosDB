# Any2HeliosDB

**Migrate Oracle, MySQL, PostgreSQL, SQL Server, and SQLite into HeliosDB-Nano or stock PostgreSQL.**
A modern, Apache-2.0, clean-room, **Zero-JVM, Zero-Kafka** Python successor to [Ora2Pg](https://github.com/darold/ora2pg):
an interactive setup wizard, a 15-second zero-setup demo (`a2h demo`, incl. live CDC), a parallel + resumable data load,
HeliosProxy sharded routing + zero-downtime `cutover`, standalone `diff` + repair SQL, PII-masked
referential cloning (`a2h clone` → `.nano`), per-table readiness & licensing scorecard (`a2h assess`), live monitoring, GoldenGate-style CDC, and an MCP server.

`mcp-name: io.github.HeliosDatabase/any2heliosdb`

The CLI is **`a2h`**. Sources: **Oracle, MySQL, PostgreSQL, SQL Server, and SQLite**
(stdlib `sqlite3`, zero extra deps). Primary runnable targets: **HeliosDB-Nano (`v5.0.1–5.6`)**
over PostgreSQL wire (with Wave 5C `SstFileWriter` bulk `COPY`, streaming text + binary `COPY FROM STDIN`,
`bulk_load_mode`, pure-Rust PG 18 extensions, unified PG/MySQL procedural execution, and CoW `EPHEMERAL` branches) or embedded `.nano` (`nano_embedded`),
**HeliosProxy (`v3.3.2–3.6.1`)** sharded clusters, and **stock PostgreSQL 14–18** —
plus a **MySQL 8** target for heterogeneous / migrate-back flows.

```bash
pip install any2heliosdb[oracle]   # add [mysql] / [mssql] / [mcp] / [all] as needed
a2h demo                           # zero-setup <1s showcase on any machine
a2h wizard                         # connect, smoke-test, write config.toml
a2h migrate -c config.toml --verify-functional  # add --sandbox-branch <name> to rehearse safely
a2h monitor -c config.toml         # (optional, in another terminal) watch it live
a2h test-functional -c config.toml # execute views/routines/triggers in EPHEMERAL branch isolation
a2h diff -c config.toml --format markdown
a2h cutover -c config.toml         # zero-downtime write-hold + count/data/functional parity-gated flip
```

---

## Design principle: a thin translation layer over a runtime probe

> a2h keeps the translation layer thin by adapting to what the **target actually
> supports**, discovered at runtime, instead of hard-coding per-edition behavior.

This is operational, not aspirational. At connect time a **capability probe**
([`target/capability.py`](src/any2heliosdb/target/capability.py)) asks the live
server what it actually accepts — text & binary `COPY FROM STDIN`, `bulk_load_mode`,
`pg_available_extensions` (validated via pure-Rust extension scalar canaries),
signature-keyed `plpgsql_overloads`, native `mysql_psm_native`, `transactional_ddl`,
`ON CONFLICT`, multi-row upserts, `RETURNING`, `MERGE`, `ALTER TABLE ... ADD PRIMARY KEY`,
`uuidv7()`, `JSON_TABLE`, PL/pgSQL, materialized views, CHECK/FK enforcement, and TTL / `EPHEMERAL`
branches — and the emitters translate *only* what this target cannot take, degrading gracefully
for the rest. See [docs/heliosdb-compatibility.md](docs/heliosdb-compatibility.md).

---

## Install

```bash
pip install any2heliosdb            # core: psycopg (PG-wire) target + CLI
pip install any2heliosdb[oracle]    # + Oracle source (oracledb)
# extras: [mysql]  [mssql]  [mcp]  [all]   (combine, e.g. [oracle,mcp])
```

The `psycopg` PG-wire target is in core, so a source driver is the only extra you
usually need: `[oracle]` (oracledb), `[mysql]` (PyMySQL; `[mysql-cdc]` adds binlog
CDC), `[mssql]` (pyodbc + an ODBC driver), `[mcp]` (the MCP server SDK),
`[nano-manifest]` (run the resumable-load ledger on embedded HeliosDB-Nano — the
[`manifest_backend = "nano"`](docs/guides/configuration.md#manifest_backend--sqlite-vs-embedded-nano)
option), or `[all]`. Python 3.9+; core deps are light (`psycopg[binary]`, `typer`,
`rich`, `jinja2`, `tomli`/`tomli-w`). Verify your environment with `a2h doctor`.

> **Embedded Nano extra.** `heliosdb-nano-embedded 5.6.0` is published on PyPI
> for **Python 3.10+** (verified with Python 3.11, `linux/x86_64`), so
> `pip install 'any2heliosdb[nano-manifest]'` and
> `pip install 'any2heliosdb[nano-embedded]'` install directly from PyPI on
> Python 3.10+. Both extras remain excluded from `[all]` only while Python 3.9
> stays supported; the default `manifest_backend = "sqlite"` needs no extra deps.

> Developing on a checkout? Use an editable install instead:
> `pip install -e ".[all,dev]"`.

---

## 60-second quick start

```bash
# 1. Point a password at an env var (never store it in the config).
export ORACLE_PW='hr'

# 2. Interactive setup: connects both ends, detects the edition, probes
#    capabilities, round-trips a tiny COPY to prove NULL-vs-empty-string fidelity,
#    and writes config.toml.
a2h wizard

# 3. (optional) Inventory, type mapping and a cost estimate before you commit.
a2h assess -c config.toml

# 4. Schema + data, parallel and resumable.
a2h migrate -c config.toml
#   migrated 2 tables, 8 rows (load_mode=copy)

# 5. Validate. Non-zero exit on any mismatch, so this gates CI.
a2h test-count -c config.toml      # row-count parity
a2h test-data  -c config.toml      # PK-ordered, per-row checksum compare

# 6. If a load was interrupted, continue it with no duplicates.
a2h status -c config.toml
a2h resume -c config.toml
```

### Change data capture (v1)

```bash
# For PostgreSQL / MySQL, start extract BEFORE migrate so the logical slot /
# binlog anchor exists before the initial load (writes during load are kept).
a2h extract  cdc1 -c config.toml   # anchor slot/binlog, then capture into a durable trail
a2h migrate       -c config.toml   # initial schema + data load
a2h extract  cdc1 -c config.toml   # capture changes made during/after load
a2h replicat cdc1 -c config.toml   # apply the trail to the target (idempotent)
a2h extracts      -c config.toml   # list extracts + capture/apply positions
```

Oracle capture is **SCN-watermark** — a full snapshot on the first cycle, then
incremental (`ORA_ROWSCN`) after. **MySQL** capture is **log-based binlog**,
**PostgreSQL** capture is **log-based logical decoding** (`test_decoding`), and
**SQLite** capture is **snapshot-diff** (`sqlite_diff`) — all emitting
real I/U/D events, including FK-ordered deletes. Apply is an idempotent upsert
(`INSERT … ON CONFLICT … DO UPDATE`), so re-running a trail slice never
duplicates. Oracle LogMiner and SQL Server native CDC are **experimental** (built on the same
Extract → trail → Replicat spine; see [docs/cdc.md](docs/cdc.md)), and
heterogeneous "migrate-back" sinks (HeliosDB → MySQL) are already supported.

---

## Compatibility matrix

**Legend**

| Mark | Meaning |
|---|---|
| ✅ | Validated end-to-end (full integration suite passes against a live server). |
| ⚠️ | Experimental — code-complete and unit-tested, but its live parity test is blocked. |

### Source dialect × runnable target matrix

| Source | HeliosDB-Nano (`v5.0.1–5.6`) / HeliosProxy (`v3.3.2–3.6.1`) | Stock PostgreSQL (14–18) | MySQL 8 (migrate-back) |
|---|---|---|---|
| **Oracle 21c** | `psycopg` ✅ · `nano_embedded` ✅ | `psycopg` ✅ | `mysql` ✅ |
| **MySQL 8** | `psycopg` ✅ · `nano_embedded` ✅ | `psycopg` ✅ | — |
| **PostgreSQL 14–18** | `psycopg` ✅ · `nano_embedded` ✅ | `psycopg` ✅ | `mysql` ✅ |
| **SQL Server 2022** | `psycopg` ✅ · `nano_embedded` ✅ | `psycopg` ✅ | — |
| **SQLite 3** *(stdlib)* | `psycopg` ✅ · `nano_embedded` ✅ | `psycopg` ✅ | `mysql` ✅ |

The primary PG-wire driver is **`psycopg`**, so `a2h` doubles as an
`Oracle / MySQL / SQL Server → Stock PostgreSQL 14–18` migrator (see
[migration/to-postgresql.md](docs/migration/to-postgresql.md)) alongside
**HeliosDB-Nano `v5.0.1–5.6`** (`psycopg` PG-wire or `nano_embedded` in-process).
**PostgreSQL** as a *source* is validated against real PostgreSQL (Pagila — 65k
rows, `timestamptz`, arrays, composite PKs, declarative partitions).

SQL Server → PG-wire targets is validated end-to-end (migrate + `test` /
`test-count` / `test-data`): `sys.*` introspection, `BIT` → `BOOLEAN`,
`DATETIME2` → `TIMESTAMP`, `NVARCHAR(MAX)` / `VARBINARY(MAX)` byte-perfect, and
FK referenced columns resolved. Needs `pip install -e ".[mssql]"` (`pyodbc` + an
ODBC driver).

MySQL → HeliosDB-Nano / PostgreSQL is validated end-to-end (migrate +
`test` / `test-count` / `test-data`): `information_schema` introspection,
`TINYINT(1)` → `BOOLEAN`, `''` preserved (MySQL doesn't fold it to NULL),
BLOB/unicode intact. CDC capture covers **Oracle** (SCN-watermark; **LogMiner** experimental), **MySQL
binlog**, **PostgreSQL logical decoding** (`test_decoding`), **SQL Server** native CDC (`mssql_cdc`, experimental),
and **SQLite snapshot-diff** (`sqlite_diff`); see [docs/cdc.md](docs/cdc.md).

Minimum target floors (full details in
[docs/heliosdb-compatibility.md](docs/heliosdb-compatibility.md)):

- **HeliosDB-Nano** — **`v5.3`** recommended for **Zero-Code-Rewrite PG & MySQL migrations**
  (adds Wave 5 pure-Rust extensions `pgcrypto`/`uuid-ossp`/`pg_trgm`/`citext`/`hstore`/`ltree`/`vector`/`postgis`,
  `SstFileWriter` bulk `COPY`, native MySQL PSM procedures/functions/inline triggers, `CREATE EPHEMERAL DATABASE BRANCH`,
  and transactional DDL); **`v5.0.1`** floor supports text + binary `COPY`, `bulk_load_mode`, compiled PL/pgSQL,
  `uuidv7()`, `JSON_TABLE`, and `ALTER TABLE ... ADD PRIMARY KEY` (CDC floor `>= 3.58.5`, concurrent writes `>= 3.60.7`).
- **Stock PostgreSQL** — **14+** (validated on **16–18**).

a2h discovers capabilities dynamically via the runtime probe — no edition flag
needed.

### Feature support per runnable target

| Capability | HeliosDB-Nano (`v5.0.1–5.6`, `psycopg`) | HeliosDB-Nano (`nano_embedded`) | Stock PostgreSQL (14–18, `psycopg`) |
|---|---|---|---|
| Schema DDL (tables, sequences, indexes, FKs, views) | ✅ | ✅ | ✅ |
| Bulk load | ✅ Text & Binary `COPY` + `bulk_load_mode` | ✅ Batched `execute_many` + `flush` | ✅ Text & Binary `COPY` |
| Parallel + resumable load | ✅ (concurrent writes enabled `>= 3.60.7`) | ✅ (serialized shared writer) | ✅ |
| Validation (`test` / `test-count` / `test-data` / `test-functional`) | ✅ | ✅ | ✅ |
| CDC apply (`replicat`) | ✅ MySQL binlog / SQLite diff (`>= 3.58.5`)¹ · ❌ Oracle SCN apply² | ✅ | ✅ (batched multi-row `ON CONFLICT`) |

¹ The tool gates CDC apply to **Nano `>= 3.58.5`** and refuses older builds
with a clear error.
² Oracle SCN-watermark CDC apply to HeliosDB-Nano is not supported and is
skipped by design in `tests/integration/test_oracle_to_helios.py:203`; use
stock PostgreSQL 14–18 as the target for Oracle SCN CDC, or `a2h migrate` +
`a2h resume` for Oracle → Nano.

### Heterogeneous targets & migrate-back

Beyond migrating *into* HeliosDB-Nano and PostgreSQL, the engine runs **any-to-any**:
a PostgreSQL-wire source adapter reads HeliosDB-Nano (or PostgreSQL) *out*, and a
**MySQL target** driver (`target.driver = "mysql"`) writes to MySQL 8.

| Direction | Driver path | Status |
|---|---|---|
| Oracle → MySQL | `oracledb` → `mysql` | ✅ validated (migrate + `TEST_COUNT` + `TEST_DATA`) |
| **PostgreSQL / HeliosDB-Nano → MySQL** | `postgres` source → `mysql` | ✅ validated (migrate + `TEST_COUNT`) |
| MySQL → HeliosDB-Nano / PostgreSQL | `pymysql` → `psycopg` | ✅ validated |

---

## The target drivers

- **`psycopg`** (default) — PostgreSQL wire via psycopg v3. Supports
  **HeliosDB-Nano `v5.0.1–5.6`** (including OID-verified binary `COPY` and
  `bulk_load_mode`) and **Stock PostgreSQL 14–18**.
- **`nano_embedded`** — in-process `heliosdb_nano.EmbeddedDatabase` driver
  writing directly to a local `.nano` RocksDB directory via `execute_many()` +
  `flush()` (zero TCP hop; requires `heliosdb-nano-embedded>=5.0.1`).
- **`mysql`** — a MySQL **target** (`PyMySQL`) for heterogeneous / migrate-back
  flows (`INSERT` + `ON DUPLICATE KEY UPDATE`).
- **`native`** *(experimental)* — Oracle TNS wire via `oracledb`.

Pick the driver in `[target].driver` (`"psycopg"`, `"nano_embedded"`, `"mysql"`,
or `"native"`); see [configuration](docs/guides/configuration.md#driver-selection).

### HeliosProxy `v3.3.2–3.6.1` sharded clusters & zero-downtime cutover

When targeting **HeliosProxy (`v3.3.2–3.6.1`)**, `a2h` auto-detects `[sharding]` via
`EXPLAIN (HELIOS, FORMAT JSON) SELECT 1`:
- Routes `sharded` tables through `CopySplit` text `COPY` and `reference` / `local`
  tables through literal `INSERT` broadcast across every shard.
- Prefixes range/keyless cleanup deletes with `/*helios:shard=all*/ DELETE` so
  default `keyless_write = "refuse"` stays safe.
- Generates validated `[sharding]` topologies with `a2h assess --sharding` and
  `a2h export --proxy-config proxy.toml`.
- Coordinates write-hold cutover (`a2h cutover -c config.toml`) via `/api/switchover`,
  CDC drain, parity validation, `/api/migration/cutover` (when mirroring is on),
  and automatic rollback + release on mismatch.

### High-leverage community workflows

- **Zero-JVM, Zero-Kafka 15-second live demo (incl. CDC):** `a2h demo` (optional `--target-dsn`, `--dir`, `--keep`).
- **Executive TCO & Readiness Scorecard:** `a2h assess -f html -o scorecard.html --sharding --estimate-refactor`
  (weighted PL/SQL cost, per-table readiness %, enterprise lock-in flags, and HeliosProxy layout preview).
- **Cross-DB CI diff & repair:** `a2h diff -c config.toml --format markdown --emit-repair-sql repair.sql`
  (plus composite [GitHub Action](.github/actions/any2heliosdb-diff/action.yml)).
- **Referentially-intact PII-masked subsetting:** `a2h clone -c config.toml --where orgs="id <= 10" --mask users.email=email --target-nano ./dev.nano`.
- **Application refactoring impact (`CodeKB-MCP` bridge):** `a2h app-impact -c config.toml -o impact.json`.
- **Branch-sandboxed rehearsal, zero-rewrite PG/MySQL routines & CoW functional gate:** `a2h migrate -c config.toml --sandbox-branch rehearsal_1 --verify-functional`
  replays PG extensions (`CREATE EXTENSION`), custom `ENUM`/`DOMAIN`/`COMPOSITE` types, dependent functions/procedures/triggers (`pg_depend`), and MySQL PSM routines/inline triggers (stripping `DEFINER`/`DELIMITER`, emitting `CREATE EVENT` to `.events.cron`), then executes real functional smoke calls & trigger DML checks inside `CREATE EPHEMERAL DATABASE BRANCH` — reserving `--ai-rewrite` strictly for deferred cross-dialect objects (`Oracle`, overloaded UDF collisions, `SONAME` plugins).

---

## Documentation

| Guide | What's inside |
|---|---|
| [docs/](docs/README.md) | The full documentation index. |
| [Getting started](docs/guides/getting-started.md) | Install, prerequisites, `doctor`, wizard, and end-to-end workflow. |
| [Configuration](docs/guides/configuration.md) | Every `config.toml` field, env-var passwords, driver selection, tuning. |
| [Oracle → HeliosDB-Nano](docs/migration/oracle-to-heliosdb-nano.md) | Oracle → HeliosDB-Nano (`v5.0.1–5.3`) PG-wire and embedded migration guide. |
| [MySQL & SQL Server](docs/migration/mysql-and-mssql.md) | The MySQL and SQL Server source guides. |
| [→ PostgreSQL](docs/migration/to-postgresql.md) | a2h as an Oracle/MySQL/SQL-Server → stock PostgreSQL migrator. |
| [CDC](docs/cdc.md) | Extract → trail → Replicat, the verbs, v1 limits, v2 roadmap. |
| [MCP server](docs/mcp.md) | Expose the toolkit as MCP tools (Bearer auth, RBAC, compact profile). |
| [CLI reference](docs/reference/cli.md) | Every `a2h` command and option. |
| [Type mapping](docs/reference/type-mapping.md) | Oracle/MySQL/MSSQL/PostgreSQL/SQLite → PG/Nano type rules + overrides. |
| [HeliosDB compatibility](docs/heliosdb-compatibility.md) | Supported targets, minimum versions, and runtime capability probing. |
| [Troubleshooting](docs/troubleshooting.md) | Common issues and minimum builds. |
| [llms.txt](llms.txt) | Truthful machine-readable capability manifest for coding agents. |

---

## Development

```bash
pip install -e ".[all,dev]"
pytest -q                       # hermetic unit tests

# Integration tests need a live source + target:
A2H_TEST_TARGET_PORT=<port> A2H_TEST_ORACLE_DSN=host:1521/SVC \
A2H_TEST_ORACLE_USER=hr A2H_TEST_ORACLE_PW=hr pytest tests/integration -q
```

## License

Apache-2.0. Clean-room implementation — no Ora2Pg source is copied; only public
catalog-query knowledge and the Apache-licensed HeliosDB migration scaffold are
referenced.
