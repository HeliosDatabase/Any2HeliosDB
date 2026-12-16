# Any2HeliosDB documentation

`a2h` migrates **Oracle, MySQL, PostgreSQL, SQL Server, and SQLite** into
**HeliosDB-Nano (`v5.0.1–5.3`)**, **HeliosProxy (`v3.3.2`)** clusters, or **stock PostgreSQL (14–18)** over the
PostgreSQL wire protocol (or in-process via `nano_embedded`), with a setup
wizard, a parallel + resumable load, validation, a GoldenGate-style CDC engine,
and an MCP server.

Start with the [project README](../README.md) for the tagline, install, and the
[compatibility matrix](../README.md#source-dialect--runnable-target-matrix).

## Guides

- **[Getting started](guides/getting-started.md)** — install, prerequisites,
  `a2h doctor`, the wizard + smoke test, and the end-to-end workflow
  (`assess → migrate → status/resume → test → CDC`).
- **[Configuration](guides/configuration.md)** — the complete `config.toml`
  reference, env-var password handling, driver selection (`psycopg` / `nano_embedded` / `mysql` / `native`),
  and tuning (`parallelism`, `prefer_copy`, `copy_format`, `bulk_load_gucs`, `preserve_case`, `output_dir`).
- **[Worked examples](guides/examples.md)** — copy-pasteable end-to-end scenarios:
  Oracle/MySQL/SQL Server/SQLite → HeliosDB-Nano / HeliosProxy / PostgreSQL, PostgreSQL/Nano → MySQL
  migrate-back, CDC (SCN-watermark + MySQL binlog + PG logical + SQLite snapshot-diff), interrupted-load resume,
  type overrides, `demo`, `diff`, masked `.nano` `clone`, and `cutover`.
- **[CDC operations runbook](guides/cdc-operations.md)** — running CDC unattended:
  scheduling, lag monitoring, trail retention, dead-letter triage, slot teardown,
  and a fail-closed recovery cheatsheet.

## Migration guides (runnable targets)

- **[Oracle → HeliosDB-Nano](migration/oracle-to-heliosdb-nano.md)**
- **[MySQL & SQL Server](migration/mysql-and-mssql.md)** — both validated
  end-to-end against PG-wire targets.
- **[→ PostgreSQL](migration/to-postgresql.md)** — a2h as an Oracle/MySQL/
  SQL-Server → **stock PostgreSQL** migrator (same `psycopg` driver).

## Reference

- **[CLI reference](reference/cli.md)** — every `a2h` command + options, defaults,
  exit codes, the global config/password/`output_dir` model, and the supported
  source-dialect × target-driver matrix.
- **[Type mapping](reference/type-mapping.md)** — the full Oracle→HeliosDB type
  table with provenance and overrides.
- **[CDC](cdc.md)** — the Extract → trail → Replicat model, the `extract` /
  `replicat` / `extracts` verbs, watermark/cursor semantics, idempotency, v1
  limits, and the v2 roadmap.
- **[MCP server](mcp.md)** — expose the toolkit as MCP tools (Bearer-token auth +
  RBAC) so an AI agent can drive a migration remotely.
- **[Troubleshooting](troubleshooting.md)** — common issues and the per-edition
  HeliosDB minimum builds.
- **[HeliosDB compatibility](heliosdb-compatibility.md)** — supported editions and
  minimum versions, the runtime capability probe, and graceful degradation.
- **[Oracle object support](reference/oracle-object-support.md)** — what migrates
  automatically vs. is surfaced for review (routines, triggers, materialized
  views, partitioning), and the v2.0.0 auto-translation roadmap.

## Project

- **[Development history](development-history.md)** — the engineering journey:
  the phases (Foundations → v1.1.0), milestones, and the design decisions that paid
  off, distilled from ~120 commits.
- **[Demo casts](demos/)** — recorded asciinema migrations (Pagila & Oracle →
  HeliosDB-Nano, one-shot migrate + zero-downtime CDC).

## Roadmap

- **[Roadmap](roadmap/README.md)** — what's next, including
  **[v2.0.0 — AI-native procedural migration](roadmap/v2.0.0.md)**: connect an LLM
  (Ollama / OpenAI-compatible) that analyzes each object + its dependencies, adapts it to the
  target dialect, tests it in an ephemeral sandbox, and migrates
  working code (with a refactoring-effort estimate as the fallback). Shipped in opt-in
  form (`--ai-rewrite` / `--estimate-refactor`) starting in `v1.5.0`.
