# Roadmap

Forward-looking plans for Any2HeliosDB. Shipped work lives in the top-level
[CHANGELOG.md](../../CHANGELOG.md); this directory holds what's *next*.

- **[v1.7.1 — Data-safety, security & CDC correctness](../../CHANGELOG.md)** *(staged on `fix/v1.7.1-data-safety`)* —
  **`drop_existing = false` by default** (refuses to overwrite existing target objects without opt-in),
  same-database source/target guard before DDL, fresh chunk plans on schema-creating or
  `drop_existing = false` runs, strict TOML section/key/boolean validation, `row_security = off`
  on source reads, avoiding `DROP TYPE/DOMAIN ... CASCADE`, safe `--sample` diff repair SQL and
  dialect escaping, `bpchar`/JSON/interval/reserved-word and Oracle/MySQL/SQLite type-mapping
  fixes, hardened MCP named configs and token handling, and CDC v1 capture hardening (project-scoped
  replication slot ownership, quote-aware PostgreSQL decoding, whole-transaction SQL Server batches,
  Oracle LogMiner supplemental-logging checks, and `trail_id` cursor tracking).
- **v1.8.0 — Live CDC v1 hardening, snapshot-coordinated initial load & performance** *(planned)* —
  live-server verification across PostgreSQL, MySQL, Oracle, and SQL Server; per-table savepoint
  DDL failure aggregation; MySQL `BINARY(n)` padding; `TINYINT(1)`/SQLite boolean auto-widening;
  `max_delete_ratio` guardrail in `reconcile_deletes`; snapshot-coordinated initial load; and CLI
  `--config-dir` support.
- **v1.9.0 — CDC v2 transactional keymove apply** *(planned)* — target-side transactional apply
  cursor inside the same `BEGIN`/`COMMIT` for keymove-bearing transactions, eliminating the
  per-record keymove barrier where targets support atomic multi-statement commits.
- **[v2.0.0 — AI-native procedural migration](v2.0.0.md)** — connect an LLM
  (**Ollama** or any **RESTful / OpenAI-compatible** endpoint) that analyzes each
  object + its dependencies, adapts it to the target dialect, tests it in an
  **ephemeral metadata-only sandbox**, and migrates working code; objects the model
  can't get working fall back to a pinpointed refactoring-effort estimate. (A
  hand-written deterministic PL/SQL→PL/pgSQL transpiler is treated as **obsolete in
  the AI era**.)

> Current release: **v1.7.0** — Oracle / MySQL / SQL Server / PostgreSQL / SQLite → HeliosDB-Nano (`v5.0.1–5.3`),
> HeliosProxy (`v3.3.2`), embedded `.nano`, stock PostgreSQL (`14–18`), and MySQL 8 (migrate-back); includes
> MCP `2026-07-28` (`server/discover`, `smithery.yaml`), Ora2Pg proof kit, zero-rewrite PG/MySQL routine replay,
> `test-functional` CoW verification, mview ordering + partition review DDL, `demo`, `diff`, `clone`,
> `app-impact`, `cutover`, and opt-in `--ai-rewrite`. **Oracle LogMiner (`--mode logminer`) and SQL Server
> native CDC (`mssql_cdc`) are experimental** pending `v1.7.1` fixes and live-server verification
> (see [v2.0.0](v2.0.0.md) and [CHANGELOG.md](../../CHANGELOG.md)).
