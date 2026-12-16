# Roadmap

Forward-looking plans for Any2HeliosDB. Shipped work lives in the top-level
[CHANGELOG.md](../../CHANGELOG.md); this directory holds what's *next*.

- **[v2.0.0 — AI-native procedural migration](v2.0.0.md)** — connect an LLM
  (**Ollama** or any **RESTful / OpenAI-compatible** endpoint) that analyzes each
  object + its dependencies, adapts it to the target dialect, tests it in an
  **ephemeral metadata-only sandbox**, and migrates working code; objects the model
  can't get working fall back to a pinpointed refactoring-effort estimate. (A
  hand-written deterministic PL/SQL→PL/pgSQL transpiler is treated as **obsolete in
  the AI era**.)

> Current release: **v1.6.0** — Oracle / MySQL / SQL Server / PostgreSQL / SQLite → HeliosDB-Nano (`v5.0.1–5.3`),
> HeliosProxy (`v3.3.2`), embedded `.nano`, stock PostgreSQL (`14–18`), and MySQL 8 (migrate-back); includes
> zero-rewrite PG/MySQL routine replay, `test-functional` CoW verification, `demo`, `diff`, `clone`, `app-impact`,
> `cutover`, and opt-in `--ai-rewrite` fallback for deferred objects (see [v2.0.0](v2.0.0.md) and [CHANGELOG.md](../../CHANGELOG.md)).
