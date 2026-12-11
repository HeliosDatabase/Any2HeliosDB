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

> Current release: **v1.5.0** — Oracle / MySQL / SQL Server / PostgreSQL / SQLite → HeliosDB-Nano (`v5.0.1`),
> HeliosProxy (`v3.3.2`), embedded `.nano`, stock PostgreSQL (`14–18`), and MySQL 8 (migrate-back); includes
> `demo`, `diff`, `clone`, `app-impact`, `cutover`, and opt-in `--ai-rewrite` procedural migration (see
> [v2.0.0](v2.0.0.md) and [CHANGELOG.md](../../CHANGELOG.md)).
