---
name: any2heliosdb
description: Operate Any2HeliosDB (`a2h`) migrations, assessments, parity diff/repair, masked cloning, HeliosProxy cutovers, CDC trails, and MCP server tools safely for Oracle, MySQL, PostgreSQL, SQL Server, and SQLite into HeliosDB-Nano v5.0.1-5.3, HeliosProxy v3.3.2, or stock PostgreSQL 14-18.
---

# Any2HeliosDB (`a2h`)

## Workflow

1. **Zero-setup check or environment inspection:** Run `a2h demo` to verify the full end-to-end flow locally, and `a2h doctor` (or MCP `doctor`) to inspect installed drivers (`psycopg`, `sqlite3`, `oracledb`, `pymysql`, `pyodbc`, `heliosdb_nano`).
2. **Configure & smoke-test:** Run `a2h wizard` or pass inline/TOML config (`[source]`, `[target]`, `[options]`, `[cdc]`, `[proxy]`, `[llm]`, `[mask]`) through `validate_config` + `smoke_test`. Never store literal passwords or API tokens in committed configs; use `*_env` keys.
3. **Assess & design sharding/app changes:** Run `a2h assess -c config.toml -f html --sharding --estimate-refactor` and `a2h app-impact -c config.toml` (or MCP `assess`, `sharding_plan`, `app_impact`) to generate HTML scorecards, validated `proxy.toml` sharding configs (`a2h export --proxy-config`), and `CodeKB-MCP` app refactor queries.
4. **Rehearse & migrate cleanly:** Rehearse inside an expiring Nano CoW branch with `a2h migrate -c config.toml --sandbox-branch rehearsal_1`, run zero-rewrite PG/MySQL routine & trigger replay + verification with `--verify-functional` (`CREATE EPHEMERAL DATABASE BRANCH`), and reserve `--ai-rewrite` for deferred objects. Interrupted runs resume safely via `a2h resume -c config.toml`.
5. **Validate parity, diff & cut over:** Gate CI with `a2h diff -c config.toml --format markdown --emit-repair-sql repair.sql` (and `test` / `test-count` / `test-data` / `test-index` / `test-functional`). When running behind HeliosProxy `v3.3.2`, orchestrate write-hold cutover with `a2h cutover -c config.toml`.
6. **Masked subsets & CDC pipeline:** Build safe developer `.nano` capsules via `a2h clone -c config.toml --mask users.email=email --target-nano ./dev.nano`. For live CDC, run `a2h extract <name>` (supporting `--mode logminer` for Oracle LogMiner, native `mssql_cdc`, MySQL binlog, PG `test_decoding`, and `sqlite_diff`) + `a2h replicat <name>`.

## MCP Usage

- Prefer `--tool-profile compact` (`a2h(action, args)` + `a2h_list_actions`) to minimize context token overhead when attaching `a2h mcp serve` to coding agents.
- Keep HTTP binds on `127.0.0.1` behind a reverse proxy for remote access; HTTP refuses non-loopback binds without `--allow-non-loopback` or `A2H_ALLOW_NON_LOOPBACK_HTTP=1`.
