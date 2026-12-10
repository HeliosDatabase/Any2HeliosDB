---
name: any2heliosdb
description: Operate Any2HeliosDB (`a2h`) migrations, assessments, parity validation, CDC trails, and MCP server tools safely for Oracle, MySQL, PostgreSQL, and SQL Server targets into HeliosDB-Nano v5.0.1 or stock PostgreSQL 14-18.
---

# Any2HeliosDB (`a2h`)

## Workflow

1. **Inspect environment:** Run `a2h doctor` (or MCP `doctor`) to confirm available drivers (`oracledb`, `pymysql`, `pyodbc`, `psycopg`, `heliosdb_nano`).
2. **Configure & smoke-test:** Run `a2h wizard` or pass inline/TOML config (`[source]`, `[target]`, `[options]`, `[cdc]`) through `validate_config` + `smoke_test`. Never store literal passwords in committed configs; use `password_env`.
3. **Assess before writing:** Run `a2h assess -c config.toml -f json` (or `-f html` / MCP `assess`) to inspect table inventory, type provenance, PL/SQL complexity cost, readiness percentage, and target gaps.
4. **Migrate cleanly:** Run `a2h migrate -c config.toml` (or MCP `migrate` / `a2h(action="migrate")`). Interrupted runs resume safely via `a2h resume -c config.toml` without duplicating chunks.
5. **Validate parity:** Gate CI with `a2h test`, `a2h test-count`, `a2h test-data`, and `a2h test-index` (non-zero exit on any blocker mismatch).
6. **CDC pipeline:** Capture changes with `a2h extract <name>` and apply idempotently with `a2h replicat <name>`. Check lag via `a2h extracts --lag` and retire PG replication slots cleanly via `a2h extract <name> --drop`.

## MCP Usage

- Prefer `--tool-profile compact` (`a2h(action, args)` + `a2h_list_actions`) to minimize context token overhead when attaching `a2h mcp serve` to coding agents.
- Keep HTTP binds on `127.0.0.1` behind a reverse proxy for remote access; HTTP refuses non-loopback binds without `--allow-non-loopback` or `A2H_ALLOW_NON_LOOPBACK_HTTP=1`.
