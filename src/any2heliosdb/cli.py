"""Any2HeliosDB command-line interface (``a2h``).

Verbs mirror Ora2Pg's workflow, modernized: an interactive ``wizard`` plus
``assess`` / ``export`` / ``migrate`` / ``test*`` / ``report`` and the CDC verbs
``extract`` / ``replicat``. Heavy imports are deferred into each command so
``--help`` and ``doctor`` work with only the core deps installed.
"""
from __future__ import annotations

from contextlib import nullcontext
import hashlib
import importlib.util
import json
import os
from typing import List, NoReturn, Optional, Sequence, cast

import typer
from rich.console import Console
from rich.table import Table as RichTable

from . import __version__

app = typer.Typer(
    add_completion=False,
    no_args_is_help=True,
    pretty_exceptions_enable=False,  # we render our own friendly errors in main()
    help="Migrate Oracle / MySQL / PostgreSQL / SQL Server / SQLite into HeliosDB-Nano or stock PostgreSQL (a modern Ora2Pg successor).",
)
console = Console()
CONFIG_OPT = typer.Option("config.toml", "--config", "-c", help="Project config TOML.")


def _parse_kv_flags(items: Optional[List[str]], flag: str) -> dict[str, str]:
    out: dict[str, str] = {}
    for raw in items or []:
        if "=" not in raw:
            _fail("{} expects KEY=VALUE entries (got {!r})".format(flag, raw))
        k, v = raw.split("=", 1)
        k = k.strip()
        if not k:
            _fail("{} key cannot be empty (got {!r})".format(flag, raw))
        out[k] = v.strip()
    return out


def _version_callback(value: bool) -> None:
    if value:
        console.print("a2h (any2heliosdb) {}".format(__version__))
        raise typer.Exit()


@app.callback()
def _main(
    version: Optional[bool] = typer.Option(
        None, "--version", "-V", callback=_version_callback, is_eager=True,
        help="Show version and exit.",
    ),
) -> None:
    """Any2HeliosDB — a2h."""


def _fail(msg: str) -> NoReturn:
    console.print("[red]error:[/red] {}".format(msg))
    raise typer.Exit(code=1)


def _run_context(cfg):
    """Deterministic (manifest_path, run_id) for a config, so `resume`/`status`
    find the same ledger as the `migrate` that created it."""
    branch = getattr(cfg.target, "branch", None)
    tgt_db = "{}@{}".format(cfg.target.dbname, branch) if branch else cfg.target.dbname
    key = "{}:{}/{}->{}:{}/{}".format(
        cfg.source.host, cfg.source.port, cfg.source.schema or "",
        cfg.target.host, cfg.target.port, tgt_db)
    run_id = "run_" + hashlib.sha1(key.encode("utf-8")).hexdigest()[:10]
    from .core.manifest import manifest_path_for
    backend = getattr(cfg.options, "manifest_backend", "sqlite")
    return manifest_path_for(cfg.options.output_dir, backend), run_id


def _print_validation(res) -> None:
    color = "green" if res.passed else "red"
    console.print("[{}]{}: {}[/]".format(color, res.validation_type.value,
                                         "PASS" if res.passed else "FAIL"))
    for e in res.errors:
        console.print("  [{}] {}: {}".format(e.severity.value, e.table, e.message))
    if res.metrics:
        console.print("  metrics: {}".format(res.metrics))


def _print_excluded_internal(excluded: Sequence[str]) -> None:
    if excluded:
        console.print(
            "  [yellow]omitted HeliosDB-Nano internal table(s):[/yellow] {}".format(
                ", ".join(str(x) for x in excluded)
            )
        )


# --- environment / config ----------------------------------------------------
@app.command()
def doctor() -> None:
    """Check the local environment: core deps and which source-DB drivers are available."""
    table = RichTable(title="Any2HeliosDB environment")
    table.add_column("Component")
    table.add_column("Status")
    table.add_column("Detail")

    def check(mod: str, label: str, role: str) -> None:
        if importlib.util.find_spec(mod) is not None:
            ver = ""
            try:
                ver = getattr(__import__(mod), "__version__", "")
            except Exception:  # noqa: BLE001
                ver = ""
            table.add_row(label, "[green]available[/green]", "{} {}".format(role, ver))
        else:
            table.add_row(label, "[red]missing[/red]", role)

    check("psycopg", "psycopg (v3)", "target: PG-wire driver [core]")
    check("sqlite3", "sqlite3", "source: SQLite [stdlib]")
    check("oracledb", "oracledb", "source: Oracle / native target [extra: oracle]")
    check("pymysql", "pymysql", "source: MySQL / mysql target [extra: mysql]")
    check("pymysqlreplication", "mysql-replication", "CDC: MySQL binlog capture [extra: mysql-cdc]")
    check("pyodbc", "pyodbc", "source: SQL Server [extra: mssql]")
    check("heliosdb_nano", "heliosdb_nano", "target/manifest: embedded Nano [extra: nano-embedded]")
    check("typer", "typer", "CLI [core]")
    check("rich", "rich", "CLI UX [core]")
    console.print(table)


@app.command()
def wizard() -> None:
    """Interactively configure source + target and run a smoke test (replaces ora2pg.conf)."""
    from .config.wizard import run_wizard

    run_wizard()


# --- assessment --------------------------------------------------------------
@app.command()
def assess(
    config: str = CONFIG_OPT,
    fmt: str = typer.Option("text", "--format", "-f", help="text | json | html"),
    output: Optional[str] = typer.Option(None, "--output", "-o", help="Write report to a file."),
    sharding: bool = typer.Option(False, "--sharding", help="Include HeliosProxy sharding layout recommendations."),
    shards: int = typer.Option(2, "--shards", help="Shard count for --sharding topology preview."),
    estimate_refactor: bool = typer.Option(False, "--estimate-refactor", help="Emit Markdown Refactoring Estimation Review for routines/triggers."),
    app_impact: Optional[str] = typer.Option(None, "--app-impact", help="Also write migration_impact.json for CodeKB-MCP."),
) -> None:
    """Assess the migration: object inventory, type mapping, cost estimate, target gaps."""
    from .config.store import build_source_adapter, build_type_registry, load_config
    from .assess import render
    from .assess.report import build_report, cached_target_edition
    from .core.export import _hydrate_caps
    from .plsql.procedural import build_procedural_gaps

    cfg = load_config(config)
    reg = build_type_registry(cfg)
    src = build_source_adapter(cfg)
    src.connect()
    try:
        schema = src.introspect_schema(cfg.source.schema)
        ed = cached_target_edition(cfg)
        caps = _hydrate_caps(cfg, None)
        try:
            gaps = build_procedural_gaps(schema, edition=ed, capabilities=caps)
        except TypeError:
            gaps = build_procedural_gaps(schema)
        report = build_report(
            schema,
            reg,
            edition=ed,
            gap_report=gaps,
        )
        if sharding:
            from .assess.sharding import recommend_sharding

            plan = recommend_sharding(schema, shards=shards, preserve_case=cfg.options.preserve_case)
            report.sharding_plan = plan.to_dict()
        renderer = {"text": render.render_text, "json": render.render_json,
                    "html": render.render_html}.get(fmt)
        if renderer is None:
            _fail("unknown format '{}' (text|json|html)".format(fmt))
        text = renderer(report)
        if estimate_refactor:
            from .assess.estimation import estimate_schema_refactoring

            est_md = estimate_schema_refactoring(schema)
            if fmt == "text" and not output:
                text = text + "\n\n" + est_md
            elif output:
                est_path = output + ".refactoring.md"
                with open(est_path, "w") as ef:
                    ef.write(est_md)
                console.print("wrote {}".format(est_path))
        if output:
            with open(output, "w") as f:
                f.write(text)
            console.print("wrote {}".format(output))
        else:
            if fmt == "text":
                console.print(text)
            else:
                typer.echo(text)
        if app_impact:
            from .assess.impact import build_app_impact

            impact_data = build_app_impact(cfg, schema, reg)
            with open(app_impact, "w") as af:
                json.dump(impact_data, af, indent=2)
            console.print("wrote {}".format(app_impact))
    finally:
        src.close()


# --- schema export -----------------------------------------------------------
@app.command()
def export(
    config: str = CONFIG_OPT,
    output: str = typer.Option("schema.sql", "--output", "-o", help="DDL output file."),
    proxy_config: Optional[str] = typer.Option(None, "--proxy-config", help="Also generate a validated HeliosProxy proxy.toml config."),
    nodes: Optional[str] = typer.Option(None, "--nodes", help="Comma-separated shard nodes (host:port,...) for --proxy-config."),
    shards: int = typer.Option(2, "--shards", help="Shard count when --nodes is omitted (for --proxy-config)."),
    listen: str = typer.Option("0.0.0.0:5432", "--listen", help="Proxy PG listen address for --proxy-config."),
    admin_listen: str = typer.Option("127.0.0.1:9090", "--admin-listen", help="Proxy admin listen address for --proxy-config."),
) -> None:
    """Export the source schema as HeliosDB DDL (tables, sequences, indexes, FKs, views)."""
    from .config.store import build_source_adapter, load_config
    from .core.export import _hydrate_caps, build_ddl

    cfg = load_config(config)
    caps = _hydrate_caps(cfg, None)
    src = build_source_adapter(cfg)
    src.connect()
    try:
        schema = src.introspect_schema(cfg.source.schema)
        # Same engine path the `export` MCP tool uses, so the CLI and an agent get
        # byte-identical DDL.
        with open(output, "w") as f:
            f.write(build_ddl(cfg, schema))
        console.print("wrote {} ({} tables, {} sequences, {} views, {} types, {} extensions)".format(
            output, len(schema.tables), len(schema.sequences), len(schema.views),
            len(schema.types), len(schema.extensions)))
        # Only objects NOT natively/deterministically replayable are written to .review.sql.
        from .plsql.procedural import render_review
        try:
            review = render_review(schema, capabilities=caps)
        except TypeError:
            review = render_review(schema)
        base = output[:-4] if output.endswith(".sql") else output
        if review:
            review_path = base + ".review.sql"
            with open(review_path, "w") as rf:
                rf.write(review)
            console.print(
                "wrote {} ({} routines, {} triggers, {} materialized views — manual review)".format(
                    review_path, len(schema.routines), len(schema.triggers), len(schema.mviews)))
        if getattr(schema, "events", None):
            from .plsql.mysql_psm import render_events_cron_manifest

            cron_txt = render_events_cron_manifest(schema.events, schema.name)
            if cron_txt:
                cron_path = base + ".events.cron"
                with open(cron_path, "w") as cf:
                    cf.write(cron_txt)
                console.print("wrote {} ({} scheduled events)".format(
                    cron_path, len(schema.events)))
        if proxy_config:
            from .assess.sharding import recommend_sharding, render_proxy_toml

            node_list = [n.strip() for n in nodes.split(",") if n.strip()] if nodes else None
            plan = recommend_sharding(
                schema,
                nodes=node_list,
                shards=shards,
                listen_address=listen,
                admin_address=admin_listen,
                preserve_case=cfg.options.preserve_case,
            )
            with open(proxy_config, "w") as pf:
                pf.write(render_proxy_toml(plan))
            console.print("wrote {} ({} shards, {} tables)".format(
                proxy_config, len(plan.shards), len(plan.tables)))
    finally:
        src.close()


# --- migrate (schema + data) -------------------------------------------------
def _print_drop_plan(host: str, dbname: str, counts: list) -> None:
    console.print(
        "[yellow]drop_existing=true[/yellow] target host={} db={} tables={}".format(
            host, dbname, len(counts)
        )
    )
    for tn, cnt in counts:
        console.print(
            "  will drop {} ({} rows)".format(tn, "unknown" if cnt is None else cnt)
        )


def _run_migrate(
    config: str,
    *,
    sandbox_branch: Optional[str] = None,
    branch_ttl: str = "1h",
    drop_branch: bool = False,
    auto_drop: bool = False,
    replace_branch: bool = False,
    ai_rewrite: bool = False,
    verify_functional: bool = False,
    allow_empty: bool = False,
) -> None:
    """Shared implementation for `a2h migrate` and `a2h load` (no Typer OptionInfo defaults)."""
    from dataclasses import replace

    from .config.store import (build_source_adapter, build_target_driver,
                               build_type_registry, connect_both, load_config)
    from .core.loader import ResumeDriftError
    from .core.orchestrator import migrate as run_migrate
    from .errors import Any2HeliosError
    from .proxy.client import maybe_invalidate_proxy_cache
    from .sandbox.branch import sandbox_branch_session

    cfg = load_config(config)
    ctx = (
        sandbox_branch_session(
            cfg,
            sandbox_branch,
            ttl=branch_ttl,
            drop_branch=bool(drop_branch or auto_drop),
            replace_branch=bool(replace_branch),
        )
        if sandbox_branch
        else nullcontext((cfg, None))
    )
    with ctx as (run_cfg, branch_info):
        reg = build_type_registry(run_cfg)
        src = build_source_adapter(run_cfg)
        tgt = build_target_driver(run_cfg)
        connect_both(src, tgt)
        try:
            manifest_path, run_id = _run_context(run_cfg)
            try:
                stats = run_migrate(
                    src, tgt, schema=run_cfg.source.schema, registry=reg,
                    drop_existing=run_cfg.options.drop_existing, preserve_case=run_cfg.options.preserve_case,
                    batch_size=run_cfg.options.batch_size, prefer_copy=run_cfg.options.prefer_copy,
                    cfg=run_cfg, manifest_path=manifest_path, run_id=run_id,
                    parallelism=run_cfg.options.parallelism,
                    chunks_per_worker=run_cfg.options.chunks_per_worker,
                    allow_empty=bool(allow_empty),
                    on_before_drop=_print_drop_plan,
                )
            except (ResumeDriftError, Any2HeliosError) as e:
                _fail(str(e))
            if stats.total_rows_skipped:
                console.print(
                    "[green]migrated[/green] {} tables, {} rows loaded ({} skipped, load_mode={})".format(
                        stats.tables, stats.total_rows_loaded, stats.total_rows_skipped, stats.load_mode
                    )
                )
            else:
                console.print("[green]migrated[/green] {} tables, {} rows (load_mode={})".format(
                    stats.tables, stats.total_rows_loaded if stats.rows_loaded_this_run else stats.total_rows, stats.load_mode))
            if (
                stats.extensions or stats.types or stats.mviews
                or stats.routines_applied or stats.routines_deferred
                or stats.triggers_applied or stats.triggers_deferred
            ):
                console.print(
                    "  [cyan]objects[/cyan]: extensions={} types={} mviews={} "
                    "routines={}/{} triggers={}/{}".format(
                        stats.extensions,
                        stats.types,
                        stats.mviews,
                        stats.routines_applied,
                        stats.routines_applied + stats.routines_deferred,
                        stats.triggers_applied,
                        stats.triggers_applied + stats.triggers_deferred,
                    )
                )
            if branch_info is not None:
                console.print("  [cyan]sandbox_branch[/cyan]: {} (mode={}, expires_in={})".format(
                    branch_info.branch, branch_info.mode, branch_info.expires_in))
            for tbl, n in stats.rows.items():
                skipped_n = stats.rows_skipped.get(tbl, 0)
                if skipped_n:
                    loaded_n = stats.rows_loaded_this_run.get(tbl, 0)
                    console.print("  {} -> {} (loaded={}, skipped={})".format(tbl, n, loaded_n, skipped_n))
                else:
                    console.print("  {} -> {}".format(tbl, n))
            _print_excluded_internal(getattr(stats, "excluded_internal_tables", ()) or ())
            for w in stats.warnings:
                console.print("  [yellow]warn:[/yellow] {}".format(w))
            if stats.failed_chunks:
                console.print("[red]error:[/red] {} chunk(s) failed to load — the target is "
                              "INCOMPLETE. Run `a2h status` then `a2h resume`.".format(stats.failed_chunks))
                raise typer.Exit(code=1)
            if stats.failed_pks:
                console.print("[red]error:[/red] {} primary key(s) failed to create — the target "
                              "is missing integrity constraints.".format(stats.failed_pks))
                raise typer.Exit(code=1)
            if ai_rewrite and (stats.deferred_routines or stats.deferred_triggers):
                from .plsql.adapt import adapt_procedural_schema

                schema_ir = src.introspect_schema(run_cfg.source.schema)
                deferred_ir = replace(
                    schema_ir,
                    routines=list(stats.deferred_routines),
                    triggers=list(stats.deferred_triggers),
                )
                proc_rep = adapt_procedural_schema(run_cfg, deferred_ir, reg, tgt)
                console.print(
                    "[cyan]ai-rewrite[/cyan]: {} verified, {} deferred (sandbox={})".format(
                        proc_rep.routines_verified,
                        proc_rep.routines_deferred,
                        proc_rep.sandbox_mode or "none",
                    )
                )
                if proc_rep.estimation_markdown:
                    os.makedirs(run_cfg.options.output_dir, exist_ok=True)
                    est_path = os.path.join(run_cfg.options.output_dir, "refactoring_estimation.md")
                    with open(est_path, "w") as ef:
                        ef.write(proc_rep.estimation_markdown)
                    console.print("  wrote {}".format(est_path))
            elif not ai_rewrite and (stats.deferred_routines or stats.deferred_triggers):
                from .plsql.procedural import render_review

                schema_ir = src.introspect_schema(run_cfg.source.schema)
                deferred_ir = replace(
                    schema_ir,
                    routines=list(stats.deferred_routines),
                    triggers=list(stats.deferred_triggers),
                    mviews=[],
                )
                rev_txt = render_review(deferred_ir, capabilities=tgt.capabilities)
                if rev_txt:
                    os.makedirs(run_cfg.options.output_dir, exist_ok=True)
                    rev_path = os.path.join(
                        run_cfg.options.output_dir,
                        "{}.review.sql".format(schema_ir.name or "migration"),
                    )
                    with open(rev_path, "w") as rf:
                        rf.write(rev_txt)
                    console.print("  wrote {}".format(rev_path))
            if verify_functional:
                from .validate.functional import run_test_functional
                from .validate.util import effective_preserve_case

                schema_ir = src.introspect_schema(run_cfg.source.schema)
                fres = run_test_functional(
                    schema_ir, tgt, effective_preserve_case(run_cfg, tgt)
                )
                _print_validation(fres)
                if not fres.passed:
                    raise typer.Exit(code=1)
            maybe_invalidate_proxy_cache(run_cfg)
        finally:
            src.close()
            tgt.close()


@app.command()
def migrate(
    config: str = CONFIG_OPT,
    sandbox_branch: Optional[str] = typer.Option(None, "--sandbox-branch", help="Rehearse migration inside an isolated HeliosDB CoW branch."),
    branch_ttl: str = typer.Option("1h", "--branch-ttl", help="Expiring branch lifetime (e.g. '30m', '1h') for --sandbox-branch."),
    drop_branch: bool = typer.Option(False, "--drop-branch/--keep-branch", help="Drop --sandbox-branch automatically when complete (default: keep until TTL)."),
    auto_drop: bool = typer.Option(False, "--auto-drop", hidden=True, help="Alias for --drop-branch."),
    replace_branch: bool = typer.Option(False, "--replace-branch", help="Allow replacing an existing non-rehearsal branch named by --sandbox-branch."),
    allow_empty: bool = typer.Option(False, "--allow-empty", help="Permit migrating a schema that contains 0 tables."),
    ai_rewrite: bool = typer.Option(False, "--ai-rewrite", help="Translate & sandbox-verify deferred stored routines/triggers via [llm]."),
    verify_functional: bool = typer.Option(False, "--verify-functional", help="Run CoW ephemeral-branch functional equivalence checks after migration."),
) -> None:
    """Run a full schema+data migration end to end (the primary command)."""
    _run_migrate(
        config,
        sandbox_branch=sandbox_branch,
        branch_ttl=branch_ttl,
        drop_branch=drop_branch,
        auto_drop=auto_drop,
        replace_branch=replace_branch,
        allow_empty=allow_empty,
        ai_rewrite=ai_rewrite,
        verify_functional=verify_functional,
    )


@app.command()
def load(config: str = CONFIG_OPT) -> None:
    """Load data (currently runs the full migrate; data-only resume lands with the data engine)."""
    _run_migrate(config)


# --- validation --------------------------------------------------------------
@app.command(name="test")
def test_(
    config: str = CONFIG_OPT,
    allow_empty: bool = typer.Option(False, "--allow-empty", help="Allow passing when 0 tables exist."),
) -> None:
    """TEST: object-inventory diff (source vs target)."""
    from .config.store import build_source_adapter, build_target_driver, connect_both, load_config
    from .validate.structure import run_test
    from .validate.util import effective_preserve_case

    cfg = load_config(config)
    src = build_source_adapter(cfg)
    tgt = build_target_driver(cfg)
    connect_both(src, tgt)
    try:
        schema = src.introspect_schema(cfg.source.schema)
        if not schema.tables and not allow_empty:
            _fail("source schema {!r} has 0 tables (pass --allow-empty to permit)".format(
                cfg.source.schema or schema.name))
        res = run_test(schema, tgt, effective_preserve_case(cfg, tgt))
        _print_validation(res)
        _print_excluded_internal(getattr(schema, "excluded_internal_tables", ()) or ())
        console.print("compared {} table(s)".format(len(schema.tables)))
        raise typer.Exit(0 if res.passed else 1)
    finally:
        src.close()
        tgt.close()


@app.command(name="test-count")
def test_count(
    config: str = CONFIG_OPT,
    allow_empty: bool = typer.Option(False, "--allow-empty", help="Allow passing when 0 tables exist."),
) -> None:
    """TEST_COUNT: row counts on both sides."""
    from .config.store import build_source_adapter, build_target_driver, connect_both, load_config
    from .validate.counts import run_test_count
    from .validate.util import effective_preserve_case

    cfg = load_config(config)
    src = build_source_adapter(cfg)
    tgt = build_target_driver(cfg)
    connect_both(src, tgt)
    try:
        schema = src.introspect_schema(cfg.source.schema)
        if not schema.tables and not allow_empty:
            _fail("source schema {!r} has 0 tables (pass --allow-empty to permit)".format(
                cfg.source.schema or schema.name))
        res = run_test_count(src, tgt, schema.tables, effective_preserve_case(cfg, tgt))
        _print_validation(res)
        _print_excluded_internal(getattr(schema, "excluded_internal_tables", ()) or ())
        console.print("compared {} table(s)".format(len(schema.tables)))
        raise typer.Exit(0 if res.passed else 1)
    finally:
        src.close()
        tgt.close()


@app.command(name="test-data")
def test_data(
    config: str = CONFIG_OPT,
    sample: int = typer.Option(1000, "--sample", help="Rows per table to compare (0 = all)."),
    allow_empty: bool = typer.Option(False, "--allow-empty", help="Allow passing when 0 tables exist."),
) -> None:
    """TEST_DATA: ordered, sampled row comparison + checksums."""
    from .config.store import build_source_adapter, build_target_driver, connect_both, load_config
    from .validate.data import run_test_data
    from .validate.util import effective_preserve_case

    cfg = load_config(config)
    src = build_source_adapter(cfg)
    tgt = build_target_driver(cfg)
    connect_both(src, tgt)
    failed = False
    try:
        schema = src.introspect_schema(cfg.source.schema)
        if not schema.tables and not allow_empty:
            _fail("source schema {!r} has 0 tables (pass --allow-empty to permit)".format(
                cfg.source.schema or schema.name))
        total_rows = 0
        for t in schema.tables:
            res = run_test_data(src, tgt, t, sample_rows=sample,
                                max_errors=cfg.options.test_data_max_errors,
                                batch_size=cfg.options.batch_size,
                                preserve_case=effective_preserve_case(cfg, tgt))
            _print_validation(res)
            rc = res.metrics.get("rows_compared", 0)
            total_rows += int(rc) if isinstance(rc, (int, float, str)) else 0
            failed = failed or not res.passed
        _print_excluded_internal(getattr(schema, "excluded_internal_tables", ()) or ())
        console.print("compared {} table(s), {} row(s)".format(len(schema.tables), total_rows))
        raise typer.Exit(1 if failed else 0)
    finally:
        src.close()
        tgt.close()


@app.command()
def test_index(config: str = CONFIG_OPT) -> None:
    """TEST_INDEX: target-side FK-index sanity (catches a stale/unbackfilled FK index)."""
    from .config.store import build_source_adapter, build_target_driver, connect_both, load_config
    from .validate.data import run_test_index
    from .validate.util import effective_preserve_case

    cfg = load_config(config)
    src = build_source_adapter(cfg)
    tgt = build_target_driver(cfg)
    connect_both(src, tgt)
    failed = False
    try:
        # The source schema supplies the FK metadata; the probe runs on the target.
        for t in src.introspect_schema(cfg.source.schema).tables:
            res = run_test_index(tgt, t, preserve_case=effective_preserve_case(cfg, tgt))
            _print_validation(res)
            failed = failed or not res.passed
        raise typer.Exit(1 if failed else 0)
    finally:
        src.close()
        tgt.close()


@app.command(name="test-functional")
def test_functional(
    config: str = CONFIG_OPT,
    as_json: bool = typer.Option(False, "--json", help="Print machine-readable JSON output."),
) -> None:
    """TEST_FUNCTIONAL: verify extensions, views, routines, and triggers inside an ephemeral CoW branch."""
    from .config.store import build_source_adapter, build_target_driver, connect_both, load_config
    from .validate.functional import run_test_functional
    from .validate.util import effective_preserve_case

    cfg = load_config(config)
    src = build_source_adapter(cfg)
    tgt = build_target_driver(cfg)
    connect_both(src, tgt)
    try:
        schema = src.introspect_schema(cfg.source.schema)
        res = run_test_functional(schema, tgt, effective_preserve_case(cfg, tgt))
        if as_json:
            payload = {
                "validation_type": res.validation_type.value,
                "passed": bool(res.passed),
                "errors": [
                    {"severity": e.severity.value, "table": e.table, "message": e.message}
                    for e in res.errors
                ],
                "metrics": dict(res.metrics),
            }
            typer.echo(json.dumps(payload, indent=2, default=str))
        else:
            _print_validation(res)
        raise typer.Exit(0 if res.passed else 1)
    finally:
        src.close()
        tgt.close()


@app.command()
def report(
    config: str = CONFIG_OPT,
    fmt: str = typer.Option("text", "--format", "-f", help="text | json | html"),
    output: Optional[str] = typer.Option(None, "--output", "-o", help="Write report to a file."),
    sharding: bool = typer.Option(False, "--sharding", help="Include HeliosProxy sharding layout recommendations."),
    shards: int = typer.Option(2, "--shards", help="Shard count for --sharding topology preview."),
    estimate_refactor: bool = typer.Option(False, "--estimate-refactor", help="Emit Markdown Refactoring Estimation Review for routines/triggers."),
    app_impact: Optional[str] = typer.Option(None, "--app-impact", help="Also write migration_impact.json for CodeKB-MCP."),
) -> None:
    """Render the migration assessment report (alias of `assess`)."""
    assess(
        config=config,
        fmt=fmt,
        output=output,
        sharding=sharding,
        shards=shards,
        estimate_refactor=estimate_refactor,
        app_impact=app_impact,
    )


# --- cross-DB diff, subset clone, app-impact, proxy cutover & demo -----------
@app.command()
def diff(
    config: str = CONFIG_OPT,
    sample: int = typer.Option(0, "--sample", help="Rows per table to sample (0 = full table diff)."),
    fmt: str = typer.Option("text", "--format", "-f", help="text | json | markdown | junit"),
    output: Optional[str] = typer.Option(None, "--output", "-o", help="Write diff report to a file."),
    emit_repair_sql: Optional[str] = typer.Option(None, "--emit-repair-sql", help="Write idempotent SQL repair statements to a file."),
    max_errors: int = typer.Option(50, "--max-errors", help="Maximum drift rows recorded per table."),
    allow_empty: bool = typer.Option(False, "--allow-empty", help="Allow passing when 0 tables exist."),
) -> None:
    """Cross-database parity diff with Markdown/JUnit output and idempotent repair SQL."""
    from .config.store import load_config
    from .validate.diff import (
        render_diff_json,
        render_diff_junit,
        render_diff_markdown,
        render_diff_text,
        run_diff,
    )

    cfg = load_config(config)
    rep = run_diff(
        cfg,
        sample_rows=sample,
        max_errors=max_errors,
        emit_repair_sql=bool(emit_repair_sql),
    )
    if not rep.tables and not allow_empty:
        _fail("diff compared 0 tables (pass --allow-empty to permit)")
    renderer = {
        "text": render_diff_text,
        "json": render_diff_json,
        "markdown": render_diff_markdown,
        "junit": render_diff_junit,
    }.get(fmt)
    if renderer is None:
        _fail("unknown format '{}' (text|json|markdown|junit)".format(fmt))
    rendered = renderer(rep)
    if output:
        with open(output, "w") as f:
            f.write(rendered)
        console.print("wrote {}".format(output))
        _print_excluded_internal(getattr(rep, "excluded_internal_tables", ()) or ())
    else:
        if fmt == "text":
            console.print(rendered)
        else:
            typer.echo(rendered)
    if emit_repair_sql and rep.repair_sql:
        with open(emit_repair_sql, "w") as rf:
            rf.write(rep.repair_sql)
        console.print("wrote {}".format(emit_repair_sql))
    raise typer.Exit(0 if rep.passed else 1)


@app.command()
def clone(
    config: str = CONFIG_OPT,
    target_nano: Optional[str] = typer.Option(None, "--target-nano", help="Override target to write an embedded .nano capsule at this path."),
    where: Optional[List[str]] = typer.Option(None, "--where", help="Repeatable table=SQL_WHERE filter expressions."),
    limit: Optional[int] = typer.Option(None, "--limit", help="Max rows per table."),
    sample_pct: Optional[float] = typer.Option(None, "--sample-pct", "--sample", help="Deterministic percentage of rows (0..100)."),
    mask: Optional[List[str]] = typer.Option(None, "--mask", help="Repeatable table.column=strategy (email|name|redact|sha256|null|random_int)."),
    seed: str = typer.Option("a2h-clone", "--seed", help="Deterministic seed for PII hashing/sampling."),
) -> None:
    """Create a referentially-intact, PII-masked subset in the target or a ``.nano`` capsule."""
    from .clone import run_clone
    from .config.store import load_config
    from .constants import TargetDriverKind

    cfg = load_config(config)
    if target_nano:
        cfg.target.driver = TargetDriverKind.NANO_EMBEDDED
        cfg.target.dbname = target_nano
    where_map = _parse_kv_flags(where, "--where")
    mask_map = _parse_kv_flags(mask, "--mask")
    stats = run_clone(
        cfg,
        where_filters=where_map,
        limit=limit,
        sample_pct=sample_pct,
        masks=mask_map,
        seed=seed,
    )
    console.print("[green]cloned[/green] {} tables, {} rows (load_mode={})".format(
        stats.tables, stats.total_rows, stats.load_mode))
    for tbl, n in stats.rows.items():
        console.print("  {} -> {}".format(tbl, n))
    for w in stats.warnings:
        console.print("  [yellow]warn:[/yellow] {}".format(w))


@app.command(name="app-impact")
def app_impact_cmd(
    config: str = CONFIG_OPT,
    output: Optional[str] = typer.Option(None, "--output", "-o", help="Write JSON manifest to file (default stdout)."),
) -> None:
    """Analyze application code impact and emit CodeKB-MCP search queries."""
    from .assess.impact import build_app_impact
    from .config.store import build_source_adapter, build_type_registry, load_config

    cfg = load_config(config)
    reg = build_type_registry(cfg)
    src = build_source_adapter(cfg)
    src.connect()
    try:
        schema = src.introspect_schema(cfg.source.schema)
        impact_data = build_app_impact(cfg, schema, reg)
        payload = json.dumps(impact_data, indent=2)
        if output:
            with open(output, "w") as f:
                f.write(payload)
            console.print("wrote {}".format(output))
        else:
            typer.echo(payload)
    finally:
        src.close()


@app.command()
def cutover(
    config: str = CONFIG_OPT,
    extract_name: Optional[str] = typer.Option(None, "--extract", help="Drain this CDC extract before parity check & cutover."),
    sample: int = typer.Option(100, "--sample", help="Sample rows per table to verify before flipping (-1 skips row check)."),
    force: bool = typer.Option(False, "--force", help="Proceed even if lag ceiling or parity check warns."),
    dry_run: bool = typer.Option(False, "--dry-run", help="Inspect Proxy state and check parity without holding writes."),
    as_json: bool = typer.Option(False, "--json", help="Print JSON output."),
) -> None:
    """Coordinate zero-downtime cutover behind HeliosProxy (/api/switchover + parity rollback)."""
    from dataclasses import asdict

    from .config.store import load_config
    from .proxy.cutover import run_cutover

    cfg = load_config(config)
    rep = run_cutover(
        cfg,
        extract_name=extract_name,
        sample_rows=sample,
        force=force,
        dry_run=dry_run,
    )
    if as_json:
        typer.echo(json.dumps(asdict(rep), indent=2, default=str))
    else:
        badge = "[green]CUTOVER PASS[/green]" if rep.ok else "[red]CUTOVER FAILED[/red]"
        console.print(
            "{} dry_run={} mirror={} held={} released={} rolled_back={}".format(
                badge, rep.dry_run, rep.mirror_mode, rep.held_writes, rep.released_writes, rep.rolled_back
            )
        )
        for err in rep.errors:
            console.print("  [red]{}[/red]".format(err))
    raise typer.Exit(0 if rep.ok else 1)


@app.command()
def demo(
    target_dsn: Optional[str] = typer.Option(None, "--target-dsn", help="Optional PostgreSQL / HeliosDB-Nano / HeliosProxy URL."),
    work_dir: Optional[str] = typer.Option(None, "--dir", help="Keep artifacts in this workspace directory."),
    keep: bool = typer.Option(False, "--keep", help="Do not delete temporary demo workspace after completion."),
    as_json: bool = typer.Option(False, "--json", help="Print machine-readable JSON output."),
) -> None:
    """Run a 15-second zero-setup end-to-end live migration showcase."""
    from .demo import run_demo

    res = run_demo(target_url=target_dsn, work_dir=work_dir, keep=keep)
    if as_json:
        typer.echo(json.dumps(res, indent=2))
    else:
        badge = "[green]DEMO PASS[/green]" if res["ok"] else "[red]DEMO FAIL[/red]"
        tbl_view = RichTable(title="Any2HeliosDB Live Migration & CDC Showcase ({})".format(res["target_mode"]))
        tbl_view.add_column("Step", style="bold")
        tbl_view.add_column("Status")
        tbl_view.add_column("Detail")
        tbl_view.add_column("Time (ms)", justify="right")
        for st in res.get("steps", []):
            status = "[green]PASS[/green]" if st.get("ok") else "[red]FAIL[/red]"
            tbl_view.add_row(str(st.get("step")), status, str(st.get("detail")), str(st.get("ms")))
        console.print(tbl_view)
        console.print(
            "{} elapsed={}s tables={} initial_rows={} final_rows={} readiness={}%".format(
                badge,
                res["elapsed_sec"],
                res["tables"],
                res.get("initial_rows", res["total_rows"]),
                res["total_rows"],
                res["readiness_pct"],
            )
        )
        console.print(
            "  validation: test={test} test-count={test_count} test-data={test_data} diff={diff}".format(
                **res["validation"]
            )
        )
        for tbl, n in res["rows"].items():
            console.print("  {} -> {}".format(tbl, n))
    raise typer.Exit(0 if res["ok"] else 1)


# --- CDC (M5 spine) ----------------------------------------------------------
@app.command()
def extract(name: str = typer.Argument(..., help="Extract (capture process) name."),
            config: str = CONFIG_OPT,
            refresh_tables: bool = typer.Option(
                False, "--refresh-tables",
                help="Adopt tables that appeared in the source since registration and "
                     "snapshot-load their current rows into the trail before their CDC "
                     "events apply. Without this, new tables are only reported (a warning "
                     "each cycle), never captured."),
            drop: bool = typer.Option(
                False, "--drop",
                help="Tear the extract down: drop the PG logical slot (so it stops "
                     "pinning WAL) and remove the registry entry. Keeps the trail unless "
                     "--purge-trail is also given."),
            purge_trail: bool = typer.Option(
                False, "--purge-trail",
                help="With --drop, also delete the trail directory (a clean slate)."),
            purge_applied: bool = typer.Option(
                False, "--purge-applied",
                help="Delete fully-applied closed trail segments (never the active one, "
                     "never past the apply cursor) to reclaim disk."),
            mode: Optional[str] = typer.Option(
                None, "--mode",
                help="CDC capture mode override (auto|scn|logminer|binlog|logical|mssql_cdc|sqlite_diff).")) -> None:
    """Capture source changes into the named trail, or manage its lifecycle.

    Plain form captures; --refresh-tables adopts/snapshots new source tables;
    --drop tears the extract down; --purge-applied reclaims applied trail segments.
    """
    from .cdc.engine import drop_extract, purge_applied_segments, run_extract
    from .config.store import load_config

    cfg = load_config(config)
    if drop:
        r = drop_extract(cfg, name, purge_trail=purge_trail)
        console.print(
            "[green]extract {}[/green]: dropped (registry removed={}, slot dropped={}, "
            "trail purged={})".format(name, r["removed"], r["dropped_slot"], r["purged_trail"]))
        return
    if purge_applied:
        r = purge_applied_segments(cfg, name)
        console.print(
            "[green]extract {}[/green]: purged {} applied segment(s) at cursor {}".format(
                name, r["purged_segments"], r["cursor"]))
        for p in cast("list", r["purged_paths"]):
            console.print("  [dim]removed {}[/dim]".format(p))
        return
    r = run_extract(cfg, name, refresh_tables=refresh_tables, mode=mode)
    if r.get("mode") == "binlog":
        label = "binlog since {}".format(r["since"])
    elif r.get("mode") == "mssql_cdc":
        label = "mssql cdc since {}".format(r["since"])
    elif r.get("mode") == "logminer":
        label = "logminer anchor" if r["since"] == 0 else "logminer since SCN {}".format(r["since"])
    elif r.get("mode") == "sqlite_diff":
        label = "full snapshot" if r["since"] == 0 else "sqlite diff since cycle {}".format(r["since"])
    elif r["since"] == 0:
        label = "full snapshot"
    else:
        label = "incremental since SCN {}".format(r["since"])
    console.print("[green]extract {}[/green]: captured {} change(s) ({}); watermark={}".format(
        name, r["captured"], label, r["watermark"]))
    snapped = int(cast("int", r.get("snapshotted", 0)) or 0)
    if snapped:
        console.print("  [green]snapshot-loaded {} row(s) from newly-adopted table(s)[/green]".format(
            snapped))
    for t in cast("list", r.get("new_tables", []) or []):
        console.print(
            "  [yellow]new table {} present in the source but NOT captured — run "
            "`a2h extract {} --refresh-tables` to snapshot + adopt it[/yellow]".format(t, name))
    for s in cast("list", r["skipped"]):
        console.print("  [yellow]skipped {} (no primary key)[/yellow]".format(s))
    _print_excluded_internal(cast("list", r.get("excluded_internal_tables") or []))
    skipped_rels = cast("dict", r.get("skipped_relations") or {})
    for rel, cnt in sorted(skipped_rels.items()):
        console.print(
            "  [yellow]ignored {} change(s) on out-of-scope relation {}[/yellow]".format(cnt, rel)
        )


@app.command()
def replicat(name: str = typer.Argument(..., help="Replicat (apply process) name."),
             config: str = CONFIG_OPT,
             reconcile_deletes: Optional[bool] = typer.Option(
                 None, "--reconcile-deletes/--no-deletes",
                 help="Reconcile deletes via a source/target key-set diff. Default is "
                      "mode-aware: ON for the Oracle SCN source (no delete events), OFF "
                      "for log-based sources (MySQL binlog / PG logical carry explicit "
                      "deletes; reconcile there is redundant and races a keymove). "
                      "--reconcile-deletes forces it on; --no-deletes forces it off.")) -> None:
    """Apply captured changes from the named trail to the target (idempotent)."""
    from .cdc.engine import run_replicat
    from .config.store import load_config

    cfg = load_config(config)
    r = run_replicat(cfg, name, reconcile_deletes=reconcile_deletes)
    console.print("[green]replicat {}[/green]: applied {} change(s), deleted {}, from {} read; cursor={}".format(
        name, r["applied"], r["deleted"], r["read"], r["cursor"]))
    dl = int(cast("int", r.get("dead_lettered", 0)) or 0)
    if dl:
        console.print(
            "  [red]dead-lettered {} poison record(s)[/red] (total parked: {}) — see "
            "dead_letter.jsonl in the trail dir".format(dl, r.get("dead_letter_total", dl)))
    _print_excluded_internal(cast("list", r.get("excluded_internal_tables") or []))
    for w in cast("list", r["warnings"]):
        console.print("  [yellow]warn:[/yellow] {}".format(w))


@app.command()
def extracts(config: str = CONFIG_OPT,
             lag: bool = typer.Option(
                 False, "--lag",
                 help="Also compute each extract's replication lag by querying the "
                      "source (PG slot vs current WAL LSN, MySQL binlog head, Oracle "
                      "SCN). Off by default so listing needs no source connection.")) -> None:
    """List registered CDC extracts and their capture/apply positions."""
    from .cdc.engine import dead_letter_count, extract_lag, list_extracts
    from .config.store import load_config

    cfg = load_config(config)
    rows = list_extracts(cfg)
    if not rows:
        console.print("no extracts registered")
        return
    for e in rows:
        dl = dead_letter_count(cfg, e.name)
        dl_txt = " dead_letters={}".format(dl) if dl else ""
        console.print("  {:16} schema={} tables={} watermark={} cursor={} state={}{}".format(
            e.name, e.schema, len(e.tables), e.watermark, e.apply_cursor, e.state, dl_txt))
        if lag:
            info = extract_lag(cfg, e)
            if info is None:
                console.print("      [dim]lag: unavailable (source unreachable)[/dim]")
            else:
                console.print("      [cyan]lag:[/cyan] {}".format(
                    " ".join("{}={}".format(k, v) for k, v in info.items())))


@app.command()
def status(config: str = CONFIG_OPT) -> None:
    """Show progress of the current/last migration run (from the manifest)."""
    from .config.store import load_config
    from .core.manifest import Manifest

    cfg = load_config(config)
    manifest_path, run_id = _run_context(cfg)
    if not os.path.exists(manifest_path):
        _fail("no manifest at {} (run `a2h migrate` first)".format(manifest_path))
    man = Manifest.open_readonly(manifest_path)
    try:
        summary = man.summary(run_id)
        console.print("run {}  states={}  rows_loaded={}".format(
            run_id, summary["chunk_states"], summary["rows_loaded"]))
        for fqn, n in man.rows_by_table(run_id).items():
            console.print("  {} -> {}".format(fqn, n))
        pending = man.pending_chunks(run_id)
        if pending:
            console.print("  [yellow]{} chunk(s) pending/failed[/yellow] — run `a2h resume`".format(len(pending)))
        else:
            console.print("  [green]all chunks loaded[/green]")
    finally:
        man.close()


@app.command()
def monitor(
    config: str = CONFIG_OPT,
    manifest: Optional[str] = typer.Option(
        None, "--manifest", help="Manifest DB path (overrides the one derived from -c)."),
    run_id: Optional[str] = typer.Option(
        None, "--run-id", help="Run id (overrides the one derived from -c)."),
    interval: float = typer.Option(
        1.0, "--interval", help="Refresh interval in seconds (live mode)."),
    once: bool = typer.Option(
        False, "--once", help="Render a single snapshot and exit (non-TTY / CI fallback)."),
) -> None:
    """Live full-screen monitor of an in-progress (or finished) migration run.

    Reads the run manifest READ-ONLY (sqlite WAL allows a concurrent reader), so
    `a2h monitor -c <cfg>` can watch the same run a concurrent
    `a2h migrate -c <cfg>` is writing. Exits 0 once every table is loaded.
    """
    from .monitor import run_monitor

    # Resolve manifest path + run_id. Explicit flags win; otherwise derive them
    # from the config EXACTLY like migrate/status/resume so we attach to the
    # same ledger. --manifest and --run-id must be given together (or neither).
    if manifest or run_id:
        if not (manifest and run_id):
            _fail("--manifest and --run-id must be provided together "
                  "(or use -c to derive both)")
        manifest_path = manifest
    else:
        from .config.store import load_config

        cfg = load_config(config)
        manifest_path, run_id = _run_context(cfg)
    # Both are always resolved above (the flag branch requires both; the derive
    # branch always yields both) — guard so a None can never reach run_monitor.
    if not manifest_path or not run_id:
        _fail("could not resolve manifest path and run id (pass --manifest and "
              "--run-id, or -c to derive both)")
    if not os.path.exists(manifest_path):
        _fail("no manifest at {} (run `a2h migrate` first)".format(manifest_path))
    code = run_monitor(manifest_path, run_id, interval=interval, once=once, console=console)
    raise typer.Exit(code)


@app.command()
def resume(config: str = CONFIG_OPT) -> None:
    """Resume an interrupted migration run from its manifest (continues the data load)."""
    from .config.store import (build_source_adapter, build_target_driver,
                               build_type_registry, connect_both, load_config)
    from .core.orchestrator import migrate as run_migrate

    cfg = load_config(config)
    manifest_path, run_id = _run_context(cfg)
    if not os.path.exists(manifest_path):
        _fail("no manifest to resume at {} (run `a2h migrate` first)".format(manifest_path))
    from .core.loader import ResumeDriftError

    src = build_source_adapter(cfg)
    tgt = build_target_driver(cfg)
    connect_both(src, tgt)
    try:
        try:
            stats = run_migrate(
                src, tgt, schema=cfg.source.schema, registry=build_type_registry(cfg),
                drop_existing=False, preserve_case=cfg.options.preserve_case,
                batch_size=cfg.options.batch_size, prefer_copy=cfg.options.prefer_copy,
                cfg=cfg, manifest_path=manifest_path,
                run_id=run_id, parallelism=cfg.options.parallelism,
                # Plan-affecting: MUST match what migrate passed, or the config
                # hash mismatches and resume silently resets the whole run.
                chunks_per_worker=cfg.options.chunks_per_worker, do_schema=False,
            )
        except ResumeDriftError as e:
            # Fail closed with the clear message (not a traceback): the recorded
            # plan can't be replayed safely (e.g. a table vanished from the source).
            _fail(str(e))
        if stats.total_rows_skipped:
            console.print(
                "[green]resumed[/green]: {} rows loaded, {} skipped across {} tables".format(
                    stats.total_rows_loaded, stats.total_rows_skipped, stats.tables
                )
            )
        else:
            console.print("[green]resumed[/green]: {} rows across {} tables".format(
                stats.total_rows, stats.tables))
        _print_excluded_internal(getattr(stats, "excluded_internal_tables", ()) or ())
        for w in stats.warnings:
            console.print("  [yellow]warn:[/yellow] {}".format(w))
        # Like `migrate`: a resume that still has failed chunks must exit nonzero,
        # or automation reads a persistently-incomplete target as success.
        if stats.failed_chunks:
            console.print("[red]error:[/red] {} chunk(s) still failed after resume — the "
                          "target is INCOMPLETE. Check `a2h status` and resume again "
                          "once the cause is fixed.".format(stats.failed_chunks))
            raise typer.Exit(code=1)
        if stats.failed_pks:
            console.print("[red]error:[/red] {} primary key(s) failed to create after resume — "
                          "the target is missing integrity constraints.".format(stats.failed_pks))
            raise typer.Exit(code=1)
    finally:
        src.close()
        tgt.close()


# --- MCP server (AI-agent remote administration) -----------------------------
mcp_app = typer.Typer(no_args_is_help=True, help="Run the MCP server so AI agents "
                      "can administer a2h remotely (Bearer auth + RBAC).")
app.add_typer(mcp_app, name="mcp")


@mcp_app.command("serve")
def mcp_serve(
    host: str = typer.Option("127.0.0.1", "--host", help="Bind address (HTTP transport)."),
    port: int = typer.Option(8080, "--port", help="Bind port (HTTP transport)."),
    transport: str = typer.Option("http", "--transport", help="http | stdio."),
    tokens: Optional[str] = typer.Option(
        None, "--tokens", help="token:role[,token:role...] (else $A2H_MCP_TOKENS)."),
    tokens_file: Optional[str] = typer.Option(
        None, "--tokens-file", help="Path to a token:role file (else $A2H_MCP_TOKENS_FILE)."),
    stdio_role: str = typer.Option(
        "admin", "--stdio-role", help="Role granted to the local stdio caller."),
    tool_profile: str = typer.Option(
        "full", "--tool-profile", help="full | compact (single-tool gateway saves context tokens)."),
    allow_non_loopback: bool = typer.Option(
        False, "--allow-non-loopback",
        help="Allow HTTP bind to a non-loopback address (or set $A2H_ALLOW_NON_LOOPBACK_HTTP=1)."),
) -> None:
    """Start the MCP server exposing a2h tools to AI agents over Bearer-auth HTTP (or stdio)."""
    from .mcp.server import serve

    if transport == "http":
        console.print("[bold cyan]Any2HeliosDB MCP server[/bold cyan] (http, profile={}) on "
                      "http://{}:{}/mcp".format(tool_profile, host, port))
    elif transport == "stdio":
        # stdout is the JSON-RPC channel on stdio: the banner MUST go to stderr.
        Console(stderr=True).print(
            "[bold cyan]Any2HeliosDB MCP server[/bold cyan] (stdio, role={}, profile={})".format(
                stdio_role, tool_profile))
    try:
        serve(
            transport=transport,
            host=host,
            port=port,
            tokens=tokens,
            tokens_file=tokens_file,
            stdio_role=stdio_role,
            tool_profile=tool_profile,
            allow_non_loopback=allow_non_loopback,
        )
    except KeyboardInterrupt:  # pragma: no cover
        console.print("\nstopped")


@mcp_app.command("auth")
def mcp_auth(
    role: str = typer.Option("admin", "--role", "-r",
        help="Role this token grants: viewer | operator | admin."),
    file: Optional[str] = typer.Option(None, "--file", "-f",
        help="Token file to write (default: $A2H_MCP_TOKENS_FILE or ~/.config/a2h/mcp-tokens)."),
    rotate: bool = typer.Option(False, "--rotate",
        help="Replace the file's contents instead of appending a new token."),
    show: bool = typer.Option(False, "--show",
        help="Also print the raw token (otherwise it stays only in the file)."),
) -> None:
    """Generate a Bearer token and store it in a private (0600) token file.

    The same file is what the server reads (`a2h mcp serve --tokens-file <file>`,
    or set $A2H_MCP_TOKENS_FILE) and where the secret lives for clients — keeping
    it off the command line and out of the project config. Clients authenticate
    with `Authorization: Bearer <token>`.
    """
    from .mcp.auth import (Role, _fingerprint, default_tokens_file,
                           generate_token, write_token_file)

    try:
        r = Role(role.strip().lower())
    except ValueError:
        _fail("unknown role {!r} (valid: {})".format(
            role, ", ".join(x.value for x in Role)))
    path = file or default_tokens_file()
    token = generate_token()
    write_token_file(path, token, r, append=not rotate)

    console.print("[green]wrote[/green] a [bold]{}[/bold] token to [bold]{}[/bold] "
                  "(mode 0600{})".format(r.value, path, "" if rotate else ", appended"))
    console.print("  fingerprint: {}".format(_fingerprint(token)))
    if show:
        console.print("  token: [bold]{}[/bold]".format(token))
    else:
        console.print("  [dim](the raw token stays in the file; re-run with --show to "
                      "print it)[/dim]")
    console.print("\n[bold]Serve[/bold] with this file:")
    console.print("  [cyan]a2h mcp serve --tokens-file {}[/cyan]".format(path))
    console.print("[bold]Clients[/bold] send:  [cyan]Authorization: Bearer <token>[/cyan]"
                  "   [dim](token = first ':'-field of a line in the file)[/dim]")
    console.print("[yellow]Keep this file secret[/yellow] — it grants {} access; do not "
                  "commit it.".format(r.value))


def main() -> None:
    """Console-script entrypoint: render tool errors cleanly instead of tracebacks."""
    from .errors import Any2HeliosError

    try:
        app()
    except Any2HeliosError as e:
        console.print("[red]error:[/red] {}".format(e))
        raise SystemExit(1)


if __name__ == "__main__":
    main()
