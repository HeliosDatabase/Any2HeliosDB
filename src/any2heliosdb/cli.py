"""Any2HeliosDB command-line interface (``a2h``).

Verbs mirror Ora2Pg's workflow, modernized: an interactive ``wizard`` plus
``assess`` / ``export`` / ``migrate`` / ``test*`` / ``report`` and the CDC verbs
``extract`` / ``replicat``. Heavy imports are deferred into each command so
``--help`` and ``doctor`` work with only the core deps installed.
"""
from __future__ import annotations

import hashlib
import importlib.util
import os
from typing import NoReturn, Optional, cast

import typer
from rich.console import Console
from rich.table import Table as RichTable

from . import __version__

app = typer.Typer(
    add_completion=False,
    no_args_is_help=True,
    pretty_exceptions_enable=False,  # we render our own friendly errors in main()
    help="Migrate Oracle / MySQL / PostgreSQL / SQL Server into HeliosDB-Nano or stock PostgreSQL (a modern Ora2Pg successor).",
)
console = Console()
CONFIG_OPT = typer.Option("config.toml", "--config", "-c", help="Project config TOML.")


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
    key = "{}:{}/{}->{}:{}/{}".format(
        cfg.source.host, cfg.source.port, cfg.source.schema or "",
        cfg.target.host, cfg.target.port, cfg.target.dbname)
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
) -> None:
    """Assess the migration: object inventory, type mapping, cost estimate, target gaps."""
    from .config.store import build_source_adapter, build_type_registry, load_config
    from .assess import render
    from .assess.report import build_report, cached_target_edition
    from .plsql.procedural import build_procedural_gaps

    cfg = load_config(config)
    src = build_source_adapter(cfg)
    src.connect()
    try:
        schema = src.introspect_schema(cfg.source.schema)
        # Procedural/advanced objects (routines, triggers, mviews, partitions) are
        # surfaced as gaps so the report counts + recommends them (`export` writes
        # their source to a .review.sql).
        report = build_report(
            schema,
            build_type_registry(cfg),
            edition=cached_target_edition(cfg),
            gap_report=build_procedural_gaps(schema),
        )
        renderer = {"text": render.render_text, "json": render.render_json,
                    "html": render.render_html}.get(fmt)
        if renderer is None:
            _fail("unknown format '{}' (text|json|html)".format(fmt))
        text = renderer(report)
        if output:
            with open(output, "w") as f:
                f.write(text)
            console.print("wrote {}".format(output))
        else:
            console.print(text)
    finally:
        src.close()


# --- schema export -----------------------------------------------------------
@app.command()
def export(
    config: str = CONFIG_OPT,
    output: str = typer.Option("schema.sql", "--output", "-o", help="DDL output file."),
) -> None:
    """Export the source schema as HeliosDB DDL (tables, sequences, indexes, FKs, views)."""
    from .config.store import build_source_adapter, load_config
    from .core.export import build_ddl

    cfg = load_config(config)
    src = build_source_adapter(cfg)
    src.connect()
    try:
        schema = src.introspect_schema(cfg.source.schema)
        # Same engine path the `export` MCP tool uses, so the CLI and an agent get
        # byte-identical DDL (tables, sequences, indexes, views, FKs).
        with open(output, "w") as f:
            f.write(build_ddl(cfg, schema))
        console.print("wrote {} ({} tables, {} sequences, {} views)".format(
            output, len(schema.tables), len(schema.sequences), len(schema.views)))
        # Procedural/advanced objects are NOT auto-translated (v1.0.0); emit their
        # verbatim source to a .review.sql companion for manual porting.
        from .plsql.procedural import render_review
        review = render_review(schema)
        if review:
            base = output[:-4] if output.endswith(".sql") else output
            review_path = base + ".review.sql"
            with open(review_path, "w") as rf:
                rf.write(review)
            console.print(
                "wrote {} ({} routines, {} triggers, {} materialized views — manual review)".format(
                    review_path, len(schema.routines), len(schema.triggers), len(schema.mviews)))
    finally:
        src.close()


# --- migrate (schema + data) -------------------------------------------------
@app.command()
def migrate(config: str = CONFIG_OPT) -> None:
    """Run a full schema+data migration end to end (the primary command)."""
    from .config.store import (build_source_adapter, build_target_driver,
                               build_type_registry, connect_both, load_config)
    from .core.orchestrator import migrate as run_migrate

    from .core.loader import ResumeDriftError

    cfg = load_config(config)
    src = build_source_adapter(cfg)
    tgt = build_target_driver(cfg)
    connect_both(src, tgt)
    try:
        manifest_path, run_id = _run_context(cfg)
        try:
            stats = run_migrate(
                src, tgt, schema=cfg.source.schema, registry=build_type_registry(cfg),
                drop_existing=cfg.options.drop_existing, preserve_case=cfg.options.preserve_case,
                batch_size=cfg.options.batch_size, prefer_copy=cfg.options.prefer_copy,
                cfg=cfg, manifest_path=manifest_path, run_id=run_id, parallelism=cfg.options.parallelism,
                chunks_per_worker=cfg.options.chunks_per_worker,
            )
        except ResumeDriftError as e:
            # A drop_existing=false re-run resumes the recorded plan; if it can't be
            # replayed safely (e.g. a recorded table vanished) fail closed, cleanly.
            _fail(str(e))
        console.print("[green]migrated[/green] {} tables, {} rows (load_mode={})".format(
            stats.tables, stats.total_rows, stats.load_mode))
        for tbl, n in stats.rows.items():
            console.print("  {} -> {}".format(tbl, n))
        for w in stats.warnings:
            console.print("  [yellow]warn:[/yellow] {}".format(w))
        # A partial load must NOT look like success: fail loudly so CI/automation
        # catches it and the user can `a2h status` / `a2h resume`.
        if stats.failed_chunks:
            console.print("[red]error:[/red] {} chunk(s) failed to load — the target is "
                          "INCOMPLETE. Run `a2h status` then `a2h resume`.".format(stats.failed_chunks))
            raise typer.Exit(code=1)
    finally:
        src.close()
        tgt.close()


@app.command()
def load(config: str = CONFIG_OPT) -> None:
    """Load data (currently runs the full migrate; data-only resume lands with the data engine)."""
    migrate(config)


# --- validation --------------------------------------------------------------
@app.command(name="test")
def test_(config: str = CONFIG_OPT) -> None:
    """TEST: object-inventory diff (source vs target)."""
    from .config.store import build_source_adapter, build_target_driver, connect_both, load_config
    from .validate.structure import run_test
    from .validate.util import effective_preserve_case

    cfg = load_config(config)
    src = build_source_adapter(cfg)
    tgt = build_target_driver(cfg)
    connect_both(src, tgt)
    try:
        res = run_test(src.introspect_schema(cfg.source.schema), tgt,
                       effective_preserve_case(cfg, tgt))
        _print_validation(res)
        raise typer.Exit(0 if res.passed else 1)
    finally:
        src.close()
        tgt.close()


@app.command(name="test-count")
def test_count(config: str = CONFIG_OPT) -> None:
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
        res = run_test_count(src, tgt, schema.tables, effective_preserve_case(cfg, tgt))
        _print_validation(res)
        raise typer.Exit(0 if res.passed else 1)
    finally:
        src.close()
        tgt.close()


@app.command(name="test-data")
def test_data(
    config: str = CONFIG_OPT,
    sample: int = typer.Option(1000, "--sample", help="Rows per table to compare (0 = all)."),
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
        for t in src.introspect_schema(cfg.source.schema).tables:
            res = run_test_data(src, tgt, t, sample_rows=sample,
                                max_errors=cfg.options.test_data_max_errors,
                                batch_size=cfg.options.batch_size,
                                preserve_case=effective_preserve_case(cfg, tgt))
            _print_validation(res)
            failed = failed or not res.passed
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


@app.command()
def report(
    config: str = CONFIG_OPT,
    fmt: str = typer.Option("text", "--format", "-f", help="text | json | html"),
    output: Optional[str] = typer.Option(None, "--output", "-o", help="Write report to a file."),
) -> None:
    """Render the migration assessment report (alias of `assess`)."""
    assess(config=config, fmt=fmt, output=output)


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
                     "never past the apply cursor) to reclaim disk.")) -> None:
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
    r = run_extract(cfg, name, refresh_tables=refresh_tables)
    if r.get("mode") == "binlog":
        label = "binlog since {}".format(r["since"])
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
        console.print("[green]resumed[/green]: {} rows across {} tables".format(
            stats.total_rows, stats.tables))
        for w in stats.warnings:
            console.print("  [yellow]warn:[/yellow] {}".format(w))
        # Like `migrate`: a resume that still has failed chunks must exit nonzero,
        # or automation reads a persistently-incomplete target as success.
        if stats.failed_chunks:
            console.print("[red]error:[/red] {} chunk(s) still failed after resume — the "
                          "target is INCOMPLETE. Check `a2h status` and resume again "
                          "once the cause is fixed.".format(stats.failed_chunks))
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
