"""Subprocess CLI and Smithery / MCP registry entrypoint tests."""
from __future__ import annotations

import json
import os
import re
import subprocess
import sys
from pathlib import Path

import yaml


REPO_ROOT = Path(__file__).resolve().parents[2]
_ANSI_RE = re.compile(r"\x1b\[[0-9;]*m")


def _run_a2h(*args: str, stdin_data: str | None = None, env_extra: dict[str, str] | None = None):
    env = os.environ.copy()
    src_dir = str(REPO_ROOT / "src")
    env["PYTHONPATH"] = src_dir + (os.pathsep + env["PYTHONPATH"] if env.get("PYTHONPATH") else "")
    env["NO_COLOR"] = "1"
    env["TERM"] = "dumb"
    if env_extra:
        env.update(env_extra)
    return subprocess.run(
        [sys.executable, "-m", "any2heliosdb", *args],
        input=stdin_data,
        text=True,
        capture_output=True,
        env=env,
        timeout=20,
    )


def test_a2h_help_lists_ora2pg_and_mcp_verbs():
    proc = _run_a2h("--help")
    assert proc.returncode == 0
    for verb in ("assess", "migrate", "test-count", "test-data", "extract", "replicat", "mcp"):
        assert verb in proc.stdout


def test_a2h_mcp_serve_help_exposes_all_flags():
    proc = _run_a2h("mcp", "serve", "--help")
    assert proc.returncode == 0
    plain = _ANSI_RE.sub("", proc.stdout)
    for flag in (
        "--host",
        "--port",
        "--transport",
        "--tokens",
        "--tokens-file",
        "--stdio-role",
        "--tool-profile",
        "--allow-non-loopback",
    ):
        assert flag in plain


def test_a2h_mcp_serve_stdio_roundtrip():
    requests = "\n".join([
        json.dumps({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2026-07-28"}}),
        json.dumps({"jsonrpc": "2.0", "id": 2, "method": "server/discover", "params": {}}),
        json.dumps({"jsonrpc": "2.0", "id": 3, "method": "tools/call", "params": {"name": "a2h", "arguments": {"action": "doctor", "args": {}}}}),
    ]) + "\n"
    proc = _run_a2h(
        "mcp", "serve",
        "--transport", "stdio",
        "--tool-profile", "compact",
        "--stdio-role", "viewer",
        stdin_data=requests,
    )
    assert proc.returncode == 0, proc.stderr
    lines = [json.loads(line) for line in proc.stdout.strip().splitlines() if line.strip()]
    assert len(lines) == 3
    assert lines[0]["result"]["protocolVersion"] == "2026-07-28"
    assert lines[1]["result"]["resultType"] == "complete"
    assert [t["name"] for t in lines[1]["result"]["tools"]] == ["a2h", "a2h_list_actions"]
    assert lines[2]["result"]["structuredContent"]["ok"] is True


def test_a2h_mcp_serve_rejects_non_loopback_without_opt_in(tmp_path):
    tok_file = tmp_path / "tokens.txt"
    tok_file.write_text("demo-tok:viewer\n", encoding="utf-8")
    proc = _run_a2h(
        "mcp", "serve",
        "--transport", "http",
        "--host", "0.0.0.0",
        "--tokens-file", str(tok_file),
    )
    assert proc.returncode != 0
    assert "non-loopback" in (proc.stdout + proc.stderr).lower()


def test_smithery_server_json_and_glama_manifests():
    smithery = yaml.safe_load((REPO_ROOT / "smithery.yaml").read_text(encoding="utf-8"))
    assert smithery["startCommand"]["type"] == "stdio"
    assert "uvx" in smithery["startCommand"]["commandFunction"]
    assert "any2heliosdb" in smithery["startCommand"]["commandFunction"]

    server = json.loads((REPO_ROOT / "server.json").read_text(encoding="utf-8"))
    assert server["name"] == "io.github.HeliosDatabase/any2heliosdb"
    assert server["packages"][0]["runtimeHint"] == "uvx"

    glama = json.loads((REPO_ROOT / "glama.json").read_text(encoding="utf-8"))
    assert "danimoya" in glama["maintainers"]
