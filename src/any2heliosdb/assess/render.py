"""Renderers for an :class:`~any2heliosdb.assess.report.AssessmentReport`.

Three surfaces, mirroring Ora2Pg's report outputs:

* :func:`render_text` — a compact plain-text summary for the terminal.
* :func:`render_json` — ``json.dumps`` of the report (machine-readable).
* :func:`render_html` — a standalone HTML page via a small Jinja2 template.
"""
from __future__ import annotations

import json
from dataclasses import asdict
from typing import Any, Dict

from jinja2 import Environment

from .report import AssessmentReport


def _as_dict(report: AssessmentReport) -> Dict[str, Any]:
    """Report as a plain dict. ``str``-Enums (Edition) serialize as their value."""
    data = asdict(report)
    # ``asdict`` keeps the Enum instance; normalize to its plain string value so
    # both JSON and the HTML template see a string.
    data["edition"] = getattr(report.edition, "value", report.edition)
    return data


def render_json(report: AssessmentReport) -> str:
    """Serialize the full report to indented JSON."""
    return json.dumps(_as_dict(report), indent=2, sort_keys=True)


def render_text(report: AssessmentReport) -> str:
    """Render a compact, human-readable plain-text summary."""
    counts = report.inventory.get("counts", {})
    lines = []
    lines.append("=" * 60)
    lines.append("HeliosDB Migration Assessment")
    lines.append("=" * 60)
    lines.append("Source dialect : {}".format(report.source_dialect))
    lines.append("Target edition : {}".format(getattr(report.edition, "value", report.edition)))
    lines.append("Schema         : {}".format(report.inventory.get("schema", "")))
    lines.append("Readiness      : {}%".format(report.readiness_pct))
    lines.append("")
    lines.append("Object inventory")
    lines.append("-" * 60)
    for key in (
        "tables",
        "columns",
        "views",
        "sequences",
        "routines",
        "triggers",
        "indexes",
        "foreign_keys",
        "types",
    ):
        if key in counts:
            lines.append("  {:<14}: {}".format(key, counts[key]))
    lines.append("")
    lines.append("Tables")
    lines.append("-" * 60)
    for table in report.inventory.get("tables", []):
        lines.append(
            "  {} ({} columns)".format(table.get("name"), table.get("column_count", 0))
        )
        for col in table.get("columns", []):
            lines.append(
                "      {:<24} {} -> {}".format(
                    col.get("name", ""),
                    col.get("source_type", ""),
                    col.get("target_sql", ""),
                )
            )
    if report.routine_costs:
        lines.append("")
        lines.append("Routine effort ({})".format(len(report.routine_costs)))
        lines.append("-" * 60)
        for rc in report.routine_costs:
            lines.append(
                "  {:<24} {:<10} units={}  person_days={}".format(
                    rc.get("name", ""), rc.get("kind", ""), rc.get("units", 0), rc.get("person_days", 0.0)
                )
            )
    lines.append("")
    lines.append("Estimated migration cost: {} person-days".format(report.cost_person_days))
    if report.table_readiness:
        lines.append("")
        lines.append("Per-table readiness")
        lines.append("-" * 60)
        for tr in report.table_readiness:
            lines.append(
                "  {:<24} {:>5}%  cols={} pk={} triggers={} part={}".format(
                    tr.get("table", ""),
                    tr.get("readiness_pct", 100.0),
                    tr.get("columns", 0),
                    "yes" if tr.get("has_pk") else "no",
                    tr.get("triggers", 0),
                    "yes" if tr.get("partitioned") else "no",
                )
            )
    if report.licensing_flags:
        lines.append("")
        lines.append("Enterprise & lock-in complexity flags ({})".format(len(report.licensing_flags)))
        lines.append("-" * 60)
        for lf in report.licensing_flags:
            lines.append(
                "  [{}] {} (x{}): {}".format(
                    lf.get("severity", "info"),
                    lf.get("feature", ""),
                    lf.get("count", 0),
                    lf.get("recommendation", ""),
                )
            )
    if report.sharding_plan:
        lines.append("")
        lines.append("Sharding layout ({} shard(s))".format(
            len(report.sharding_plan.get("shards", []))
        ))
        lines.append("-" * 60)
        for tbl in report.sharding_plan.get("tables", []):
            keys = ", ".join(k.get("name", "") for k in tbl.get("key_columns", [])) or "-"
            grp = tbl.get("colocation_group") or "-"
            lines.append("  {:<24} {:<10} key={:<14} group={}".format(
                tbl.get("name", ""), tbl.get("table_class", ""), keys, grp
            ))
    if report.gaps:
        lines.append("")
        lines.append("Gaps ({})".format(len(report.gaps)))
        lines.append("-" * 60)
        for gap in report.gaps:
            lines.append("  - {}".format(gap))
    lines.append("=" * 60)
    return "\n".join(lines)


_HTML_TEMPLATE = """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Any2HeliosDB Migration Scorecard - {{ schema }}</title>
<style>
  :root {
    --bg: #f8fafc; --card: #ffffff; --ink: #0f172a; --muted: #475569;
    --border: #e2e8f0; --accent: #0f766e; --accent-soft: #ccfbf1;
    --warn: #b45309; --warn-soft: #fef3c7;
  }
  body {
    font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
    background: var(--bg); color: var(--ink); margin: 0; padding: 2rem; line-height: 1.5;
  }
  .wrap { max-width: 1100px; margin: 0 auto; }
  h1 { font-size: 1.6rem; margin: 0 0 0.25rem; }
  .subtitle { color: var(--muted); margin: 0 0 1.5rem; font-size: 0.95rem; }
  .kpis {
    display: grid; grid-template-columns: repeat(auto-fit, minmax(180px, 1fr));
    gap: 1rem; margin-bottom: 1.75rem;
  }
  .kpi {
    background: var(--card); border: 1px solid var(--border); border-radius: 8px;
    padding: 1rem 1.1rem;
  }
  .kpi-label { font-size: 0.78rem; text-transform: uppercase; letter-spacing: 0.04em; color: var(--muted); }
  .kpi-val { font-size: 1.55rem; font-weight: 700; margin-top: 0.2rem; color: var(--accent); }
  table {
    width: 100%; border-collapse: collapse; margin-bottom: 1.5rem;
    background: var(--card); border: 1px solid var(--border); border-radius: 6px;
  }
  th, td { border-bottom: 1px solid var(--border); padding: 8px 12px; text-align: left; font-size: 0.9rem; }
  th { background: #f1f5f9; font-weight: 600; color: var(--ink); }
  tr:last-child td { border-bottom: none; }
  .meta td:first-child { font-weight: 600; width: 220px; color: var(--muted); }
  caption { font-weight: 700; text-align: left; margin-bottom: 0.5rem; font-size: 1rem; }
  code { background: #f1f5f9; padding: 1px 5px; border-radius: 4px; font-size: 0.85rem; }
  .badge {
    display: inline-block; padding: 2px 8px; border-radius: 999px;
    font-size: 0.78rem; font-weight: 600; background: var(--accent-soft); color: var(--accent);
  }
  .badge-warn { background: var(--warn-soft); color: var(--warn); }
</style>
</head>
<body>
<div class="wrap">
<h1>Any2HeliosDB Migration Scorecard</h1>
<p class="subtitle">Schema <code>{{ schema or "(default)" }}</code> · Source <strong>{{ source_dialect }}</strong> · Target <strong>{{ edition }}</strong></p>

<div class="kpis">
  <div class="kpi"><div class="kpi-label">Automated Readiness</div><div class="kpi-val">{{ readiness_pct }}%</div></div>
  <div class="kpi"><div class="kpi-label">Estimated Effort</div><div class="kpi-val">{{ cost_person_days }}d</div></div>
  <div class="kpi"><div class="kpi-label">Tables / Columns</div><div class="kpi-val">{{ counts.get("tables", 0) }} / {{ counts.get("columns", 0) }}</div></div>
  <div class="kpi"><div class="kpi-label">Review Gaps</div><div class="kpi-val">{{ gaps|length }}</div></div>
</div>

<table class="meta">
  <caption>Run Summary</caption>
  <tr><td>Source dialect</td><td>{{ source_dialect }}</td></tr>
  <tr><td>Target edition</td><td>{{ edition }}</td></tr>
  <tr><td>Schema</td><td>{{ schema }}</td></tr>
  <tr><td>Automated readiness</td><td>{{ readiness_pct }}%</td></tr>
  <tr><td>Estimated cost</td><td>{{ cost_person_days }} person-days</td></tr>
</table>

<table>
  <caption>Object inventory</caption>
  <tr><th>Object</th><th>Count</th></tr>
  {% for key, value in counts.items() %}
  <tr><td>{{ key }}</td><td>{{ value }}</td></tr>
  {% endfor %}
</table>

{% if routine_costs %}
<table>
  <caption>Procedural Effort Breakdown ({{ routine_costs|length }})</caption>
  <tr><th>Routine</th><th>Kind</th><th>Complexity units</th><th>Estimated person-days</th></tr>
  {% for rc in routine_costs %}
  <tr>
    <td>{{ rc.name }}</td>
    <td>{{ rc.kind }}</td>
    <td>{{ rc.units }}</td>
    <td>{{ rc.person_days }}</td>
  </tr>
  {% endfor %}
</table>
{% endif %}

{% if table_readiness %}
<table>
  <caption>Per-Table Migration Readiness ({{ table_readiness|length }} tables)</caption>
  <tr><th>Table</th><th>Columns</th><th>PK</th><th>Triggers</th><th>Partitioned</th><th>Readiness</th></tr>
  {% for tr in table_readiness %}
  <tr>
    <td><code>{{ tr.table }}</code></td>
    <td>{{ tr.columns }}</td>
    <td>{{ "yes" if tr.has_pk else "no" }}</td>
    <td>{{ tr.triggers }}</td>
    <td>{{ "yes" if tr.partitioned else "no" }}</td>
    <td><span class="badge">{{ tr.readiness_pct }}%</span></td>
  </tr>
  {% endfor %}
</table>
{% endif %}

{% if licensing_flags %}
<table>
  <caption>Enterprise Licensing &amp; Lock-In Complexity Flags ({{ licensing_flags|length }})</caption>
  <tr><th>Feature</th><th>Count</th><th>Severity</th><th>Recommendation</th></tr>
  {% for lf in licensing_flags %}
  <tr>
    <td>{{ lf.feature }}</td>
    <td>{{ lf.count }}</td>
    <td><span class="badge badge-warn">{{ lf.severity }}</span></td>
    <td>{{ lf.recommendation }}</td>
  </tr>
  {% endfor %}
</table>
{% endif %}

{% for table in tables %}
<table>
  <caption>{{ table.name }} ({{ table.column_count }} columns)</caption>
  <tr><th>Column</th><th>Source type</th><th>Target SQL</th><th>Nullable</th></tr>
  {% for col in table.columns %}
  <tr>
    <td><code>{{ col.name }}</code></td>
    <td>{{ col.source_type }}</td>
    <td><code>{{ col.target_sql }}</code></td>
    <td>{{ col.nullable }}</td>
  </tr>
  {% endfor %}
</table>
{% endfor %}

{% if gaps %}
<table>
  <caption>Gaps &amp; Manual Review Items ({{ gaps|length }})</caption>
  <tr><th>Object</th><th>Severity</th><th>Feature</th><th>Recommendation</th></tr>
  {% for gap in gaps %}
  <tr>
    <td>{{ gap.get("object_ref", "-") }}</td>
    <td><span class="badge badge-warn">{{ gap.get("severity", "info") }}</span></td>
    <td>{{ gap.get("feature", gap.get("detail", gap)) }}</td>
    <td>{{ gap.get("recommendation", "") }}</td>
  </tr>
  {% endfor %}
</table>
{% endif %}
{% if sharding_plan %}
<table>
  <caption>HeliosProxy Sharding Topology Preview ({{ sharding_plan.get("shards", [])|length }} shards)</caption>
  <tr><th>Table</th><th>Class</th><th>Key Column</th><th>Colocation Group</th><th>Reason</th></tr>
  {% for tbl in sharding_plan.get("tables", []) %}
  <tr>
    <td><code>{{ tbl.get("name", "") }}</code></td>
    <td><span class="badge">{{ tbl.get("table_class", "") }}</span></td>
    <td><code>{{ (tbl.get("key_columns", []) | map(attribute="name") | join(", ")) or "-" }}</code></td>
    <td><code>{{ tbl.get("colocation_group") or "-" }}</code></td>
    <td>{{ tbl.get("reason", "") }}</td>
  </tr>
  {% endfor %}
</table>
{% endif %}
</div>
</body>
</html>
"""


def render_html(report: AssessmentReport) -> str:
    """Render the report as a standalone HTML scorecard via Jinja2."""
    env = Environment(autoescape=True)
    template = env.from_string(_HTML_TEMPLATE)
    inventory = report.inventory
    return template.render(
        source_dialect=report.source_dialect,
        edition=getattr(report.edition, "value", report.edition),
        schema=inventory.get("schema", ""),
        readiness_pct=report.readiness_pct,
        cost_person_days=report.cost_person_days,
        counts=inventory.get("counts", {}),
        tables=inventory.get("tables", []),
        table_readiness=report.table_readiness,
        licensing_flags=report.licensing_flags,
        routine_costs=report.routine_costs,
        gaps=report.gaps,
        sharding_plan=report.sharding_plan,
    )
