"""Dependency analysis and topological ordering for stored routines and triggers."""
from __future__ import annotations

import re
from typing import Dict, Iterable, List, Sequence, Set, Tuple

from ..core.catalog_model import Routine, Table, Trigger


def detect_routine_overloads(routines: Sequence[Routine]) -> Dict[str, List[Routine]]:
    """Group routines sharing the same ``(kind, lowercase_name)``.

    Returns only keys where more than one distinct definition/signature collides,
    so callers targeting an engine without user-routine overloading
    (``plpgsql_overloads == False``, such as Nano 5.3) can quarantine collisions
    instead of silently overwriting overload #1 with overload #2.
    """
    groups: Dict[str, List[Routine]] = {}
    for r in routines:
        short = r.name.split(".")[-1].lower()
        key = "{}:{}".format(r.kind.value, short)
        groups.setdefault(key, []).append(r)
    return {k: grp for k, grp in groups.items() if len(grp) > 1}


def partition_routines_for_tables(
    routines: Sequence[Routine],
    tables: Sequence[Table],
) -> Tuple[List[Routine], List[Routine]]:
    """Split *routines* into ``(pre_table, post_table)``.

    Routines invoked from column ``DEFAULT`` or table ``CHECK`` expressions (and
    not referencing migrated table names or returning ``trigger``) must exist
    before ``CREATE TABLE``; all remaining routines run after data load so
    ``%ROWTYPE`` / table-querying SQL functions and triggers see populated tables.
    """
    if not routines or not tables:
        return [], list(routines)

    exprs: List[str] = []
    table_patterns: List[re.Pattern[str]] = []
    for t in tables:
        table_patterns.append(
            re.compile(r"\b" + re.escape(t.name.split(".")[-1]) + r"\b", re.IGNORECASE)
        )
        for col in t.columns:
            if col.default:
                exprs.append(col.default)
        for con in t.constraints:
            if con.expression:
                exprs.append(con.expression)

    combined_expr = "\n".join(exprs)
    if not combined_expr:
        return [], list(routines)

    pre: List[Routine] = []
    post: List[Routine] = []
    for r in routines:
        ret_custom = (r.return_type.custom if r.return_type else "") or ""
        if ret_custom.strip().lower() == "trigger":
            post.append(r)
            continue
        short = r.name.split(".")[-1]
        call_re = re.compile(r"\b" + re.escape(short) + r"\s*\(", re.IGNORECASE)
        if call_re.search(combined_expr) and not any(
            pat.search(r.body or "") for pat in table_patterns
        ):
            pre.append(r)
        else:
            post.append(r)
    return pre, post


def order_procedural_objects(
    routines: Sequence[Routine],
    triggers: Sequence[Trigger],
    dep_edges: Iterable[Tuple[int, int]] = (),
) -> Tuple[List[Routine], List[Trigger]]:
    """Order routines callee-before-caller via stable Kahn topological sort.

    Combines exact catalog OID dependency edges ``(caller_oid, callee_oid)``
    with whole-word case-insensitive body-reference detection so callees always
    appear before callers. Cycles preserve original relative order. Triggers
    follow routines.
    """
    n = len(routines)
    if n < 2:
        return list(routines), list(triggers)

    short_names = [r.name.split(".")[-1].lower() for r in routines]
    bodies = [r.body or "" for r in routines]
    patterns = [re.compile(r"\b" + re.escape(nm) + r"\b", re.IGNORECASE) for nm in short_names]

    oid_to_indices: Dict[int, List[int]] = {}
    for idx, r in enumerate(routines):
        if r.oid is not None:
            oid_to_indices.setdefault(int(r.oid), []).append(idx)

    # deps[i] = indices j != i that routine i depends on (j is callee, i is caller)
    deps: List[Set[int]] = [set() for _ in range(n)]
    for caller_oid, callee_oid in dep_edges:
        for i in oid_to_indices.get(int(caller_oid), ()):
            for j in oid_to_indices.get(int(callee_oid), ()):
                if i != j:
                    deps[i].add(j)

    for i in range(n):
        body = bodies[i]
        if body:
            for j in range(n):
                if j == i or short_names[j] == short_names[i]:
                    continue
                if patterns[j].search(body):
                    deps[i].add(j)

    emitted: Set[int] = set()
    ordered_indices: List[int] = []
    remaining = list(range(n))
    progressed = True
    while remaining and progressed:
        progressed = False
        nxt: List[int] = []
        for i in remaining:
            if deps[i] <= emitted:
                ordered_indices.append(i)
                emitted.add(i)
                progressed = True
            else:
                nxt.append(i)
        remaining = nxt
    ordered_indices.extend(remaining)
    return [routines[i] for i in ordered_indices], list(triggers)
