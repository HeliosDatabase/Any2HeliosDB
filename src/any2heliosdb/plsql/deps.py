"""Dependency analysis and topological ordering for stored routines and triggers."""
from __future__ import annotations

import re
from typing import Dict, List, Sequence, Set, Tuple

from ..core.catalog_model import Routine, Trigger


def order_procedural_objects(
    routines: Sequence[Routine],
    triggers: Sequence[Trigger],
) -> Tuple[List[Routine], List[Trigger]]:
    """Order routines callee-before-caller via stable Kahn topological sort.

    If routine A calls routine B (detected by a whole-word case-insensitive
    match of B's unqualified name inside A's body), B appears before A. Cycles
    preserve original relative order. Triggers follow routines.
    """
    n = len(routines)
    if n < 2:
        return list(routines), list(triggers)

    short_names = [r.name.split(".")[-1].lower() for r in routines]
    bodies = [r.body or "" for r in routines]
    patterns = [re.compile(r"\b" + re.escape(nm) + r"\b", re.IGNORECASE) for nm in short_names]

    # deps[i] = indices j != i that routine i references in its body
    deps: List[Set[int]] = []
    name_to_indices: Dict[str, List[int]] = {}
    for idx, nm in enumerate(short_names):
        name_to_indices.setdefault(nm, []).append(idx)

    for i in range(n):
        d: Set[int] = set()
        body = bodies[i]
        if body:
            for j in range(n):
                if j == i or short_names[j] == short_names[i]:
                    continue
                if patterns[j].search(body):
                    d.add(j)
        deps.append(d)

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
