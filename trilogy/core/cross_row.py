"""The cross-row computations an expression holds (aggregates, windows, group-to):
their value depends on the rows they read.

One named in a WHERE and shown by the select is two values: the WHERE tests the
one over every row, the select shows the one over the rows the WHERE kept. The
WHERE's factory gives its own the address suffix `WHERE_SCOPE_SALT`."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from trilogy.core.enums import FunctionType, Granularity
from trilogy.core.having_normalization.aggregates import _child_exprs
from trilogy.core.models.author.concept import (
    Concept,
    ConceptRef,
    UndefinedConcept,
    UndefinedConceptFull,
)
from trilogy.core.models.author.functions import (
    AggregateWrapper,
    FilterItem,
    Function,
    NavigationWindowItem,
    NumberingWindowItem,
)
from trilogy.core.models.environment.environment import Environment

WHERE_SCOPE_SALT = "wscope"

_CROSS_ROW_LINEAGE_TYPES = (
    AggregateWrapper,
    NumberingWindowItem,
    NavigationWindowItem,
)


def _resolve_in(
    address: str, local: Mapping[str, Concept], environment: Environment
) -> Concept | None:
    found = local.get(address) or environment.concepts.get(address)
    if found is None or isinstance(found, (UndefinedConcept, UndefinedConceptFull)):
        return None
    return found


def collect_cross_row_parts(
    node: Any,
    local: Mapping[str, Concept],
    environment: Environment,
    seen: set[str],
) -> list[Any]:
    """Cross-row computation nodes (aggregate/window/group-to wrappers)
    reachable in an expression tree — through scalar composites (via the
    exhaustive ``_child_exprs`` walk shared with HAVING normalization) and
    references to derived concepts. A FilterItem is a boundary: its per-row
    value is row-invariant."""
    if isinstance(node, _CROSS_ROW_LINEAGE_TYPES):
        return [node]
    if isinstance(node, Function) and node.operator == FunctionType.GROUP:
        return [node]
    if isinstance(node, FilterItem):
        return []
    if isinstance(node, ConceptRef):
        if node.address in seen:
            return []
        seen.add(node.address)
        resolved = _resolve_in(node.address, local, environment)
        if (
            resolved is None
            or resolved.lineage is None
            or resolved.granularity == Granularity.SINGLE_ROW
        ):
            return []
        return collect_cross_row_parts(resolved.lineage, local, environment, seen)
    found: list[Any] = []
    for child in _child_exprs(node):
        found.extend(collect_cross_row_parts(child, local, environment, seen))
    return found
