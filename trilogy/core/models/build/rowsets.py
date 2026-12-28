"""A rowset handle's rowset and its body column: which rowset a concept
reads, the body address a handle stands for, and the key a count reads."""

from __future__ import annotations

from collections.abc import Iterable

from trilogy.core.enums import Derivation, FunctionType, Purpose
from trilogy.core.models.author.concept import Concept
from trilogy.core.models.author.lineage import RowsetItem
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.functions import (
    BuildAggregateWrapper,
    BuildFilterItem,
    BuildFunction,
)
from trilogy.core.models.build.lineage import BuildRowsetItem


def rowset_of(concept: Concept | BuildConcept | None) -> str | None:
    """The rowset `concept` is a handle of."""
    if concept is None:
        return None
    lineage = concept.lineage
    if isinstance(lineage, BuildRowsetItem):
        return lineage.rowset.name
    return lineage.rowset.name if isinstance(lineage, RowsetItem) else None


def handle_content(concept: BuildConcept | None) -> BuildConcept | None:
    """The body column `concept` is a handle of; None for a non-handle."""
    if concept is None or not isinstance(concept.lineage, BuildRowsetItem):
        return None
    return concept.lineage.content


def counted_key(concept: BuildConcept) -> BuildConcept | None:
    """The key a COUNT counts: `count(order_id)`, or the content of
    `count(order_id ? cond)`. Counting a key is counting at the key's grain."""
    if not isinstance(concept.lineage, BuildAggregateWrapper):
        return None
    function = concept.lineage.function
    if function.operator != FunctionType.COUNT or len(function.arguments) != 1:
        return None
    content = function.arguments[0]
    if not isinstance(content, BuildConcept):
        return None
    if content.derivation == Derivation.FILTER and isinstance(
        content.lineage, BuildFilterItem
    ):
        inner = content.lineage.content
        if not isinstance(inner, BuildConcept):
            return None
        content = inner
    return content if content.purpose == Purpose.KEY else None


def body_address(handle: BuildConcept) -> str | None:
    """The body column a handle re-exposes, through its select alias
    (`s_cust as cust` re-exposes `s_cust`); None for a non-handle."""
    content = handle_content(handle)
    if content is None:
        return None
    lineage = content.lineage
    if isinstance(lineage, BuildFunction) and lineage.operator == FunctionType.ALIAS:
        # an alias of a constant holds its value, not a column
        aliased = lineage.concept_arguments
        return aliased[0].address if aliased else content.address
    return content.address


def body_column(concept: BuildConcept) -> BuildConcept:
    """The column a chain of handles reads in its innermost body."""
    while (content := handle_content(concept)) is not None:
        concept = content
    return concept


def rowsets_read_by(concepts: Iterable[BuildConcept]) -> set[str]:
    """Names of the rowsets whose handles these concepts are or derive from
    (`buyers_a.cust_id as a_cust` reads `buyers_a`); the walk stops at a
    handle, whose body is not the reader's to see."""
    names: set[str] = set()
    stack = list(concepts)
    seen: set[str] = set()
    while stack:
        concept = stack.pop()
        if concept.address in seen:
            continue
        seen.add(concept.address)
        if (name := rowset_of(concept)) is not None:
            names.add(name)
            continue
        stack.extend(concept.concept_arguments)
    return names
