"""Whether promoting an aggregate to the select's grain grows it: the
grain a set of concepts determines, through renamed sources and chained
derivations, and a single-row rowset scalar."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from trilogy.core.enums import Derivation, FunctionType, Purpose
from trilogy.core.models.author.concept import Concept, ConceptRef, Grain
from trilogy.core.models.author.functions import Function
from trilogy.core.models.author.lineage import RowsetItem, SelectLineage
from trilogy.core.models.environment.environment import Environment


def _promotion_grows_grain(
    concept: Concept,
    base_targets: list[Any],
    base_components: set[str],
    environment: Environment,
) -> bool:
    """True if adding ``concept`` as a SELECT output would enlarge the select
    grain. A bare/coarser aggregate broadcasts one value per grain row (grain
    unchanged); a *finer* off-grain aggregate (``agg(x) by k`` where ``k`` is
    finer than the grain) enters the grain as itself, which would fan the output
    out — so it must be semijoined, not promoted. A grain the base grain
    determines (`by city, tree_form` beside `city, species`, `tree_form` a
    property of `species`) is coarser: one value per base row."""
    if _grain_determined(concept, base_components, environment):
        return False
    combined = Grain.from_concepts(
        base_targets + [concept],
        where_clause=None,
        environment=environment,
        local_concepts={concept.address: concept},
    )
    # Resolve the candidate's own address through the seeded map; every other
    # target is a concrete Concept or resolves via the environment, so the only
    # possible new component beyond ``base_components`` is the candidate itself.
    return bool(combined.components - base_components)


def _grain_determined(
    concept: Concept, base_components: set[str], environment: Environment
) -> bool:
    components = concept.grain.components
    if not components:
        return False
    bound = environment.binding_closure(base_components)
    for address in {_rename_source(a, environment) for a in components} - bound:
        found = environment.concepts.get(address)
        if (
            found is None
            or found.purpose != Purpose.PROPERTY
            or not found.keys
            or not set(found.keys) <= bound
        ):
            return False
    return True


def _rename_source(address: str, environment: Environment) -> str:
    """The concept a pure rename (`city as v0`) spells, else `address`."""
    found = environment.concepts.get(address)
    lineage = found.lineage if found is not None else None
    if (
        isinstance(lineage, Function)
        and lineage.operator == FunctionType.ALIAS
        and len(lineage.arguments) == 1
        and isinstance(lineage.arguments[0], ConceptRef)
    ):
        return lineage.arguments[0].address
    return address


class _ChainedConcepts:
    """Address lookup over a select's local concepts, falling back to the
    environment — the build-time analogue of the parse layer's merged
    pending/committed view."""

    def __init__(self, local: Mapping[str, Concept], environment: Environment):
        self._local = local
        self._environment = environment

    def get(self, address: str) -> Concept | None:
        found = self._local.get(address)
        if found is not None:
            return found
        return self._environment.concepts.get(address)


def _is_single_row_rowset_scalar(
    named: Concept,
    concepts: _ChainedConcepts | Mapping[str, Concept] | None = None,
    _seen: set[str] | None = None,
) -> bool:
    """True for a rowset output whose source select is grainless — it produces
    exactly one row and so broadcasts like a scalar (``rowset r <- select
    sum(x)/sum(y) as v``). Such an output is mis-tagged ``MULTI_ROW`` granularity
    (and ``ROWSET`` derivation, not ``AGGREGATE``), so the plain scalar-promotion
    gate misses it and the HAVING predicate gets misrouted into the finer-dim
    grain-key semijoin — which silently drops rollup subtotal rows (NULL-key
    collision) and doesn't even filter correctly on a plain grouped select.
    Restricted to a single (non-union) ``SelectLineage``: a union of grainless
    arms yields one row *per arm*, not a single broadcast row.

    Also true for a BASIC concept derived only from single-row rowset scalars
    (plus literals) — e.g. ``auto avg <- ov.total / ov.count``. Combining scalars
    stays a single broadcast row, but the wrapper is ``derivation=BASIC`` (not a
    ``RowsetItem``), so without recursing the wrapper the HAVING predicate is
    again misrouted into the semijoin and rollup subtotals vanish. This is the
    natural HAVING form (`having sum(x) > my_scalar`), so it must be covered.
    Requires ``concepts`` to resolve the BASIC args (they arrive as ``ConceptRef``)."""
    lineage = named.lineage
    if isinstance(lineage, RowsetItem):
        select = lineage.rowset.select
        return isinstance(select, SelectLineage) and not select.grain.components
    if concepts is not None and named.derivation == Derivation.BASIC:
        args = named.concept_arguments
        if not args:
            return False
        if _seen is None:
            _seen = set()
        if named.address in _seen:
            return False
        _seen.add(named.address)
        resolved = [concepts.get(a.address) for a in args]
        return all(
            r is not None and _is_single_row_rowset_scalar(r, concepts, _seen)
            for r in resolved
        )
    return False
