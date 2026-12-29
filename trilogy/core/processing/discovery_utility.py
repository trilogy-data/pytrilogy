from collections.abc import Collection

from trilogy.constants import DEFAULT_NAMESPACE
from trilogy.core.constants import rowset_alias_prefix
from trilogy.core.enums import Derivation, FunctionType, Granularity
from trilogy.core.graph_models import concept_to_node
from trilogy.core.models.build.concept import BuildConcept, BuildGrain
from trilogy.core.models.build.conditions import BoolExpr
from trilogy.core.models.build.functions import BuildFilterItem, BuildFunction
from trilogy.core.processing.constants import ROOT_DERIVATIONS


def depth_to_prefix(depth: int) -> str:
    return "\t" * depth


NO_PUSHDOWN_DERIVATIONS: list[Derivation] = ROOT_DERIVATIONS + [
    Derivation.BASIC,
    Derivation.ROWSET,
    Derivation.UNNEST,
]


LOGGER_PREFIX = "[DISCOVERY LOOP]"


def get_upstream_concepts(base: BuildConcept, nested: bool = False) -> set[str]:
    return _upstream_concepts(base, nested, {})


def _upstream_concepts(
    base: BuildConcept, nested: bool, cache: dict[int, set[str]]
) -> set[str]:
    # Lineage DAGs are diamond-shaped, so unmemoized recursion is exponential.
    # BuildConcepts are immutable during resolution, so the (nested=True) result
    # is memoized by identity for the lifetime of the top-level call.
    if nested:
        memoized = cache.get(id(base))
        if memoized is not None:
            return memoized
    upstream: set[str] = set()
    if nested:
        upstream.add(base.address)
    if base.lineage:
        for x in base.lineage.concept_arguments:
            upstream |= _upstream_concepts(x, True, cache)
    if nested:
        cache[id(base)] = upstream
    return upstream


READ_THROUGH_DERIVATIONS = (
    Derivation.BASIC,
    Derivation.AGGREGATE,
    Derivation.WINDOW,
    Derivation.FILTER,
    Derivation.GROUP_TO,
)


def _reads_through(concept: BuildConcept, bound: set[str]) -> bool:
    """A derivation computed from its inputs and read from no datasource: its
    rows are wherever its inputs' are. A bound one is read from its binding."""
    return (
        concept.derivation in READ_THROUGH_DERIVATIONS
        and concept.lineage is not None
        and concept.address not in bound
    )


def _anchor_nodes(concept: BuildConcept) -> list[str]:
    """Reference-graph nodes that tie a concept into the model graph: its own
    node, its default-grain node, and its direct source args' default-grain
    nodes (derived concepts may not carry their own node, but their sources do).
    """
    nodes = [
        concept_to_node(concept),
        concept_to_node(concept.with_default_grain()),
    ]
    for arg in concept.concept_arguments:
        if isinstance(arg, BuildConcept):
            nodes.append(concept_to_node(arg.with_default_grain()))
    return nodes


def _scalar_rooted(concept: BuildConcept, _seen: set[str] | None = None) -> bool:
    """Every leaf is a literal or a grain-() root (`property <*>.x`): one row
    whatever a WHERE selects. ``sum(amount)`` is single-row but reads amount's
    rows, so it is not."""
    if concept.derivation == Derivation.ROOT or concept.lineage is None:
        return concept.granularity == Granularity.SINGLE_ROW
    seen = _seen if _seen is not None else set()
    if concept.address in seen:
        return True
    seen.add(concept.address)
    return all(
        _scalar_rooted(arg, seen)
        for arg in concept.concept_arguments
        if isinstance(arg, BuildConcept)
    )


def stored_scalar(concept: BuildConcept, roots: Collection[str] = frozenset()) -> bool:
    """A one-row value a table holds (`property <*>.pop`), or one the plan reads
    from a table among its `roots` (a stored `count(id) by *`)."""
    return concept.granularity == Granularity.SINGLE_ROW and (
        concept.derivation == Derivation.ROOT or concept.address in roots
    )


def row_reads(
    atom: BoolExpr, roots: Collection[str] = frozenset()
) -> list[BuildConcept]:
    """The columns a condition reads, through its expressions but those among
    `roots`."""
    out: list[BuildConcept] = []
    stack = list(atom.row_arguments)
    while stack:
        concept = stack.pop()
        if concept.address in roots:
            out.append(concept)
        elif concept.derivation == Derivation.BASIC:
            stack.extend(
                a for a in concept.concept_arguments if isinstance(a, BuildConcept)
            )
        elif concept.derivation != Derivation.CONSTANT:
            out.append(concept)
    return out


def tests_stored_scalars(atom: BoolExpr, roots: Collection[str] = frozenset()) -> bool:
    """A condition that reads stored one-row values alone (`fun > 50`)."""
    reads = row_reads(atom, roots)
    return bool(reads) and all(stored_scalar(c, roots) for c in reads)


def reads_one_row(concept: BuildConcept) -> bool:
    """A stored one-row value or one computed off it; an `unnest` of a constant
    reads no table either, and is many rows."""
    return concept.granularity == Granularity.SINGLE_ROW and _scalar_rooted(concept)


def _output_is_rootless(outputs: list[BuildConcept]) -> bool:
    """Every output has no datasource dependency: a constant, a single-row scalar,
    or a value generated purely from literals (lineage but no concept arguments,
    e.g. ``unnest([1,2,3,4])``). Such an output cannot correlate with any
    datasource, so a disconnected WHERE on a real model can only be an EXISTS gate."""
    if not outputs:
        return False
    return all(
        c.granularity == Granularity.SINGLE_ROW
        or c.derivation == Derivation.CONSTANT
        or (
            c.lineage is not None
            and c.derivation != Derivation.ROOT
            and not c.concept_arguments
        )
        for c in outputs
    )


def body_minted(concept: BuildConcept, rowset_name: str) -> bool:
    return concept.name.startswith(rowset_alias_prefix(rowset_name))


def _alias_source(concept: BuildConcept) -> BuildConcept:
    """The concept a select alias names, or the concept itself."""
    seen = {concept.address}
    while (
        isinstance(concept.lineage, BuildFunction)
        and concept.lineage.operator == FunctionType.ALIAS
        and len(concept.lineage.concept_arguments) == 1
        and concept.lineage.concept_arguments[0].address not in seen
    ):
        concept = concept.lineage.concept_arguments[0]
        seen.add(concept.address)
    return concept


def _strip_default_namespace(addr: str) -> str:
    # default namespace is implicit; keep other namespaces qualified
    default_prefix = f"{DEFAULT_NAMESPACE}."
    return addr.removeprefix(default_prefix)


def at_own_grain(concept: BuildConcept) -> BuildConcept:
    """A filter claims the grain of the select it was built in; planned
    standalone under the WHERE it is a set of its content's values, and at the
    select's grain the search pairs it with rows a summary does not hold."""
    if not isinstance(concept.lineage, BuildFilterItem):
        return concept
    content = concept.lineage.content
    if not isinstance(content, BuildConcept):
        return concept
    return concept.with_grain(BuildGrain(components={content.address}))
