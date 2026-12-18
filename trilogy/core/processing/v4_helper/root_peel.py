"""The ROOT dimension peel: the args each reader needs and the entity clusters
peeled for them."""

from collections import defaultdict

from trilogy.core import graph as nx
from trilogy.core.enums import Derivation
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.condition_atoms import decompose_condition
from trilogy.core.models.build.conditions import (
    BoolExpr,
    BuildSubselectComparison,
    BuildWhereClause,
)
from trilogy.core.processing.utility import walk_lineage

from .constants import EdgeKind
from .edges import EdgeMap, edge_kind
from .models import ConceptAttrs
from .region_domain_base import RegionDomain
from .root_dimension_clusters import _split_root_dimension_clusters
from .root_partition_base import _grouping_keys, _RootDemand


def _select_sets(
    concept_graph: nx.DiGraph,
    concept_edges: EdgeMap,
    concept_attrs: dict[str, ConceptAttrs],
) -> bool:
    """A set written in the select (`tag ? tag in (tag ? c)`), which reads the
    rows the WHERE kept."""
    return any(
        concept_attrs[n].label == ""
        and any(
            edge_kind(concept_edges, n, succ) == EdgeKind.EXISTENCE
            for succ in concept_graph.successors(n)
        )
        for n in concept_graph.nodes
    )


def _filter_args(
    conditions: list[BuildWhereClause],
) -> tuple[frozenset[str], frozenset[str]]:
    """Row-arg addresses of the pre-aggregate WHERE atoms (no aggregate term)
    and of the clauses holding an aggregate term.

    A pre-aggregate filter narrows the rows feeding an aggregate, so its args
    stay on the fact scan, expanded through their lineage closure so the host
    can render a derived arg (``label <- concat(name, '-', variant)`` needs its
    ROOT inputs wherever the filter is evaluated); peeled to a dim join it would apply after the
    aggregate (wrong sums). A post-aggregate (HAVING-style) arg filters the
    OUTPUT, so peeling it to a dim scan semijoined on the entity key is
    faithful; a filter-only one peels only beside an output of its cluster.
    An arg can be both: its atom's peel is then judged per atom."""
    pre: set[str] = set()
    for atom in _atoms(conditions):
        for arg in atom.row_arguments:
            if arg.derivation != Derivation.AGGREGATE:
                pre |= {concept.address for concept in walk_lineage([arg])}
    post = {
        arg.address
        for clause in conditions
        if any(a.derivation == Derivation.AGGREGATE for a in clause.concept_arguments)
        for arg in clause.row_arguments
    }
    return frozenset(pre), frozenset(post)


def _atoms(
    conditions: list[BuildWhereClause],
) -> list[BuildSubselectComparison | BoolExpr]:
    return [
        atom
        for clause in conditions
        for atom in decompose_condition(clause.conditional)
    ]


def _pre_aggregate_atom_mates(
    conditions: list[BuildWhereClause],
) -> dict[str, frozenset[str]]:
    """Each pre-aggregate filter arg -> every arg of the atoms reading it: an
    atom drops whole groups only when all of its args do (`note is not null
    or amount = 4` keeps orders, not customers; `tree_form = 'x' or max(h) by
    city, species = 3` keeps (city, species) rows, not species)."""
    mates: dict[str, set[str]] = defaultdict(set)
    for atom in _atoms(conditions):
        args = {arg.address for arg in atom.row_arguments}
        for address in args:
            mates[address] |= args
    return {address: frozenset(args) for address, args in mates.items()}


def _condition_aggregate_grains(
    conditions: list[BuildWhereClause],
) -> dict[str, frozenset[str]]:
    return {
        arg.address: frozenset(arg.grain.components if arg.grain else ())
        for atom in _atoms(conditions)
        for arg in atom.row_arguments
        if arg.derivation == Derivation.AGGREGATE
    }


def _post_aggregate_basic_args(
    mandatory_list: list[BuildConcept],
) -> frozenset[str]:
    """Non-aggregate row args of output BASICs that combine aggregate outputs
    with dimension attributes (``coalesce(sum, 0) / warehouse.square_feet``).
    Such an arg is read at the consumer's post-aggregate grouping grain, so
    peeling it to its entity's dim bucket joins it on the entity key exactly
    like a selected dim column, instead of riding the fact row stream and
    dedup-ing back to the grain. Row-shape barriers
    (aggregate/window/filter/rowset/union) are not descended: an aggregate arg
    marks the output as post-aggregate; any other barrier's inputs live at
    grains this walk can't vouch for."""
    args: set[str] = set()
    for concept in mandatory_list:
        if concept.derivation != Derivation.BASIC or concept.lineage is None:
            continue
        reached = walk_lineage(
            concept.lineage.concept_arguments,
            lambda arg: arg.derivation == Derivation.BASIC,
        )
        if any(arg.derivation == Derivation.AGGREGATE for arg in reached):
            args |= {
                arg.address
                for arg in reached
                if arg.derivation in (Derivation.ROOT, Derivation.CONSTANT)
                or (arg.derivation == Derivation.BASIC and arg.lineage is not None)
            }
    return frozenset(args)


# Derivations whose output is a per-ROW scalar over its args, so an arg can be
# re-sourced from a dim table and joined back on an entity key without changing
# what the consumer reads. FILTER is included: it is not a row-shape barrier
# (see ROW_SHAPE_BARRIER_DERIVATIONS) and subsets rows without changing any
# surviving row's value, the same call `ROW_PRESERVING_AGGREGATE_INPUT_DERIVATIONS`
# makes for aggregate inputs.
_SCALAR_PROJECTION_DERIVATIONS = {Derivation.BASIC, Derivation.FILTER}


def _projected_scalar_root_args(
    mandatory_list: list[BuildConcept],
    grouping_keys: set[str],
) -> frozenset[str]:
    """ROOT leaves projected through a scalar output alias.

    The peeled arg leaves the row stream it was read from and comes back
    joined on an entity key at post-aggregate grain, so the alias must read it
    PER ROW for that substitution to be faithful. A scalar expression
    (``sales / square_feet``) qualifies; a barrier reads its arg as a
    POPULATION (an aggregate over the fact rows, a window over its partition)
    and the key-join reintroduces it at the wrong multiplicity, so barrier
    args stay on the fact bucket. A filter is scalar in that sense: it subsets
    rows without changing any surviving row's value. Other non-barrier
    derivations (MULTISELECT/TVF_UNION/SUBSELECT) are not walked.

    Nor is a scalar that is itself a grouping key: the GROUP BY reads it on the
    fact rows, before any post-aggregate join could bring its arg back."""
    args: set[str] = set()
    for concept in mandatory_list:
        if (
            concept.derivation not in _SCALAR_PROJECTION_DERIVATIONS
            or concept.lineage is None
            or concept.address in grouping_keys
        ):
            continue
        args |= {
            arg.address
            for arg in walk_lineage(
                concept.lineage.concept_arguments,
                lambda arg: arg.derivation in _SCALAR_PROJECTION_DERIVATIONS,
            )
            if arg.derivation == Derivation.ROOT
        }
    return frozenset(args)


def _finer_filter_grains(
    conditions: list[BuildWhereClause],
) -> frozenset[frozenset[str]]:
    """Grains of non-aggregate filter args that live at a multi-key grain: a
    WHERE/HAVING term needing fact-grain rows finer than any single entity
    (a partsupp measure at ``{part.id, supplier.id}``). An entity whose key
    sits inside such a grain must NOT be peeled: its rows are needed at the
    finer grain to evaluate the filter, and a standalone single-key dim scan
    can't serve it (the condition becomes unplaceable). Aggregate and rowset
    args are excluded; they are their own grouping contributor."""
    return frozenset(
        frozenset(arg.grain.components)
        for clause in conditions
        for arg in clause.row_arguments
        if arg.derivation not in (Derivation.AGGREGATE, Derivation.ROWSET)
        and arg.grain is not None
        and len(arg.grain.components) > 1
    )


def _peel_entity_clusters(
    d: _RootDemand, domains: list[RegionDomain], condition_roots: set[str]
) -> None:
    """Read the filter and output facts `_split_root_dimension_clusters`
    peels entity clusters by, and peel them."""
    projected_scalar_root_args = _projected_scalar_root_args(
        d.mandatory_list, _grouping_keys(d.buckets)
    )
    pre_aggregate_args, post_aggregate_args = _filter_args(d.conditions)
    _split_root_dimension_clusters(
        d.buckets,
        d.primary_group,
        d.environment,
        d.output_addresses | projected_scalar_root_args,
        pre_aggregate_args,
        _pre_aggregate_atom_mates(d.conditions),
        post_aggregate_args | _post_aggregate_basic_args(d.mandatory_list),
        _condition_aggregate_grains(d.conditions),
        _finer_filter_grains(d.conditions),
        domains,
        d.concept_graph,
        # a scan-filtered root reads the WHERE on its own scan, as a
        # condition stage's roots do
        condition_roots | {n for n, a in d.concept_attrs.items() if a.scan_filtered},
        _select_sets(d.concept_graph, d.concept_edges, d.concept_attrs),
    )
