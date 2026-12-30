"""Minting an environment's structural, binding and FD edges, and the full
graph a build reads (`assemble_full_graph`), cached per environment."""

from collections.abc import Iterable
from functools import partial
from typing import Any
from weakref import ReferenceType, ref

from trilogy.core.domain_edges import (
    BindingEdge,
    DomainEdge,
    EdgeProvenance,
    FDEdge,
    structural_domain_edge,
)
from trilogy.core.domain_graph import DomainGraph
from trilogy.core.enums import Derivation, FunctionType, Purpose
from trilogy.core.models.author.lineage import RowsetItem
from trilogy.core.models.author.select_grain import _reads_bare_aggregate
from trilogy.core.models.environment.identity import HeldState, source_state


def _unique_concepts(environment: Any) -> Iterable[Any]:
    seen: set[str] = set()
    for concept in environment.concepts.values():
        if concept.address in seen:
            continue
        seen.add(concept.address)
        yield concept


def mint_structural_edges(environment: Any) -> list[DomainEdge]:
    out: list[DomainEdge] = []
    for concept in _unique_concepts(environment):
        edge = structural_domain_edge(concept)
        if edge is not None:
            out.append(edge)
    return out


def mint_binding_edges(environment: Any) -> list[BindingEdge]:
    out: list[BindingEdge] = []
    for datasource in environment.datasources.values():
        non_partial_for = datasource.non_partial_for
        for column in datasource.columns:
            complete = column.is_complete
            out.append(
                BindingEdge(
                    datasource=datasource.identifier,
                    safe_identifier=datasource.safe_identifier,
                    concept=column.concept.address,
                    complete=complete,
                    condition=(
                        non_partial_for.conditional
                        if not complete and non_partial_for is not None
                        else None
                    ),
                )
            )
    return out


def _row_determinants(datasource: Any) -> frozenset[str]:
    """What a table's bindings are a function of: its grain, plus the
    discriminator it binds when it is a `complete where` arm, which is unique
    on its grain only among its own rows (`Stack.unbound_arm_repeats_grain`).
    A `~` column is unique per row all the same: partiality bounds a value's
    domain (`DomainGraph.covers`), not its uniqueness."""
    grain = frozenset(datasource.grain.components)
    non_partial_for = datasource.non_partial_for
    if not grain or non_partial_for is None:
        return grain
    bound = {column.concept.address for column in datasource.columns}
    return grain | {
        c.address for c in non_partial_for.concept_arguments if c.address in bound
    }


def _is_alias(lineage: Any) -> bool:
    from trilogy.core.models.author.functions import Function
    from trilogy.core.models.build.functions import BuildFunction

    return (
        isinstance(lineage, (Function, BuildFunction))
        and lineage.operator == FunctionType.ALIAS
    )


def derived_key_inputs(concept: Any, concepts: Any = None) -> frozenset[str]:
    """The grain of a derived key's inputs (`key cls <- case ...`): its values
    are its own grain, but it is a function of those rows, as a property is of
    its keys. Empty for anything else, a rename of a key included."""
    lineage = concept.lineage
    if (
        concept.purpose != Purpose.KEY
        or concept.derivation != Derivation.BASIC
        or lineage is None
    ):
        return frozenset()
    args = [
        (concepts.get(arg.address) if concepts else None) or arg
        for arg in lineage.concept_arguments
    ]
    if _is_alias(lineage) and all(arg.purpose == Purpose.KEY for arg in args):
        return frozenset()
    out: set[str] = set()
    for arg in args:
        if arg.grain:
            out |= arg.grain.components
    return frozenset(out - {concept.address})


def _bare_value(concept: Any, environment: Any, read_back: dict[str, Any]) -> bool:
    """`max(x) - max(x) by k` read back from a rowset: the bare aggregate is
    read at the body's grain, so `k` alone determines no value of it."""
    return (
        concept.address in read_back
        and concept.derivation == Derivation.BASIC
        and concept.lineage is not None
        and _reads_bare_aggregate(concept.lineage, environment)
    )


def _declared_keys(
    concept: Any, environment: Any, read_back: dict[str, Any]
) -> frozenset[str]:
    """A bare value is keyed by the grain of the select it is read in; any
    other concept by its own keys."""
    if _bare_value(concept, environment, read_back):
        grain = read_back[concept.address].grain.components
        return frozenset(grain) - {concept.address}
    return frozenset(concept.keys or derived_key_inputs(concept, environment.concepts))


def _mint_concept_fds(environment: Any) -> list[FDEdge]:
    out: list[FDEdge] = []
    concepts = list(_unique_concepts(environment))
    read_back = {
        c.lineage.content.address: c.lineage.rowset.select
        for c in concepts
        if isinstance(c.lineage, RowsetItem)
    }
    for concept in concepts:
        keys = _declared_keys(concept, environment, read_back)
        if keys:
            out.append(
                FDEdge(
                    determinants=keys,
                    dependent=concept.address,
                    provenance=EdgeProvenance.DECLARED,
                )
            )
    return out


def _mint_source_fds(environment: Any) -> list[FDEdge]:
    out: list[FDEdge] = []
    for datasource in environment.datasources.values():
        grain = _row_determinants(datasource)
        if not grain:
            continue
        for column in datasource.columns:
            address = column.concept.address
            if address in grain:
                continue
            out.append(
                FDEdge(
                    determinants=grain,
                    dependent=address,
                    provenance=EdgeProvenance.BINDING,
                    scope=datasource.identifier,
                )
            )
    return out


def mint_fd_edges(environment: Any) -> list[FDEdge]:
    return _mint_concept_fds(environment) + _mint_source_fds(environment)


SourceEdges = tuple[list[BindingEdge], list[FDEdge]]
# id(environment) -> (weak handle, datasource state, edges). A statement moves
# the concepts and leaves the tables, whose edges are most of the minting.
_SOURCE_CACHE: dict[int, tuple[ReferenceType, HeldState, SourceEdges]] = {}


def _evict_sources(key: int, _dead: ReferenceType) -> None:
    _SOURCE_CACHE.pop(key, None)


def _source_edges(environment: Any) -> SourceEdges:
    key = id(environment)
    state = source_state(environment.datasources.values())
    cached = _SOURCE_CACHE.get(key)
    if cached is not None and cached[0]() is environment and cached[1].same(state):
        return cached[2]
    edges = mint_binding_edges(environment), _mint_source_fds(environment)
    _SOURCE_CACHE[key] = (ref(environment, partial(_evict_sources, key)), state, edges)
    return edges


# id(environment) -> (weak handle, mutation stamp, minted edge tuples). Same
# identity idiom as functional_dependency._FACTS_CACHE, PLUS a mutation stamp:
# the AUTHOR environment, unlike a BuildEnvironment, mutates between statements
# (each parse adds concepts), so identity alone cannot prove freshness. The
# stamp is the write counters of the two dicts minting reads — overlay
# push/pop counts as a write (see EnvironmentConceptDict.mutations).
_MINTED_CACHE: dict[
    int,
    tuple[
        ReferenceType,
        tuple[int, int],
        tuple[tuple[DomainEdge, ...], tuple[BindingEdge, ...], tuple[FDEdge, ...]],
    ],
] = {}


def _evict_minted(key: int, _dead: ReferenceType) -> None:
    _MINTED_CACHE.pop(key, None)
    _ASSEMBLED_CACHE.pop(key, None)


def _minted_edges(
    environment: Any,
) -> tuple[tuple[DomainEdge, ...], tuple[BindingEdge, ...], tuple[FDEdge, ...]]:
    key = id(environment)
    stamp = (environment.concepts.mutations, environment.datasources.mutations)
    cached = _MINTED_CACHE.get(key)
    if cached is not None and cached[0]() is environment and cached[1] == stamp:
        return cached[2]
    bindings, source_fds = _source_edges(environment)
    minted = (
        tuple(mint_structural_edges(environment)),
        tuple(bindings),
        (*_mint_concept_fds(environment), *source_fds),
    )
    _MINTED_CACHE[key] = (ref(environment, partial(_evict_minted, key)), stamp, minted)
    return minted


# id(environment) -> (minted tuple the entry was built against, declared edge
# identities -> assembled graph). Freshness rides on the minted tuple's object
# identity: `_minted_edges` returns a new tuple whenever the environment state
# stamp moves, so `entry minted is current minted` proves the whole entry.
# Evicted alongside _MINTED_CACHE by the same weakref callback. Holds no
# reference to the environment (edges are plain address strings), so the entry
# cannot keep its own key alive.
_ASSEMBLED_CACHE: dict[
    int,
    tuple[
        tuple[tuple[DomainEdge, ...], tuple[BindingEdge, ...], tuple[FDEdge, ...]],
        dict[tuple[tuple, ...], DomainGraph],
    ],
] = {}


def assemble_full_graph(environment: Any, declared: DomainGraph) -> DomainGraph:
    """The BuildEnvironment graph: the declared edges (global + this build's
    scoped overlay, already collected in `declared`) plus structural, binding
    and FD edges minted from the author environment. Linear in model size —
    and re-run once per materialization (11x on a nested-heavy statement), so
    the assembled graph is cached per (environment state, declared edge set):
    it is a pure function of the two, no consumer mutates a built graph
    (`with_overlay` copies), and edge objects are plain shared data."""
    minted = _minted_edges(environment)
    key = id(environment)
    entry = _ASSEMBLED_CACHE.get(key)
    if entry is None or entry[0] is not minted:
        entry = (minted, {})
        _ASSEMBLED_CACHE[key] = entry
    # Only `declared.edges` is consumed below, so it alone keys the entry —
    # widen this if the assembly ever starts reading declared bindings/FDs.
    declared_key = tuple(e.identity() for e in declared.edges)
    cached = entry[1].get(declared_key)
    if cached is not None:
        return cached
    structural, bindings, fds = minted
    graph = DomainGraph(
        edges=[*declared.edges, *structural], binding_edges=bindings, fd_edges=fds
    )
    entry[1][declared_key] = graph
    return graph
