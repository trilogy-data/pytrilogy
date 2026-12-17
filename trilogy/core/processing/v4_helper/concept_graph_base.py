"""The concept walk's shared state (`_Walk`) and names: a concept's node id,
its effective depth label, and the renames and statement-scoped relation
members a walk reads through."""

from collections.abc import Callable, Sequence
from dataclasses import dataclass
from functools import cached_property

from trilogy.core import graph as nx
from trilogy.core.domain_edges import DomainEdge
from trilogy.core.enums import (
    Derivation,
    FunctionType,
)
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.datasource import BuildDatasource
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.build.functions import BuildFunction

from .edges import (
    EdgeMap,
)
from .labels import (
    label_scope,
)
from .models import ConceptAttrs


def _resolved(concept: BuildConcept, environment: BuildEnvironment) -> BuildConcept:
    """The environment's own build of `concept`, or `concept` when it has none."""
    return environment.concepts.get(concept.address, concept) or concept


def _own_concept(address: str, environment: BuildEnvironment) -> BuildConcept | None:
    """The concept at `address` when it still answers under that address; a
    collapsed merge member resolves to its canonical instead."""
    concept = environment.concepts.get(address)
    return concept if concept is not None and concept.address == address else None


def _effective_label(
    concept: BuildConcept, label: str, materialized_roots: frozenset[str] = frozenset()
) -> str:
    """ROOT concepts represent input columns; their scan is shared between
    the SELECT and WHERE phases, so they always live in the blank-phase
    (scope-only) label. Everything else uses the recursion's label as-is.

    A concept in `materialized_roots` is sourced directly from a datasource
    that materializes it (a precomputed/summary table), so it behaves as a
    ROOT input here even though its lineage is derived. The set also carries
    pinned presence probes (see `pinned_probe_addresses`), which are computed
    on their member's own scan and share it between phases the same way.

    A UNION is one stacked source read in place by both phases: a WHERE over
    a stacked column is applied inside each arm, never by re-stacking the
    arms as a separate condition-phase twin."""
    if concept.address in materialized_roots or concept.derivation in (
        Derivation.ROOT,
        Derivation.UNION,
    ):
        return label_scope(label)
    return label


def node_id(label: str, address: str) -> str:
    """Compose a concept-graph node key from (label, address).

    For the default outer-query label (``""``), the key is just the bare
    address. For a labeled sub-graph the key is prefixed:
    ``"[my_rowset]local.channel_label"``. The bracketed prefix is what keeps
    the inner and outer copies of the same concept distinct when both appear
    in the graph."""
    return f"[{label}]{address}" if label else address


def _relation_members_declared_by(
    environment: BuildEnvironment, declares: Callable[[DomainEdge], bool]
) -> frozenset[str]:
    """All members of the scoped-join relations with a declared edge
    satisfying `declares`."""
    if not environment.scoped_join_key_groups:
        return frozenset()
    declared = {
        addr
        for e in environment.domain_graph.edges
        if declares(e)
        for addr in (e.source, e.target)
    }
    out: set[str] = set()
    for relation in environment.scoped_join_relations():
        if relation & declared:
            out |= relation
    return frozenset(out)


def _statement_scoped_relation_members(environment: BuildEnvironment) -> frozenset[str]:
    """All addresses of scoped-join relations that can null-extend a side:
    query-level `union/subset join a = b` and global `merge union`. Global
    identity merges are excluded; they pair INNER and never redefine row
    identity."""
    return _relation_members_declared_by(environment, lambda e: e.null_extends)


def through_renames(concepts: list[BuildConcept]) -> list[BuildConcept]:
    """`concepts` plus the sources their pure renames project."""
    out: list[BuildConcept] = []
    stack = list(concepts)
    while stack:
        concept = stack.pop()
        out.append(concept)
        lineage = concept.lineage
        if (
            isinstance(lineage, BuildFunction)
            and lineage.operator == FunctionType.ALIAS
            and isinstance(lineage.arguments[0], BuildConcept)
        ):
            stack.append(lineage.arguments[0])
    return out


@dataclass(frozen=True)
class _Walk:
    """What every `_add_concept` call of one graph build shares."""

    environment: BuildEnvironment
    graph: nx.DiGraph
    edges: EdgeMap
    attrs: dict[str, ConceptAttrs]
    datasources: Sequence[BuildDatasource]
    materialized_roots: frozenset[str] = frozenset()
    datasource_addresses: frozenset[str] = frozenset()
    pinned_probes: frozenset[str] = frozenset()
    # derived WHERE args a scan-filtered root's scan computes
    # (`scan_filter_derivations`)
    scan_computed: frozenset[str] = frozenset()
    # the outputs this plan was asked for
    demanded: frozenset[str] = frozenset()
    # the row arguments of its WHERE, and of its atoms that hold on NULL
    where_reads: frozenset[str] = frozenset()
    null_holding_reads: frozenset[str] = frozenset()

    @cached_property
    def row_dimensions(self) -> frozenset[str]:
        """The shown columns that fix a row, not computed over rows."""
        return frozenset(
            a
            for a in self.demanded
            if (c := self.environment.concepts.get(a)) is not None
            and c.derivation
            not in (Derivation.AGGREGATE, Derivation.WINDOW, Derivation.CONSTANT)
        )

    @cached_property
    def root_like(self) -> frozenset[str]:
        return self.materialized_roots | self.pinned_probes | self.scan_computed

    def node_of(self, concept: BuildConcept, label: str = "") -> str:
        """The node `concept` occupies when walked under `label`."""
        return node_id(
            _effective_label(concept, label, self.root_like), concept.address
        )
