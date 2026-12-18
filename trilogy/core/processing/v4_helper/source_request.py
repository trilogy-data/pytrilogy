"""A source request and the reads every source-planning step shares."""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field

from trilogy.core.enums import Granularity
from trilogy.core.graph_models import ReferenceGraph
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.condition_utility import and_optional
from trilogy.core.models.build.conditions import BoolExpr, BuildWhereClause
from trilogy.core.models.build.datasource import BuildDatasource, BuildUnionDatasource
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.processing.node_generators.select_helpers.datasource_nodes import (
    create_select_node,
)
from trilogy.core.processing.nodes import StrategyNode
from trilogy.core.processing.v4_helper.condition_injection import condition_row_args
from trilogy.core.processing.v4_helper.history import V4History
from trilogy.core.processing.v4_helper.network_model import SourceNetwork
from trilogy.utility import UniqueList, unique


@dataclass(frozen=True)
class SourceRequest:
    outputs: list[BuildConcept]
    environment: BuildEnvironment
    graph: ReferenceGraph
    history: V4History
    conditions: BuildWhereClause | None = None
    depth: int = 0
    # This request's answer must bind every requested output FULLY. Set only
    # by the partial-completion sub-call: completing a partial output with
    # another partial read would complete nothing. Everywhere else the search
    # prices partiality per binding and no outer mode exists.
    require_full: bool = False
    # False inside a partial-completion sub-call, so completing a partial output
    # cannot re-enter `_complete_partial_requested` on itself (infinite loop when
    # the concept has no complete source).
    complete_partials: bool = True
    # The statement WHERE this request has deliberately dropped, because some
    # caller above will apply it instead. Never rendered here -- it is carried
    # only so LABELING can see it, and today only the rollup binding reads it:
    # a pre-aggregated summary is not a legal source for an aggregate that a
    # later step will filter to a subset of the rows it already summed.
    deferred_conditions: BuildWhereClause | None = None
    # A read at one coalescing arm's row grain may stay arm-local: the rows
    # are an aggregate's input, which its consumer reassembles, or a sibling
    # contributor brings every other arm (see `_axis_arm_pinned`).
    arm_local: bool = False
    # the built nodes the group reads: where one holds a span's rows
    # (`SpanScope.reads`), a re-scan of the holder's table reads it instead
    holders: Sequence[StrategyNode] = ()


@dataclass(frozen=True)
class BridgePlan:
    concepts: list[BuildConcept]
    graph: ReferenceGraph
    # Connector aliases the network search CHOSE as join hops. Address coverage
    # must not veto planning these: a merged key's surviving address is bound by
    # the dimension scan and its input keys by the fact scan, so every address
    # looks covered, yet the two scans share no column and only the connector's
    # subplan (e.g. a merged-unnest bridge) can relate them.
    connector_aliases: tuple[str, ...] = ()
    # The cover assembles a coalescing axis from every member arm: an arm whose
    # columns another arm also carries is still that axis's own domain.
    assembles_axis: bool = False
    # Scans answering `agg(x ? c)` off a stored `agg(x)` with `c` joined on:
    # read at their own grain, re-aggregated at the merge, after the join
    # (`ObligationKind.JOINED`).
    joined_scans: tuple[str, ...] = ()
    # The scans the search chose, and for two of them the addresses it joins
    # them on, every member of each class spelled out.
    scans: frozenset[str] = frozenset()
    join_keys: Mapping[frozenset[str], frozenset[str]] = field(default_factory=dict)


def _requested_concepts(request: SourceRequest) -> UniqueList[BuildConcept]:
    return unique(
        request.outputs + condition_row_args(request.conditions),
        "address",
    )


def _usable_outputs(parents: Iterable[StrategyNode]) -> UniqueList[BuildConcept]:
    return unique([c for parent in parents for c in parent.usable_outputs], "address")


def _conditional(request: SourceRequest) -> BoolExpr | None:
    return request.conditions.conditional if request.conditions is not None else None


def _arms(datasource: BuildDatasource | BuildUnionDatasource) -> list[BuildDatasource]:
    if isinstance(datasource, BuildUnionDatasource):
        return datasource.children
    return [datasource]


def _condition_canonicals(conditions: BuildWhereClause) -> set[str]:
    return {
        c.canonical_address
        for c in conditions.row_arguments
        if c.granularity != Granularity.SINGLE_ROW
    }


def _deferred_conditions(request: SourceRequest) -> BuildWhereClause | None:
    """What a sub-request that drops `request.conditions` must still carry for
    labeling: the clause this request applies, and whatever it was already
    deferring. Dropping only the former would let a summary roll up rows a
    grandparent will filter."""
    if request.conditions is None:
        return request.deferred_conditions
    if request.deferred_conditions is None:
        return request.conditions
    return BuildWhereClause(
        conditional=and_optional(
            request.deferred_conditions.conditional, request.conditions.conditional
        )
    )


def _unconditioned(
    request: SourceRequest,
    outputs: list[BuildConcept],
    depth: int | None = None,
    require_full: bool = False,
    complete_partials: bool = True,
    arm_local: bool = False,
) -> SourceRequest:
    """A sub-request for `outputs` that drops `request.conditions` for its
    caller to apply, one level down unless `depth` says otherwise."""
    return SourceRequest(
        outputs=outputs,
        environment=request.environment,
        graph=request.graph,
        history=request.history,
        deferred_conditions=_deferred_conditions(request),
        depth=request.depth + 1 if depth is None else depth,
        require_full=require_full,
        complete_partials=complete_partials,
        arm_local=arm_local,
    )


def _scan(
    request: SourceRequest,
    node: str,
    concepts: list[BuildConcept],
    conditions: BuildWhereClause | None = None,
) -> StrategyNode:
    return create_select_node(
        node,
        concepts,
        g=request.graph,
        environment=request.environment,
        depth=request.depth + 1,
        conditions=conditions,
    )


def _chosen_source_concepts(
    environment: BuildEnvironment,
    network: SourceNetwork,
    sources: Iterable[str],
    address: str,
) -> list[BuildConcept]:
    """The concepts the chosen sources read for one equivalence class, one per
    distinct binding."""
    out: dict[str, BuildConcept] = {}
    for node in sources:
        binding = network.candidates[node].bindings.get(address)
        if binding is None:
            continue
        resolved = environment.concepts.get(
            binding.address
        ) or environment.canonical_concepts.get(binding.address)
        if resolved is not None:
            out.setdefault(resolved.address, resolved)
    return list(out.values())
