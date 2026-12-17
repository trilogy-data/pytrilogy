"""Sourcing the inputs a condition needs, then injecting it at a node.

Used wherever v4 applies a clause over an already-materialized producer: a
rowset boundary, a multiselect's post-join WHERE, a nested select's HAVING.

Who sources an `x IN <set>` arg depends on who holds the set's lineage. A
group-graph build (ROOT, the rowset boundary) sources only its ROW args: the
graph materialized the set as groups, built them before the host, and the
strategy builder wires that provider onto the host (`_wire_existence`). A clause
applied outside any group graph (a multiselect's WHERE, a nested select's
HAVING) has no such provider and sources the set itself
(`resolve_existence_sources`).

ROOT forks the ROW branch (`root._resolve_root_condition_sources`), because it
re-sources from datasources rather than consuming parents and so must widen the
search to grain keys, seed a correlation identity, and carry ancestor atoms.
"""

from trilogy.core.exceptions import UnresolvableQueryException
from trilogy.core.graph_models import ReferenceGraph
from trilogy.core.models.build.concept import BuildConcept, BuildGrain
from trilogy.core.models.build.conditions import BuildWhereClause
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.processing.discovery_utility import at_own_grain
from trilogy.core.processing.join_resolution import PlannedPairs
from trilogy.core.processing.nodes import StrategyNode
from trilogy.core.processing.nodes.group_node import set_feeder
from trilogy.core.processing.v4_helper.condition_injection import (
    ConditionSources,
    inject_condition_at_node,
)
from trilogy.core.processing.v4_helper.history import V4History
from trilogy.core.processing.v4_helper.placement_base import (
    planning_a_set,
)
from trilogy.utility import assume_unique, unique

from .common import search_parent


def resolve_row_sources(
    node: StrategyNode,
    condition: BuildWhereClause,
    environment: BuildEnvironment,
    graph: ReferenceGraph,
    history: V4History,
    depth: int,
) -> ConditionSources:
    """Source the row args `node` does not produce onto one feeder."""
    sources = ConditionSources()
    produced_addrs = {o.address for o in node.usable_outputs}
    row_args = unique(
        [c for c in condition.row_arguments if c.address not in produced_addrs],
        "address",
    )
    if row_args:
        feeder = search_parent(row_args, environment, history, graph, depth=depth + 1)
        if feeder is None:
            raise UnresolvableQueryException(
                "Could not resolve condition row arguments "
                f"{[c.address for c in row_args]}"
            )
        # The standalone feeder plan hides its own grain keys at its FINAL
        # layer (non-mandatory there), but hidden outputs are invisible to
        # downstream join inference, so the merge back onto `node` degrades to
        # a cartesian. Un-hide any key the consumer also carries so the pair
        # joins keyed (a keyless feeder, e.g. a `by *` global, still
        # cross-joins).
        shared_hidden = {
            o.address for o in feeder.output_concepts if o.address in produced_addrs
        } & set(feeder.hidden_concepts)
        if shared_hidden:
            feeder.hidden_concepts = set(feeder.hidden_concepts) - shared_hidden
            feeder.rebuild_cache()
        sources.row_concepts = row_args
        sources.row_parents.append(feeder)
    return sources


def lookup_plan(node: StrategyNode, sources: ConditionSources) -> PlannedPairs | None:
    """The plan of the merge that rejoins `node` to its row feeders: each
    feeder is a standalone plan of its row args, looked up on its own grain."""
    if not sources.row_parents:
        return None
    return PlannedPairs.star(
        node,
        [(f, frozenset(f.resolve().grain.components)) for f in sources.row_parents],
    )


def resolve_existence_sources(
    sources: ConditionSources,
    condition: BuildWhereClause,
    environment: BuildEnvironment,
    graph: ReferenceGraph,
    history: V4History,
    depth: int,
    kept: list[BuildWhereClause] | None = None,
) -> None:
    """Source each existence (`x IN <subselect>`) arg group onto `sources`.

    For a clause applied outside any group graph only: a group-graph build
    reads the set from its graph (`existence_wiring._wire_existence`). `kept`
    is the WHERE a HAVING's sets read under: a set written there reads the
    rows the WHERE kept (`SelectGrain.select_set_reads_kept_rows`).
    """
    seen_existence_addrs: set[str] = set()
    seen_parent_ids: set[int] = set()
    for arg_group in condition.existence_arguments or ():
        # Search the FULL group even when an address was already seen in an
        # earlier group: this group's subselect must project its own columns,
        # and pre-filtering would build a feeder missing one of them.
        existence_args = unique(list(arg_group), "address")
        if not existence_args:
            continue
        ex_node = (
            _kept_feeder(existence_args, environment, history, graph, depth, kept)
            if kept
            else search_parent(existence_args, environment, history, graph, depth)
        )
        if ex_node is None:
            raise UnresolvableQueryException(
                "Could not resolve condition existence arguments "
                f"{[c.address for c in existence_args]}"
            )
        # An existence feeder is side-channel-only: slice its outputs to the
        # subselect columns (its mandatory contract). The nested plan can come
        # back carrying its predicate args as extra row outputs (`max_total`
        # for a HAVING membership), and any of those shared with the consumer
        # promotes the feeder to a row-join candidate in MergeNode resolution:
        # a spurious value-join whose grain then leaks the plan-local virt
        # across the rowset boundary. The feeder renders as the bare
        # subselect column; match it.
        existence_addrs = {c.address for c in existence_args}
        sliced = assume_unique(
            [o for o in ex_node.output_concepts if o.address in existence_addrs]
        )
        if sliced and len(sliced) < len(ex_node.output_concepts):
            ex_node.set_output_concepts(sliced)
        for concept in existence_args:
            if concept.address not in seen_existence_addrs:
                seen_existence_addrs.add(concept.address)
                sources.existence_concepts.append(concept)
        if id(ex_node) not in seen_parent_ids:
            seen_parent_ids.add(id(ex_node))
            sources.existence_parents.append(ex_node)


def _kept_feeder(
    args: list[BuildConcept],
    environment: BuildEnvironment,
    history: V4History,
    graph: ReferenceGraph,
    depth: int,
    kept: list[BuildWhereClause],
) -> StrategyNode | None:
    """The set planned under the WHERE, one row per set value."""
    with planning_a_set():
        node = search_parent(
            [at_own_grain(c) for c in args],
            environment,
            history,
            graph,
            depth,
            conditions=kept,
        )
    return set_feeder(node, tuple(args)) if node is not None else None


def resolve_and_inject_condition(
    node: StrategyNode,
    condition: BuildWhereClause,
    output_concepts: list[BuildConcept],
    environment: BuildEnvironment,
    graph: ReferenceGraph,
    history: V4History,
    depth: int,
    *,
    partial_concepts: list[BuildConcept] | None = None,
    grain: BuildGrain | None = None,
    hidden_concepts: set[str] | None = None,
    kept: list[BuildWhereClause] | None = None,
    combine_existing: bool = True,
) -> StrategyNode:
    sources = resolve_row_sources(node, condition, environment, graph, history, depth)
    resolve_existence_sources(
        sources, condition, environment, graph, history, depth=depth + 1, kept=kept
    )
    return inject_condition_at_node(
        node,
        condition,
        output_concepts,
        environment,
        sources,
        partial_concepts=partial_concepts,
        grain=grain,
        hidden_concepts=hidden_concepts,
        planned_pairs=lookup_plan(node, sources),
        combine_existing=combine_existing,
    )
