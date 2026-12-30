"""An aggregate's input deduplicated to the grain it reads: the columns,
the parents already at that grain and the row-preserving test."""

from collections.abc import Mapping

from trilogy.core.constants import ALL_ROWS_ADDRESS
from trilogy.core.enums import Derivation, Purpose
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.build.functional_dependency import strict_fd_determines
from trilogy.core.models.build.functions import BuildAggregateWrapper, BuildFilterItem
from trilogy.core.processing.aggregate_rollup import (
    sourced_arguments,
    sourced_function_arguments,
)
from trilogy.core.processing.nodes import GroupNode, MergeNode, SelectNode, StrategyNode

from .concept_graph_grains import _function_of
from .constants import (
    REPEAT_BLIND_AGGREGATES,
    ROW_PRESERVING_AGGREGATE_INPUT_DERIVATIONS,
)
from .group_parts import _unnested_addresses
from .models import GroupAttrs
from .planned_key_widening import _row_source_parents
from .planned_keys import _subtree_pinned_addresses
from .projection import (
    concept_satisfiable,
    lineage_crosses_row_shape_barrier,
    renderable_addresses,
    widen_projection,
)
from .strategy_common import _concept_at, _output_addresses, _row_lineage_closure


def _output_spelling(
    concept: BuildConcept, outputs: dict[str, BuildConcept]
) -> BuildConcept | None:
    """The output naming `concept`'s column: itself, or a merge twin."""
    if concept.address in outputs:
        return outputs[concept.address]
    return next((o for o in outputs.values() if concept.address in o.pseudonyms), None)


def _row_content(arg: BuildConcept) -> BuildConcept:
    lineage = arg.lineage
    if isinstance(lineage, BuildFilterItem) and isinstance(
        lineage.content, BuildConcept
    ):
        return lineage.content
    return arg


def _aggregate_inputs_are_row_preserving(
    outputs: list[BuildConcept],
    primary_addrs: set[str],
    parents: list[StrategyNode],
    partials: Mapping[str, BuildConcept],
) -> bool:
    row_preserving_inputs: list[BuildConcept] = []
    for concept in outputs:
        if concept.address not in primary_addrs:
            continue
        if not isinstance(concept.lineage, BuildAggregateWrapper):
            continue
        for arg in sourced_function_arguments(concept, partials):
            # Only a top-level row-preserving BuildConcept arg lets the aggregate
            # skip input-grain normalization. Collecting the leaves of an inline
            # function arg (`sum(a - coalesce(b, 0))`) would skip normalization
            # even when the parent rows aren't yet at the aggregate's input
            # grain: miscounts, and a renamed ROLLUP key desyncs from its GROUP BY.
            if not isinstance(arg, BuildConcept):
                return False
            if (
                arg.derivation not in ROW_PRESERVING_AGGREGATE_INPUT_DERIVATIONS
                or lineage_crosses_row_shape_barrier(arg)
            ):
                return False
            row_preserving_inputs.append(arg)
    if not row_preserving_inputs:
        return False
    # All-ROOT inputs are raw scan columns: the parent emits rows at the
    # datasource's natural (line) grain, which is usually FINER than the
    # aggregate's input grain (e.g. `count(order_number)` reads item|order line
    # rows). Skipping normalization would aggregate the un-deduped rows and
    # over-count, so force it: the inputs are regrouped to the aggregate's
    # input grain first.
    # A FILTER over a ROOT content is the same case: the filtered copy renders
    # as a per-row CASE, so the rows still arrive at the scan's line grain.
    # Classify the arg by its CONTENT's derivation. A KEY-purpose content is
    # one step further: aggregating a key ranges over the key's distinct
    # domain, but a DERIVED key (BASIC over row columns) is computed per scan
    # row, so its rows also arrive at line grain.
    if all(
        _row_content(arg).derivation == Derivation.ROOT
        or _row_content(arg).purpose == Purpose.KEY
        for arg in row_preserving_inputs
    ):
        return False
    available = _output_addresses(parents)
    return all(concept_satisfiable(arg, available) for arg in row_preserving_inputs)


def _pairs_repeated_elements(keys: set[str], node: StrategyNode) -> bool:
    """Rows of a parent row and one of its list's elements repeat once per
    repeat in the list (`[1, 1]`), so they are never unique on a grain of the
    row's key and the element (`Cover.repeated_element_counts_once`). A
    literal list has no parent row: its repeats are rows of their own, and a
    list declared `::unique` has none (`Cover.unique_list_pairs_are_distinct`)."""
    elements = keys & _unnested_addresses(node)
    return bool(keys & _unnested_addresses(node, repeating=True)) and bool(
        keys - elements
    )


def _at_input_grain(
    parent: StrategyNode,
    keys: set[str],
    environment: BuildEnvironment,
    seen: set[int] | None = None,
) -> bool:
    seen = seen or set()
    if id(parent) in seen:
        return False
    seen.add(id(parent))
    if _pairs_repeated_elements(keys, parent):
        return False
    resolved_grain = parent.resolve().grain.components
    unresolved = [
        component
        for component in resolved_grain
        if component not in keys
        and not strict_fd_determines(environment, keys, component)
    ]
    # A leftover component the stream pins to a single literal
    # (`channel = 'STORE'` under an all-channel union) can't split any
    # input-grain key group, so the rows are still unique at the input
    # grain without it. An unnested element can: a list repeats a value
    # (`[3, 3]`), so its rows are unique only on the element's ordinal.
    if not unresolved or set(unresolved) <= (
        _subtree_pinned_addresses(parent) - _unnested_addresses(parent)
    ):
        return True
    rows = _row_source_parents(parent)
    if isinstance(parent, SelectNode) and parent.force_group is False:
        return len(rows) == 1 and _at_input_grain(rows[0], keys, environment, seen)
    if isinstance(parent, MergeNode) and parent.force_group is not True:
        grained = [
            candidate
            for candidate in parent.parents
            if candidate.resolve().grain.components
        ]
        if len(grained) == 1:
            return _at_input_grain(grained[0], keys, environment, seen)
    return False


def _repeat_blind(
    outputs: list[BuildConcept],
    primary_addrs: set[str],
    partials: Mapping[str, BuildConcept],
) -> bool:
    """Every aggregate computed here reads its input's set of row values: a row
    repeated finer than the input grain changes none (`ValueSet.value_set_min_exact`).
    An inner aggregate's rows are no such set: the input grain completes them."""
    computed = [c for c in outputs if c.address in primary_addrs]
    return bool(computed) and all(
        isinstance(c.lineage, BuildAggregateWrapper)
        and c.lineage.function.operator in REPEAT_BLIND_AGGREGATES
        and not any(
            _scalar_of_aggregate(arg)
            for arg in _parent_supplied_args(c, primary_addrs, partials)
        )
        for c in computed
    )


def _parents_already_at_input_grain(
    outputs: list[BuildConcept],
    parents: list[StrategyNode],
    input_grain: frozenset[str],
    environment: BuildEnvironment,
) -> bool:
    """True when the parents already emit one row per aggregate-input-grain key,
    so the input-grain normalization GROUP is a no-op.

    When the SELECT sources its rows from the dimension keyed by the input
    grain, the rows are already unique at that grain, so deduping them is pure
    SQL bloat. Proven by resolving each parent's physical row grain and
    checking every component is functionally determined by the input-grain
    keys: fixing the input grain fixes the row. A finer parent key that the
    input grain does NOT determine (a per-item key under a per-order count)
    keeps the normalization, so a fact-line scan is still regrouped before
    aggregation.

    Never fires for non-standard grouping (ROLLUP/CUBE/GROUPING_SETS): those need
    the explicit normalization GROUP so a renamed grouping key stays in sync with
    its GROUP BY clause."""
    if not input_grain:
        return False
    if any(environment.pass_of(c) is not None for c in outputs):
        return False
    keys = set(input_grain)

    return all(_at_input_grain(parent, keys, environment) for parent in parents)


def _scalar_of_aggregate(concept: BuildConcept) -> bool:
    if concept.derivation == Derivation.AGGREGATE:
        return True
    return concept.derivation == Derivation.BASIC and any(
        _scalar_of_aggregate(c) for c in concept.concept_arguments
    )


def _reads_inner_aggregate_rows(
    outputs: list[BuildConcept],
    primary_addrs: set[str],
    grain: frozenset[str],
    partials: Mapping[str, BuildConcept],
) -> bool:
    """Every aggregate here reads only inner aggregates at `grain` and scalars of
    its keys, so its input rows are one per key: a finer parent fans them out."""
    args = [
        arg
        for c in outputs
        if c.address in primary_addrs and isinstance(c.lineage, BuildAggregateWrapper)
        for arg in _parent_supplied_args(c, primary_addrs, partials)
    ]
    return any(_scalar_of_aggregate(a) for a in args) and all(
        _function_of(a, set(grain)) for a in args
    )


def _scoped_join_twins(
    environment: BuildEnvironment, grain: frozenset[str]
) -> set[str]:
    """The other members of a scoped join relation a grain key is in, which
    pair with it wherever both sides hold the row."""
    twins: set[str] = set()
    for relation in environment.scoped_join_relations():
        if relation & grain:
            twins |= relation
    return twins - grain


def _applied_condition_reads(parents: list[StrategyNode]) -> set[str]:
    """Every concept the WHERE a parent already applied reads, through
    lineage: `min(r.v1) by r.city <= 2` reads `r.city`. A twin it reads kept
    through the dedup lets FINAL prove the aggregate side's padding fails it,
    as it does over the undeduped rows (36913)."""
    stack = [
        c
        for p in parents
        if p.preexisting_conditions is not None
        for c in p.preexisting_conditions.concept_arguments
    ]
    seen: set[str] = set()
    while stack:
        c = stack.pop()
        if c.address in seen:
            continue
        seen.add(c.address)
        if c.lineage:
            stack.extend(c.lineage.concept_arguments)
    return seen


def _parent_supplied_args(
    concept: BuildConcept, primary_addrs: set[str], partials: Mapping[str, BuildConcept]
) -> list[BuildConcept]:
    """Lineage args of `concept` that a PARENT has to supply.

    An arg that is itself a primary member is computed at this group (a `case`
    over `grouping(...)` reads the grouping virtual the same node emits), so the
    parent owns its inputs, not the arg itself. Walk through those; stop at
    everything else."""
    stack = sourced_arguments(concept, partials)
    seen: set[str] = set()
    supplied: list[BuildConcept] = []
    while stack:
        arg = stack.pop()
        if arg.address in seen:
            continue
        seen.add(arg.address)
        if arg.address in primary_addrs and arg.lineage is not None:
            stack.extend(arg.lineage.concept_arguments)
            continue
        supplied.append(arg)
    return supplied


def _dedup_columns(
    normalize_addrs: set[str],
    aggregate_arg_addrs: set[str],
    parents: list[StrategyNode],
    environment: BuildEnvironment,
) -> list[BuildConcept]:
    """The parents' columns an aggregate's input dedup groups on: each address
    `normalize_addrs` names, as a parent spells it."""
    normalize_parent_output_by_addr: dict[str, BuildConcept] = {}
    for parent in parents:
        for output in parent.output_concepts:
            normalize_parent_output_by_addr.setdefault(output.address, output)
    # A parent may carry a needed address only under a pseudonym twin
    # (`count(actor)` over a boundary that emits `stages.event_id`, the
    # global-merge alias); dropping it here would dedup the input
    # stream at the wrong grain before the aggregate reads it.
    normalize_concepts: list[BuildConcept] = []
    matched_addrs: set[str] = set()
    for addr in sorted(normalize_addrs):
        concept_match = normalize_parent_output_by_addr.get(addr)
        if concept_match is None:
            concept_match = next(
                (
                    output
                    for output in normalize_parent_output_by_addr.values()
                    if addr in output.pseudonyms
                ),
                None,
            )
        if (
            concept_match is None
            and addr == ALL_ROWS_ADDRESS
            and not aggregate_arg_addrs
        ):
            # a total of literals: the parents' rows are one
            concept_match = environment.concepts[addr]
            widen_projection(parents[0], [concept_match])
        if concept_match is None and addr in aggregate_arg_addrs:
            # An aggregate argument the parent never materialized (a
            # filter virtual the plan meant to re-derive at the
            # aggregate itself) must be computed BELOW the dedup:
            # re-deriving it above the normalization GROUP both
            # evaluates the filter on already-deduped rows and strands
            # the virtual's row inputs outside the projection. Widen
            # the parent that can render it.
            candidate = _concept_at(environment, addr)
            if candidate is not None:
                for parent in parents:
                    available = renderable_addresses(parent)
                    if not concept_satisfiable(candidate, available):
                        continue
                    widen_projection(
                        parent,
                        [candidate],
                        input_candidates=_row_lineage_closure(candidate),
                        available_addresses=available,
                    )
                    concept_match = candidate
                    break
                else:
                    # No parent renders it, so it is derived at the
                    # aggregate: keep the row columns it reads (a merge
                    # twin a parent outputs under its other name) in the
                    # dedup, which then groups on them too.
                    for arg in _row_lineage_closure(candidate)[1:]:
                        read = _output_spelling(arg, normalize_parent_output_by_addr)
                        if read is not None and read.address not in matched_addrs:
                            matched_addrs.add(read.address)
                            normalize_concepts.append(read)
        if concept_match is not None and concept_match.address not in matched_addrs:
            matched_addrs.add(concept_match.address)
            normalize_concepts.append(concept_match)
    return normalize_concepts


def _dedup_aggregate_input(
    a: GroupAttrs,
    outputs: list[BuildConcept],
    primary_addrs: set[str],
    parents: list[StrategyNode],
    environment: BuildEnvironment,
) -> tuple[list[StrategyNode], bool]:
    """An aggregate's parents normalized to the row grain implied by its
    arguments, and whether its input grain is its own (one input row per
    group: each aggregate is that row's value)."""
    derivation = a.derivation
    # the keys a dedup would trust to fix the row are NULL on a region's
    folded = a.folded_on.keys() - a.aggregate_distinct_addrs

    # Normalize aggregate inputs to the row grain implied by their
    # arguments before the aggregate runs. This is generic across aggregate
    # functions: the normalization preserves both the input-grain keys and
    # the argument columns the aggregate will read.
    repeats_input = (
        derivation == Derivation.AGGREGATE
        and bool(a.aggregate_input_grain)
        and bool(parents)
        and not _aggregate_inputs_are_row_preserving(
            outputs, primary_addrs, parents, environment.partial_sources
        )
        and (
            bool(folded)
            or not _parents_already_at_input_grain(
                outputs, parents, a.aggregate_input_grain, environment
            )
        )
        and not _repeat_blind(outputs, primary_addrs, environment.partial_sources)
    )
    # An input grain that is the group's own is one input row per group: each
    # aggregate is that row's value, read off the repeated rows without a dedup
    # (`QueryDatasource.at_grain_aggregates`). A subtotal row spans many groups.
    at_grain = (
        repeats_input
        and a.aggregate_input_grain == a.grain_components
        and not any(environment.pass_of(c) is not None for c in outputs)
        and not _reads_inner_aggregate_rows(
            outputs,
            primary_addrs,
            a.aggregate_input_grain,
            environment.partial_sources,
        )
    )
    if not repeats_input or at_grain:
        return parents, at_grain
    normalize_addrs = set(a.aggregate_input_grain) | (
        _scoped_join_twins(environment, a.aggregate_input_grain)
        & _applied_condition_reads(parents)
    )
    aggregate_arg_addrs: set[str] = set()
    for c in outputs:
        normalize_addrs.add(c.address)
        if c.address not in primary_addrs or c.lineage is None:
            continue
        for arg in _parent_supplied_args(c, primary_addrs, environment.partial_sources):
            normalize_addrs.add(arg.address)
            aggregate_arg_addrs.add(arg.address)
    normalize_concepts = _dedup_columns(
        normalize_addrs, aggregate_arg_addrs, parents, environment
    )
    # a constant a parent hides (the all-rows marker) is free to show
    for parent in parents:
        shown = {
            c.address for c in normalize_concepts if c.derivation == Derivation.CONSTANT
        } & parent.hidden_concepts
        if shown:
            parent.hidden_concepts -= shown
            parent.rebuild_cache()
    if normalize_concepts:
        # a parent claiming the input grain is still not unique on it
        repeats_element = any(
            _pairs_repeated_elements(set(a.aggregate_input_grain), p) for p in parents
        )
        parents = [
            GroupNode(
                output_concepts=normalize_concepts,
                input_concepts=normalize_concepts,
                environment=environment,
                parents=parents,
                force_group=True if repeats_element or folded else None,
            )
        ]
    return parents, at_grain
