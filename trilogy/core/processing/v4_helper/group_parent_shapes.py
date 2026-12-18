"""A group's parents shaped for its rows: windows at a grain, first-row reads
and the partials they finish."""

from dataclasses import replace as dc_replace
from typing import cast

from trilogy.core.enums import (
    ComparisonOperator,
    Derivation,
    FunctionType,
    Granularity,
    Ordering,
    Purpose,
    WindowType,
)
from trilogy.core.exceptions import UnresolvableQueryException
from trilogy.core.models.build.concept import BuildConcept, BuildGrain
from trilogy.core.models.build.conditions import BuildComparison
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.build.functional_dependency import (
    build_fd_determines_all,
    strict_fd_closure,
)
from trilogy.core.models.build.functions import (
    BuildAggregateWrapper,
    BuildCaseWhen,
    BuildExpr,
    BuildFunction,
    BuildNumberingWindowItem,
    BuildOrderItem,
)
from trilogy.core.models.build.naming import generate_concept_name
from trilogy.core.models.core import arg_to_datatype
from trilogy.core.processing.aggregate_rollup import pending_rollups
from trilogy.core.processing.nodes import GroupNode, StrategyNode, WindowNode
from trilogy.core.processing.nodes.base_node import readable_outputs
from trilogy.utility import unique

from .grain_contract import _dedup_to_targets
from .models import pairing_keys
from .strategy_common import _output_addresses


def _keyed_finer(
    concept: BuildConcept, grain: set[str], environment: BuildEnvironment
) -> bool:
    """A filtered column claims the select's grain and holds a value per row
    it filters: its keys say so (`Windows.filtered_passenger_repeats_groups`)."""
    keys = concept.keys or set()
    return (
        concept.derivation == Derivation.FILTER
        and bool(keys)
        and not build_fd_determines_all(environment, grain, keys)
    )


def _at_or_above(
    concept: BuildConcept, grain: set[str], environment: BuildEnvironment
) -> bool:
    """A value the window's grain determines rides through its group:
    `max(height) by tree_form` beside a window over `species` is one value
    per species, though `tree_form` is no component of that grain. So does
    the column itself where the grain fixes it, the test FINAL elects a
    passthrough on (`_fold_descendant_contributors`): a rowset key carrying a
    grain of its own (`r.tag` at `r.tag, r.v2`) under a window over its
    partner's rows."""
    components = concept.grain.components
    return (
        components <= grain
        or build_fd_determines_all(environment, grain, components)
        or build_fd_determines_all(environment, grain, {concept.address})
    )


def _window_rows_at_grain(
    outputs: list[BuildConcept],
    parents: list[StrategyNode],
    environment: BuildEnvironment,
) -> list[StrategyNode]:
    """A window ranks the distinct rows at the grain of what it reads. A
    parent finer than that (fact rows brought in only to compute a coarser
    aggregate the window orders by) repeats each row once per fact row, so it
    is grouped first. The group keeps every parent column at or above that
    grain, which a later pass may carry through the window."""
    needed = {c.address: c for c in outputs}
    supplied = _output_addresses(parents)
    for concept in outputs:
        # a value a parent hands over is read as itself: the column a
        # filtered or derived key was read off is no key of the window's rows
        # (`Filters.source_column_splits_null_group`)
        if concept.lineage is not None and concept.address not in supplied:
            needed |= {a.address: a for a in concept.lineage.concept_arguments}
    # the window's own grain: `rank(g)` ranks the distinct `g`, though `g`
    # (a property of `id`) sits at `id`
    grain = {
        component
        for concept in outputs
        if concept.derivation == Derivation.WINDOW and not concept.grain.abstract
        for component in concept.grain.components
    } or {
        component
        for concept in needed.values()
        if not concept.grain.abstract
        for component in concept.grain.components
    }
    kept = unique(
        [
            concept
            for parent in parents
            for concept in parent.output_concepts
            if concept.address in needed
            or concept.grain.abstract
            or (
                _at_or_above(concept, grain, environment)
                and not _keyed_finer(concept, grain, environment)
            )
        ],
        "address",
    )
    addresses = {concept.address for concept in kept}
    _show_hidden(parents, addresses)
    if all(
        build_fd_determines_all(
            environment, addresses, parent.resolve().grain.components
        )
        for parent in parents
    ):
        return parents
    return [
        GroupNode(
            output_concepts=kept,
            input_concepts=kept,
            environment=environment,
            parents=parents,
        )
    ]


def _show_hidden(parents: list[StrategyNode], addresses: set[str]) -> None:
    """A key of the window's rows a parent hides (a WHERE's merge hides the
    row key it joined on) is still a column the group reads."""
    for parent in parents:
        shown = parent.hidden_concepts & addresses
        if shown:
            parent.hidden_concepts -= shown
            parent.rebuild_cache()


def _finish_read_partials(
    node: StrategyNode,
    outputs: list[BuildConcept],
    primary_addrs: set[str],
    environment: BuildEnvironment,
) -> StrategyNode:
    """A BASIC over a summary's partial (`max(x) by * - max(x)` by form, off
    per-species maxima) reads the finished value: the rows are re-summed to
    the partial's own grain first. Computed off the partial, it is one value
    per summary row (`Rollup.value_off_a_partial_is_per_summary_row`)."""
    resolved = node.resolve()
    held = {o.address for o in node.output_concepts}
    # what the node already computed rides through as itself
    read = {
        arg.address
        for c in outputs
        if c.address in primary_addrs - held and c.lineage is not None
        for arg in c.lineage.concept_arguments
    }
    pending = [
        c
        for c in pending_rollups(resolved.rollup_concepts, resolved.grain)
        if c.address in read
    ]
    grains = {pairing_keys(c.grain.components) for c in pending}
    if len(grains) != 1 or not (keys := next(iter(grains))) or not keys <= held:
        return node
    closure = strict_fd_closure(environment, keys)
    partials = {c.address for c in pending}
    targets = [
        o
        for o in node.output_concepts
        if o.address in closure
        or o.address in partials
        or o.granularity == Granularity.SINGLE_ROW
    ]
    if not (read | {c.address for c in outputs if c.address in held}) <= {
        o.address for o in targets
    }:
        return node
    return _dedup_to_targets(node.copy(), targets, environment)


def _first_row_marker(partition: list[BuildConcept]) -> BuildConcept:
    """`row_number() over (partition by <partition>)`: 1 on one row per tuple."""
    lineage = BuildNumberingWindowItem(
        type=WindowType.ROW_NUMBER,
        arguments=[partition[0]],
        order_by=[BuildOrderItem(expr=partition[0], order=Ordering.ASCENDING)],
        over=partition,
    )
    name = generate_concept_name(lineage)
    return BuildConcept(
        name=name,
        canonical_name=name,
        datatype=lineage.output_datatype,
        purpose=Purpose.PROPERTY,
        build_is_aggregate=False,
        derivation=Derivation.WINDOW,
        lineage=lineage,
        grain=BuildGrain(components={c.address for c in partition}),
    )


def _read_first_rows(
    outputs: list[BuildConcept],
    first_row_grains: dict[str, frozenset[str]],
    parents: list[StrategyNode],
    environment: BuildEnvironment,
) -> tuple[list[BuildConcept], list[StrategyNode]]:
    """Point each member of `first_row_grains` at the first row per tuple of
    its grain (`sum(case when <marker> = 1 then amount end)`), the marker a
    window over the shared stream. One pass reads two facts joined below it,
    so each fact's rows repeat per row of the other; this is the dedup a pass
    of its own would have had (`group_rule_aggregates._first_row_grains`)."""
    available: dict[str, BuildConcept] = {}
    for parent in parents:
        for output in parent.output_concepts:
            for address in (output.address, *output.pseudonyms):
                available.setdefault(address, output)
    markers: dict[frozenset[str], BuildConcept] = {}
    rewritten: list[BuildConcept] = []
    for concept in outputs:
        grain = first_row_grains.get(concept.address)
        if grain is None or not isinstance(concept.lineage, BuildAggregateWrapper):
            rewritten.append(concept)
            continue
        missing = grain - set(available)
        if missing:
            raise UnresolvableQueryException(
                f"{concept.address} reads a stream repeating its rows, and the "
                f"stream does not carry {sorted(missing)} to read one row of each"
            )
        if grain not in markers:
            markers[grain] = _first_row_marker(
                [available[address] for address in sorted(grain)]
            )
        function = concept.lineage.function
        value, *rest = function.arguments
        first_only = BuildFunction(
            operator=FunctionType.CASE,
            arguments=[
                BuildCaseWhen(
                    comparison=BuildComparison(
                        left=markers[grain],
                        right=1,
                        operator=ComparisonOperator.EQ,
                    ),
                    expr=cast(BuildExpr, value),
                )
            ],
            output_data_type=arg_to_datatype(value),
            output_purpose=Purpose.PROPERTY,
            arg_count=-1,
        )
        lineage = dc_replace(
            concept.lineage,
            function=dc_replace(function, arguments=[first_only, *rest]),
        )
        rewritten.append(dc_replace(concept, lineage=lineage))
    if not markers:
        return outputs, parents
    stream = readable_outputs(parents)
    window = WindowNode(
        input_concepts=stream,
        output_concepts=[*stream, *markers.values()],
        environment=environment,
        parents=parents,
        nullable_concepts=unique(
            [c for p in parents for c in p.resolve().nullable_concepts], "address"
        ),
    )
    return rewritten, [window]
