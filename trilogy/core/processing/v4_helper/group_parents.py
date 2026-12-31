"""A group's inputs and its parents as its generator reads them: the parent
node chosen for each consumer, repeated aggregate inputs deduplicated at
their grain, window rows at grain and first-row reads."""

from trilogy.core.enums import Derivation
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.condition_utility import where_of
from trilogy.core.models.build.conditions import BuildWhereClause
from trilogy.core.processing.nodes import StrategyNode

from .constants import AGGREGATING_DERIVATIONS
from .grain_contract import _filtered_rows, _input_contract_carry_demands
from .group_demand import _group_needed, _group_outputs_and_atoms
from .group_parent_dedup import _dedup_aggregate_input
from .group_parent_members import _aggregates_over_members
from .group_parent_reads import _parent_nodes_for
from .group_parent_shapes import (
    _finish_read_partials,
    _read_first_rows,
    _window_rows_at_grain,
)
from .group_parts import _GroupBuild, _GroupInputs, _project_basic_aggregate_inputs
from .placement_base import accumulated_atoms_above
from .planned_key_sides import _group_region_reads


def _group_inputs(
    gid: str,
    ctx: _GroupBuild,
    derivation: Derivation,
    select_addrs: tuple[str, ...],
    outputs: list[BuildConcept],
) -> tuple[_GroupInputs, list[BuildConcept]]:
    """`gid`'s inputs, and its outputs with the intermediates it computes."""
    group_graph, group_edges, attrs = ctx.group_graph, ctx.group_edges, ctx.attrs
    environment = ctx.environment
    a = attrs[gid]
    primary_addrs = set(a.primary_members)
    outputs, atoms = _group_outputs_and_atoms(attrs, gid, outputs, environment)
    injected = where_of(atoms)
    preexisting = where_of(accumulated_atoms_above(group_graph, attrs, gid))
    needed = _group_needed(
        group_graph, group_edges, attrs, gid, outputs, injected, environment
    ) | {c.address for c in ctx.passthroughs.get(gid, ())}
    parent_builds = _parent_nodes_for(
        group_graph,
        group_edges,
        attrs,
        ctx.built,
        gid,
        environment,
        ctx.g,
        ctx.history,
        needed=needed,
        root_requests=ctx.root_requests,
        mandatory_list=ctx.mandatory_list,
        complete_partials=ctx.complete_partials,
        staged_conditions=ctx.staged_conditions,
        feeder_cache=ctx.feeder_cache,
        arms_delivered=ctx.arms_delivered,
        aggregate_inputs=ctx.folds.aggregate_inputs.get(gid, ()),
    )
    inputs = _GroupInputs(
        gid,
        a,
        derivation,
        select_addrs,
        primary_addrs,
        atoms,
        injected,
        preexisting,
        needed,
        parent_builds,
        {parent.group_id for parent in parent_builds},
        _input_contract_carry_demands(a),
    )
    return inputs, outputs


def _shaped_parents(
    inputs: _GroupInputs,
    ctx: _GroupBuild,
    outputs: list[BuildConcept],
    parents: list[StrategyNode],
) -> tuple[list[BuildConcept], list[StrategyNode], BuildWhereClause | None, bool]:
    """The parents as the generator reads them, with the outputs, the WHERE
    left to the generator, and whether an aggregate's input grain is its own."""
    gid, a, derivation = inputs.gid, inputs.a, inputs.derivation
    environment, primary_addrs = ctx.environment, inputs.primary_addrs
    injected = inputs.injected
    # For aggregating derivations, peel `injected` off into a pre-filter
    # wrapper so the GroupNode itself sees no `conditions`. GroupNode's
    # non-scalar-condition path reacts to a condition that references an
    # aggregate concept (`cp > 1.2 * avg`) by appending the condition's
    # row args to the group's outputs, which then leak into the GROUP BY
    # and shrink every row to a unique (state, cp, avg) bucket. Wrapping
    # in a SelectNode does the WHERE first; the GroupNode then aggregates
    # the filtered rows with a clean GROUP BY at the intended grain.
    condition_for_generator = injected
    # WINDOW gets the same peel: WindowNode has no `conditions` slot (its
    # generator folds them into `preexisting_conditions`, silently dropping
    # the filter), and WHERE-before-window is exactly the required
    # semantics: the window computes over the filtered rows.
    if (
        injected is not None
        and derivation in (*AGGREGATING_DERIVATIONS, Derivation.WINDOW)
        and parents
    ):
        parents = [_filtered_rows(parents, injected, environment)]
        condition_for_generator = None
    if derivation in (Derivation.BASIC, Derivation.FILTER) and len(parents) == 1:
        parents = [
            _finish_read_partials(parents[0], outputs, primary_addrs, environment)
        ]
    if derivation == Derivation.AGGREGATE and parents:
        parents = _project_basic_aggregate_inputs(
            outputs,
            primary_addrs,
            parents,
            ctx.folds.render(ctx.folds.aggregate_inputs.get(gid, ())),
            environment,
            region_spans=frozenset().union(
                *(
                    _group_region_reads(ctx.group_graph, ctx.attrs, build.group_id)
                    for build in inputs.parent_builds
                )
            ),
        )
    outputs = _aggregates_over_members(a, outputs, primary_addrs, parents, environment)
    parents, at_grain = _dedup_aggregate_input(
        a, outputs, primary_addrs, parents, environment
    )
    if derivation == Derivation.WINDOW and parents:
        parents = _window_rows_at_grain(outputs, parents, environment)
    if derivation == Derivation.AGGREGATE and a.aggregate_first_row_grains:
        outputs, parents = _read_first_rows(
            outputs, a.aggregate_first_row_grains, parents, environment
        )
    return outputs, parents, condition_for_generator, at_grain
