"""What a group reads from its parents (`_group_needed`) and what it
outputs beside the atoms injected at it (`_group_outputs_and_atoms`)."""

from collections.abc import (
    Mapping,
    Sequence,
)

from trilogy.core import graph as nx
from trilogy.core.enums import (
    Derivation,
)
from trilogy.core.models.build.concept import BuildConcept, get_concept_arguments
from trilogy.core.models.build.conditions import BoolExpr, BuildWhereClause
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.build.functional_dependency import (
    build_fd_determines_all,
)
from trilogy.core.models.build.functions import BuildAggregateWrapper, BuildFilterItem
from trilogy.core.processing.aggregate_rollup import (
    sourced_function_arguments,
)

from .condition_injection import (
    condition_row_args,
)
from .constants import (
    AGGREGATING_DERIVATIONS,
    FINAL_NODE_ID,
    GROUPING_DERIVATIONS,
)
from .edges import (
    EdgeMap,
    lineage_predecessors,
)
from .grain_contract import (
    _input_contract_carry_demands,
    _input_contract_projection_grain,
)
from .group_graph_base import row_parents
from .models import (
    GroupAttrs,
    pairing_keys,
)
from .strategy_common import (
    _aggregate_row_preserving_inputs,
    _atoms_at,
    _final_gate_keys,
    _one_entity_beside_paired_facts,
    _required_final_contract,
    _row_lineage_closure,
)


def _input_contract_join_keys(group_attrs: GroupAttrs) -> frozenset[str]:
    """What a consumer sources: its input grain, whether or not a parent can
    carry each key, and each edge's side of its statement relations."""
    demands = _input_contract_carry_demands(group_attrs)
    return frozenset().union(
        group_attrs.input_grain if demands else frozenset(), *demands.values()
    )


def _add_needed_concept(needed: set[str], concept: BuildConcept) -> None:
    needed.add(concept.address)
    if concept.grain is not None:
        needed.update(concept.grain.components)


def _add_aggregate_needed_concepts(
    needed: set[str], concept: BuildConcept, partials: Mapping[str, BuildConcept]
) -> None:
    if not isinstance(concept.lineage, BuildAggregateWrapper):
        if concept.lineage is None:
            return
        for arg in concept.lineage.concept_arguments:
            _add_needed_concept(needed, arg)
        return
    for argument in sourced_function_arguments(concept, partials):
        for arg in get_concept_arguments(argument):
            _add_needed_concept(needed, arg)
    for group_key in concept.lineage.by:
        needed.add(group_key.address)
    for input_concept in _aggregate_row_preserving_inputs(concept, partials):
        for row_input in _row_lineage_closure(input_concept):
            if row_input.address != input_concept.address:
                _add_needed_concept(needed, row_input)


def _merge_origin_intermediates(
    outputs: list[BuildConcept],
    primary_addrs: set[str],
    environment: BuildEnvironment,
) -> list[BuildConcept]:
    """Merge origins this group computes only for its own outputs' lineage.

    A lineage arg spelled by a merge-demoted key (`upper(source_label)` after
    `merge label into source_label`) has no lineage of its own; the graph puts
    its origin in this group, but the origin renders only as a column, so it
    has to be projected for the consumer to read it."""
    emitted = {c.address for c in outputs}
    found: list[BuildConcept] = []
    stack = [c for c in outputs if c.address in primary_addrs and c.lineage]
    # lineage is a DAG: expanding a shared arg per path is exponential
    seen: set[str] = set()
    while stack:
        concept = stack.pop()
        if concept.address in seen:
            continue
        seen.add(concept.address)
        assert concept.lineage is not None
        for arg in concept.lineage.concept_arguments:
            if arg.lineage is not None:
                stack.append(arg)
                continue
            for origin in environment.merge_origins(arg):
                if origin.address in primary_addrs and origin.address not in emitted:
                    emitted.add(origin.address)
                    found.append(origin)
                    stack.append(origin)
    return found


def _group_outputs_and_atoms(
    attrs: dict[str, GroupAttrs],
    gid: str,
    outputs: list[BuildConcept],
    environment: BuildEnvironment,
) -> tuple[list[BuildConcept], list[BoolExpr]]:
    """`gid`'s selected outputs with the intermediates it computes, and the
    WHERE atoms it applies."""
    a = attrs[gid]
    derivation = a.derivation
    primary_addrs = set(a.primary_members)
    if derivation not in AGGREGATING_DERIVATIONS:
        outputs += _merge_origin_intermediates(outputs, primary_addrs, environment)
    valued = {
        c.address
        for c in outputs
        if c.address in primary_addrs and c.lineage is not None
    }
    atoms = _atoms_at(attrs, gid)
    # Conjunction-coverage siblings only bind when this group recomputes
    # its aggregate over rows; a fully twin-reused value is read through,
    # so its input population is not this group's to filter, and keeping
    # the atom would resurrect the redundant fact-rescan parent through
    # its `needed` args.
    if a.conjunction_atoms and valued and valued <= a.twin_reused:
        atoms = [atom for atom in atoms if atom not in a.conjunction_atoms]
    return outputs, atoms


def _shown_filtered_column(
    a: GroupAttrs, attrs: dict[str, GroupAttrs], environment: BuildEnvironment
) -> bool:
    """Whether `a` computes a shown filtered value that is one of the select's
    rows: a filtered column, or a filtered aggregate not keyed by every shown
    key of its rows. One keyed by them pairs on them; one keyed by fewer
    (`(count(tree_id) by tree_form) ? c` beside `city`) pairs with nothing
    on the rest (`Filters.filtered_aggregate_reads_its_rows`)."""
    shown = _required_final_contract(attrs).output_addresses
    row_keys = {
        k
        for k in set(a.grain_components) & shown
        if environment.concepts[k].derivation != Derivation.FILTER
    }
    lineages = [
        lineage
        for m in set(a.primary_members) & shown
        if isinstance(lineage := environment.concepts[m].lineage, BuildFilterItem)
    ]
    return any(
        not (
            isinstance(content := lineage.content, BuildConcept)
            and content.is_aggregate
        )
        or not row_keys <= (keys := pairing_keys(content.grain.components))
        or not keys <= shown
        for lineage in lineages
    )


def _peeled_key_inputs(
    group_graph: nx.DiGraph,
    attrs: dict[str, GroupAttrs],
    keys: set[str],
    environment: BuildEnvironment,
) -> set[str]:
    """The keys of a derived key's inputs, where the key is computed off a
    dimension peel: FINAL pairs a filter with it there on them, the peel
    holding nothing else of the filter's rows
    (`Filters.derived_key_pairs_on_its_inputs`)."""
    peeled = {
        k
        for gid, a in attrs.items()
        if a.derivation == Derivation.BASIC
        and (preds := list(group_graph.predecessors(gid)))
        and all(attrs[p].dim_keys for p in preds if p in attrs)
        for k in set(a.primary_members) & keys
    }
    return {
        key
        for k in peeled
        if (lineage := environment.concepts[k].lineage) is not None
        for arg in lineage.concept_arguments
        for key in (arg.keys or {arg.address})
    }


def _primary_args_needed(
    args: Sequence[BuildConcept], primary_addrs: set[str]
) -> set[str]:
    """`args`, recursing through those that are themselves computed here."""
    stack = list(args)
    walked: set[str] = set()
    while stack:
        arg = stack.pop()
        if arg.address in walked:
            continue
        walked.add(arg.address)
        if arg.address in primary_addrs and arg.lineage is not None:
            stack.extend(arg.lineage.concept_arguments)
    return walked


def _outputs_needed(
    a: GroupAttrs, outputs: list[BuildConcept], environment: BuildEnvironment
) -> set[str]:
    """The output addresses and the lineage args of the primary outputs.

    Passthroughs' lineage is intentionally NOT walked: a passthrough output
    like `sum_sales` rides through this group from an aggregate parent; if we
    walked its lineage we'd add `sales_price` to `needed`, which ROOT provides
    but the aggregate doesn't, and ROOT would escape dedup. The aggregate
    already owns that lineage upstream."""
    primary_addrs = set(a.primary_members)
    aggregating = a.derivation in AGGREGATING_DERIVATIONS
    needed: set[str] = set()
    for c in outputs:
        needed.add(c.address)
        if c.address not in primary_addrs or c.lineage is None:
            continue
        if not aggregating:
            # Recurse through args that are THEMSELVES primary members
            # of this group (intermediates computed here, e.g. a window
            # output exposed through a wrapping BASIC): their inputs
            # must come from parents, so they belong in `needed`; else
            # a parent supplying only those deep inputs reads as
            # redundant and dedup can drop every candidate (the
            # lead-over-derived-partition-key shape). Non-primary args
            # stay unwalked (the passthrough rule above).
            needed |= _primary_args_needed(c.lineage.concept_arguments, primary_addrs)
        elif c.address not in a.twin_reused:
            # A post-condition aggregate that REUSES a same-grain twin
            # (its pre-condition d1 sibling already materialized this
            # value) reads the value through rather than recomputing,
            # so its raw recompute inputs (the input-grain keys, measure
            # columns) don't belong in `needed`. Pulling them keeps a
            # redundant fact-rescan ROOT parent alive that only
            # re-supplies grouping keys the twin already carries. Treat
            # it like a passthrough: skip its lineage.
            _add_aggregate_needed_concepts(needed, c, environment.partial_sources)
    return needed


def _contract_keys_needed(a: GroupAttrs, environment: BuildEnvironment) -> set[str]:
    """The group-planning contract's declared join keys beyond its grain.

    A bridge key (e.g. `order` linking a window-derived dimension to the fact
    scan) is not an aggregate input, so it isn't in `needed` and
    `_parent_nodes_for` would slice it off the root scan, leaving the merge
    with no shared key (ON 1=1). Pull in only the EXTRA bridge keys (those
    not already in the group's grain/outputs) so a grouping key (e.g. a `by
    rollup` dimension) is never re-added to `needed` and forced into the
    SELECT outside its GROUP BY."""
    # a row derivation sliced off paired facts joins back on its own grain
    keeps_grain = a.derivation not in GROUPING_DERIVATIONS and (
        _one_entity_beside_paired_facts(a.primary_members, environment)
    )
    return (
        set(_input_contract_join_keys(a) | a.sourcing_keys)
        - (set() if keeps_grain else set(a.grain_components))
        - set(a.output_concepts)
    )


def _shown_filter_needed(
    group_graph: nx.DiGraph,
    attrs: dict[str, GroupAttrs],
    gid: str,
    environment: BuildEnvironment,
) -> set[str]:
    """The keys a filter FINAL reads directly is paired on."""
    a = attrs[gid]
    if a.derivation != Derivation.FILTER or set(group_graph.successors(gid)) != {
        FINAL_NODE_ID
    }:
        return set()
    needed: set[str] = set()
    # a filtered column FINAL shows is a value of the select's rows: read off
    # an aggregate parent alone it holds none of the shown keys beside it
    # (`Filters.filter_over_aggregate_keeps_its_rows`). A set's filter shows
    # nothing, and its grain is only the select it was built in; a filtered
    # aggregate's rows are its aggregate's; a group reading the filter pairs
    # its rows as they are.
    if _shown_filtered_column(a, attrs, environment):
        shown = _required_final_contract(attrs).output_addresses
        grain_keys = {
            k
            for k in set(a.grain_components) & shown
            if environment.concepts[k].derivation != Derivation.FILTER
        }
        # with the shown keys those determine, which the plan pairs it on
        needed |= grain_keys | {
            k
            for k in shown - grain_keys
            if environment.concepts[k].derivation != Derivation.FILTER
            and build_fd_determines_all(environment, grain_keys, {k})
        }
        needed |= _peeled_key_inputs(group_graph, attrs, grain_keys, environment)
    # a shown filter's rows meet FINAL's WHERE gate on the gate's grain: one
    # key short, the gate keeps the rows it rejected on another
    # (`SelectGrain.gate_paired_short_of_its_grain`)
    needed |= pairing_keys(_final_gate_keys(attrs, environment))
    return needed


def _parent_axes_needed(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    gid: str,
) -> set[str]:
    """The keys `gid`'s parents' rows are paired on."""
    a = attrs[gid]
    needed: set[str] = set()
    # a dimension peel is read with its key, the axis its rows are paired on,
    # unless the group projects it to a coarser grain (a value by genus off a
    # species peel): then that grain is the axis
    projected = _input_contract_projection_grain(a)
    for pgid in lineage_predecessors(group_graph, group_edges, gid):
        keys = attrs[pgid].anchor_keys
        if not projected or keys <= projected:
            needed |= keys
    # an aggregate over a region pairs its solid rows with the domain on the
    # domain's spans
    if a.derivation == Derivation.AGGREGATE:
        for pgid in row_parents(group_graph, group_edges, gid):
            needed |= pairing_keys(attrs[pgid].extent_spans)
    return needed


def _group_needed(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    gid: str,
    outputs: list[BuildConcept],
    injected: BuildWhereClause | None,
    environment: BuildEnvironment,
) -> set[str]:
    """What `gid` reads from its parents."""
    # The "needed" set drives ancestor-dedup: a parent is kept only if
    # it contributes something to it that no descendant parent also
    # provides. Includes the output addresses themselves, the lineage
    # args of *primary* outputs (the columns this group actually
    # computes), and the inputs of any conditions applied at this
    # group.
    a = attrs[gid]
    needed = _outputs_needed(a, outputs, environment)
    if injected is not None:
        for arg in condition_row_args(injected):
            _add_needed_concept(needed, arg)
    needed |= _contract_keys_needed(a, environment)
    needed |= _shown_filter_needed(group_graph, attrs, gid, environment)
    needed |= _parent_axes_needed(group_graph, group_edges, attrs, gid)
    return needed
