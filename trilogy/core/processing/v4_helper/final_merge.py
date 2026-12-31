"""FINAL over several contributors: its sides shaped, bridged and gated,
re-sourced ROOTs, the merge itself and its output projection."""

from collections import Counter, defaultdict
from collections.abc import Sequence
from dataclasses import dataclass, replace

from trilogy.constants import logger
from trilogy.core.enums import Derivation, Granularity, Purpose
from trilogy.core.exceptions import UnresolvableQueryException
from trilogy.core.graph_models import ReferenceGraph
from trilogy.core.models.build.concept import BuildConcept, BuildGrain
from trilogy.core.models.build.condition_utility import where_of
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.build.functional_dependency import (
    build_fd_determines_all,
    strict_fd_closure,
)
from trilogy.core.models.build.rowsets import handle_content, rowset_of
from trilogy.core.processing.aggregate_rollup import pending_rollups
from trilogy.core.processing.disconnected_errors import raise_if_disconnected_for
from trilogy.core.processing.discovery_utility import body_minted
from trilogy.core.processing.nodes import GroupNode, MergeNode, StrategyNode
from trilogy.utility import unique

from .final_cover import output_covers
from .final_merge_bridges import _joined_final_bridges
from .final_merge_roots import _resourced_final_roots
from .final_merge_sides import _shaped_final_sides
from .final_parts import (
    _carry_asked_keys,
    _clear_groupmate_completed_partials,
    _condition_join_plan,
    _dedup_to_mandatory,
    _filter_arg_parents,
    _FinalAssembly,
    _FinalExtras,
    _group_to_grain_if_required,
)
from .grain_contract import _forced_dedup, _resolved_grain
from .planned_key_sides import (
    _origin_group,
    _origin_singleton,
    _planned_join,
    _planned_side,
    _side_columns,
    side_groups,
    side_members,
)
from .strategy_common import (
    _concept_at,
    _concepts_at,
    _gate_grain_keys,
    _output_addresses,
)


def _mangled_rowset_content_addresses(environment: BuildEnvironment) -> set[str]:
    """Addresses of the hidden per-rowset alias concepts a rowset body's renamed
    outputs materialize (`select aid as k` stores `local._rs_k`; see
    ``SemanticState.mangle_rowset_alias``). These are internals of the rowset;
    an un-renamed output's content is the base concept itself and is excluded.
    Their auto-pseudonym back to the authored source is rename plumbing, not a
    join axis."""
    out: set[str] = set()
    for concept in [
        *environment.concepts.values(),
        *environment.alias_origin_lookup.values(),
    ]:
        content = handle_content(concept)
        name = rowset_of(concept)
        if content is not None and name is not None and body_minted(content, name):
            out.add(content.address)
    return out


def _raise_if_rowset_islanded(
    parents: list[StrategyNode],
    mandatory_list: list[BuildConcept],
    environment: BuildEnvironment,
    graph: ReferenceGraph,
) -> None:
    """A FINAL contributor sharing no join axis with any sibling (no common
    output address, pseudonym link, or scoped-relation mate) is about to
    cross-join ON 1=1. With a rowset boundary involved that is the
    Disconnected case (a rowset is opaque; only a declared join relates it back
    to its base), not a legitimate scalar cross join: confirm against the
    shared connectivity check with rowset islanding ON and surface the typed
    subgraph error. Grainless parents (constants, global aggregates) cross-join
    legitimately and stay out of the component analysis."""
    row_bearing = [p for p in parents if p.grain and p.grain.components]
    if len(row_bearing) < 2:
        return
    if not any(
        rowset_of(o) is not None for p in row_bearing for o in p.output_concepts
    ):
        return
    mangled_contents = _mangled_rowset_content_addresses(environment)
    keys: list[set[str]] = []
    for parent in row_bearing:
        addrs: set[str] = set()
        for o in parent.output_concepts:
            addrs.add(o.address)
            # A mangled body-local's pseudonym back to its authored source
            # (`_rs_k` ~ `a.aid`) is rename plumbing, not a join axis; it is
            # the phantom bridge islanding exists to sever.
            if o.address not in mangled_contents:
                addrs.update(o.pseudonyms)
        for relation in environment.scoped_join_relations():
            if addrs & relation:
                addrs |= relation
        keys.append(addrs)
    component = list(range(len(row_bearing)))
    for i in range(len(keys)):
        for j in range(i + 1, len(keys)):
            if keys[i] & keys[j]:
                merged = {component[i], component[j]}
                target = min(merged)
                component = [target if c in merged else c for c in component]
    if len(set(component)) > 1:
        raise_if_disconnected_for(mandatory_list, None, environment, graph)

        # The connectivity check can pass while the components still share no
        # axis: authored relations can route the components through a THIRD
        # rowset no contributor materializes (`subset join weeks.ws =
        # cur.src_ws` + `subset join nxt.nxt_ws = weeks.nxt`, a bridge). The
        # declarations relate the models, but realizing them as a join axis
        # needs the bridge rowset's (ws, nxt) pairs as a merge contributor,
        # which synthesis does not build; the merge would silently cross-join
        # ON 1=1. Detect the bridge and raise the typed error instead.
        exposed_rowsets = {
            name
            for p in row_bearing
            for o in p.output_concepts
            if (name := environment.rowset_of(o.address)) is not None
        }
        rowsets_by_component: dict[int, set[str]] = defaultdict(set)
        for idx, comp in enumerate(component):
            for addr in keys[idx]:
                name = environment.rowset_of(addr)
                if name is not None and name not in exposed_rowsets:
                    rowsets_by_component[comp].add(name)
        bridge_counts: Counter[str] = Counter()
        for names in rowsets_by_component.values():
            bridge_counts.update(names)
        bridges = sorted(n for n, count in bridge_counts.items() if count > 1)
        if bridges:
            raise UnresolvableQueryException(
                f"Query outputs are related only through rowset(s) "
                f"{bridges} joined on both sides (a bridge), which no "
                "output-producing source materializes; planning this join is "
                "not supported. Select a column from the bridge rowset, or "
                "join the outputs' sources directly."
            )


def _join_gate_hosts(
    parents: list[StrategyNode],
    gate_keys: frozenset[str],
    extras: _FinalExtras,
    built: dict[str, StrategyNode],
) -> list[StrategyNode]:
    """`parents` plus the row stream the plan elected for each of `gate_keys`,
    which the plan has none of them carry (a key pinned to columns their rows
    lack)."""
    for address in sorted(gate_keys):
        host = extras.gate_hosts.get(address)
        if host and (node := _planned_side(built, host)) not in parents:
            parents = parents + [node]
    return parents


def _undetermined_output_keys(
    outputs: Sequence[BuildConcept],
    grain: frozenset[str],
    environment: BuildEnvironment,
) -> frozenset[str]:
    """Output keys the suppliers' pins do not determine: a row stream supplies
    them beside a grouped value, and the merge's rows are unique only with
    them (`select city, species, city ? sum(h) by city > 2`)."""
    return frozenset(
        c.address
        for c in outputs
        if c.purpose == Purpose.KEY
        and c.derivation == Derivation.ROOT
        and not build_fd_determines_all(environment, grain, {c.address})
    )


def _merged_final(
    fa: "_FinalAssembly", mandatory_list: list[BuildConcept], graph: ReferenceGraph
) -> StrategyNode | None:
    """FINAL over several contributors: its sides shaped, bridged and gated,
    under one merge."""
    parents = _resourced_final_roots(fa)
    parents = _shaped_final_sides(fa, parents)
    parents = _joined_final_bridges(fa, parents)
    _raise_if_rowset_islanded(parents, mandatory_list, fa.environment, graph)
    if fa.apart:
        fa, parents = _without_totals(fa, parents)
    shown = _final_outputs(fa, parents)
    parents = _joined_final_gates(fa, parents, shown)
    return _final_merge(fa, parents, shown)


def _without_totals(
    fa: _FinalAssembly, parents: list[StrategyNode]
) -> tuple[_FinalAssembly, list[StrategyNode]]:
    """The assembly of the rows beside the totals `apart`. One the WHERE tests
    the rows against stays a side, unshown."""
    conditions = fa.final_conditions
    read = {c.address for c in conditions.row_arguments} if conditions else set()
    totals = {c.address for held in fa.apart.values() for c in held}
    dropped = {
        gid for gid, held in fa.apart.items() if not read & {c.address for c in held}
    }
    rows = replace(
        fa,
        mandatory_list=[c for c in fa.mandatory_list if c.address not in totals],
        filter_only_addrs=fa.filter_only_addrs | (read & totals),
    )
    return rows, [p for p in parents if _origin_group(p, fa.origin) not in dropped]


@dataclass
class _FinalOutputs:
    """What FINAL's merge emits beside the mandatory outputs its sides
    carry, and the WHERE arguments' producers it joins."""

    outputs: list[BuildConcept]
    # a mandatory concept a side computes only under a pseudonym alias: an
    # output of the merge, never an input
    pseudonym_only: set[str]
    supplied_filter_args: list[BuildConcept]
    axis_mates: list[BuildConcept]
    region_keys: list[BuildConcept]
    arg_nodes: list[StrategyNode]
    arg_concepts: list[BuildConcept]


def _final_outputs(fa: _FinalAssembly, parents: list[StrategyNode]) -> _FinalOutputs:
    environment, mandatory_list = fa.environment, fa.mandatory_list
    mandatory_addresses = fa.mandatory_addresses
    available = _output_addresses(parents)
    # A mandatory concept a parent computes only under a pseudonym alias (`merge
    # derived_measure into measure`: the parent outputs the derivation, the user
    # wrote the merge target) is covered but not address-available. It must ride
    # as an OUTPUT (resolve_concept_map's targets loop maps it to the parent via
    # the pseudonym) but never as an INPUT; an inherited input is skipped by
    # that loop and the column would dangle. The sole-contributor path solves
    # the same gap with _bridge_pseudonyms; this is the merge-path equivalent.
    pseudonym_only = {
        c.address
        for c in mandatory_list
        if c.address not in available
        and any(
            output_covers(o, c)
            for p in parents
            for o in p.output_concepts
            if o.address not in p.hidden_concepts
        )
    }
    outputs = [
        c
        for c in mandatory_list
        if c.address in available or c.address in pseudonym_only
    ]
    # Each filter-only arg no side holds (e.g. the global aggregate) joins
    # from the producer the plan elected, as a hidden cross-join input; a ROOT
    # side carried its own through its wrap.
    spans = frozenset().union(*fa.region_reads(parents))
    arg_nodes, arg_concepts = _filter_arg_parents(fa.built, fa.extras.arg_producers)
    # A filter-only arg a contributor ALREADY supplies (`rs.sa is not null`
    # beside a boundary outputting rs.sa) must ride the merge as a hidden
    # input; otherwise the merge's WHERE references a column it never
    # carried and join resolution re-joins the producer as a second,
    # PRE-filtered sibling (a preserving relation then re-admits the
    # filtered rows).
    supplied_filter_args = [
        o
        for p in parents
        for o in p.output_concepts
        if o.address in (fa.filter_only_addrs & available)
        and o.address not in p.hidden_concepts
    ]
    # A mandatory COALESCING key-group member whose mate rides an axis-only
    # completion contributor (see `_add_partial_completion_contributors`): the
    # merge must EMIT the mate (hidden below) or parent dedup drops the mate's
    # side as redundant and the projected member silently collapses back to
    # its own side's domain (bare-member projection).
    axis_mates: list[BuildConcept] = []
    if environment.scoped_join_key_groups:
        coalescing_addrs = environment.domain_graph.coalescing_relation_members()
        for relation in environment.scoped_join_relations():
            if not relation & mandatory_addresses & coalescing_addrs:
                continue
            axis_mates.extend(
                _concepts_at(
                    environment, sorted((relation - mandatory_addresses) & available)
                )
            )
    # A region's rows join back on its spans, from the domain or from whatever
    # read it. One the statement never names still has to be an output of this
    # merge: the host side is the one carrying the licensed keys the merge EMITS.
    region_keys = [
        c
        for span in sorted(spans)
        if span in available
        and span not in mandatory_addresses
        and (c := _concept_at(environment, span)) is not None
    ]
    return _FinalOutputs(
        outputs=unique(outputs + axis_mates + region_keys, "address"),
        pseudonym_only=pseudonym_only,
        supplied_filter_args=supplied_filter_args,
        axis_mates=axis_mates,
        region_keys=region_keys,
        arg_nodes=arg_nodes,
        arg_concepts=arg_concepts,
    )


def _joined_final_gates(
    fa: _FinalAssembly, parents: list[StrategyNode], shown: _FinalOutputs
) -> list[StrategyNode]:
    """A gate keyed by a column no contributor projects (`count(id) by
    genus`, genus derived from a scanned column) pairs on that key, as in
    `_apply_final_conditions`: carried hidden, or the merge joins on
    nothing."""
    stated = set().union(
        *(
            _side_columns(p, fa.origin, fa.plan, fa.reaches, fa.narrowed, fa.absorbed)
            for p in parents
        )
    )
    gate_keys = _gate_grain_keys(shown.arg_concepts) - stated
    if not shown.arg_nodes or not gate_keys:
        return parents
    asks = _condition_join_plan(
        fa.per_group,
        [*fa.bridges, *fa.extras.groups],
        gate_keys,
        fa.mandatory_list,
        fa.group_graph,
        fa.attrs,
        fa.environment,
    )
    _carry_asked_keys([*parents, *shown.arg_nodes], fa.origin, asks, fa.environment)
    # a demand counts once delivered: a side over grouped rows can hold none
    carried = frozenset().union(
        *(
            asks.carry_demands.get(gid, frozenset())
            & {o.address for o in parent.output_concepts}
            for parent in parents
            for gid in side_members(parent, fa.origin) or ()
        )
    )
    parents = _join_gate_hosts(parents, gate_keys - carried, fa.extras, fa.built)
    # the carried keys are pairing keys: a gate joined short of them pairs
    # every row sharing the rest (`SelectGrain.gate_paired_short_of_its_grain`)
    if carried:
        fa.plan = asks
    return parents


def _final_merge_sides(
    fa: _FinalAssembly, parents: list[StrategyNode], shown: _FinalOutputs
) -> tuple[list[StrategyNode], frozenset[int]]:
    """The FINAL merge's sides, the WHERE arguments' producers appended, and
    which of them are lookups onto the sides' rows."""
    mandatory_addresses = fa.mandatory_addresses
    parents = _dedup_beside_resummed_gates(
        parents,
        shown.arg_nodes,
        fa.filter_only_addrs | mandatory_addresses,
        mandatory_addresses,
        fa.environment,
    )
    # a WHERE argument's producer is a lookup onto the sides' rows
    lookups = frozenset(id(node) for node in shown.arg_nodes if node not in parents)
    parents = parents + shown.arg_nodes
    sides = side_groups(parents, fa.origin)
    if unplanned := set(sides) - set(fa.plan.contributors):
        raise ValueError(
            f"[v4] FINAL merge joins {sorted(unplanned)}, which its join plan "
            "never elected. This is a planner bug."
        )
    return parents, lookups


def _final_merge_hidden(shown: _FinalOutputs, mandatory: set[str]) -> set[str]:
    return {
        c.address
        for c in (
            *shown.arg_concepts,
            *shown.supplied_filter_args,
            *shown.axis_mates,
            *shown.region_keys,
        )
    } - mandatory


def _final_merge_grain_of(
    fa: _FinalAssembly, outputs: list[BuildConcept]
) -> BuildGrain | None:
    # A non-grouping dimension contributor only supplies FD attributes; if it
    # sits at a finer (row-level) grain it must not widen the merge grain, or it
    # fans the aggregate out (customer dims joined through a returns fact land
    # at returns grain). Pinning the grain lets the merge's
    # force_group collapse back to the aggregate grain. Left None when there is
    # no grouping contributor, so plain row merges keep their current behavior.
    final_merge_grain = fa.final_merge_grain
    if not final_merge_grain:
        return None
    return BuildGrain.from_concepts(
        final_merge_grain
        | _undetermined_output_keys(outputs, final_merge_grain, fa.environment),
        environment=fa.environment,
    )


def _final_merge_dedup(
    fa: _FinalAssembly, merged: StrategyNode, shown: _FinalOutputs
) -> StrategyNode | None:
    """The FINAL merge deduped to the requested output grain."""
    final_contract = fa.final_contract
    # A hidden axis mate rides sides kept at their own finer row grain, and the
    # merge's claimed grain predates that fan, so grain-satisfaction checks
    # wave the dedup through, same trap as the probe-feeder branch above.
    # Collapse explicitly to the coalesced axis. A hidden region join key is
    # the same story: the in-place narrowing would take it off the merge that
    # hosts by it.
    # So is a key only the extension rows' identity needs: they repeat at the
    # output grain, whose own keys are NULL on them.
    repeats = any(
        o.address in final_contract.unshown_region_keys
        for parent in merged.parents
        # a hidden one parts the parent's rows as well
        for o in parent.output_concepts
    )
    if final_contract.deduplicate_to_grain and (
        shown.axis_mates or shown.region_keys or repeats
    ):
        deduped = _dedup_to_mandatory(merged, fa.mandatory_addresses, fa.environment)
        deduped.repeats_at_grain = repeats
        return deduped
    # Dedup the assembled merge to the requested output grain (as the
    # single-contributor path above does). A contributor left whole at a
    # finer row grain (a root scan kept at {store, wh, product} to preserve a
    # join key) otherwise leaks duplicate rows when its internal keys drop
    # out of the output grain. No-op when the merge already sits at the
    # mandatory grain (the common aggregate+dim case force_groups to
    # merge_grain == output grain).
    return _group_to_grain_if_required(
        merged,
        fa.mandatory_list,
        final_contract,
        fa.environment,
    )


def _final_merge(
    fa: _FinalAssembly, parents: list[StrategyNode], shown: _FinalOutputs
) -> StrategyNode | None:
    """The FINAL merge over the shaped sides and the WHERE arguments'
    producers, deduped to the requested output grain."""
    environment, outputs = fa.environment, shown.outputs
    parents, lookups = _final_merge_sides(fa, parents, shown)
    held = {
        id(parent): own | fa.also_holds.get(id(parent), frozenset())
        for parent in parents
        if (own := _origin_singleton(parent, fa.origin)) is not None
    }
    merge_plan = fa.plan.across(list(held.values()))
    logger.info(f"[v4] FINAL join plan: {merge_plan}")
    merge_inputs = unique(
        [c for c in outputs if c.address not in shown.pseudonym_only]
        + shown.arg_concepts
        + shown.supplied_filter_args,
        "address",
    )
    hidden = _final_merge_hidden(shown, fa.mandatory_addresses)
    merge_grain = _final_merge_grain_of(fa, outputs)
    # The request atoms already applied inside contributing groups: the final
    # merge must know them so its join typing never null-extends the branch
    # that carries one; a row-preserving join there resurrects rows the
    # request WHERE rejected.
    applied_atoms = where_of(
        [atom for group in fa.attrs.values() for atom in group.condition_atoms]
    )
    final_conditions = fa.final_conditions
    merged = MergeNode(
        input_concepts=merge_inputs,
        output_concepts=outputs,
        environment=environment,
        parents=parents,
        grain=merge_grain,
        conditions=final_conditions.conditional if final_conditions else None,
        preexisting_conditions=applied_atoms.conditional if applied_atoms else None,
        hidden_concepts=hidden or None,
        # A bare axis-member projection's output IS the joined relation row by
        # row (contract stage 2 set deduplicate_to_grain=False); the merge must
        # not collapse the authored fan-out back to distinct key pairs.
        whole_grain=not fa.final_contract.deduplicate_to_grain,
        host_stitch=True,
        lookups=lookups,
        **_planned_join(
            merge_plan, {id(parent): held.get(id(parent)) for parent in parents}
        ),
    )
    _clear_groupmate_completed_partials(merged, environment)
    return _final_merge_dedup(fa, merged, shown)


def _dedup_beside_resummed_gates(
    parents: list[StrategyNode],
    arg_nodes: list[StrategyNode],
    gates: set[str],
    mandatory_addresses: set[str],
    environment: BuildEnvironment,
) -> list[StrategyNode]:
    """A gate the FINAL re-sums off a summary's partials (`having sum(x) by
    city, form` off per-species sums) counts each partial once per merged
    row: a row stream finer than the partials' rows is taken once per row of
    theirs first (`Rollup.resum_beside_finer_rows_multiplies`)."""
    rows: set[str] = set()
    for node in (*parents, *arg_nodes):
        resolved = node.resolve()
        if any(
            c.address in gates
            for c in pending_rollups(resolved.rollup_concepts, resolved.grain)
        ):
            rows |= set(resolved.grain.components)
    if not rows:
        return parents
    closure = strict_fd_closure(environment, frozenset(rows))
    out: list[StrategyNode] = []
    for parent in parents:
        kept = [
            o
            for o in parent.usable_outputs
            if o.address in closure or o.granularity == Granularity.SINGLE_ROW
        ]
        held = {o.address for o in parent.usable_outputs}
        if (
            isinstance(parent, GroupNode)
            or parent.force_group
            or _resolved_grain(parent) <= closure
            or not kept
            or not held & mandatory_addresses <= {o.address for o in kept}
        ):
            out.append(parent)
            continue
        out.append(_forced_dedup(parent, kept, environment, closure))
    return out
