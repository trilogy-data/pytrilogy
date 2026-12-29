"""The FINAL election over the folded plan: which built groups FINAL reads,
the aliases promoted onto grouping contributors, and the plan the build
loop walks."""

from collections.abc import (
    Mapping,
    Sequence,
)

from trilogy.constants import logger
from trilogy.core import graph as nx
from trilogy.core.constants import ALL_ROWS_ADDRESS
from trilogy.core.enums import (
    Derivation,
    Purpose,
)
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.condition_null_proofs import gather_non_null_proofs
from trilogy.core.models.build.condition_utility import where_of
from trilogy.core.models.build.environment import BuildEnvironment, SpanScope
from trilogy.core.models.build.functional_dependency import (
    build_fd_closure,
    strict_fd_determines_all,
)
from trilogy.core.models.build.functions import BuildFilterItem

from .concept_graph_base import through_renames
from .concept_graph_walk import renamed_coalescing_relation
from .constants import (
    FINAL_NODE_ID,
    GROUPING_DERIVATIONS,
)
from .edges import (
    EdgeMap,
    existence_predecessors,
)
from .final_cover import elect_cover
from .grain_contract import (
    _input_contract_carry_demands,
)
from .group_demand import (
    _group_needed,
    _group_outputs_and_atoms,
)
from .group_graph_base import (
    GroupedRowMemo,
    read_row_parents,
    reads_grouped_rows_only,
    shape_through_bridges,
    trace_group_graph,
)
from .join_plan import elect_bridges
from .join_plan_model import JoinPlan
from .models import (
    ExtentOwnership,
    GroupAttrs,
    pairing_keys,
)
from .parent_folds import (
    _crosses_unsourced_barrier,
)
from .placement_base import feeder_conditions_implied
from .planned_key_sides import _side_cover
from .planned_keys import _may_cover
from .projection import (
    concept_satisfiable,
)
from .renders import declared_partial, parents_render, renders
from .strategy_common import (
    _bridge_candidates,
    _concept_at,
    _concepts_at,
    _FinalCover,
    _FoldPlan,
    _merged_spellings,
    _Plan,
    _read_parents_in_place,
    _renamed_addresses,
    _required_final_contract,
    _row_argument_addresses,
    _select_addresses,
    under_span_scope,
)


def _fold_into_readers(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    gid: str,
) -> None:
    """Take `gid` out of the plan: its readers read its parents, and nothing
    else names it."""
    _read_parents_in_place(group_graph, group_edges, attrs, gid)
    logger.info(f"[v4] {gid} is computed inline by its readers; not built")
    trace_group_graph(f"inlined {gid}", group_graph, group_edges, attrs)


def _merge_sides(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    gid: str,
    aggregate_inputs: Sequence[str],
    environment: BuildEnvironment,
) -> list[str]:
    """The row parents `gid` merges: less one another covers (`_may_cover`),
    as `_parent_nodes_for` drops it."""
    parents = (
        list(aggregate_inputs)
        if attrs[gid].derivation == Derivation.AGGREGATE
        else read_row_parents(group_graph, group_edges, attrs, gid)
    )
    needed = _group_demand(group_graph, group_edges, attrs, gid, environment)
    supplies = {p: set(attrs[p].output_concepts) & needed for p in parents}
    return [
        p
        for p in parents
        if not any(
            other != p
            and _may_cover(group_graph, attrs, gid, p, other)
            and supplies[p] <= supplies[other]
            for other in parents
        )
    ]


def _condition_aggregate_keys(
    group: GroupAttrs, environment: BuildEnvironment
) -> frozenset[str]:
    """A filter decides its condition on each row it reads: the aggregates
    the condition reads meet there on every key of theirs, so their grains are
    keys of its rows (`Filters.condition_aggregates_meet_per_row`)."""
    if group.derivation != Derivation.FILTER:
        return frozenset()
    return frozenset(
        k
        for address in group.primary_members
        if isinstance(lineage := environment.concepts[address].lineage, BuildFilterItem)
        for arg in lineage.where.row_arguments
        if arg.is_aggregate
        for k in pairing_keys(arg.grain.components)
    )


def _peels_short_of_keys(
    attrs: dict[str, GroupAttrs], plan: JoinPlan
) -> frozenset[str]:
    """Elected dimension peels missing a key they pair on. A peel is a scan
    of whichever source serves its keys (a summary at `city, species`), which
    projects only the columns it binds: a key its keys merely determine
    (`tree_form`) is no column of it, so the merge would join keyless
    (`Cover.peel_bridges_only_on_its_columns`)."""
    return frozenset(
        gid
        for gid in plan.extras
        if attrs[gid].derivation == Derivation.ROOT
        and attrs[gid].dim_keys
        and not plan.keys_for(gid) <= set(attrs[gid].output_concepts)
    )


def _plan_group_bridges(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    planned: list[str],
    aggregate_inputs: Mapping[str, Sequence[str]],
    environment: BuildEnvironment,
) -> None:
    """Elect, before the build, the bridges each group's merge joins its row
    parents through, and shape every group a shaped bridge feeds."""
    authored = _required_final_contract(attrs).authored_axes
    for gid in planned:
        if attrs[gid].derivation == Derivation.UNION:
            continue
        sides = _merge_sides(
            group_graph,
            group_edges,
            attrs,
            gid,
            aggregate_inputs.get(gid, ()),
            environment,
        )
        if len(sides) < 2:
            continue
        cover = _side_cover(attrs, sides, set(attrs[gid].input_concepts), environment)
        demands = _input_contract_carry_demands(attrs[gid])
        candidates = _bridge_candidates(group_graph, group_edges, attrs, planned, gid)
        while True:
            bridged = elect_bridges(
                group_graph,
                attrs,
                cover,
                candidates,
                [c for concepts in cover.values() for c in concepts],
                environment,
                authored,
                contracted={side: demands.get(side, frozenset()) for side in sides},
                reader_grain=pairing_keys(attrs[gid].grain_components)
                | _condition_aggregate_keys(attrs[gid], environment),
            )
            short = _peels_short_of_keys(attrs, bridged)
            if not short:
                break
            candidates = [c for c in candidates if c not in short]
        attrs[gid].bridges = tuple(bridged.extras)
        # a bridge elected to key a pairing joins no islands and repeats a row
        # its keys do not identify: a BASIC's repeats dedup away, an
        # aggregate would count them, so its merge never joins one
        basic = attrs[gid].derivation in (
            Derivation.BASIC,
            Derivation.WINDOW,
            Derivation.FILTER,
        )
        if basic:
            attrs[gid].keying_bridges = bridged.keying
        attrs[gid].joined_bridges = tuple(
            b for b in bridged.extras if basic or b not in bridged.keying
        )
    shape_through_bridges(group_graph, group_edges, attrs, planned)


def _holds_statement_rows(
    reader: GroupAttrs, required: frozenset[str], environment: BuildEnvironment
) -> bool:
    """A reader of a region carries the statement's rows: a row stream does,
    an aggregate only when its grain determines the statement's."""
    if reader.derivation not in GROUPING_DERIVATIONS:
        return True
    return strict_fd_determines_all(environment, reader.grain_components, required)


def _add_region_domain_contributors(
    group_graph: nx.DiGraph,
    attrs: dict[str, GroupAttrs],
    groups: Sequence[str],
    per_group: dict[str, list[BuildConcept]],
    projections: dict[str, list[BuildConcept]],
    environment: BuildEnvironment,
) -> None:
    """A region domain contributes ROWS (its members, NULL on everything
    absent there), so a domain whose every column a sibling also renders is
    added as a contributor of no concepts, unless a contributor already reads
    it and holds the statement's rows. An aggregate over the region holds them
    only at its own grain: aggregates by `status` and by `name` each read the
    region, but only the domain's rows pair a name with a status. A rename of
    something the domain carries (`item_desc as d`) is projected on the
    domain: any other host holds it for matched members only. The domain's
    scan is never asked for it: a rename in the request widens the source."""
    required = _required_final_contract(attrs).required_grain
    for gid in sorted(groups):
        if not attrs[gid].extent_spans:
            continue
        readers = nx.descendants(group_graph, gid)
        if gid not in per_group and any(
            other in readers
            and _holds_statement_rows(attrs[other], required, environment)
            for other in per_group
        ):
            continue
        per_group.setdefault(gid, [])
        renames = [
            concept
            for other, concepts in per_group.items()
            if other != gid
            for concept in concepts
            if _renders_rename_of_member(concept, attrs[gid])
        ]
        moved = {c.address for c in renames}
        for other in [o for o in per_group if o != gid]:
            per_group[other] = [c for c in per_group[other] if c.address not in moved]
            if other in projections:
                projections[other] = [
                    c for c in projections[other] if c.address not in moved
                ]
        per_group[gid].extend(renames)
        projections.setdefault(gid, []).extend(renames)


def _renders_rename_of_member(concept: BuildConcept, domain: GroupAttrs) -> bool:
    """`concept` renames a member of `domain` its rows can render: it outputs
    the rename itself or every argument of it."""
    args = _renamed_addresses(concept)
    if args is None:
        return False
    held = {*domain.output_concepts, *domain.members}
    return args <= set(domain.primary_members) and (
        concept.address in held or args <= held
    )


def _exposed_outputs(
    gid: str,
    rendered: dict[str, frozenset[str]],
    attrs: dict[str, GroupAttrs],
    environment: BuildEnvironment,
    complete_only: bool,
) -> set[str]:
    """What a group renders; with `complete_only`, less its declared partials."""
    outputs = set(rendered[gid])
    if complete_only:
        return outputs - declared_partial(attrs[gid], environment)
    return outputs


def _covered_members(
    per_group: dict[str, list[BuildConcept]],
    attrs: dict[str, GroupAttrs],
    environment: BuildEnvironment,
) -> tuple[set[str], set[str]]:
    """What the chosen contributors cover, and the part they cover PARTIAL."""
    covered: set[str] = set()
    covered_partial: set[str] = set()
    for gid, concepts in per_group.items():
        partial = declared_partial(attrs[gid], environment)
        # a rename projects its member: `a.k as k` covers `a.k`
        for concept in through_renames(concepts):
            covered.add(concept.address)
            if concept.address in partial:
                covered_partial.add(concept.address)
    return covered, covered_partial


def _completion_triggers(
    relation: frozenset[str],
    covered: set[str],
    covered_partial: set[str],
    coalescing: set[str],
) -> tuple[bool, frozenset[str]] | None:
    """Whether a mate must expose the member COMPLETE, and the members of
    `relation` that ask for it; None when nothing does.

    Coalescing sides are BOTH partial by declaration (neither domain contains
    the other; the coalesce of the sides is what's complete), so the mate
    boundary qualifies by exposing the member at all. A subset anchor must
    expose it COMPLETE: a partial carrier can't clear the demanded member's
    own partial."""
    if relation & covered & coalescing:
        return False, relation & covered
    if relation & covered_partial:
        return True, relation & covered_partial
    return None


def _scoped_mates(
    relation: frozenset[str], triggers: frozenset[str], environment: BuildEnvironment
) -> set[str]:
    return {
        addr
        for addr in relation - triggers
        if (c := environment.concepts.get(addr)) is not None and c.address == addr
    }


def _mate_provider(
    addr: str,
    groups: Sequence[str],
    chosen: set[str],
    rendered: dict[str, frozenset[str]],
    attrs: dict[str, GroupAttrs],
    environment: BuildEnvironment,
    complete_only: bool,
) -> str | None:
    """The first unchosen group exposing mate `addr`."""
    return next(
        (
            gid
            for gid in sorted(groups)
            if gid not in chosen
            and addr
            in _exposed_outputs(gid, rendered, attrs, environment, complete_only)
        ),
        None,
    )


def _boundary_read_by_chosen(
    provider: str,
    triggers: frozenset[str],
    chosen: set[str],
    rendered: dict[str, frozenset[str]],
    group_graph: nx.DiGraph,
) -> bool:
    return any(
        triggers & rendered[gid] and provider in nx.ancestors(group_graph, gid)
        for gid in chosen
    )


def _add_partial_completion_contributors(
    groups: Sequence[str],
    per_group: dict[str, list[BuildConcept]],
    attrs: dict[str, GroupAttrs],
    rendered: dict[str, frozenset[str]],
    environment: BuildEnvironment,
    group_graph: nx.DiGraph,
) -> None:
    """A mandatory scoped-join member completes through its group-mate's
    boundary: add as an axis-only contributor a group rendering a COMPLETE
    rowset-handle mate the chosen contributors don't carry (the request itself
    happened in `_unsourced_relation_mates`). Two triggers:

    - the covering contributor leaves the member PARTIAL: it is a declared
      subset side, and only the mate's boundary carries the axis
      (rowset-anchor `subset join cust = members.mid`); the FINAL merge then
      pairs the sides and `_clear_groupmate_completed_partials` un-marks the
      member.
    - the member belongs to a COALESCING (`union`/`full`) relation: a
      demanded member projects the unified axis, so every side's boundary must
      join the merge even though it covers no mandatory output (bare-member
      projection).

    A coalescing mate is not added beside a contributor that shows the member
    and already reads the mate's boundary: that contributor's rows are the completed axis, filtered by
    the WHERE, and the boundary joined again pads back the rows it rejected
    (`Rowsets.completed_axis_read_once`).

    Decided off what each group renders (`renders.renders`). Edits
    `per_group` in place."""
    if not environment.scoped_join_key_groups:
        return
    chosen = set(per_group)
    covered, covered_partial = _covered_members(per_group, attrs, environment)
    coalescing = environment.domain_graph.coalescing_relation_members()
    for relation in environment.scoped_join_relations():
        found = _completion_triggers(relation, covered, covered_partial, coalescing)
        if found is None:
            continue
        complete_only, triggers = found
        mates = _scoped_mates(relation, triggers, environment)
        exposed: set[str] = set()
        for gid in chosen:
            exposed |= _exposed_outputs(
                gid, rendered, attrs, environment, complete_only
            )
        for addr in sorted(mates - exposed):
            provider = _mate_provider(
                addr, groups, chosen, rendered, attrs, environment, complete_only
            )
            if provider is None:
                continue
            if not complete_only and _boundary_read_by_chosen(
                provider, triggers, chosen, rendered, group_graph
            ):
                continue
            per_group.setdefault(provider, [])
            chosen.add(provider)


def _fold_descendant_contributors(
    plan: _Plan, cover: "_FinalCover", environment: BuildEnvironment
) -> None:
    """Reroute FINAL to read a contributor's columns *through* a basic
    descendant instead of merging the two.

    A basic group B preserves the row set of the contributor S it was grafted
    onto (by `_route_basics_through_richer_siblings`), so B can pass S's
    columns straight through. Move S's coverage onto B as a passthrough and
    drop S as a separate contributor; otherwise the FINAL merge re-joins B to
    S on whatever column they happen to share, which for a rename of a
    grouping key is the value itself and fans out. Works for any basic, not
    just renames: B already resolved against S, we only widen its projection.
    Edits `per_group` in place; B's passthrough is owed in `passthroughs`.

    Passthrough = add S's concepts to B's input AND output: `resolve_concept_
    map` sources an output from a parent only when it's also an input
    (`inherited`); an output that isn't an input is re-derived in B's own CTE
    (which would recompute S's aggregates from their source columns). Whether
    B's parents carry S's columns is read off what they render
    (`renders.parents_render`). A basic built off aggregates alone holds one
    row per their grain, not S's rows, so it passes nothing through."""
    group_graph, group_edges, attrs = plan.group_graph, plan.group_edges, plan.attrs
    per_group, rendered = cover.per_group, cover.rendered
    passthroughs = cover.passthroughs
    grouped: GroupedRowMemo = {}
    relations = environment.scoped_join_relations()
    relation_keys = environment.all_scoped_join_group_members()
    for b_gid in list(per_group.keys()):
        if b_gid not in per_group or attrs[b_gid].derivation not in (
            Derivation.BASIC,
            Derivation.WINDOW,
        ):
            continue
        if attrs[b_gid].derivation == Derivation.BASIC and reads_grouped_rows_only(
            group_graph, group_edges, attrs, b_gid, grouped
        ):
            continue
        reads = parents_render(
            group_graph, group_edges, attrs, b_gid, rendered, environment
        )
        # a window keeps one row per tuple of its grain, so it carries only
        # what that grain computes (`rank(name)` holds no `item_id`)
        grain = attrs[b_gid].grain_components - {ALL_ROWS_ADDRESS}
        closure = (
            set(build_fd_closure(environment, grain))
            if attrs[b_gid].derivation == Derivation.WINDOW and grain
            else None
        )
        for s_gid in nx.ancestors(group_graph, b_gid):
            if s_gid not in per_group:
                continue
            s_concepts = per_group[s_gid]
            if not all(c.address in reads for c in s_concepts):
                continue
            if closure is not None and not all(
                concept_satisfiable(c, closure) for c in s_concepts
            ):
                continue
            # nor a side whose relation key the window's grain misses, when
            # it pairs with a contributor the window never read (`t` beside
            # `r` under `union join r.k = t.k`, ranked over `t.city` alone):
            # its columns are one joined row's
            if (
                closure is not None
                and not rendered.get(s_gid, frozenset()) & relation_keys <= closure
                and _pairs_past(
                    s_gid, b_gid, per_group, rendered, relations, group_graph
                )
            ):
                continue
            per_group[b_gid].extend(s_concepts)
            passthroughs.setdefault(b_gid, []).extend(s_concepts)
            del per_group[s_gid]


def _pairs_past(
    s_gid: str,
    b_gid: str,
    per_group: dict[str, list[BuildConcept]],
    rendered: dict[str, frozenset[str]],
    relations: Sequence[frozenset[str]],
    group_graph: nx.DiGraph,
) -> bool:
    """`s_gid` pairs through a scoped relation with a FINAL contributor that
    `b_gid` does not read, so `b_gid`'s rows are not the joined rows."""
    held = rendered.get(s_gid, frozenset())
    mates = frozenset().union(*(r - held for r in relations if r & held))
    read = nx.ancestors(group_graph, b_gid)
    return any(
        rendered.get(o, frozenset()) & mates
        for o in per_group
        if o not in (s_gid, b_gid) and o not in read
    )


def _fold_into_argument_unnests(
    plan: _Plan,
    cover: "_FinalCover",
    mandatory_list: list[BuildConcept],
    environment: BuildEnvironment,
) -> None:
    """Read a ROOT contributor's columns through the unnest of its rows that a
    FINAL WHERE argument is read on. `select tree_id where ecoregion_id = 2`
    relates `ecoregion_id` to trees only through the unnest of their species'
    regions; joined beside the trees instead, the argument pairs with no row
    of them and the merge cross-joins (`_fold_descendant_contributors`).

    A WHERE that can keep a row with no element (`e > 1 or city = 'B'`) also
    keeps the rows the expansion drops (an empty list): the contributor stays,
    and the unnest joins beside it on the keys of its rows."""
    group_graph, group_edges, attrs = plan.group_graph, plan.group_edges, plan.attrs
    per_group, rendered = cover.per_group, cover.rendered
    passthroughs = cover.passthroughs
    covered = {c.address for c in mandatory_list}
    atoms = attrs[FINAL_NODE_ID].condition_atoms
    args = _row_argument_addresses(atoms) - covered
    if not args:
        return
    non_null = set().union(*(gather_non_null_proofs(atom) for atom in atoms))
    names = set(args)
    for relation in environment.scoped_join_relations():
        if relation & args:
            names |= relation
    for b_gid, group in attrs.items():
        if b_gid in per_group or group.derivation != Derivation.UNNEST:
            continue
        read = names & set(group.output_concepts)
        if not read:
            continue
        rejects_absent = bool(read & non_null) or bool(
            _merged_spellings(group, environment) & non_null
        )
        reads = parents_render(
            group_graph, group_edges, attrs, b_gid, rendered, environment
        )
        # an unnest repeats its parents' rows, so it renders what they hold
        # and the row derivations over it (`group_id * 10` beside the unnest)
        for s_gid in list(per_group):
            if attrs[s_gid].derivation not in (Derivation.ROOT, Derivation.BASIC):
                continue
            s_concepts = per_group[s_gid]
            if not all(concept_satisfiable(c, reads) for c in s_concepts):
                continue
            moved = (
                s_concepts
                if rejects_absent
                else [c for c in s_concepts if c.purpose == Purpose.KEY]
            )
            if not moved:
                continue
            per_group.setdefault(b_gid, []).extend(moved)
            passthroughs.setdefault(b_gid, []).extend(moved)
            if rejects_absent:
                del per_group[s_gid]


def _hosts_rename(
    concept: BuildConcept, available: set[str], environment: BuildEnvironment
) -> bool:
    """A node with `available` outputs can render `concept`. A rename of a
    `union join` member is the coalesced axis: only a node carrying every
    member of the relation holds all of its rows."""
    relation = {c.address for c in renamed_coalescing_relation(concept, environment)}
    return (
        relation <= available
        and concept_satisfiable(concept, available)
        and not _crosses_unsourced_barrier(concept, available)
    )


def _available_to_host(
    gid: str,
    rendered: dict[str, frozenset[str]],
    per_group: dict[str, list[BuildConcept]],
) -> set[str]:
    """What a contributor can host a rename over: what it renders and what the
    cover gave it."""
    return set(rendered[gid]) | {c.address for c in per_group[gid]}


def _promote_final_aliases_to_grouping_contributors(
    plan: _Plan,
    cover: "_FinalCover",
    mandatory_list: list[BuildConcept],
    environment: BuildEnvironment,
) -> None:
    """Host a FINAL rename on a grouping contributor that renders what it
    renames, decided off what each contributor renders (`renders.renders`)
    and the concepts the cover gave it. A hosted rename is owed in
    `projections`."""
    for concept in mandatory_list:
        _promote_rename(plan.attrs, cover, concept, environment)
    # A contributor whose EVERY mandatory output is a pure rename satisfiable
    # off one grouping sibling rides that sibling wholesale, rendering the
    # alias inside the aggregate's own GROUP BY select. Otherwise the FINAL
    # joins the rename host back to the aggregate null-safe on the whole dim
    # tuple just to read the aliases. Group-level, not per-concept: promoting
    # only some outputs leaves the contributor (and its join) alive, so
    # nothing is won.
    for src_gid in list(cover.per_group):
        members = cover.per_group.get(src_gid)
        if members and _renames_only(plan, src_gid, members):
            _promote_rename_contributor(plan, cover, src_gid, members, environment)


def _promote_rename(
    attrs: dict[str, GroupAttrs],
    cover: "_FinalCover",
    concept: BuildConcept,
    environment: BuildEnvironment,
) -> None:
    """Move `concept` onto the first other grouping contributor that hosts
    its rename."""
    per_group, rendered = cover.per_group, cover.rendered
    current_gid = next(
        (
            gid
            for gid, concepts in per_group.items()
            if any(c.address == concept.address for c in concepts)
        ),
        None,
    )
    grouping_candidates = [
        gid
        for gid in per_group
        if gid != current_gid
        and attrs[gid].derivation in GROUPING_DERIVATIONS
        and _renders_grouping_rows(rendered[gid], environment)
    ]
    for gid in grouping_candidates:
        available = _available_to_host(gid, rendered, per_group)
        if not _hosts_rename(concept, available, environment):
            continue
        cover.projections.setdefault(gid, []).append(concept)
        for old_gid in list(per_group):
            per_group[old_gid] = [
                c for c in per_group[old_gid] if c.address != concept.address
            ]
            if not per_group[old_gid]:
                del per_group[old_gid]
        per_group[gid].append(concept)
        return


def _renames_only(plan: _Plan, src_gid: str, members: list[BuildConcept]) -> bool:
    """Whether non-grouping contributor `src_gid` outputs only renames and
    gates nothing by existence."""
    return (
        plan.attrs[src_gid].derivation not in GROUPING_DERIVATIONS
        and not existence_predecessors(plan.group_graph, plan.group_edges, src_gid)
        and all(_renamed_addresses(c) is not None for c in members)
    )


def _hosts_renames_of(
    plan: _Plan,
    cover: "_FinalCover",
    gid: str,
    src_gid: str,
    members: list[BuildConcept],
    environment: BuildEnvironment,
) -> bool:
    """Whether `gid` can host every rename of contributor `src_gid`."""
    group_graph, attrs, rendered = plan.group_graph, plan.attrs, cover.rendered
    # `attrs[gid].derivation` is the GROUP's classification, and a
    # ROLLUP that also carries its own renamed dimensions classifies
    # BASIC, so the derivation test alone misses it and the FINAL
    # joins the rename host back onto the rollup. That join is not
    # merely redundant: the FINAL will not dedup a grouping-set node
    # (see `node_nulls_grouping_keys`), and a join on a dimension
    # column that is non-unique in its own table (an SCD business key)
    # multiplies every rollup row. Ask what the node EMITS, which is
    # the same question the dedup asks.
    # The group the renames read holds their rows by construction:
    # built apart, the rename stream joins its host back on whatever
    # row key both were sourced at.
    if (
        attrs[gid].derivation not in GROUPING_DERIVATIONS
        and not _renders_grouping_rows(rendered[gid], environment)
        and gid not in nx.ancestors(group_graph, src_gid)
    ):
        return False
    available = _available_to_host(gid, rendered, cover.per_group)
    if not all(_hosts_rename(c, available, environment) for c in members):
        return False
    return feeder_conditions_implied(group_graph, attrs, src_gid, gid)


def _promote_rename_contributor(
    plan: _Plan,
    cover: "_FinalCover",
    src_gid: str,
    members: list[BuildConcept],
    environment: BuildEnvironment,
) -> None:
    """Move every rename of `src_gid` onto the first other contributor that
    hosts them all."""
    per_group = cover.per_group
    for gid in list(per_group):
        if gid == src_gid or not _hosts_renames_of(
            plan, cover, gid, src_gid, members, environment
        ):
            continue
        cover.projections.setdefault(gid, []).extend(members)
        member_addrs = {c.address for c in members}
        for old_gid in list(per_group):
            if old_gid == gid:
                continue
            per_group[old_gid] = [
                c for c in per_group[old_gid] if c.address not in member_addrs
            ]
            if not per_group[old_gid]:
                del per_group[old_gid]
        per_group[gid].extend(members)
        return


def _renders_grouping_rows(
    rendered: frozenset[str], environment: BuildEnvironment
) -> bool:
    """Whether a group renders ROLLUP/CUBE/GROUPING SETS rows: the stage-2
    twin of `node_nulls_grouping_keys`."""
    return any(
        (c := environment.concepts.get(address)) is not None
        and environment.pass_of(c) is not None
        for address in rendered
    )


def _elect_final_cover(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    groups: Sequence[str],
    mandatory_list: list[BuildConcept],
    environment: BuildEnvironment,
) -> _FinalCover:
    """Elect the FINAL's contributors off what each of `groups` renders. Only a
    group with an edge to FINAL is one: placement drops the edge of a group
    holding rows the WHERE never tested (`region_coverage`)."""
    feeding = [gid for gid in groups if group_graph.has_edge(gid, FINAL_NODE_ID)]
    cover = _FinalCover(
        list(groups),
        elect_cover(
            group_graph,
            group_edges,
            attrs,
            feeding,
            mandatory_list,
            environment,
            attrs[FINAL_NODE_ID].extent_ownership or ExtentOwnership(),
        ),
        {},
        {},
    )
    rendered = cover.rendered = renders(group_graph, group_edges, attrs, environment)
    if not cover.per_group:
        return cover
    _add_partial_completion_contributors(
        feeding, cover.per_group, attrs, rendered, environment, group_graph
    )
    plan = _Plan(group_graph, group_edges, attrs)
    _fold_descendant_contributors(plan, cover, environment)
    _fold_into_argument_unnests(plan, cover, mandatory_list, environment)
    _promote_final_aliases_to_grouping_contributors(
        plan, cover, mandatory_list, environment
    )
    # last: the promotion above drops a contributor left with no concepts,
    # which is all a row-only domain ever has
    _add_region_domain_contributors(
        group_graph, attrs, feeding, cover.per_group, cover.projections, environment
    )
    return cover


def _group_demand(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    gid: str,
    environment: BuildEnvironment,
) -> set[str]:
    """`_group_needed` as the build of `gid` will compute it."""
    outputs = _concepts_at(environment, _select_addresses(attrs[gid]))
    outputs, atoms = _group_outputs_and_atoms(attrs, gid, outputs, environment)
    return _group_needed(
        group_graph, group_edges, attrs, gid, outputs, where_of(atoms), environment
    )


def _elect_build_cover(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    mandatory_list: list[BuildConcept],
    environment: BuildEnvironment,
    order: list[str],
    folds: _FoldPlan,
    plan_scope: SpanScope,
) -> _FinalCover:
    """Folds the inlined groups into their readers, then elects the FINAL
    cover and plans its bridges."""
    for gid in order:
        if gid in folds.inlined:
            _fold_into_readers(group_graph, group_edges, attrs, gid)
    # a group none of whose selected columns resolves builds nothing
    contributors = [
        gid
        for gid in order
        if gid != FINAL_NODE_ID
        and gid not in folds.inlined
        and any(
            _concept_at(environment, a) is not None
            for a in _select_addresses(attrs[gid])
        )
    ]
    with under_span_scope(environment, plan_scope):
        cover = _elect_final_cover(
            group_graph, group_edges, attrs, contributors, mandatory_list, environment
        )
        _plan_group_bridges(
            group_graph,
            group_edges,
            attrs,
            cover.groups,
            folds.aggregate_inputs,
            environment,
        )
    trace_group_graph(
        "build plan elected: inline folds, FINAL cover, bridges",
        group_graph,
        group_edges,
        attrs,
        {
            "build order": order,
            "inlined": folds.inlined,
            "aggregate inputs": folds.aggregate_inputs,
            "FINAL cover": cover,
        },
    )
    return cover
