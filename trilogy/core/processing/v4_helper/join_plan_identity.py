"""A contributor's row identity: its lineage-pinned grain and the axes its
sides recombine through."""

from collections.abc import Callable, Collection, Iterable, Sequence

from trilogy.core import graph as nx
from trilogy.core.enums import Derivation
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.build.functional_dependency import build_fd_determines_all

from .concept_graph_base import _statement_scoped_relation_members
from .constants import GROUPING_DERIVATIONS
from .models import GroupAttrs


def lineage_pinned_grain(
    addresses: Iterable[str], environment: BuildEnvironment
) -> frozenset[str]:
    """Grain components pinned by fixed-grain barriers in the lineage of
    ``addresses``. A BASIC that renames or derives from an aggregate
    (`cust_state_amt as total`) is a fixed-grain barrier exactly like the
    aggregate itself: its rows are unique at the aggregate's grain and cannot
    be regenerated finer. Same for a rename of a rowset member
    (`buyers_b.cust_id as b_cust`): its join axis is the handle the body value
    is keyed by (`buyers_b.id`). The walk stops at each barrier; grains BELOW
    it are pre-aggregation / body row grains, not join axes. A row-level ROOT
    reached BESIDE a barrier is part of the pin: a derivation over an
    aggregate and a row key (`coalesce(min(x) by cell, tree_id)`) varies per
    row, so its rows are unique at the row grain. With no barrier anywhere
    nothing is pinned: a plain BASIC over row columns regenerates at any
    grain. Members of an AUTHORED scoped-join relation are skipped: the
    authored keys are the axis there, and pairing on internal grain too would
    silently narrow the authored fan-out."""
    scoped_members = environment.all_scoped_join_group_members()
    stack: list[BuildConcept] = []
    for addr in addresses:
        concept = _concept_or_origin(addr, environment)
        if concept is not None:
            stack.append(concept)
    grain: set[str] = set()
    row_grain: set[str] = set()
    seen: set[str] = set()
    while stack:
        concept = stack.pop()
        if concept.address in seen:
            continue
        seen.add(concept.address)
        if concept.derivation in GROUPING_DERIVATIONS:
            if concept.grain:
                grain |= set(concept.grain.components)
            continue
        if concept.derivation == Derivation.ROWSET:
            axis = set(concept.grain.components) if concept.grain else set()
            if not ({concept.address} | axis) & scoped_members:
                grain |= axis
            continue
        if concept.lineage is not None:
            stack.extend(concept.lineage.concept_arguments)
        elif concept.derivation == Derivation.ROOT and concept.grain:
            row_grain |= set(concept.grain.components)
    return frozenset(grain | row_grain) if grain else frozenset()


def _concept_or_origin(
    address: str, environment: BuildEnvironment
) -> BuildConcept | None:
    return environment.concepts.get(address) or environment.alias_origin_lookup.get(
        address
    )


def _group_parents(
    group_graph: nx.DiGraph, attrs: dict[str, GroupAttrs], gid: str
) -> list[str]:
    return [p for p in group_graph.predecessors(gid) if p in attrs]


def authored_axes(
    groups: Sequence[str],
    attrs: dict[str, GroupAttrs],
    environment: BuildEnvironment,
    relation_edge_members: frozenset[str],
) -> frozenset[str]:
    """Members of an authored relation carried on the concept graph's RELATION
    edges and hosted by different groups: the statement's sides recombine only
    through the authored equality (`union join rank orders.oid order by
    orders.amt desc = customers.rnk`), whichever groups the cover elects. An
    unhosted third member of a chained relation is not the statement's to
    demand."""
    if len(groups) < 2 or not relation_edge_members:
        return frozenset()
    out: set[str] = set()
    for relation in environment.scoped_join_relations():
        if not relation & relation_edge_members:
            continue
        hosts: set[str] = set()
        hosted: set[str] = set()
        for gid in groups:
            have = relation & set(attrs[gid].members)
            if have:
                hosts.add(gid)
                hosted |= have
        if len(hosts) > 1 and len(hosted) > 1:
            out |= hosted
    return frozenset(out)


def merge_axes(
    cover: Sequence[str],
    attrs: dict[str, GroupAttrs],
    mandatory_list: Sequence[BuildConcept],
    authored: frozenset[str],
    row_columns: Callable[[str], frozenset[str]] | None = None,
) -> frozenset[str]:
    """Every key some contributor's rows are identified by: a candidate join
    axis. A BASIC over aggregates (`customer_status <- case ... min(x) by
    user`) sits at user grain and emits that key; a region domain's rows are
    keyed by its spans. A grouping or rowset output's grain is the result's
    row grain (a rowset's `keys` are not: they are the FK path that determines
    it). Authored relations hosted on both sides are axes by declaration.
    `row_columns` reads a group's columns off a statement in place of its
    attrs."""
    axes: set[str] = set()
    for gid in cover:
        group = attrs[gid]
        emitted = (
            group.grain_emitted_over(row_columns(gid))
            if row_columns
            else group.emitted_grain
        )
        axes |= emitted | group.extent_spans
    for concept in mandatory_list:
        if (
            concept.derivation in GROUPING_DERIVATIONS
            or concept.derivation == Derivation.ROWSET
        ) and concept.grain:
            axes |= set(concept.grain.components)
    return frozenset(axes) | authored


def row_identity(
    group_graph: nx.DiGraph,
    attrs: dict[str, GroupAttrs],
    gid: str,
    cover: Sequence[str],
    axes: frozenset[str],
    environment: BuildEnvironment,
    delivered: Collection[str] | None = None,
) -> frozenset[str]:
    """The keys `gid`'s rows are unique at, as the FINAL merge pairs them.

    A grouping group's GROUP BY; a region domain's spans; a rowset boundary's
    the merge axes. A row-preserving group is identified by what its rows
    carry of: an authored statement relation (the merge's axis whether or not
    it is the group's grain: `subset join best.rank = worst.rank` projecting
    only the two names); the grain a fixed-grain barrier in its lineage pins
    (`cust_state_amt as total` rides its aggregate's grain); its own grain when
    its grouped siblings' grain does not determine it (`ret + 1` per line
    beside `sum(qty) by order` would collapse onto `order` and fan back out);
    and the spans of a region domain it reads (folded into it, the domain no
    longer advertises them itself). A pin's row lineage the rows never hold
    (`event_date <- date(event_time)` read off the barrier) is no identity."""
    group = attrs[gid]
    if group.derivation in GROUPING_DERIVATIONS:
        return group.grain_components
    if group.extent_spans:
        return group.extent_spans
    if group.derivation == Derivation.ROWSET:
        # a bridge supplies nothing: it is unique on the axes its rows hold
        return axes if gid in cover else axes & group.row_columns
    available = group.row_columns
    keys = set(_statement_scoped_relation_members(environment) & axes & available)
    pinned = group.output_concepts or group.members
    if group.derivation == Derivation.ROOT and delivered is not None:
        # a stored aggregate a scan carries for another reader is a lookup
        # beside its rows, no pin on them
        pinned = tuple(
            a for a in pinned if a in delivered or not _grouped(a, environment)
        )
    keys |= lineage_pinned_grain(pinned, environment) & available
    # a pinned value is evaluated on the select's rows, keyed by its anchors
    keys |= group.grain_pin_anchors & available
    grouped = frozenset().union(
        *(
            attrs[other].grain_components
            for other in cover
            if attrs[other].derivation in GROUPING_DERIVATIONS
        )
    )
    if (
        grouped
        and group.derivation == Derivation.BASIC
        and not build_fd_determines_all(environment, grouped, group.primary_members)
    ):
        keys |= group.emitted_grain & axes
    held = frozenset().union(
        *(attrs[p].extent_spans for p in _group_parents(group_graph, attrs, gid))
    )
    # a WHERE gate over a row expression with no grain of its own
    # (`upper(species) != 'X'`) is its own row stream, identified by the keys
    # the expression is a function of
    if (
        not keys
        and group.derivation == Derivation.BASIC
        and not group.grain_components
        and group.is_condition
    ):
        keys |= _member_keys(group.primary_members, environment) & available
    return frozenset(keys) | (held & available)


def _grouped(address: str, environment: BuildEnvironment) -> bool:
    concept = environment.concepts.get(address)
    return concept is not None and concept.derivation in GROUPING_DERIVATIONS


def _member_keys(members: Iterable[str], environment: BuildEnvironment) -> set[str]:
    out: set[str] = set()
    for address in members:
        concept = environment.concepts.get(address)
        if concept is not None and concept.keys:
            out |= set(concept.keys)
    return out
