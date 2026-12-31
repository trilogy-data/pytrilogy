"""Region domains fed to present scalars: who reads a domain, who counts it
and the solid roots detached from it."""

from trilogy.core import graph as nx
from trilogy.core.constants import ALL_ROWS_ADDRESS
from trilogy.core.enums import Derivation
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.build.functions import BuildAggregateWrapper
from trilogy.core.models.keyspace import Keyspace, Region

from .constants import (
    REPEAT_BLIND_AGGREGATES,
    ROW_PRESERVING_AGGREGATE_INPUT_DERIVATIONS,
    ROW_STREAM_DERIVATIONS,
    EdgeKind,
)
from .edges import EdgeMap, add_edge, edge_kind, remove_edge
from .extent_ownership import null_on_padding, solid_groups
from .keyspace_entities import lineage_reads
from .models import GroupAttrs
from .projection import concept_satisfiable, lineage_crosses_row_shape_barrier
from .region_domain_streams import _carried_arguments, _reads_only_carried
from .region_reads import (
    aggregates_over_region,
    evaluated_over_region,
    filtered_beside,
    joined_back_short_of_a_span,
)


def _reads_carried(
    address: str, region: Region, keyspace: Keyspace, environment: BuildEnvironment
) -> bool:
    return any(_carried_arguments(address, region, keyspace, environment))


def _is_rows_of_another_region(
    members: tuple[str, ...] | list[str],
    region: Region,
    domain_regions: list[Region],
    keyspace: Keyspace,
    environment: BuildEnvironment,
) -> bool:
    """A row stream reading only what another region carries is that region's
    rows; regions are disjoint, so it never reads this one's."""
    return any(
        other != region
        and all(_reads_only_carried(m, other, keyspace, environment) for m in members)
        for other in domain_regions
    )


def feed_region_domains_to_present_scalars(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    keyspace: Keyspace,
    environment: BuildEnvironment,
) -> None:
    """Wire each region domain to what evaluates on the region's rows.

    - A scalar over an aggregate by the span is keyed on the span, present on
      the region (`case when count(order_id) by customer_id > 0 ... else
      'dormant'`), so it and the WHERE's copy of it read the domain beside the
      solid aggregate.
    - An aggregate is evaluated OVER the region's rows when they survive it
      (`evaluated_over_region`): a grouping key the region carries, or an
      argument it counts. An inline argument taking a value on a padded row
      keeps it solid; so does a reader that must stay solid (`solid_groups`).
      A ROLLUP pass takes the region's rows below it or not at all.
    - A WHERE's statement-wide aggregate over the region reads the domain
      alone (`_counts_the_domain`).
    - A row-stream derivation reading something the domain carries reads the
      domain of every region it is NULL on the padding of
      (`null_on_padding`), unless it feeds a stream that must stay solid. One
      reading nothing carried has no use for the domain's rows."""
    domain_regions = [
        region
        for domain in attrs.values()
        if domain.extent_spans
        and (region := keyspace.region_of(domain.extent_spans)) is not None
    ]
    for domain_gid, domain in list(attrs.items()):
        if not domain.extent_spans:
            continue
        region = keyspace.region_of(domain.extent_spans)
        assert region is not None, domain.extent_spans
        scope = domain.scope
        # a row stream that must never see an extension row (`solid_groups`)
        # keeps every aggregate it reads solid too
        solid = solid_groups(group_graph, attrs, region, keyspace, environment)
        for gid, a in attrs.items():
            if (
                a.derivation in ROW_STREAM_DERIVATIONS
                and a.scope == scope
                and a.primary_members
            ):
                if not _reads_region_domain(
                    gid, a, region, solid, domain_regions, keyspace, environment
                ):
                    continue
                if _is_region_rows(gid, a, region, solid, keyspace, environment):
                    _detach_solid_roots(
                        group_graph, group_edges, attrs, gid, domain, environment
                    )
            elif _counts_the_domain(a, domain, region, keyspace, environment):
                _detach_solid_roots(
                    group_graph, group_edges, attrs, gid, domain, environment
                )
            elif not (
                a.derivation == Derivation.AGGREGATE
                and a.label == domain.label
                and (
                    _reads_the_region(a, region, keyspace, environment)
                    or _reads_beside(gid, attrs, region, keyspace, environment)
                )
                and not (solid and solid & nx.descendants(group_graph, gid))
            ):
                continue
            elif _reads_only_the_domain(a, domain, environment) and not (
                filtered_beside(a.grain_components, keyspace)
            ):
                _detach_solid_roots(
                    group_graph, group_edges, attrs, gid, domain, environment
                )
            add_edge(group_graph, group_edges, domain_gid, gid, EdgeKind.LINEAGE)
            _ungate_by_reader(group_graph, group_edges, domain_gid, gid)


def _reads_the_region(
    a: GroupAttrs, region: Region, keyspace: Keyspace, environment: BuildEnvironment
) -> bool:
    return evaluated_over_region(
        a.primary_members,
        a.grain_components,
        region,
        keyspace,
        environment,
        one_pass=a.nulls_grouping_keys,
    )


def _reads_beside(
    gid: str,
    attrs: dict[str, GroupAttrs],
    region: Region,
    keyspace: Keyspace,
    environment: BuildEnvironment,
) -> bool:
    """The region's rows, NULL to `gid`, are groups FINAL needs of it.

    A WHERE testing a region's rows is applied on each aggregate's input, so
    two of one grain hold the same groups only over the same rows: `count(tail)`
    beside a `count(o_code)` reads the airports no flight names too, whose
    one group the WHERE may keep for them alone. Under none, one aggregate of
    the grain holds the groups for all (`joined_back_short_of_a_span`). Nor is
    it needed of a `sum(group(seats) by id)`, which shares no pass with them,
    beside one reading every such region."""
    grain = attrs[gid].grain_components
    read = [
        frozenset(
            r
            for r in keyspace.live_regions
            if _reads_the_region(other, r, keyspace, environment)
        )
        for other_gid, other in attrs.items()
        if other_gid != gid
        and other.derivation == Derivation.AGGREGATE
        and other.label == attrs[gid].label
        and other.grain_components == grain
    ]
    read_beside = any(region in regions for regions in read)
    if filtered_beside(grain, keyspace):
        held_beside = frozenset().union(*read) in read
        return read_beside and not (
            held_beside and _reads_an_aggregate(attrs[gid], environment)
        )
    return not read_beside and joined_back_short_of_a_span(
        attrs[gid].primary_members, grain, region, keyspace, environment
    )


def _reads_an_aggregate(a: GroupAttrs, environment: BuildEnvironment) -> bool:
    return any(
        argument.derivation in (Derivation.AGGREGATE, Derivation.GROUP_TO)
        for m in a.primary_members
        if (concept := environment.concepts.get(m)) is not None
        and isinstance(concept.lineage, BuildAggregateWrapper)
        for argument in concept.lineage.function.concept_arguments
    )


def _ungate_by_reader(
    group_graph: nx.DiGraph, group_edges: EdgeMap, domain_gid: str, gid: str
) -> None:
    """A WHERE's value computed off the domain's rows orders nothing above
    them: the atom is tested where they meet."""
    for gate in {gid, *nx.descendants(group_graph, gid)}:
        if (gate, domain_gid) in group_edges and (
            edge_kind(group_edges, gate, domain_gid) == EdgeKind.CONSTRAINT
        ):
            remove_edge(group_graph, group_edges, gate, domain_gid)


def _counts_the_domain(
    a: GroupAttrs,
    domain: GroupAttrs,
    region: Region,
    keyspace: Keyspace,
    environment: BuildEnvironment,
) -> bool:
    """A WHERE's own statement-wide aggregate over nothing but what the domain
    holds (`count(customer_id) by *`): the region's rows are its input, read
    off the domain. Its condition scan is shared with the atoms beside it, and
    joined to a fact one of them reads it holds only the members that fact
    references."""
    if (
        a.derivation != Derivation.AGGREGATE
        or a.label == domain.label
        or a.scope != domain.scope
        or not a.grain_components <= {ALL_ROWS_ADDRESS}
        or not aggregates_over_region(a.primary_members, region, keyspace, environment)
    ):
        return False
    return _reads_only_the_domain(a, domain, environment)


def _reads_only_the_domain(
    a: GroupAttrs, domain: GroupAttrs, environment: BuildEnvironment
) -> bool:
    """Every value `a` reads is one the domain holds: `sum(cost) by
    product_id` over the products, one row each. Read beside a solid stream
    at a finer grain (the lines), each product's cost would count once per
    line. Not under a WHERE testing a region's rows (`filtered_beside`): the
    atom reads the solid stream, before the aggregate. A named value (`cost *
    2`) counts as what it is computed from, save where repeats cannot add up:
    each group is one row of the domain, or only a `max` or the like reads it.
    One scan answers both there."""
    held = {ALL_ROWS_ADDRESS, *domain.primary_members}
    named = a.aggregate_input_grain != a.grain_components and not all(
        _is_repeat_blind(m, environment) for m in a.primary_members
    )
    return all(
        read in held or (named and _computed_from(read, held, environment))
        for member in a.primary_members
        for read in lineage_reads(member, environment)
    )


def _is_repeat_blind(address: str, environment: BuildEnvironment) -> bool:
    concept = environment.concepts.get(address)
    return (
        concept is not None
        and isinstance(concept.lineage, BuildAggregateWrapper)
        and concept.lineage.function.operator in REPEAT_BLIND_AGGREGATES
    )


def _computed_from(address: str, held: set[str], environment: BuildEnvironment) -> bool:
    """`address` is a named value of each row of `held` (`cost * 2`)."""
    concept = environment.concepts.get(address)
    return (
        concept is not None
        and concept.derivation in ROW_PRESERVING_AGGREGATE_INPUT_DERIVATIONS
        and not lineage_crosses_row_shape_barrier(concept)
        and concept_satisfiable(concept, held)
    )


def _reads_region_domain(
    gid: str,
    a: GroupAttrs,
    region: Region,
    solid: set[str],
    domain_regions: list[Region],
    keyspace: Keyspace,
    environment: BuildEnvironment,
) -> bool:
    """A row stream keyed on what the region carries, or one reading something
    a domain carries that is NULL on this region's padding however it is
    planned."""
    members = a.primary_members
    if all(keyspace.carried_on(m, region) for m in members):
        return True
    return (
        gid not in solid
        and not _is_rows_of_another_region(
            members, region, domain_regions, keyspace, environment
        )
        and any(
            _reads_carried(m, r, keyspace, environment)
            for m in members
            for r in domain_regions
        )
        and all(
            keyspace.carried_on(m, region)
            or (
                (c := environment.concepts.get(m)) is not None
                and null_on_padding(c, region, keyspace, environment)
            )
            for m in members
        )
    )


def _is_region_rows(
    gid: str,
    a: GroupAttrs,
    region: Region,
    solid: set[str],
    keyspace: Keyspace,
    environment: BuildEnvironment,
) -> bool:
    """A row stream reading nothing but what the region carries (`upper(name)`)
    is the region's rows: the domain replaces the solid stream it was split
    from as its source, or it is evaluated over both, one row per fact row,
    and a consumer joining it back fans out. Every read, not the member's
    keys: a filter is keyed on its content and reads its predicate off the
    solid rows too. Asked only of a stream that reads the domain, so the
    stream it loses is always replaced (an existence set the keyspace does
    not key reads only carried values, but is not the region's rows)."""
    return gid not in solid and all(
        _reads_only_carried(m, region, keyspace, environment) for m in a.primary_members
    )


def _detach_solid_roots(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    gid: str,
    domain: GroupAttrs,
    environment: BuildEnvironment,
) -> None:
    """Replace the solid roots `gid` reads with the domain, keeping one that
    supplies a read the domain does not hold: a condition phase's private scan
    holds columns the domain, taken from the row stream, never saw."""
    scope = domain.scope
    reads = frozenset().union(
        *(lineage_reads(m, environment) for m in attrs[gid].primary_members)
    )
    for pred in list(group_graph.predecessors(gid)):
        if (
            attrs[pred].derivation == Derivation.ROOT
            and not attrs[pred].extent_spans
            and attrs[pred].scope == scope
            and edge_kind(group_edges, pred, gid) == EdgeKind.LINEAGE
            and reads & set(attrs[pred].members) <= set(domain.primary_members)
        ):
            remove_edge(group_graph, group_edges, pred, gid)
