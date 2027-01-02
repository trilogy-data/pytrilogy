"""An output FINAL cannot cover from its contributors: the contributor that
exposes it, the filtered branch it reads, and the atoms re-applied there."""

from dataclasses import dataclass

from trilogy.core import graph as nx
from trilogy.core.enums import (
    Derivation,
)
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.condition_null_proofs import padding_disjuncts
from trilogy.core.models.build.conditions import BoolExpr
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.build.functional_dependency import (
    build_fd_determines_all,
)
from trilogy.core.models.build.functions import BuildFilterItem
from trilogy.core.processing.condition_absence import holds_on_absent_group

from .constants import (
    FINAL_NODE_ID,
    GROUPING_DERIVATIONS,
    IN_SET_PLAN,
    NESTED_DEPTHS,
    EdgeKind,
)
from .edges import edge_kind
from .models import (
    GroupBucket,
    pairing_keys,
)
from .placement_base import (
    _EMITS_GROUP_BY,
    _aggregate_keys,
    _coalescing_scope,
    _emits_group_by,
    _is_global,
    _PlacementScope,
    _row_columns,
    _rows_filtered_by,
)


@dataclass(frozen=True)
class _FilteredBranch:
    """What the chosen hosts' filtered branch covers and shows FINAL."""

    chosen: tuple[str, ...]
    mandatory: set[str]
    covered: set[str]
    unfiltered: set[str]
    final_exposable: set[str]
    collapsing_hosts: list[GroupBucket]
    covered_members: set[str]
    regrouped: set[str]
    held: list[set[str]]
    suppliers: list[str]

    @property
    def all_collapsing(self) -> bool:
        """Every host emits a GROUP BY."""
        return bool(self.chosen) and len(self.collapsing_hosts) == len(self.chosen)


def _covered_groups(
    chosen_groups: tuple[str, ...], atom: BoolExpr, scope: "_PlacementScope"
) -> tuple[set[str], set[str]]:
    """The hosts' downstream cover, less the filter streams it reads unfiltered."""
    covered: set[str] = set(chosen_groups)
    for gid in chosen_groups:
        covered |= nx.descendants(scope.group_graph, gid)
    unfiltered = _unfiltered_filter_streams(covered, chosen_groups, atom, scope)
    covered -= unfiltered
    return covered, unfiltered


def _final_exposable(scope: "_PlacementScope") -> set[str]:
    """Inputs FINAL can read off its own contributors, condition-phase groups
    included: a population twin merges into FINAL keyed by its grain."""
    final_exposable: set[str] = set()
    for gid in scope.group_graph.predecessors(FINAL_NODE_ID):
        b = scope.buckets.get(gid)
        if b is not None:
            final_exposable |= set(b.primary_members) | scope.carried[gid]
    return final_exposable


def _branch_outputs(
    covered: set[str], chosen_groups: tuple[str, ...], scope: "_PlacementScope"
) -> tuple[set[str], set[str], list[set[str]]]:
    """Outputs the filtered branch itself supplies: the hosts' own columns and
    what their descendants compute, the keys it regroups by, and each covered
    group's held columns. A descendant's grain keys are not counted, since
    they may ride through from an unfiltered parent."""
    buckets = scope.buckets
    covered_members: set[str] = set()
    regrouped: set[str] = set()
    held: list[set[str]] = []
    for gid in covered:
        if gid not in buckets:
            continue
        own = set(buckets[gid].primary_members)
        covered_members |= own
        # an aggregate of a key's members lacks the group naming none
        if buckets[gid].member_key is not None:
            held.append(own)
            continue
        if gid in chosen_groups:
            own |= scope.carried[gid] | set(buckets[gid].grain_components)
            covered_members |= own
        elif buckets[gid].derivation in GROUPING_DERIVATIONS:
            own |= set(buckets[gid].grain_components)
            regrouped |= set(buckets[gid].grain_components)
        held.append(own)
    return covered_members, regrouped, held


def _delivered_keys(
    covered: set[str],
    chosen_groups: tuple[str, ...],
    suppliers: list[str],
    mandatory_addrs: set[str],
    scope: "_PlacementScope",
) -> set[str]:
    """The columns some group showing an output carries on to FINAL."""
    buckets = scope.buckets
    carried = scope.carried
    group_graph = scope.group_graph
    environment = scope.environment
    delivered = set().union(
        *(
            set(buckets[gid].primary_members)
            | set(buckets[gid].grain_components)
            | carried[gid]
            for gid in suppliers
        )
    )
    # a host shows its own keys when every other stream showing an output
    # is one of its inputs (`fc` and `v0` of a min by `fc, v0`)
    for gid in chosen_groups:
        inputs = nx.ancestors(group_graph, gid)
        if gid in buckets and not any(
            other not in covered
            and other not in inputs
            and other in buckets
            and buckets[other].depth_label not in NESTED_DEPTHS
            and set(buckets[other].primary_members) & mandatory_addrs
            for other in group_graph.predecessors(FINAL_NODE_ID)
        ):
            delivered |= set(buckets[gid].grain_components)
    # a covered group FINAL reads keyed on the row identity pins each of
    # its rows (`tree_id` beside a window over its filters)
    row_columns = {
        c.address
        for c in environment.concepts.values()
        if c.derivation == Derivation.ROOT and not c.is_aggregate
    }
    for gid in covered & set(group_graph.predecessors(FINAL_NODE_ID)):
        if (
            gid in buckets
            and buckets[gid].depth_label not in NESTED_DEPTHS
            and build_fd_determines_all(
                environment, buckets[gid].grain_components, row_columns
            )
        ):
            delivered |= set(buckets[gid].grain_components)
    return delivered


def _filtered_branch(
    chosen_groups: tuple[str, ...], atom: BoolExpr, scope: "_PlacementScope"
) -> _FilteredBranch:
    """The cover hosting the atom at `chosen_groups` filters, and what it shows."""
    buckets = scope.buckets
    mandatory_addrs = {c.address for c in scope.mandatory_list}
    covered, unfiltered = _covered_groups(chosen_groups, atom, scope)
    final_exposable = _final_exposable(scope)
    collapsing_hosts = [
        buckets[gid] for gid in chosen_groups if _emits_group_by(gid, buckets)
    ]
    covered_members, regrouped, held = _branch_outputs(covered, chosen_groups, scope)
    # a host's keys pin FINAL's rows only as far as a group showing an output
    # carries them on: one regrouped past (`min(count(x) by city, species)
    # over city`) leaves the finer key to an unfiltered stream
    # (one-row totals alone beside no unfiltered stream leave them as they were)
    suppliers = [
        gid
        for gid in covered
        if gid in buckets and set(buckets[gid].primary_members) & mandatory_addrs
    ]
    if unfiltered or any(not _is_global(buckets[gid]) for gid in suppliers):
        delivered = _delivered_keys(
            covered, chosen_groups, suppliers, mandatory_addrs, scope
        )
        held = [own & delivered for own in held]
    return _FilteredBranch(
        chosen_groups,
        mandatory_addrs,
        covered,
        unfiltered,
        final_exposable,
        collapsing_hosts,
        covered_members,
        regrouped,
        held,
        suppliers,
    )


def _collapsed_hosts_reapply(
    atom: BoolExpr,
    row_inputs: set[str],
    looked_up: set[str],
    branch: _FilteredBranch,
    scope: "_PlacementScope",
) -> bool:
    """Whether FINAL re-applies an atom every host collapses by GROUP BY."""
    buckets = scope.buckets
    environment = scope.environment
    mandatory_addrs = branch.mandatory
    keys = mandatory_addrs & set().union(
        *(buckets[gid].grain_components for gid in branch.covered if gid in buckets)
    )
    keys -= _filters_the_keys_decide(keys, environment)
    # a filter stream shown beside the host never passed the atom: at the
    # select grain and read by FINAL alone, its rows are FINAL's (a
    # regrouped or windowed one's are not), which hold the row values the
    # atom reads (`tag` of a set gate is no column of them); so are they
    # where the filtered branch keys no shown column, which then pins none
    # (`Filters.filter_beside_host_owes_gate`)
    shown_unfiltered = {
        c.address for c in atom.row_arguments if not c.is_aggregate
    } <= mandatory_addrs and any(
        (set(buckets[gid].grain_components) <= mandatory_addrs or not keys)
        and set(scope.group_graph.successors(gid)) == {FINAL_NODE_ID}
        for gid in branch.unfiltered
        if gid in buckets
    )
    # an aggregate of no key is one row whatever the atom keeps: it drops no
    # row shown beside it
    keyless = all(_is_global(host) for host in branch.collapsing_hosts)
    return row_inputs <= branch.final_exposable and (
        shown_unfiltered
        or (keyless and bool(looked_up))
        # under `union` every side pads: a shown column off a stream the
        # hosts never filtered brings FINAL that stream's rows. FINAL
        # re-applies an atom rejecting its padding, keyed by the join
        # key it shows (a gate by another key pairs on nothing there)
        or bool(looked_up)
        and bool(scope.scoped_join_member_addresses)
        and _coalescing_scope(scope)
        and bool(padding_disjuncts(atom))
        and _aggregate_keys(atom) <= scope.scoped_join_member_addresses
        and _keys_shown(_aggregate_keys(atom), mandatory_addrs, environment)
        or (not branch.suppliers and _gate_keys_own_its_rows(atom, environment))
        or not any(
            build_fd_determines_all(environment, own, keys) for own in branch.held
        )
    )


def _uncovered_contributor_reapplies(
    gid: str,
    b: GroupBucket,
    atom: BoolExpr,
    row_inputs: set[str],
    branch: _FilteredBranch,
    scope: "_PlacementScope",
) -> bool:
    """Whether select-phase group `gid`, outside the cover and showing an
    output, brings FINAL rows the atom must be re-applied on."""
    if gid in branch.covered:
        return False
    if b.depth_label in NESTED_DEPTHS:
        return False
    mandatory_addrs = branch.mandatory
    members = set(b.primary_members) | scope.carried[gid]
    if not (members & mandatory_addrs):
        return False
    if row_inputs <= members:
        return True
    # a filter shown beside the host read its rows past it
    # (`_unfiltered_filter_streams`): FINAL re-applies the atom on them,
    # unless a window numbered them first (240133)
    if (
        gid in branch.unfiltered
        and _read_by_final_alone(gid, scope)
        and _aggregate_keys(atom)
        and not _pairs_on_host_grain(gid, branch.chosen, scope)
        and row_inputs <= branch.final_exposable
    ):
        return True
    # The atom is hosted at an aggregate as a pre-aggregation filter, and
    # that filter reaches this contributor's rows only through a join on
    # the host's grain. When the contributor must reach FINAL (it alone
    # supplies a mandatory output) and the atom is not decided per group
    # (a row key compared against a population twin, a row-grain flag
    # derived from an aggregate), the join fans the surviving groups back
    # out to every row, so re-apply at FINAL, which can read the inputs
    # off its other contributors. A dimension projection whose outputs
    # the host grain determines is pinned by that join and needs none,
    # unless the atom holds on a group the host never formed: the join
    # then keeps the rows it rejected, padded like a key with no rows,
    # and FINAL can read the atom's columns on its own rows: a column finer
    # than the host grain has no value there, only one off a group keyed
    # on nothing FINAL holds.
    own_outputs = (members & mandatory_addrs) - branch.covered_members
    if not (branch.all_collapsing and own_outputs):
        return False
    environment = scope.environment
    collapsing_hosts = branch.collapsing_hosts
    accepts_absent = holds_on_absent_group(atom)
    if any(
        build_fd_determines_all(environment, host.grain_components, own_outputs)
        for host in collapsing_hosts
    ):
        return accepts_absent and _final_reads_at_host_grain(
            atom, collapsing_hosts, environment
        )
    return accepts_absent or (
        row_inputs <= branch.final_exposable
        and not all(
            _decided_per_group(row_inputs, host, scope.buckets)
            for host in collapsing_hosts
        )
    )


def _uncovered_exposing_output_contributor(
    chosen_groups: tuple[str, ...], atom: BoolExpr, scope: "_PlacementScope"
) -> bool:
    """Whether some select-phase group producing a mandatory output sits outside
    the chosen hosts' downstream cover AND can expose every atom input, i.e. an
    unfiltered projection of the same row universe re-enters the FINAL merge.

    Hosting an atom at its upstream-most candidate filters that branch, but a
    sibling output projection (a row-grain label beside a coarser-grain window)
    joins FINAL on a coarser key and fans the filtered rows back out to the
    unfiltered universe, so the WHERE is re-applied on the final select. Only
    trip when the uncovered group can expose the inputs (else the FINAL WHERE
    would reference an unsourced concept; an uncovered contributor keyed 1:1 by
    row identity is pinned by the join and needs no re-filter, and its groups
    can't expose derived condition inputs, so it skips here). Condition-phase
    (d1) groups are skipped as contributors: they feed the WHERE side channel,
    never a mandatory output, so they cannot be the unfiltered projection that
    re-fans the universe. (They DO receive row atoms, see
    `_nested_scope_swallows_atom`, just not as outputs.)"""
    row_inputs = {c.address for c in atom.row_arguments}
    branch = _filtered_branch(chosen_groups, atom, scope)
    # every output is the filtered branch's own, a group key it regroups the
    # kept rows by included (`tree_form` of `min(sum(x) by city, species)`):
    # FINAL reads nothing an unfiltered row stream adds. Keys split over two
    # branches (`city` off one, `tree_form` off another) are paired by a row
    # stream the atom never filtered (`SelectGrain.split_keys_pair_unkept`).
    # a lookup a host's grain determines (`tree_form` of `species`) adds no rows
    looked_up = branch.mandatory - branch.covered_members - branch.regrouped
    if branch.all_collapsing and (
        not looked_up
        or any(
            build_fd_determines_all(scope.environment, host.grain_components, looked_up)
            for host in branch.collapsing_hosts
        )
    ):
        return _collapsed_hosts_reapply(atom, row_inputs, looked_up, branch, scope)
    return any(
        _uncovered_contributor_reapplies(gid, b, atom, row_inputs, branch, scope)
        for gid, b in scope.buckets.items()
    )


def _keys_shown(keys: set[str], shown: set[str], environment: BuildEnvironment) -> bool:
    """Every key shown, itself or by a mate it is joined to."""
    groups = environment.scoped_join_relations()
    return all(k in shown or any(k in g and g & shown for g in groups) for k in keys)


def _gate_keys_own_its_rows(atom: BoolExpr, environment: BuildEnvironment) -> bool:
    """FINAL can re-apply `atom` at its aggregates' keys: they determine every
    row column it reads (`tag in (...) or count(x) by species` is no gate by
    `species`)."""
    keys = _aggregate_keys(atom)
    return bool(keys) and build_fd_determines_all(environment, keys, _row_columns(atom))


def _filters_the_keys_decide(keys: set[str], environment: BuildEnvironment) -> set[str]:
    """Filtered values whose content the other keys determine (`(sum(x) by
    fc) ? c` beside `fc`): no key of the rows. A filtered row value
    (`height ? c`) keys them as its content does."""
    plain = {k for k in keys if environment.concepts[k].derivation != Derivation.FILTER}
    return {
        k
        for k in keys - plain
        if isinstance(lineage := environment.concepts[k].lineage, BuildFilterItem)
        and isinstance(content := lineage.content, BuildConcept)
        and content.grain is not None
        and build_fd_determines_all(
            environment, plain, set(pairing_keys(content.grain.components))
        )
    }


def _unfiltered_filter_streams(
    covered: set[str],
    chosen: tuple[str, ...],
    atom: BoolExpr,
    scope: "_PlacementScope",
) -> set[str]:
    """Filter groups shown beside a host that read their rows beside it (a
    set's filter shows none): the host filters their condition's rows
    (`count(tree_id) by city` of `height ? ...`), but the rows they show
    never passed the atom
    (`Filters.gate_on_a_condition_filters_no_row`). FINAL re-applies the atom
    on their rows, so their grain must determine its aggregates' keys."""
    if IN_SET_PLAN.get():
        return set()
    memo: dict[str, bool] = {}
    shown = {c.address for c in scope.mandatory_list}
    # FINAL re-applies the atom on the filter's rows: they hold its keys
    keys = _aggregate_keys(atom)
    return {
        gid
        for gid in covered
        if gid not in chosen
        and (b := scope.buckets.get(gid)) is not None
        and b.derivation == Derivation.FILTER
        and b.depth_label not in NESTED_DEPTHS
        and shown & set(b.primary_members)
        and _reads_host_beside_rows(gid, chosen, shown, scope)
        and (
            build_fd_determines_all(scope.environment, b.grain_components, keys)
            or _read_by_final_alone(gid, scope, covered)
        )
        and not _rows_filtered_by(gid, chosen, scope, memo)
        and not _content_hosted(b, chosen, keys | _row_columns(atom), scope)
    }


def _pairs_on_host_grain(
    gid: str, chosen: tuple[str, ...], scope: "_PlacementScope"
) -> bool:
    """`gid` reads a host's rows: a row stream's directly, or a keyed
    group's INNER on its whole grain, every aggregate its condition reads
    being the group's own. Either way its rows passed the atom."""
    buckets = scope.buckets
    reads = {
        c.address
        for m in buckets[gid].primary_members
        if isinstance(lineage := scope.environment.concepts[m].lineage, BuildFilterItem)
        for c in lineage.where.row_arguments
        if c.is_aggregate
    }
    for h in scope.group_graph.predecessors(gid):
        if h not in chosen or h not in buckets:
            continue
        if not _emits_group_by(h, buckets):
            return True
        if (
            reads
            and not _is_global(buckets[h])
            and reads <= set(buckets[h].primary_members)
        ):
            return True
    return False


def _read_by_final_alone(
    gid: str, scope: "_PlacementScope", covered: set[str] | None = None
) -> bool:
    """FINAL reads `gid`'s rows, directly or through a row value derived off
    them (`coalesce(tree_form, 'none')` beside `tree_form ? c`). Any other
    reader in the host's cover (`covered`) reads past the host as FINAL
    does: a window partitioned by the filter (`Filters.set_passes_no_gate`)."""
    graph, buckets = scope.group_graph, scope.buckets
    return all(
        succ == FINAL_NODE_ID
        or (covered is not None and succ in covered)
        or (
            (b := buckets.get(succ)) is not None
            and b.derivation == Derivation.BASIC
            and set(graph.successors(succ)) == {FINAL_NODE_ID}
        )
        for succ in graph.successors(gid)
    )


def _reads_host_beside_rows(
    gid: str, chosen: tuple[str, ...], shown: set[str], scope: "_PlacementScope"
) -> bool:
    """`gid` reads a host directly, or through the filter of a set its
    condition reads (`tree_form ? sum(height) by * != 3` under `species ?
    tree_form in (...)`): neither passes the host's rows on to it."""
    for pred in scope.group_graph.predecessors(gid):
        if pred in chosen:
            return True
        b = scope.buckets.get(pred)
        if (
            b is not None
            and b.derivation == Derivation.FILTER
            and not shown & set(b.primary_members)
            and _reads_host_beside_rows(pred, chosen, shown, scope)
        ):
            return True
    return False


def _content_hosted(
    bucket: GroupBucket,
    chosen: tuple[str, ...],
    gate_keys: set[str],
    scope: "_PlacementScope",
) -> bool:
    """Every filtered value's content is a host's own aggregate or key
    (`(sum(x) by fc) ? ...` or `fc ? ...` over a host by `fc`): the filter's
    rows are that host's groups, which passed the atom
    (`Filters.hosted_key_passed_gate`)."""
    hosted = {
        m
        for h in chosen
        if h in scope.buckets and _emits_group_by(h, scope.buckets)
        for m in (*scope.buckets[h].primary_members, *scope.buckets[h].grain_components)
    }
    lineages = [
        lineage
        for m in bucket.primary_members
        if (c := scope.environment.concepts.get(m)) is not None
        and isinstance(lineage := c.lineage, BuildFilterItem)
    ]
    contents = [lineage.content for lineage in lineages]
    keys = set(bucket.grain_components) - set(bucket.primary_members)
    # a hosted aggregate passed the gate per its own groups: keys finer than
    # its grain split them into rows that never met it, unless its grain keys
    # all the gate reads (24185; 360768, 399191,
    # `Filters.finer_filter_rows_owe_gate`)
    # a row function of the keys is a value of a host whose groups the keys
    # name one to one (`tree_form ? ...` keyed by `species` over a by-species
    # host); keys naming no host's groups name rows that never passed (260615)
    on_host_groups = any(
        h in scope.buckets
        and _names_groups(keys, scope.buckets[h], scope)
        and _groups_reach_final(h, scope)
        for h in chosen
    )
    # rows keyed one to one by a host of an aggregate the condition reads are
    # that host's groups, which passed (424050)
    read = {
        c.address
        for lineage in lineages
        for c in lineage.where.row_arguments
        if c.is_aggregate
    }
    on_read_groups = any(
        h in scope.buckets
        and read & set(scope.buckets[h].primary_members)
        and _names_groups(keys, scope.buckets[h], scope)
        for h in chosen
    )
    return bool(contents) and all(
        isinstance(content, BuildConcept)
        and content.address in hosted
        and (
            (
                content.is_aggregate
                and content.grain is not None
                and (
                    on_read_groups
                    or any(
                        build_fd_determines_all(
                            scope.environment,
                            set(pairing_keys(content.grain.components)),
                            target,
                        )
                        for target in (keys, gate_keys)
                    )
                )
            )
            or (
                not content.is_aggregate
                and on_host_groups
                and build_fd_determines_all(scope.environment, keys, {content.address})
            )
        )
        for content in contents
    )


def _groups_reach_final(gid: str, scope: "_PlacementScope") -> bool:
    """FINAL reads `gid`'s groups as they are: through a group at least as
    fine showing an output, `gid` itself included. A window regrouping them by a coarser key (`sum(count(x))
    over (partition by city)` of the `city, species` counts) pins no row of
    them (`Filters.regrouped_host_pins_no_row`), nor does a set, which feeds
    no rows (`Filters.set_passes_no_gate`)."""
    graph, buckets = scope.group_graph, scope.buckets
    grain = buckets[gid].grain_components
    shown = {c.address for c in scope.mandatory_list}
    stack, seen = [gid], {gid}
    while stack:
        current = stack.pop()
        for succ in graph.successors(current):
            if edge_kind(scope.group_edges, current, succ) == EdgeKind.EXISTENCE:
                continue
            if succ == FINAL_NODE_ID:
                if shown & set(buckets[current].primary_members):
                    return True
                continue
            b = buckets.get(succ)
            if (
                succ not in seen
                and b is not None
                and build_fd_determines_all(
                    scope.environment, b.grain_components, grain
                )
            ):
                seen.add(succ)
                stack.append(succ)
    return False


def _names_groups(keys: set[str], host: GroupBucket, scope: "_PlacementScope") -> bool:
    """`keys` name a keyed host's groups one to one."""
    grain = host.grain_components
    return (
        host.derivation in _EMITS_GROUP_BY
        and not _is_global(host)
        and build_fd_determines_all(scope.environment, keys, grain)
        and build_fd_determines_all(scope.environment, grain, keys)
    )


def _final_reads_at_host_grain(
    atom: BoolExpr, hosts: list[GroupBucket], environment: BuildEnvironment
) -> bool:
    """Every row column `atom` reads is a function of a host's grain, the grain
    FINAL's rows hold. A finer column (`city` beside a `by species` host) has
    no value on a FINAL row: FINAL could only read it off a group keyed on
    nothing it holds."""
    columns = {c.address for c in atom.row_arguments if not c.is_aggregate}
    return any(
        build_fd_determines_all(environment, host.grain_components, columns)
        for host in hosts
    )


def _decided_per_group(
    row_inputs: set[str], host: GroupBucket, buckets: dict[str, GroupBucket]
) -> bool:
    """Whether every row input of an atom is fixed within one of `host`'s
    groups: a column of the host itself, or produced at a grain the host's
    grain covers. A ROOT-produced input (no grain of its own) counts only as
    a host column."""
    host_columns = set(host.grain_components) | set(host.primary_members)
    for addr in row_inputs:
        if addr in host_columns:
            continue
        producers = [
            b
            for b in buckets.values()
            if b is not host
            and addr in b.primary_members
            and b.derivation != Derivation.ROOT
        ]
        if not producers or not all(
            b.grain_components and set(b.grain_components) <= set(host.grain_components)
            for b in producers
        ):
            return False
    return True
