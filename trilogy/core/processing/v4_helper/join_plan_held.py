"""What a contributor holds: its held spans, boundary columns and the columns
it can carry."""

from collections.abc import Collection, Iterable, Iterator

from trilogy.core import graph as nx
from trilogy.core.constants import ALL_ROWS_ADDRESS
from trilogy.core.enums import Derivation, Purpose
from trilogy.core.models.build.concept import BuildConcept, get_concept_row_arguments
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.build.functional_dependency import (
    build_fd_closure,
    strict_fd_closure,
)
from trilogy.core.models.build.functions import BuildFilterItem
from trilogy.core.models.build.rowsets import rowset_of

from .concept_graph_relations import _memberships
from .constants import FINAL_NODE_ID, GROUPING_DERIVATIONS
from .join_plan_identity import _concept_or_origin, _group_parents, lineage_pinned_grain
from .join_plan_model import JoinPlan, Pairing, PairingKind, _FinalSides
from .models import GroupAttrs, InputChannel, pairing_keys


def _paired_grain(group: GroupAttrs) -> frozenset[str]:
    """The grain keys a FINAL contributor pairs on: those it emits, and those
    its rows are stitched on (a value by genus read off rows projected to
    genus holds genus, though it neither reads nor outputs it)."""
    return group.emitted_grain | (group.grain_components & _joined_on(group))


def _boundary_columns(
    group: GroupAttrs, environment: BuildEnvironment
) -> frozenset[str]:
    """Every column of the rowsets a rowset group belongs to: its boundary
    carries them all, projected or not (an axis-only side projects none, and
    is named by its grain). A grain spelled by a join key's mate (`t` keyed by
    `r.tag`) names the mate's rowset, whose columns `t`'s rows do not hold."""
    names = environment.rowsets_of(
        {*group.output_concepts, *group.input_concepts, *group.members}
    ) or environment.rowsets_of(group.grain_components)
    if not names:
        return frozenset()
    return frozenset(
        c.address for c in environment.concepts.values() if rowset_of(c) in names
    )


def _over_own_rows(group: GroupAttrs) -> frozenset[str]:
    """The other row arguments of an atom `group` hosts that reads its own
    outputs (`date = max_date` on the `max(date)` group): it is decided after
    the value exists, against rows that still hold those arguments. An atom
    over inputs alone (`id > 2`, `city = 'B' or ...` on a group by city) filters
    before and leaves nothing behind, as does one over a value the group only
    passes through (a `by city` count its rows carry beside `max(x) by
    species`)."""
    outputs = set(group.primary_members) - set(group.grain_components)
    held: set[str] = set()
    for atom in group.condition_atoms:
        args = {c.address for c in atom.row_arguments}
        if args & outputs:
            held |= args - outputs
    return frozenset(held)


def _from_row_parents(
    group_graph: nx.DiGraph,
    attrs: dict[str, GroupAttrs],
    gid: str,
    environment: BuildEnvironment,
) -> frozenset[str]:
    """What a row stream's ROOT or row-preserving parents output: it passes
    their rows through, columns and all (`item_name as p_name` off the sale
    lines holds the store each line was sold at). Beside a grouped parent the
    row parents are projected to the stream's grain before they pair with it
    (`_satisfy_parent_projection_contract`): `sale_recency` at customer and
    sale date, beside a by-customer aggregate, holds no sale line's item."""
    group = attrs[gid]
    if group.derivation in GROUPING_DERIVATIONS or group.derivation in (
        Derivation.ROOT,
        Derivation.ROWSET,
    ):
        return frozenset()
    parents = _group_parents(group_graph, attrs, gid)
    passed = frozenset().union(
        *(
            attrs[parent].output_concepts
            for parent in parents
            if attrs[parent].derivation
            in (Derivation.ROOT, Derivation.BASIC, Derivation.FILTER)
        )
    )
    if (
        not group.grain_components
        or _read_only_by_final(group_graph, attrs, gid)
        or not any(_projects_rows(group_graph, attrs, parent) for parent in parents)
    ):
        return passed
    return passed & _determined(group.grain_components, environment)


def _projects_rows(
    group_graph: nx.DiGraph, attrs: dict[str, GroupAttrs], gid: str
) -> bool:
    """A parent whose rows stand at its own grain: a grouping or window
    stage, or a filter beside one (`tree_form ? total > 3` at `species`
    pairs its rows with the total there), so a consumer of it is projected
    to its grain too (`Filters.row_stream_beside_projected_parent`). A set
    it only tests membership in pairs no row with it
    (`Filters.membership_set_projects_no_rows`)."""
    group = attrs[gid]
    if group.derivation in (*GROUPING_DERIVATIONS, Derivation.WINDOW):
        return True
    return (
        group.derivation == Derivation.FILTER
        and bool(group.grain_components)
        and not _read_only_by_final(group_graph, attrs, gid)
        and any(
            _projects_rows(group_graph, attrs, c.parent_group_id)
            for c in group.input_contracts
            if c.channel == InputChannel.ROW_STREAM and c.parent_group_id in attrs
        )
    )


def _read_only_by_final(
    group_graph: nx.DiGraph, attrs: dict[str, GroupAttrs], gid: str
) -> bool:
    """A filter only FINAL reads passes its row parents' rows through whole:
    its claimed grain is the select's, not a projection of them."""
    return attrs[gid].derivation == Derivation.FILTER and set(
        group_graph.successors(gid)
    ) == {FINAL_NODE_ID}


def _held(
    group_graph: nx.DiGraph,
    attrs: dict[str, GroupAttrs],
    gid: str,
    carry_demands: dict[str, frozenset[str]],
    environment: BuildEnvironment,
    identity: frozenset[str] = frozenset(),
    sibling_keys: frozenset[str] = frozenset(),
) -> frozenset[str]:
    return (
        _from_row_parents(group_graph, attrs, gid, environment)
        | carries(
            attrs[gid],
            identity,
            sibling_keys,
            environment,
            _domain_spans(group_graph, attrs, gid),
        )
        | carry_demands.get(gid, frozenset())
    )


def _widenable(
    group_graph: nx.DiGraph,
    attrs: dict[str, GroupAttrs],
    gid: str,
    environment: BuildEnvironment,
) -> frozenset[str]:
    """What a consumer's preserve key can be carried on `gid` as: a grouped
    side holds only its outputs; a row side what its rows determine. A
    dimension peel is never widened to its sibling dimension's key."""
    held = _held(group_graph, attrs, gid, {}, environment)
    if attrs[gid].derivation in (*GROUPING_DERIVATIONS, Derivation.ROWSET):
        return held
    return _determined(held, environment)


def carryable(
    group_graph: nx.DiGraph,
    attrs: dict[str, GroupAttrs],
    gid: str,
    keys: frozenset[str],
    environment: BuildEnvironment,
) -> frozenset[str]:
    """Of `keys`, what `gid` can be asked to carry: what it can be widened to
    (`_widenable`) and what it computes off those columns (`subset join
    b.oid + 1 = a.oid` on the side holding `b.oid`). Each side is asked only
    this, so the merge plan and `renders` read the ask as stated."""
    widenable = _widenable(group_graph, attrs, gid, environment)
    return keys & (widenable | _renderable(widenable, keys, environment))


def _domain_spans(
    group_graph: nx.DiGraph, attrs: dict[str, GroupAttrs], gid: str
) -> frozenset[str] | None:
    """The spans a row stream reading only region domains holds (`s.sk` off
    the item domain holds the item, never the sale it is grained at); None
    when it reads anything else."""
    parents = _group_parents(group_graph, attrs, gid)
    if not parents or not all(attrs[p].extent_spans for p in parents):
        return None
    return frozenset().union(*(attrs[p].extent_spans for p in parents))


def _joined_on(group: GroupAttrs) -> frozenset[str]:
    """The keys a row stream's inputs are stitched on, its input grain: its
    rows hold them (`sale_recency` over a by-customer aggregate and a sale's
    date holds `customer.sk` and `sale_date.sk`)."""
    rows = any(c.channel == InputChannel.ROW_STREAM for c in group.input_contracts)
    return group.input_grain if rows else frozenset()


def carries(
    group: GroupAttrs,
    identity: frozenset[str],
    sibling_keys: frozenset[str],
    environment: BuildEnvironment,
    domain_spans: frozenset[str] | None = None,
) -> frozenset[str]:
    """`_held_columns`, less the all-rows marker: any row can emit it, and no
    side is paired on it (`pairing_keys`)."""
    return pairing_keys(
        _held_columns(group, identity, sibling_keys, environment, domain_spans)
    )


def _held_columns(
    group: GroupAttrs,
    identity: frozenset[str],
    sibling_keys: frozenset[str],
    environment: BuildEnvironment,
    domain_spans: frozenset[str] | None = None,
) -> frozenset[str]:
    """The columns a contributor's rows hold or can be widened to: a grouping
    group's outputs; a rowset's boundary; a row stream's inputs and members,
    its grain when it reads source rows (a scan holds its row keys; a BASIC
    over aggregates is computed off their rows and does not), and any merge
    key a sibling is identified by, or authored relation member, that its own
    identity determines (a filter at `item.sk` is widened to `item.manufact`
    to pair with an aggregate by it). Any group also holds
    what an atom over its own outputs is decided against."""
    if group.derivation in GROUPING_DERIVATIONS:
        return frozenset(group.output_concepts) | _over_own_rows(group)
    if group.derivation == Derivation.ROWSET:
        return frozenset(group.output_concepts) | _boundary_columns(group, environment)
    held = (
        frozenset(group.output_concepts)
        | group.row_columns
        | set(group.members)
        | _over_own_rows(group)
    )
    extra = _joined_on(group)
    if not lineage_pinned_grain(group.output_concepts or group.members, environment):
        extra |= group.grain_components
    if domain_spans is not None:
        extra &= domain_spans
    # a ROOT carries exactly its carry demand beyond what it holds
    if identity and group.derivation != Derivation.ROOT:
        closure = strict_fd_closure(environment, identity)
        extra |= sibling_keys & closure
    # Off a rowset boundary the rows hold the boundary's columns under its
    # handles, and nothing else: a base key there (the `id` a body selects)
    # welds two rowsets of one table on that key.
    if any(_is_handle(address, environment) for address in group.input_concepts):
        return (
            held
            | _boundary_columns(group, environment)
            | frozenset(a for a in extra if _is_handle(a, environment))
        )
    return (held | extra) - _peel_atom_columns(group)


def _peel_atom_columns(group: GroupAttrs) -> frozenset[str]:
    """A dimension peel groups to its keys, so a column only its WHERE atom
    reads is filtered on below the grouping and is no column of its rows."""
    if group.derivation != Derivation.ROOT or not group.dim_keys:
        return frozenset()
    return frozenset(
        c.address
        for atom in group.condition_atoms
        for c in get_concept_row_arguments(atom)
    ) - frozenset(group.output_concepts)


def _is_handle(address: str, environment: BuildEnvironment) -> bool:
    concept = environment.concepts.get(address)
    return concept is not None and concept.derivation == Derivation.ROWSET


def _renderable(
    carried: frozenset[str],
    candidates: Iterable[str],
    environment: BuildEnvironment,
    derivations: frozenset[Derivation] | None = None,
) -> frozenset[str]:
    """Of `candidates`, what a side renders off the columns it carries: an
    expression relation member (`subset join b.oid + 1 = a.oid`) or a row
    derivation a sibling is keyed by (`case sort_k ... end -> label`) is no
    group's column of this side, and is computed where its arguments are."""
    out: set[str] = set()
    for address in set(candidates) - carried:
        concept = _concept_or_origin(address, environment)
        # a rowset handle is a column of its own boundary: computed off
        # another relation it is a different value under the same name
        if (
            concept is not None
            and concept.lineage is not None
            and concept.derivation != Derivation.ROWSET
            and concept.lineage.concept_arguments
            and (derivations is None or concept.derivation in derivations)
            and {a.address for a in concept.lineage.concept_arguments} <= carried
        ):
            out.add(address)
    return frozenset(out)


def _determined(keys: Iterable[str], environment: BuildEnvironment) -> frozenset[str]:
    """What `keys` determine, a `unique` property determining its key too
    (`unique property sk.id`: equal ids are one customer)."""
    closure = frozenset(keys)
    while True:
        seed = closure | {
            key
            for address in closure
            if (c := environment.concepts.get(address)) is not None
            and c.purpose == Purpose.UNIQUE_PROPERTY
            for key in c.keys or ()
        }
        grown = strict_fd_closure(environment, seed)
        if grown == closure:
            return closure
        closure = grown


def _filters_read_off(
    named: frozenset[str], keys: Collection[str], environment: BuildEnvironment
) -> frozenset[str]:
    """The filters of `named` the `keys` determine: a filter is a value of
    what it reads, each at its grain, or as a value where a membership tests
    it (`tag` of `tag in <set>`), a total's all-rows marker aside
    (`Filters.filter_value_keyed_by_reads`, `Filters.membership_reads_its_value`)."""
    closure = build_fd_closure(environment, keys) | {ALL_ROWS_ADDRESS}
    return frozenset(
        a
        for a in named
        if (c := environment.concepts.get(a)) is not None
        and isinstance(lineage := c.lineage, BuildFilterItem)
        and all(
            arg.address != a
            and (
                arg.address in closure
                and arg.address in _tested(lineage)
                or _grain(arg) <= closure
            )
            for arg in [
                *lineage.content_concept_arguments,
                *lineage.where.row_arguments,
            ]
        )
    )


def _tested(lineage: BuildFilterItem) -> frozenset[str]:
    """The row values a filter's memberships test."""
    return frozenset(
        c.address
        for m in _memberships(lineage.where.conditional)
        for c in m.row_arguments
        if not c.is_aggregate
    )


def _grain(concept: BuildConcept) -> frozenset[str]:
    return frozenset(concept.grain.components) if concept.grain else frozenset()


def _held_by(
    sides: _FinalSides,
    carry_demands: dict[str, frozenset[str]],
    gid: str,
    *args: frozenset[str],
) -> frozenset[str]:
    """What `gid` holds; a built filter only what its node's columns determine."""
    held = _held(
        sides.group_graph, sides.attrs, gid, carry_demands, sides.environment, *args
    )
    if gid not in sides.built:
        return held
    return held & strict_fd_closure(sides.environment, sides.built[gid])


def _blend_gaps(
    plan: JoinPlan,
    attrs: dict[str, GroupAttrs],
    environment: BuildEnvironment,
    reader_grain: frozenset[str] = frozenset(),
) -> Iterator[tuple[Pairing, bool]]:
    """Each underkeyed blend, and whether another side, elected for it or
    already there for its own columns, bridges both its sides on their
    identities."""
    for p in plan.pairings:
        if p.kind != PairingKind.BLEND or not {p.left, p.right} <= plan.suppliers:
            continue
        # a dimension peel's rows are identified by its keys, as a group's
        # are by its grain (a stored `sum(height) by city, species`)
        if not all(
            attrs[g].derivation in GROUPING_DERIVATIONS
            or attrs[g].dim_keys
            or g in plan.over_groups
            or attrs[g].derivation == Derivation.FILTER
            for g in (p.left, p.right)
        ):
            continue
        left, right = plan.identity[p.left], plan.identity[p.right]
        if not any(
            not b <= p.keys and b <= _determined(a, environment)
            for a, b in ((left, right), (right, left))
        ) and not (
            _pinned_finer(plan, p, environment)
            or _reader_pinned(plan, p, reader_grain, environment)
        ):
            continue
        yield p, any(
            _bridges_on_identity(plan, extra, p.left, environment)
            and _bridges_on_identity(plan, extra, p.right, environment)
            for extra in {*plan.extras, *plan.suppliers} - {p.left, p.right}
        )


def _pinned_finer(plan: JoinPlan, p: Pairing, environment: BuildEnvironment) -> bool:
    """Another supplier's rows determine both sides of blend `p` (`tree_id`
    beside a value by species and one by city, tree_form): each merged row has
    one partner on each side, and the shared keys alone pair it with every
    side row that shares them."""
    both = plan.identity[p.left] | plan.identity[p.right]
    return not both <= p.keys and any(
        gid not in (p.left, p.right)
        and plan.identity[gid]
        and both <= _determined(plan.identity[gid], environment)
        for gid in plan.suppliers
    )


def _reader_pinned(
    plan: JoinPlan,
    p: Pairing,
    reader_grain: frozenset[str],
    environment: BuildEnvironment,
) -> bool:
    """The reader's own grain determines both sides of blend `p` (a value at
    city, species over one by species and one by city, tree_form): each of
    its rows has one partner on each side, and the shared keys pair every
    species of a form with every city of it
    (`SelectGrain.blend_under_a_finer_reader_invents_pairs`)."""
    both = plan.identity[p.left] | plan.identity[p.right]
    return (
        bool(reader_grain)
        and not both <= p.keys
        and both <= _determined(reader_grain, environment)
    )


def _bridges_on_identity(
    plan: JoinPlan, bridge: str, side: str, environment: BuildEnvironment
) -> bool:
    """`bridge` pairs with `side` on keys that determine its identity (a value
    the side is also grained by, `v1` beside `tree_id`, is one of them)."""
    named = frozenset(pairing_keys(plan.identity[side]))
    return any(
        {q.left, q.right} == {bridge, side}
        and q.kind != PairingKind.BLEND
        and named - _filters_read_off(named, q.keys | q.implied, environment)
        <= _determined(q.keys | q.implied, environment)
        for q in plan.pairings
    )
