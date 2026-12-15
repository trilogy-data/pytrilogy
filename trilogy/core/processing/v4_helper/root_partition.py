"""Stage 2, root partition: which root columns are sourced together, and for
which reader.

`_assign_groups` leaves a scope's keyed roots in one bucket, the row stream.
`partition_root_demand` splits that demand by reader, one decision at a time.
Each decision reads the ones before it and none undoes another:

    existence   a root that only defines a semijoin set is read through the
                side channel, off the condition stage's scan
    region      a live extension region the statement asks rows of gets a
                domain, holding every member the region carries
    padded      a row stream whose keys all pair with one rowset the WHERE
                rejects padding of is not built; its entities source alone
    entity      attributes FD on a grouping key source from a scan keyed by
                it, unless a domain holds them whole
    condition   a condition stage that reads a population gets a private scan
                of its roots, beside the row stream that keeps them

Every bucket made here carries the `RootReason` that made it. The regraft's
BASIC_INPUT root is the one reason decided later, on the group graph
(`group_graph_reads._synthetic_dimension_regraft_parent`): it reads the demand
pass's inputs.
"""

from collections import defaultdict
from collections.abc import Iterable, Sequence
from dataclasses import dataclass

from trilogy.core import graph as nx
from trilogy.core.constants import ALL_ROWS_ADDRESS
from trilogy.core.enums import Derivation, Granularity, Purpose
from trilogy.core.models.build import (
    BoolExpr,
    BuildConcept,
    BuildDatasource,
    BuildFilterItem,
    BuildSubselectComparison,
    BuildWhereClause,
)
from trilogy.core.models.build_environment import BuildEnvironment
from trilogy.core.models.keyspace import Keyspace
from trilogy.core.processing import plan_trace
from trilogy.core.processing.condition_utility import decompose_condition
from trilogy.core.processing.functional_dependency import (
    build_fd_determines,
    build_fd_determines_all,
    strict_fd_determines,
)
from trilogy.core.processing.utility import walk_lineage

from .constants import (
    GROUPING_DERIVATIONS,
    ROW_SHAPE_BARRIER_DERIVATIONS,
    DepthLabel,
    EdgeKind,
)
from .edges import EdgeMap, edge_kind, feeds_existence
from .group_rule_base import overlap_components
from .keyspace import null_rejected
from .models import ConceptAttrs, GroupBucket, RootReason
from .region_domains import (
    RegionDomain,
    carry_region_spans,
    decide_region_domains,
)


def _needs_pristine_scan(
    concept_graph: nx.DiGraph,
    concept_edges: EdgeMap,
    concept_attrs: dict[str, ConceptAttrs],
    n: str,
) -> bool:
    """The calc reads a row POPULATION, so its scan must not see the
    SELECT-side WHERE atoms."""
    derivation = concept_attrs[n].derivation
    if derivation in ROW_SHAPE_BARRIER_DERIVATIONS and derivation != Derivation.UNNEST:
        return True
    # An existence source (a semijoin RHS, `x in <set>`) is a separate
    # discovery: its defining lineage must source from a private root, not
    # the SELECT's common root. Otherwise the fact columns that exist only
    # to define the set sit in the shared root and drag the SELECT's
    # dimension projection onto the fact instead of its own dim tables.
    return feeds_existence(concept_graph, concept_edges, n)


def _constrains_scanned_output(
    concept_graph: nx.DiGraph,
    concept_edges: EdgeMap,
    concept_attrs: dict[str, ConceptAttrs],
    n: str,
) -> bool:
    """The calc filters a d0 output the SELECT scans directly: the
    cycle-avoidance reason for a split (see `_d1_calc_subgraph`)."""
    return any(
        edge_kind(concept_edges, n, succ) == EdgeKind.CONSTRAINT
        and concept_attrs[succ].derivation not in GROUPING_DERIVATIONS
        for succ in concept_graph.successors(n)
    )


def _lineage_roots(
    concept_graph: nx.DiGraph,
    concept_edges: EdgeMap,
    concept_attrs: dict[str, ConceptAttrs],
    seeds: list[str],
) -> set[str]:
    """Blank-phase ROOT ancestors of `seeds`, walking lineage edges."""
    roots: set[str] = set()
    visited: set[str] = set()
    stack = list(seeds)
    while stack:
        cur = stack.pop()
        for pred, _ in concept_graph.in_edges(cur):
            if edge_kind(concept_edges, pred, cur) != EdgeKind.LINEAGE:
                continue
            if pred in visited:
                continue
            visited.add(pred)
            pa = concept_attrs[pred]
            if pa.derivation == Derivation.ROOT and pa.depth_label != DepthLabel.D1:
                roots.add(pred)
            else:
                stack.append(pred)
    return roots


def _d1_calc_subgraph(
    concept_graph: nx.DiGraph,
    concept_edges: EdgeMap,
    concept_attrs: dict[str, ConceptAttrs],
    datasources: Sequence[BuildDatasource],
) -> tuple[dict[int | None, list[set[str]]], set[str]]:
    """Identify (d1_calc_roots by `then where` stage, d1_subgraph_nodes).

    Every condition-phase node (label suffix ``@condition``) is d1. A
    blank-phase root feeds a private root_d1 scan when it feeds a d1 node that
    is either a row-shape barrier or semijoin-set definition (``where x >
    avg(price)``: it must see rows free of sibling WHERE atoms), or a
    condition on a non-grouping d0 output co-sourced in the same root bucket
    (folding it in would 2-cycle). A scalar BASIC condition needs neither.

    The second reason yields when the private scan could not join back to the
    rows it filters (`_split_strands_condition_scan`). Roots are keyed by
    stage qualifier (None for the plain condition phase): a later stage's scan
    carries the earlier stages' bounds, so it is never shared across stages."""
    d1_subgraph: set[str] = {
        n for n in concept_graph.nodes if concept_attrs[n].depth_label == DepthLabel.D1
    }
    if not d1_subgraph:
        return {}, set()

    # Walk lineage upward from each d1 node that needs an independent scan; the
    # blank-phase ROOT ancestors are the roots whose condition scan must stay
    # separate from the SELECT-side scan. One walk per stage qualifier: a root
    # feeding two stages' computations belongs to both feeders (the scan is
    # duplicated per population, which is the point of the split).
    pristine = [
        n
        for n in d1_subgraph
        if _needs_pristine_scan(concept_graph, concept_edges, concept_attrs, n)
    ]
    cycle_only = [
        n
        for n in d1_subgraph
        if n not in pristine
        and _constrains_scanned_output(concept_graph, concept_edges, concept_attrs, n)
    ]
    stage_of = {n: concept_attrs[n].condition_stage for n in d1_subgraph}
    roots_by_stage: dict[int | None, list[set[str]]] = {}
    for stage in {stage_of[n] for n in (*pristine, *cycle_only)}:
        # Each semijoin set is its own discovery; other pristine calcs share
        # one scan, which is what relates (or fails to relate) their facts.
        set_roots: list[set[str]] = []
        rest: list[set[str]] = []
        for n in pristine:
            if stage_of[n] != stage:
                continue
            roots = _lineage_roots(concept_graph, concept_edges, concept_attrs, [n])
            if feeds_existence(concept_graph, concept_edges, n):
                set_roots.append(roots)
            else:
                rest.append(roots)
        hard_sets = [
            *set_roots,
            set().union(*(r for r in rest if not any(r <= s for s in set_roots))),
        ]
        hard: set[str] = set().union(*hard_sets)
        soft = (
            _lineage_roots(
                concept_graph,
                concept_edges,
                concept_attrs,
                [n for n in cycle_only if stage_of[n] == stage],
            )
            - hard
        )
        if soft and _split_strands_condition_scan(
            concept_graph,
            concept_edges,
            concept_attrs,
            soft,
            d1_subgraph,
            datasources,
        ):
            soft = set()
        roots_by_stage[stage] = _disjoint_scans(hard_sets, soft)
    return roots_by_stage, d1_subgraph


def _disjoint_scans(hard_sets: list[set[str]], soft: set[str]) -> list[set[str]]:
    """One scan per group of pristine root sets sharing a root: sets defined
    on two facts must not be bridged into one scan, which joins rows neither
    population owns. A cycle-avoidance root
    rides the scans it shares a root with, or every scan when it shares none
    (alone it has no key back to the rows it filters)."""
    sets = [s for s in hard_sets if s]
    if soft:
        sets.append(soft)
        if all(soft.isdisjoint(s) for s in sets[:-1]):
            sets = [set().union(*sets)]
    scans = [
        set().union(*(sets[i] for i in component))
        for component in overlap_components(sets)
    ]
    return sorted(scans, key=lambda scan: sorted(scan))


def _root_join_axis(attrs: ConceptAttrs) -> set[str]:
    """Addresses a standalone scan of this root could join a sibling scan on:
    its own key identity, the keys/grain it hangs off, and any merged pseudonym
    it answers for."""
    axis = set(attrs.grain_components) | set(attrs.keys) | set(attrs.pseudonyms)
    if attrs.purpose == Purpose.KEY:
        axis.add(attrs.address)
    return axis


def _axis_and_addresses(roots: Iterable[ConceptAttrs]) -> tuple[set[str], set[str]]:
    """The join axis of a set of roots, and every address they answer for."""
    axis: set[str] = set()
    addresses: set[str] = set()
    for attrs in roots:
        axis |= _root_join_axis(attrs)
        addresses |= {attrs.address, *attrs.pseudonyms}
    return axis, addresses


def _condition_exclusive_root(
    concept_graph: nx.DiGraph,
    concept_edges: EdgeMap,
    d1_subgraph: set[str],
    root: str,
) -> bool:
    """Whether every concept this root computes lives in the condition phase.

    Such a root is on the SELECT's row stream only by co-sourcing: nothing the
    SELECT projects reads it. A root that also feeds a blank-phase concept is
    the same physical scan the SELECT already has, so its keys ARE available on
    both sides of the merge. Lineage edges only: the condition node's
    CONSTRAINT edge points back at the blank-phase concept it filters, which is
    the relationship being asked about, not evidence against it."""
    stack = [root]
    seen = {root}
    reached = False
    while stack:
        current = stack.pop()
        for succ in concept_graph.successors(current):
            if edge_kind(concept_edges, current, succ) != EdgeKind.LINEAGE:
                continue
            if succ in seen:
                continue
            seen.add(succ)
            reached = True
            if succ not in d1_subgraph:
                return False
            stack.append(succ)
    return reached


def _bound_column_components(
    datasources: Sequence[BuildDatasource],
) -> list[set[str]]:
    """Address components of the PHYSICAL join graph: two datasources land in
    one component when some address (or pseudonym) is a bound column of both.

    Only bound columns count. A concept a datasource could produce by deriving
    it (`unnest(native_ecoregions)`) is exactly what does NOT link two scans on
    its own: realizing that link is bridge planning, and bridge planning only
    happens inside one ROOT request."""
    ds_addresses = [
        {a for c in datasource.output_concepts for a in (c.address, *c.pseudonyms)}
        for datasource in datasources
    ]
    return [
        set().union(*(ds_addresses[i] for i in component))
        for component in overlap_components(ds_addresses)
    ]


def _split_strands_condition_scan(
    concept_graph: nx.DiGraph,
    concept_edges: EdgeMap,
    concept_attrs: dict[str, ConceptAttrs],
    split_roots: set[str],
    d1_subgraph: set[str],
    datasources: Sequence[BuildDatasource],
) -> bool:
    """Whether scanning `split_roots` privately would leave that scan no join
    key back to the rows it filters, so co-sourcing in one ROOT request (where
    the bridge planner finds the connector) is the only keyed plan.

    The SELECT side is every blank-phase root the SELECT reads; a
    condition-exclusive root is not one. Both sides must have a join axis (a
    grainless condition root cross-joins by construction and keeps its
    split), the axes must be disjoint, and no chain of bound datasource
    columns may relate the two sides: two star-schema dimensions share no key
    either, but still meet over the fact table."""
    condition_axis, condition_addresses = _axis_and_addresses(
        concept_attrs[node] for node in split_roots
    )
    select_axis, select_addresses = _axis_and_addresses(
        attrs
        for node in concept_graph.nodes
        if (attrs := concept_attrs[node]).derivation == Derivation.ROOT
        and attrs.depth_label != DepthLabel.D1
        and not _condition_exclusive_root(
            concept_graph, concept_edges, d1_subgraph, node
        )
    )
    if not condition_axis or not select_axis:
        return False
    if not condition_axis.isdisjoint(select_axis):
        return False
    return not any(
        component & condition_addresses and component & select_addresses
        for component in _bound_column_components(datasources)
    )


def _single_rows_apart(
    root_sets: list[set[str]], concept_attrs: dict[str, ConceptAttrs]
) -> list[set[str]]:
    """A one-row root (a stored `max(h) by *`) is its own condition scan, as in
    `partition_roots`: scanned beside keyed roots, a summary re-aggregates it
    at their keys (`max(h) by species`), and a set compares that as the
    total."""
    out: list[set[str]] = []
    for roots in root_sets:
        single = {
            n
            for n in roots
            if concept_attrs[n].granularity == Granularity.SINGLE_ROW
            and not concept_attrs[n].scan_filtered
        }
        out += [roots - single, single] if single and single != roots else [roots]
    return out


def _condition_scans(
    concept_attrs: dict[str, ConceptAttrs],
    d1_calc_roots_by_stage: dict[int | None, list[set[str]]],
) -> dict[int | None, list[GroupBucket]]:
    """ROOT buckets per stage qualifier, one per disjoint scan of that stage's
    d1-feeding roots, beside the row stream that keeps them. Only
    stage-qualified and later scans carry a discriminator. Plain-first then by
    stage, so bucket order does not depend on set iteration order."""
    scans: dict[int | None, list[GroupBucket]] = {}
    for stage, root_sets in sorted(
        d1_calc_roots_by_stage.items(), key=lambda kv: (-1 if kv[0] is None else kv[0])
    ):
        for index, d1_calc_roots in enumerate(root_sets):
            bucket = GroupBucket(
                depth_label=DepthLabel.ROOT_D1,
                derivation=Derivation.ROOT,
                grain_components=frozenset(),
                reason=RootReason.CONDITION,
            )
            parts = ([f"stage:s{stage}"] if stage is not None else []) + (
                [f"scan:{index}"] if index else []
            )
            bucket.discriminator = ":".join(parts)
            for node in sorted(d1_calc_roots):
                data = concept_attrs[node]
                bucket.add_member(data.address, node, data.depth_label)
            scans.setdefault(stage, []).append(bucket)
    return scans


def _prune_existence_exclusive_roots(
    concept_graph: nx.DiGraph,
    concept_edges: EdgeMap,
    concept_attrs: dict[str, ConceptAttrs],
    buckets: dict[str, GroupBucket],
    d1_calc_roots: set[str],
    d1_subgraph: set[str],
    protected_addresses: frozenset[str],
) -> None:
    """Drop from the shared ROOT bucket the roots that exist ONLY to define a
    semijoin-RHS set, once they have been duplicated into the private root_d1
    bucket.

    A semijoin set (``buyers <- pcid ? channel='STORE' and date.year=2002``)
    is sourced as a separate discovery. Its defining fact columns feed nothing
    but that set; left in the common root they force it to source from the
    fact, dragging the dimension projection onto the fact too. Removing them
    lets the shared root source the dimension standalone, while the semijoin's
    join key (which also feeds the outer aggregate) stays, sourced from both
    sides and joined by the ``IN``.

    A root is existence-exclusive when every concept it feeds is a condition
    node and the condition subgraph it feeds reaches an existence source
    (transitively: a root feeding the set's filter through an intermediate
    BASIC is just as set-exclusive as one feeding it directly). A root that is
    itself a mandatory output or an outer-WHERE row argument is NEVER
    existence-exclusive: the SELECT (or a main-side condition atom) needs it
    from the shared root regardless of what else it feeds."""
    if not d1_calc_roots:
        return
    exclusive_addrs: set[str] = set()
    for root in d1_calc_roots:
        if concept_attrs[root].address in protected_addresses:
            continue
        successors = list(concept_graph.successors(root))
        if not successors or not all(s in d1_subgraph for s in successors):
            continue
        if _feeds_only_sets(concept_graph, concept_edges, d1_subgraph, successors):
            exclusive_addrs.add(concept_attrs[root].address)
    if not exclusive_addrs:
        return
    for bucket in buckets.values():
        if (
            bucket.derivation != Derivation.ROOT
            or bucket.depth_label != DepthLabel.ROOT
        ):
            continue
        bucket.drop_members(
            {
                i
                for i, address in enumerate(bucket.primary_members)
                if address in exclusive_addrs
            }
        )


def _feeds_only_sets(
    concept_graph: nx.DiGraph,
    concept_edges: EdgeMap,
    d1_subgraph: set[str],
    seeds: list[str],
) -> bool:
    """Every condition node downstream of the seeds ends in a semijoin set:
    none escapes the condition subgraph but through the set (`city` keying
    both a set's `count(tree_id) by city > 1` and the outer gate's `count by
    city > 2` must stay on the shared root, the gate's join key)."""
    stack = list(seeds)
    seen: set[str] = set()
    reached = False
    while stack:
        cur = stack.pop()
        if cur in seen:
            continue
        seen.add(cur)
        for succ in concept_graph.successors(cur):
            if edge_kind(concept_edges, cur, succ) == EdgeKind.EXISTENCE:
                reached = True
            elif succ not in d1_subgraph:
                return False
            else:
                stack.append(succ)
    return reached


def _select_sets(
    concept_graph: nx.DiGraph,
    concept_edges: EdgeMap,
    concept_attrs: dict[str, ConceptAttrs],
) -> bool:
    """A set written in the select (`tag ? tag in (tag ? c)`), which reads the
    rows the WHERE kept."""
    return any(
        concept_attrs[n].label == ""
        and any(
            edge_kind(concept_edges, n, succ) == EdgeKind.EXISTENCE
            for succ in concept_graph.successors(n)
        )
        for n in concept_graph.nodes
    )


def _finest_determining_key(
    determiners: list[str], environment: BuildEnvironment
) -> str | None:
    """Among candidate keys that all determine some member, the one determined
    by every other (the finest / most-downstream key). A dim FD by
    ``customer.id`` is also transitively FD by the fact grain that determines
    ``customer.id``; the finest key is ``customer.id``. Returns None when no
    single key is finest (the member is FD by two or more incomparable
    entities and must stay on the fact bucket, riding the aggregate keys)."""
    finest = [
        k
        for k in determiners
        if all(
            other == k or strict_fd_determines(environment, {other}, k)
            for other in determiners
        )
    ]
    return finest[0] if len(finest) == 1 else None


def _composite_determining_grain(
    grains: list[frozenset[str]], address: str, environment: BuildEnvironment
) -> frozenset[str] | None:
    """The multi-key grouping grain that functionally determines `address`,
    when no single entity key does.

    A member can be FD by a COMPOSITE key rather than one entity (a partsupp
    measure determined by ``{part.id, supplier.id}`` and by neither alone).
    Such a member is still a dimension: it can source from its own table keyed
    by that grain and join the aggregate on both columns, instead of riding
    the fact row stream and deduping back to grain in a sibling GROUP bucket.
    Ties break to the coarsest-first deterministic pick."""
    determining = [
        grain
        for grain in grains
        if address not in grain
        and strict_fd_determines(environment, set(grain), address)
    ]
    if not determining:
        return None
    best: frozenset[str] = min(determining, key=lambda g: (len(g), sorted(g)))
    chosen = set(best)
    # Key the scan by the part of the grain the member depends on: a lookup
    # keyed by an unrelated grouping key reads the fact again to pair them.
    for key in sorted(chosen):
        rest = chosen - {key}
        if len(rest) > 1 and strict_fd_determines(environment, rest, address):
            chosen = rest
    return frozenset(chosen)


def _filter_args(
    conditions: list[BuildWhereClause],
) -> tuple[frozenset[str], frozenset[str]]:
    """Row-arg addresses of the pre-aggregate WHERE atoms (no aggregate term)
    and of the clauses holding an aggregate term.

    A pre-aggregate filter narrows the rows feeding an aggregate, so its args
    stay on the fact scan, expanded through their lineage closure so the host
    can render a derived arg (``label <- concat(name, '-', variant)`` needs its
    ROOT inputs wherever the filter is evaluated); peeled to a dim join it would apply after the
    aggregate (wrong sums). A post-aggregate (HAVING-style) arg filters the
    OUTPUT, so peeling it to a dim scan semijoined on the entity key is
    faithful; a filter-only one peels only beside an output of its cluster.
    An arg can be both: its atom's peel is then judged per atom."""
    pre: set[str] = set()
    for atom in _atoms(conditions):
        for arg in atom.row_arguments:
            if arg.derivation != Derivation.AGGREGATE:
                pre |= {concept.address for concept in walk_lineage([arg])}
    post = {
        arg.address
        for clause in conditions
        if any(a.derivation == Derivation.AGGREGATE for a in clause.concept_arguments)
        for arg in clause.row_arguments
    }
    return frozenset(pre), frozenset(post)


def _atoms(
    conditions: list[BuildWhereClause],
) -> list[BuildSubselectComparison | BoolExpr]:
    return [
        atom
        for clause in conditions
        for atom in decompose_condition(clause.conditional)
    ]


def _pre_aggregate_atom_mates(
    conditions: list[BuildWhereClause],
) -> dict[str, frozenset[str]]:
    """Each pre-aggregate filter arg -> every arg of the atoms reading it: an
    atom drops whole groups only when all of its args do (`note is not null
    or amount = 4` keeps orders, not customers; `tree_form = 'x' or max(h) by
    city, species = 3` keeps (city, species) rows, not species)."""
    mates: dict[str, set[str]] = defaultdict(set)
    for atom in _atoms(conditions):
        args = {arg.address for arg in atom.row_arguments}
        for address in args:
            mates[address] |= args
    return {address: frozenset(args) for address, args in mates.items()}


def _condition_aggregate_grains(
    conditions: list[BuildWhereClause],
) -> dict[str, frozenset[str]]:
    return {
        arg.address: frozenset(arg.grain.components if arg.grain else ())
        for atom in _atoms(conditions)
        for arg in atom.row_arguments
        if arg.derivation == Derivation.AGGREGATE
    }


def _post_aggregate_basic_args(
    mandatory_list: list[BuildConcept],
) -> frozenset[str]:
    """Non-aggregate row args of output BASICs that combine aggregate outputs
    with dimension attributes (``coalesce(sum, 0) / warehouse.square_feet``).
    Such an arg is read at the consumer's post-aggregate grouping grain, so
    peeling it to its entity's dim bucket joins it on the entity key exactly
    like a selected dim column, instead of riding the fact row stream and
    dedup-ing back to the grain. Row-shape barriers
    (aggregate/window/filter/rowset/union) are not descended: an aggregate arg
    marks the output as post-aggregate; any other barrier's inputs live at
    grains this walk can't vouch for."""
    args: set[str] = set()
    for concept in mandatory_list:
        if concept.derivation != Derivation.BASIC or concept.lineage is None:
            continue
        reached = walk_lineage(
            concept.lineage.concept_arguments,
            lambda arg: arg.derivation == Derivation.BASIC,
        )
        if any(arg.derivation == Derivation.AGGREGATE for arg in reached):
            args |= {
                arg.address
                for arg in reached
                if arg.derivation in (Derivation.ROOT, Derivation.CONSTANT)
                or (arg.derivation == Derivation.BASIC and arg.lineage is not None)
            }
    return frozenset(args)


# Derivations whose output is a per-ROW scalar over its args, so an arg can be
# re-sourced from a dim table and joined back on an entity key without changing
# what the consumer reads. FILTER is included: it is not a row-shape barrier
# (see ROW_SHAPE_BARRIER_DERIVATIONS) and subsets rows without changing any
# surviving row's value, the same call `ROW_PRESERVING_AGGREGATE_INPUT_DERIVATIONS`
# makes for aggregate inputs.
_SCALAR_PROJECTION_DERIVATIONS = {Derivation.BASIC, Derivation.FILTER}


def _grouping_keys(buckets: dict[str, GroupBucket]) -> set[str]:
    keys: set[str] = set()
    for bucket in buckets.values():
        if bucket.derivation in GROUPING_DERIVATIONS:
            keys |= set(bucket.grain_components)
    return keys


def _filter_row_keys(
    buckets: dict[str, GroupBucket],
    environment: BuildEnvironment,
    gate_grains: Iterable[frozenset[str]],
) -> set[str]:
    """The row columns a filtered value is computed on: the keys a filtered
    column is valued per, what its condition reads, and the row columns a
    derived one of them is computed from. The filter reads them off the row
    stream, so moved to a dimension scan they leave it nothing to pair on
    (`Filters.filter_keys_stay_on_its_rows`). A filtered aggregate's own group
    keys are its aggregate's, which pairs on them as any aggregate does."""
    # a filter an aggregate reads is counted there, never paired
    aggregated = {
        arg.address
        for bucket in buckets.values()
        if bucket.derivation == Derivation.AGGREGATE
        for m in bucket.primary_members
        if (c := environment.concepts.get(m)) is not None and c.lineage is not None
        for arg in c.lineage.concept_arguments
    }
    keys: set[str] = set()
    for bucket in buckets.values():
        if (
            bucket.derivation != Derivation.FILTER
            or set(bucket.primary_members) <= aggregated
        ):
            continue
        grain = set(bucket.grain_components) - set(bucket.primary_members)
        lineages = [
            c.lineage
            for m in bucket.primary_members
            if (c := environment.concepts.get(m)) is not None
            and isinstance(c.lineage, BuildFilterItem)
        ]
        read = {
            arg.address
            for lineage in lineages
            for arg in lineage.where.row_arguments
            if not arg.is_aggregate
        }
        over_aggregate = any(
            isinstance(lineage.content, BuildConcept) and lineage.content.is_aggregate
            for lineage in lineages
        )
        # a WHERE aggregate finer than those keys is re-applied on rows the
        # filter's keys do not reach: the peel's key pairs it
        finer_gate = any(
            not build_fd_determines_all(environment, grain, gate - {ALL_ROWS_ADDRESS})
            for gate in gate_grains
        )
        keys |= read - grain if over_aggregate or finer_gate else read | grain
    starts = [c for k in keys if (c := environment.concepts.get(k)) is not None]
    return keys | {
        c.address
        for c in walk_lineage(starts, lambda c: c.derivation == Derivation.BASIC)
    }


def _padded_key_sets(
    buckets: dict[str, GroupBucket],
    conditions: list[BuildWhereClause],
    environment: BuildEnvironment,
) -> list[frozenset[str]]:
    """Per rowset the WHERE keeps only matched rows of, the base keys a
    declared join pairs with it. A row the rowset pads is NULL in every
    rowset column, so a null-rejected one drops it: under the WHERE each of
    these keys is the rowset's own value on every surviving row."""
    rejected = null_rejected(conditions)
    groups = [
        {canonical, *members}
        for canonical, members in environment.scoped_join_key_groups.items()
    ]
    out: list[frozenset[str]] = []
    for bucket in buckets.values():
        if (
            bucket.derivation != Derivation.ROWSET
            or bucket.label
            or not rejected & set(bucket.primary_members)
        ):
            continue
        columns = bucket.grain_components | set(bucket.primary_members)
        keys = frozenset(
            member
            for group in groups
            if group & columns
            for member in group
            if (concept := environment.concepts.get(member)) is not None
            and concept.derivation != Derivation.ROWSET
        )
        if keys:
            out.append(keys)
    return out


def _entity_key(
    addr: str, keys: frozenset[str], environment: BuildEnvironment
) -> str | None:
    if addr in keys:
        return addr
    determiners = [k for k in keys if strict_fd_determines(environment, {k}, addr)]
    return _finest_determining_key(determiners, environment) if determiners else None


def _split_padded_row_streams(
    buckets: dict[str, GroupBucket],
    primary_group: dict[str, str],
    padded_key_sets: list[frozenset[str]],
    domains: list[RegionDomain],
    concept_graph: nx.DiGraph,
    condition_arg_addresses: frozenset[str],
    environment: BuildEnvironment,
) -> None:
    """A row stream holding only keys joined to ONE rowset whose padding the
    WHERE rejects, and attributes of those keys, is never built: every row
    it adds is a padded one, and every row it matches takes its keys from
    the rowset. Each key and its attributes source from the entity's own
    scan instead: no fact tuple stream beside the rowset's aggregates.

    One rowset, since keys paired with two would lose the co-occurrence the
    stream's rows pair them by. Each key a member, since a scan without its
    key node joins back through the rowset, once per entity. No grouping
    reader, since one would count the stream's rows; no WHERE argument, since
    a filter on a peel joined back outer would NULL the attribute instead of
    dropping the row; no region domain, which decides those rows itself."""
    if not padded_key_sets or any(not d.label for d in domains):
        return
    for gid in list(buckets):
        bucket = buckets[gid]
        if (
            bucket.reason is not RootReason.ROW_STREAM
            or bucket.label
            or not bucket.primary_members
            or condition_arg_addresses & set(bucket.primary_members)
            or any(
                buckets[primary_group[succ]].derivation in GROUPING_DERIVATIONS
                for node_id in bucket.primary_node_ids
                for succ in concept_graph.successors(node_id)
                if succ in primary_group
            )
        ):
            continue
        for keys in padded_key_sets:
            assignment = {
                addr: _entity_key(addr, keys, environment)
                for addr in bucket.primary_members
            }
            if set(assignment.values()) <= set(bucket.primary_members):
                break
        else:
            continue
        for addr, node_id in zip(bucket.primary_members, bucket.primary_node_ids):
            key = assignment[addr]
            assert key is not None
            _peel_into_entity_bucket(
                buckets, primary_group, bucket, frozenset({key}), addr, node_id
            )
        del buckets[gid]


def _peel_into_entity_bucket(
    buckets: dict[str, GroupBucket],
    primary_group: dict[str, str],
    source: GroupBucket,
    key: frozenset[str],
    addr: str,
    node_id: str,
) -> None:
    """Move one member of `source` onto the entity scan keyed by `key`."""
    entity = GroupBucket(
        depth_label=DepthLabel.ROOT,
        derivation=Derivation.ROOT,
        grain_components=frozenset(),
        label=source.label,
        discriminator=f"dim:{'|'.join(sorted(key))}",
        dim_keys=key,
        reason=RootReason.ENTITY,
    )
    entity = buckets.setdefault(entity.group_id, entity)
    entity.add_member(addr, node_id, source.member_depths.get(addr, DepthLabel.ROOT))
    primary_group[node_id] = entity.group_id


def _projected_scalar_root_args(
    mandatory_list: list[BuildConcept],
    grouping_keys: set[str],
) -> frozenset[str]:
    """ROOT leaves projected through a scalar output alias.

    The peeled arg leaves the row stream it was read from and comes back
    joined on an entity key at post-aggregate grain, so the alias must read it
    PER ROW for that substitution to be faithful. A scalar expression
    (``sales / square_feet``) qualifies; a barrier reads its arg as a
    POPULATION (an aggregate over the fact rows, a window over its partition)
    and the key-join reintroduces it at the wrong multiplicity, so barrier
    args stay on the fact bucket. A filter is scalar in that sense: it subsets
    rows without changing any surviving row's value. Other non-barrier
    derivations (MULTISELECT/TVF_UNION/SUBSELECT) are not walked.

    Nor is a scalar that is itself a grouping key: the GROUP BY reads it on the
    fact rows, before any post-aggregate join could bring its arg back."""
    args: set[str] = set()
    for concept in mandatory_list:
        if (
            concept.derivation not in _SCALAR_PROJECTION_DERIVATIONS
            or concept.lineage is None
            or concept.address in grouping_keys
        ):
            continue
        args |= {
            arg.address
            for arg in walk_lineage(
                concept.lineage.concept_arguments,
                lambda arg: arg.derivation in _SCALAR_PROJECTION_DERIVATIONS,
            )
            if arg.derivation == Derivation.ROOT
        }
    return frozenset(args)


def _finer_filter_grains(
    conditions: list[BuildWhereClause],
) -> frozenset[frozenset[str]]:
    """Grains of non-aggregate filter args that live at a multi-key grain: a
    WHERE/HAVING term needing fact-grain rows finer than any single entity
    (a partsupp measure at ``{part.id, supplier.id}``). An entity whose key
    sits inside such a grain must NOT be peeled: its rows are needed at the
    finer grain to evaluate the filter, and a standalone single-key dim scan
    can't serve it (the condition becomes unplaceable). Aggregate and rowset
    args are excluded; they are their own grouping contributor."""
    return frozenset(
        frozenset(arg.grain.components)
        for clause in conditions
        for arg in clause.row_arguments
        if arg.derivation not in (Derivation.AGGREGATE, Derivation.ROWSET)
        and arg.grain is not None
        and len(arg.grain.components) > 1
    )


def _finer_filter_allows_dimension_key(
    key: str,
    grain: frozenset[str],
    grouping_keys: set[str],
    environment: BuildEnvironment,
) -> bool:
    """Allow a row-identity refinement, but not another independent entity."""
    other = set(grain) - {key}
    independent_keys = grouping_keys | environment.domain_graph.sole_grain_keys()
    return bool(other) and not (other & independent_keys)


def _preaggregate_filter_allows_dimension_member(
    address: str,
    key: str | None,
    grouping_buckets: list[GroupBucket],
    environment: BuildEnvironment,
    aggregate_grains: dict[str, frozenset[str]],
    rolled_grains: Sequence[frozenset[str]] = (),
) -> bool:
    """A pre-aggregate filter column peels only when the filter still drops whole
    groups after the peel: it must be FD by the entity key and that key must be a
    grouping key of every d0 grouping bucket.

    A WINDOW bucket disqualifies the peel outright. It emits one row per input
    row, so its value (rank, lag, row_number) is a function of the whole input
    POPULATION, not of a group's contents; a peeled column filters via a
    post-window entity-key semijoin, which leaves the window computed over the
    unfiltered rows.

    A WHERE aggregate mate (`aggregate_grains`) is a value of its grain, so it
    drops whole groups when every grouping grain determines that grain,
    the grains of the aggregates a summary serves on the row stream
    (`rolled_grains`) included."""
    if any(b.derivation == Derivation.WINDOW for b in grouping_buckets):
        return False
    if address in aggregate_grains:
        return all(
            build_fd_determines(environment, set(grain), component)
            for grain in [b.grain_components for b in grouping_buckets]
            + list(rolled_grains)
            for component in aggregate_grains[address]
        )
    return (
        key is not None
        and all(key in b.grain_components for b in grouping_buckets)
        and strict_fd_determines(environment, {key}, address)
    )


def _peel_skips_row_filter(
    key: str,
    d0_grouping_grains: list[frozenset[str]],
    pre_aggregate_filter_args: frozenset[str],
    aggregate_grains: dict[str, frozenset[str]],
    environment: BuildEnvironment,
) -> bool:
    """A peel keyed on no select-phase grouping key joins back only through a
    condition-phase gate on that key, whose groups never saw a filter the key
    does not determine: `tree_form` off the enrichment beside `max(h) by
    species > 0 and height > 2` keeps a species whose only tree is 2 tall, and
    beside `sum(h) by city, species <= 2` one with no such pair."""
    if any(key in grain for grain in d0_grouping_grains):
        return False
    finer = {
        component
        for grain in aggregate_grains.values()
        for component in grain - {ALL_ROWS_ADDRESS}
    }
    return any(
        not strict_fd_determines(environment, {key}, arg)
        for arg in pre_aggregate_filter_args | finer
    )


def _keep_extension_families_together(
    assignment: dict[str, frozenset[str]], domains: list[RegionDomain]
) -> None:
    """Merge the peel clusters that hold what a region domain carries, and
    leave the members in the bucket when one domain carries the whole merged
    cluster.

    Each peeled cluster sources apart and pads its own span, so two families
    hanging off different grain keys (`~product` off the fact grain, `~user` off
    `order_id`) leave no group exposing every span: ownership splits and the
    FINAL merge pairs the families' padding null-safely, inventing a
    (product, user) row. One cluster keyed by both peel keys sources them as one
    span, the shape the same select has without the aggregate.

    A cluster keyed by the region's span reads the dimension's own table and
    pads nothing, so it stays apart. Any other cluster is a solid stream beside
    the region's domain, which it can only be if it holds something absent on
    the region too: holding only what the domain carries it would read the
    span off the table it was peeled onto, not the row stream's own binding,
    and join that table a second time at FINAL. Un-peeled, the members ride
    the row stream the region's rows join back to."""
    carrying = {
        assignment[address]
        for domain in domains
        for address in assignment
        if address in domain.carried and not assignment[address] <= domain.region.spans
    }
    if not carrying:
        return
    # after the merge there is one carrying cluster, keyed by every peel key
    # the families hung off
    key = frozenset().union(*carrying)
    for address, cluster in assignment.items():
        if cluster in carrying:
            assignment[address] = key
    members = {a for a, k in assignment.items() if k == key}
    if any(
        members <= domain.carried for domain in domains if not domain.region.spans & key
    ):
        for address in members:
            del assignment[address]


def _domain_holding(
    key: frozenset[str],
    node_ids: list[str],
    members: list[str],
    label: str,
    domains: list[RegionDomain],
    concept_graph: nx.DiGraph,
    primary_group: dict[str, str],
) -> GroupBucket | None:
    """The region domain a cluster is the rows of again: keyed by the region's
    span, every member carried there, and read by nothing but FINAL, which
    reads the domain. A cluster with a reader is peeled all the same: it is
    that reader's SOLID-side provider (`tier` under `tier_amount`, INNER on
    the fact), which the padded domain is not."""
    read = any(
        succ not in node_ids and primary_group.get(succ) is not None
        for node_id in node_ids
        for succ in concept_graph.successors(node_id)
    )
    if read:
        return None
    return next(
        (
            domain.bucket
            for domain in domains
            if domain.bucket is not None
            and domain.label == label
            and domain.bucket.derivation == Derivation.ROOT
            and key <= domain.region.spans
            and set(members) <= domain.carried
        ),
        None,
    )


def _peels_a_cluster(
    key: frozenset[str], members: set[str], environment: BuildEnvironment
) -> bool:
    """`key` determines some other member of the bucket, but not all of them."""
    determined = sum(
        strict_fd_determines(environment, set(key), other) for other in members - key
    )
    return 0 < determined < len(members - key)


@dataclass(frozen=True)
class _PeelFacts:
    """What every ROW_STREAM bucket's peel reads: the query's grouping keys,
    its d0 grouping buckets and their grains, and the filter facts that keep a
    member on the fact rows."""

    environment: BuildEnvironment
    output_addresses: frozenset[str]
    pre_aggregate_filter_args: frozenset[str]
    pre_aggregate_atom_mates: dict[str, frozenset[str]]
    post_aggregate_args: frozenset[str]
    aggregate_grains: dict[str, frozenset[str]]
    finer_filter_grains: frozenset[frozenset[str]]
    select_sets: bool
    grouping_keys: set[str]
    d0_grouping_buckets: list[GroupBucket]
    d0_grouping_grains: list[frozenset[str]]
    filter_keys: set[str]


def _entity_candidates(facts: _PeelFacts, member_addrs: set[str]) -> list[str]:
    """Candidate entity keys: a member that is a downstream grouping key (so a
    FINAL join column exists) and functionally determines another member,
    but not every other member: that key is the bucket's own row key (the
    fact's `id` determining its FK columns), and a peel keyed by it reads
    the same table again beside nothing at a coarser grain.
    Exclude a key a finer-grain filter needs at fact grain: peeling it to
    a single-key dim scan strands that filter (unplaceable condition)."""
    potential_candidates = [
        addr
        for addr in member_addrs
        if addr in facts.grouping_keys
        and _peels_a_cluster(frozenset({addr}), member_addrs, facts.environment)
    ]
    return [
        addr
        for addr in potential_candidates
        if not any(
            addr in grain
            and not _finer_filter_allows_dimension_key(
                addr, grain, facts.grouping_keys, facts.environment
            )
            for grain in facts.finer_filter_grains
        )
    ]


def _composite_dim_grains(
    facts: _PeelFacts, member_addrs: set[str]
) -> list[frozenset[str]]:
    """Composite dim keys: a downstream d0 grouping grain whose components all
    live in this bucket. Members FD by the whole grain but by no single
    entity peel onto it. The same bound as `_entity_candidates`: a grain that
    determines every other member is the bucket's own row key. d0 only: keyed
    by a condition-phase aggregate's composite grain, the peel reaches FINAL
    beside the row stream the WHERE filters and both are built."""
    return [
        grain
        for grain in facts.d0_grouping_grains
        if len(grain) > 1
        and grain <= member_addrs
        and _peels_a_cluster(grain, member_addrs, facts.environment)
    ]


def _peel_key(
    facts: _PeelFacts,
    addr: str,
    candidates: list[str],
    composite_grains: list[frozenset[str]],
    rolled_grains: list[frozenset[str]],
) -> frozenset[str] | None:
    """The dim key a non-candidate member peels onto, if any."""
    environment = facts.environment
    # Peel a SELECTED dimension column, OR a post-aggregate-only arg: a
    # filter-only HAVING arg (peeled only beside an output of its
    # cluster) or a dim attribute an output BASIC reads beside
    # aggregate outputs. Both are consumed at post-aggregate grain, so
    # sourcing them at the dim scan joined on the entity key is
    # faithful. A filter-only PRE-aggregate arg is NOT
    # peeled (`pre_aggregate_filter_args` gate below): its WHERE must
    # narrow the fact rows feeding the aggregate, not a post-join dim.
    if addr not in facts.output_addresses and addr not in facts.post_aggregate_args:
        return None
    # A peeled filter-only arg applies as a FINAL entity-key semijoin.
    # That is faithful only when the filter drops WHOLE groups of every
    # output-lineage (d0) grouping bucket, i.e. each grain FD-determines
    # the column. A coarser-grain aggregate needs the filter on its fact
    # input rows; peeling silently drops it from the d0 row stream
    # (dual-scope: outputs recompute over admitted rows). d1 population
    # buckets are exempt; the WHERE never narrows them.
    if addr not in facts.output_addresses and not all(
        grain and strict_fd_determines(environment, grain, addr)
        for grain in facts.d0_grouping_grains
    ):
        return None
    # Never peel a member that is itself a grouping key of some aggregate:
    # it is a grouping DIMENSION the query re-aggregates over, not a
    # passthrough. It must stay at fact grain for that GROUP BY; routing
    # it to a standalone dim scan joined on the entity id breaks the
    # regroup (cross-join fan-out).
    if addr in facts.grouping_keys or addr in facts.filter_keys:
        return None
    # Never peel a pre-aggregate filter column: its WHERE must stay on the
    # fact rows feeding the aggregate, but a peeled column carries its
    # filter to a post-aggregate dim join.
    finest = _entity_key(addr, frozenset(candidates), environment)
    # a set the select reads is a subselect over the kept rows: no
    # join on the peel's key reaches it (`Filters.peel_skips_a_set`)
    if addr in facts.pre_aggregate_filter_args and facts.select_sets:
        return None
    if addr in facts.pre_aggregate_filter_args and not all(
        _preaggregate_filter_allows_dimension_member(
            mate,
            finest,
            facts.d0_grouping_buckets,
            environment,
            facts.aggregate_grains,
            rolled_grains,
        )
        for mate in facts.pre_aggregate_atom_mates.get(addr, {addr})
    ):
        return None
    if finest is not None:
        if _peel_skips_row_filter(
            finest,
            facts.d0_grouping_grains,
            facts.pre_aggregate_filter_args,
            facts.aggregate_grains,
            environment,
        ):
            return None
        return frozenset({finest})
    return _composite_determining_grain(composite_grains, addr, environment)


def _peel_assignment(
    facts: _PeelFacts,
    bucket: GroupBucket,
    member_addrs: set[str],
    candidates: list[str],
    composite_grains: list[frozenset[str]],
    condition_roots: set[str],
) -> dict[str, frozenset[str]]:
    """Each member that peels, by the dim key it peels onto."""
    rolled_grains = [
        frozenset(c.grain.components)
        for addr in member_addrs
        if (c := facts.environment.concepts.get(addr)) is not None
        and c.derivation == Derivation.AGGREGATE
        and c.grain is not None
    ]
    # a condition stage's scan is sourced beside the row stream that
    # keeps its roots: a host reading one reads it off the row stream
    condition_held = {
        addr
        for addr, node in zip(bucket.primary_members, bucket.primary_node_ids)
        if node in condition_roots
    }
    assignment: dict[str, frozenset[str]] = {}
    for addr in member_addrs:
        if addr in candidates or addr in condition_held:
            continue
        key = _peel_key(facts, addr, candidates, composite_grains, rolled_grains)
        if key is not None:
            assignment[addr] = key
    return assignment


def _move_clusters(
    buckets: dict[str, GroupBucket],
    primary_group: dict[str, str],
    bucket: GroupBucket,
    assignment: dict[str, frozenset[str]],
    output_addresses: frozenset[str],
    domains: list[RegionDomain],
    concept_graph: nx.DiGraph,
) -> None:
    """Move each assigned cluster to the region domain holding it, or peel it
    into its own entity bucket."""
    clusters: dict[frozenset[str], list[int]] = defaultdict(list)
    for idx, addr in enumerate(bucket.primary_members):
        if addr in assignment:
            clusters[assignment[addr]].append(idx)
    moved: set[int] = set()
    for key, indices in clusters.items():
        node_ids = [bucket.primary_node_ids[idx] for idx in indices]
        members = [bucket.primary_members[idx] for idx in indices]
        # a filter's arguments alone: no output reads the scan, so
        # nothing joins it back to the rows it filters
        if not output_addresses & set(members):
            continue
        domain = _domain_holding(
            key,
            node_ids,
            members,
            bucket.label,
            domains,
            concept_graph,
            primary_group,
        )
        if domain is not None:
            for node_id in node_ids:
                primary_group[node_id] = domain.group_id
            moved.update(indices)
            continue
        for idx in indices:
            _peel_into_entity_bucket(
                buckets,
                primary_group,
                bucket,
                key,
                bucket.primary_members[idx],
                bucket.primary_node_ids[idx],
            )
            moved.add(idx)
    bucket.drop_members(moved)


def _split_root_dimension_clusters(
    buckets: dict[str, GroupBucket],
    primary_group: dict[str, str],
    environment: BuildEnvironment,
    output_addresses: frozenset[str],
    pre_aggregate_filter_args: frozenset[str],
    pre_aggregate_atom_mates: dict[str, frozenset[str]],
    post_aggregate_args: frozenset[str],
    aggregate_grains: dict[str, frozenset[str]],
    finer_filter_grains: frozenset[frozenset[str]],
    domains: list[RegionDomain],
    concept_graph: nx.DiGraph,
    condition_roots: set[str],
    select_sets: bool = False,
) -> None:
    """Peel single-entity FD dimension clusters out of a keyed ROOT bucket into
    their own ``grp:root:root:dim:<entity_key>`` ROOT buckets, so wide dims
    source from their own tables keyed by the entity instead of re-rooting on
    the fact and deduping back.

    A cluster peels onto a key that is also a grouping key at any depth (a
    condition-phase aggregate's grain is the axis its twin merges into FINAL
    on), or onto a composite d0 grouping grain. A member FD by two
    incomparable entities co-occurs only through the fact and stays put. A
    region domain holding a cluster whole takes it (`_domain_holding`).

    FD is resolved against the full build environment, so a chain through an
    FK the query never names is visible; constants are never dim members."""
    grouping_keys = _grouping_keys(buckets)
    if not grouping_keys:
        return
    d0_grouping_buckets = [
        bucket
        for bucket in buckets.values()
        if bucket.derivation in GROUPING_DERIVATIONS
        and bucket.depth_label == DepthLabel.D0
    ]
    facts = _PeelFacts(
        environment,
        output_addresses,
        pre_aggregate_filter_args,
        pre_aggregate_atom_mates,
        post_aggregate_args,
        aggregate_grains,
        finer_filter_grains,
        select_sets,
        grouping_keys,
        d0_grouping_buckets,
        [bucket.grain_components for bucket in d0_grouping_buckets],
        _filter_row_keys(buckets, environment, aggregate_grains.values()),
    )
    for gid in list(buckets):
        bucket = buckets[gid]
        if bucket.reason is not RootReason.ROW_STREAM:
            continue
        member_addrs = set(bucket.primary_members)
        candidates = _entity_candidates(facts, member_addrs)
        composite_grains = _composite_dim_grains(facts, member_addrs)
        if not candidates and not composite_grains:
            continue
        assignment = _peel_assignment(
            facts, bucket, member_addrs, candidates, composite_grains, condition_roots
        )
        if not assignment:
            continue
        _keep_extension_families_together(
            assignment, [d for d in domains if d.label == bucket.label]
        )
        _move_clusters(
            buckets,
            primary_group,
            bucket,
            assignment,
            output_addresses,
            domains,
            concept_graph,
        )


@dataclass
class RootPartition:
    """What the partition decided that the group graph's wiring reads: each
    condition stage's private scan, the roots it holds, the condition-phase
    nodes that read them, and where each demanded region's rows come from.
    `condition_feeders` maps each stage's roots to the scan that holds them."""

    condition_feeders: dict[int | None, dict[str, str]]
    condition_nodes: set[str]
    domains: list[RegionDomain]


@plan_trace.off_clock
def trace_buckets(
    title: str,
    buckets: dict[str, GroupBucket],
    primary_group: dict[str, str],
    domains: Sequence[RegionDomain] = (),
) -> None:
    if plan_trace.active():
        plan_trace.record(
            title,
            plan_trace.BucketsStep(
                buckets={gid: plan_trace.jsonable(b) for gid, b in buckets.items()},
                primary_group=dict(primary_group),
                domains=[
                    plan_trace.RegionDomainTrace(
                        spans=sorted(d.region.spans),
                        kind=d.kind.value,
                        label=d.label,
                        carried=sorted(d.carried),
                        bucket=d.bucket.group_id if d.bucket else None,
                        note=d.note,
                    )
                    for d in domains
                ],
            ),
        )


@dataclass(frozen=True)
class _RootDemand:
    """The scope facts each root partition step reads; `buckets` and
    `primary_group` are the maps they grow."""

    buckets: dict[str, GroupBucket]
    primary_group: dict[str, str]
    concept_graph: nx.DiGraph
    concept_edges: EdgeMap
    concept_attrs: dict[str, ConceptAttrs]
    conditions: list[BuildWhereClause]
    mandatory_list: list[BuildConcept]
    environment: BuildEnvironment
    keyspace: Keyspace
    condition_arg_addresses: frozenset[str]
    output_addresses: frozenset[str]


def partition_root_demand(
    buckets: dict[str, GroupBucket],
    primary_group: dict[str, str],
    concept_graph: nx.DiGraph,
    concept_edges: EdgeMap,
    concept_attrs: dict[str, ConceptAttrs],
    conditions: list[BuildWhereClause],
    mandatory_list: list[BuildConcept],
    environment: BuildEnvironment,
    datasources: Sequence[BuildDatasource],
    keyspace: Keyspace,
    rollup_padded: frozenset[str],
) -> RootPartition:
    """Split each scope's root demand by reader; see the module docstring."""
    d = _RootDemand(
        buckets,
        primary_group,
        concept_graph,
        concept_edges,
        concept_attrs,
        conditions,
        mandatory_list,
        environment,
        keyspace,
        frozenset(arg.address for clause in conditions for arg in clause.row_arguments),
        frozenset(c.address for c in mandatory_list),
    )
    roots_by_stage, condition_nodes, condition_roots = _condition_calc_roots(
        d, datasources
    )
    trace_buckets(
        "existence-only roots taken off the row stream", buckets, primary_group
    )
    domains, own = _add_region_domains(d, rollup_padded)
    trace_buckets("region domains added", buckets, primary_group, domains)
    _split_padded_row_streams(
        buckets,
        primary_group,
        _padded_key_sets(buckets, conditions, environment),
        domains,
        concept_graph,
        d.condition_arg_addresses,
        environment,
    )
    trace_buckets("padded row streams split by entity", buckets, primary_group)
    _peel_entity_clusters(d, domains, condition_roots)
    trace_buckets("entity clusters peeled", buckets, primary_group)
    roots_by_stage = {
        stage: _single_rows_apart(root_sets, concept_attrs)
        for stage, root_sets in roots_by_stage.items()
    }
    scans = _add_condition_scans(buckets, concept_attrs, roots_by_stage)
    carry_region_spans(buckets, own, keyspace, environment)
    trace_buckets("condition scans added, spans carried", buckets, primary_group)
    return RootPartition(
        _condition_feeders(scans, roots_by_stage), condition_nodes, domains
    )


def _condition_calc_roots(
    d: _RootDemand, datasources: Sequence[BuildDatasource]
) -> tuple[dict[int | None, list[set[str]]], set[str], set[str]]:
    """The d1 calc subgraph's roots by stage, its nodes, and every root it
    reads; existence-only roots come off the row stream."""
    roots_by_stage, condition_nodes = _d1_calc_subgraph(
        d.concept_graph, d.concept_edges, d.concept_attrs, datasources
    )
    condition_roots: set[str] = set().union(
        *(roots for sets in roots_by_stage.values() for roots in sets)
    )
    _prune_existence_exclusive_roots(
        d.concept_graph,
        d.concept_edges,
        d.concept_attrs,
        d.buckets,
        condition_roots,
        condition_nodes,
        protected_addresses=d.output_addresses | d.condition_arg_addresses,
    )
    return roots_by_stage, condition_nodes, condition_roots


def _add_region_domains(
    d: _RootDemand, rollup_padded: frozenset[str]
) -> tuple[list[RegionDomain], list[GroupBucket]]:
    """Decide the region domains and add the buckets they own."""
    domains = decide_region_domains(
        d.buckets,
        d.concept_attrs,
        d.environment,
        d.keyspace,
        d.condition_arg_addresses,
        d.mandatory_list,
        rollup_padded,
    )
    own = [r.bucket for r in domains if r.bucket is not None]
    d.buckets.update({bucket.group_id: bucket for bucket in own})
    return domains, own


def _peel_entity_clusters(
    d: _RootDemand, domains: list[RegionDomain], condition_roots: set[str]
) -> None:
    """Read the filter and output facts `_split_root_dimension_clusters`
    peels entity clusters by, and peel them."""
    projected_scalar_root_args = _projected_scalar_root_args(
        d.mandatory_list, _grouping_keys(d.buckets)
    )
    pre_aggregate_args, post_aggregate_args = _filter_args(d.conditions)
    _split_root_dimension_clusters(
        d.buckets,
        d.primary_group,
        d.environment,
        d.output_addresses | projected_scalar_root_args,
        pre_aggregate_args,
        _pre_aggregate_atom_mates(d.conditions),
        post_aggregate_args | _post_aggregate_basic_args(d.mandatory_list),
        _condition_aggregate_grains(d.conditions),
        _finer_filter_grains(d.conditions),
        domains,
        d.concept_graph,
        # a scan-filtered root reads the WHERE on its own scan, as a
        # condition stage's roots do
        condition_roots | {n for n, a in d.concept_attrs.items() if a.scan_filtered},
        _select_sets(d.concept_graph, d.concept_edges, d.concept_attrs),
    )


def _add_condition_scans(
    buckets: dict[str, GroupBucket],
    concept_attrs: dict[str, ConceptAttrs],
    roots_by_stage: dict[int | None, list[set[str]]],
) -> dict[int | None, list[GroupBucket]]:
    scans = _condition_scans(concept_attrs, roots_by_stage)
    buckets.update(
        {scan.group_id: scan for stage_scans in scans.values() for scan in stage_scans}
    )
    return scans


def _condition_feeders(
    scans: dict[int | None, list[GroupBucket]],
    roots_by_stage: dict[int | None, list[set[str]]],
) -> dict[int | None, dict[str, str]]:
    """Per condition stage, each condition root's pristine scan bucket."""
    return {
        stage: {
            root: scan.group_id
            for scan, roots in zip(stage_scans, roots_by_stage[stage])
            for root in roots
        }
        for stage, stage_scans in scans.items()
    }
