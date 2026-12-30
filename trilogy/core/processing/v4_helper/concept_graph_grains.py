"""A concept node's grains: an aggregate's input grain and axis members,
the scoped grain inputs walked for it, and the grain each derivation
states."""

from collections.abc import Iterable
from dataclasses import dataclass

from trilogy.core.constants import ALL_ROWS_ADDRESS, GRAIN_SEPARATOR
from trilogy.core.domain_minting import derived_key_inputs
from trilogy.core.enums import (
    Derivation,
    FunctionType,
    Granularity,
    Purpose,
)
from trilogy.core.models.author.lineage import SelectLineage
from trilogy.core.models.build.concept import (
    BuildConcept,
    BuildConceptArgs,
    get_concept_arguments,
    is_grouping_identity,
)
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.build.functional_dependency import (
    joined_fd_closure,
    minimize_build_grain,
)
from trilogy.core.models.build.functions import (
    BuildAggregateWrapper,
    BuildFilterItem,
    BuildFunction,
)
from trilogy.core.models.build.lineage import BuildRowsetItem
from trilogy.core.models.build.rowsets import counted_key, rowset_of
from trilogy.core.processing.aggregate_rollup import (
    sourced_function_arguments,
)
from trilogy.core.processing.join_key_groups import (
    axis_scalar_reads,
)
from trilogy.core.processing.node_generators.presence_probe import (
    is_presence_probe,
    probe_member_address,
)
from trilogy.core.processing.node_generators.select_node import root_is_unsourced
from trilogy.utility import UniqueList, unique

from .concept_graph_base import (
    _own_concept,
    _resolved,
    _statement_scoped_relation_members,
    _Walk,
    through_renames,
)
from .constants import (
    REPEAT_BLIND_AGGREGATES,
    ROW_SHAPE_BARRIER_DERIVATIONS,
)
from .network_nulls import null_sensitive
from .projection import (
    lineage_crosses_row_shape_barrier,
    lineage_existence_parts,
)


def _known_concepts(
    addresses: Iterable[str], environment: BuildEnvironment
) -> list[BuildConcept]:
    """Sorted: grains and keys are sets, and the walk's order is the plan's."""
    return [
        environment.concepts[a] for a in sorted(addresses) if a in environment.concepts
    ]


def _union_key_siblings(
    concept: BuildConcept, environment: BuildEnvironment
) -> UniqueList[BuildConcept]:
    """Sibling `union(...)` concepts that stack a key for every arm of this
    union, e.g. `all_k <- union(k1, k2)` beside `all_amt <- union(amt, pad)`.
    Such a sibling is the stacked row identity of this union's output."""
    if not isinstance(concept.lineage, BuildFunction):
        return UniqueList()
    arms = concept.lineage.concept_arguments
    out: list[BuildConcept] = []
    for other in environment.concepts.values():
        if other.address == concept.address or other.derivation != Derivation.UNION:
            continue
        if not isinstance(other.lineage, BuildFunction):
            continue
        other_args = {x.address for x in other.lineage.concept_arguments}
        if all(
            a.address in other_args or (a.keys and set(a.keys) & other_args)
            for a in arms
        ):
            out.append(other)
    return unique(out, "address")


def _walk_aggregate_grain_inputs(
    concept: BuildConcept,
    environment: BuildEnvironment,
    seen: set[str] | None = None,
) -> list[BuildConcept]:
    """Collect row-identity concepts an aggregate needs from its arg's
    upstream, without crossing a row-identity boundary.

    Each concept defines its own row identity if it is:
      - a rowset (row identity = its declared grain)
      - a property with keys (row identity = its keys)

    Walks through grain-preserving wrappers to find the row identity, then
    stops:
      - FilterItem: walk only ``content`` (the value being filtered defines
        row identity; ``where`` predicates do not)
      - Function (BASIC): walk all concept args (a row-level expression
        inherits row identity from its inputs)
      - AGGREGATE / ROWSET: do not descend (the inner aggregate has already
        collapsed its upstream rows to its own ``by`` grain; a rowset
        defines a fresh row identity we've already captured)"""
    seen = seen if seen is not None else set()
    if concept.address in seen:
        return []
    seen.add(concept.address)

    if concept.derivation == Derivation.AGGREGATE:
        return []
    if concept.derivation == Derivation.ROWSET:
        return _known_concepts(concept.grain.components, environment)
    if concept.derivation == Derivation.UNION:
        # A union output's per-arm keys can't be stacked into one column, so
        # its usable row identity is a sibling union over those keys (which a
        # UnionNode CAN output). Without one, fall through to the per-arm key
        # demand: unsatisfiable, but loud, never a silent dedup.
        siblings = _union_key_siblings(concept, environment)
        if siblings:
            return siblings
    if (
        isinstance(concept.lineage, BuildFilterItem)
        and isinstance(concept.lineage.content, BuildConcept)
        and not concept.lineage.content.grain.components
        and concept.lineage.content.granularity != Granularity.SINGLE_ROW
    ):
        # A filter's keys name its KEY content as an entity; a grainless one
        # (a union output) is a row value, so its rows are the identity. A
        # scalar of a total is no row: the filter's keys are its condition's.
        return _walk_aggregate_grain_inputs(concept.lineage.content, environment, seen)
    if derived_key(concept):
        return [concept]
    if concept.purpose == Purpose.PROPERTY and concept.keys:
        return _known_concepts(concept.keys, environment)
    if concept.lineage is None:
        return []
    if isinstance(concept.lineage, BuildFilterItem):
        # A filter's row identity is its content's; the where clause is a
        # predicate, not part of the result's row identity.
        content = concept.lineage.content
        if isinstance(content, BuildConcept):
            return _walk_aggregate_grain_inputs(content, environment, seen)
        return []
    collected: list[BuildConcept] = []
    # a scalar of an inner aggregate's grain keys is read on its rows
    inner_grain = _inner_aggregate_grain(concept.lineage)
    for arg in concept.lineage.concept_arguments:
        if _function_of(arg, inner_grain):
            collected.extend(_known_concepts(inner_grain, environment))
        else:
            collected.extend(_walk_aggregate_grain_inputs(arg, environment, seen))
    return collected


def derived_key(concept: BuildConcept) -> bool:
    """A key computed by an expression is its own row identity, not its
    inputs'. A rename of a key is not: it has its source's rows."""
    if concept.purpose != Purpose.KEY or concept.derivation != Derivation.BASIC:
        return False
    lineage = concept.lineage
    return not (
        isinstance(lineage, BuildFunction)
        and lineage.operator == FunctionType.ALIAS
        and all(arg.purpose == Purpose.KEY for arg in lineage.concept_arguments)
    )


def _relation_mates(address: str, environment: BuildEnvironment) -> set[str]:
    """The other members of every scoped-join relation `address` belongs to."""
    mates: set[str] = set()
    for canonical, members in environment.scoped_join_key_groups.items():
        if address == canonical:
            mates |= members
        elif address in members:
            mates |= (members | {canonical}) - {address}
    return mates


def _relation_crosses_row_shape_barrier(
    address: str, environment: BuildEnvironment
) -> bool:
    """Whether a scoped-join relation member is paired with a row-shape
    barrier (a ROWSET handle, an aggregate).

    Only then is the coalesced axis exclusively post-merge: the barrier is an
    opaque body whose row identity exists no earlier than its boundary, so an
    aggregate riding the relation must sit above the join. When every member is
    a plain concept the axis is a native column of each side's own fact, and
    each side aggregates at its authored grain BEFORE the merge coalesces;
    widening there would leak the axis into the GROUP BY and split the answer
    per joined row (the multileg `union join sales.ticket = returns.ticket`
    shape).

    The property is the RELATION's, not the member's, so it holds whichever
    side is named: the handle itself answers True as readily as its mate.
    """
    for member in {address, *_relation_mates(address, environment)}:
        member_concept = environment.concepts.get(member)
        if (
            member_concept is not None
            and member_concept.derivation in ROW_SHAPE_BARRIER_DERIVATIONS
        ):
            return True
    return False


def _collapsible_anchor(concept: BuildConcept, environment: BuildEnvironment) -> bool:
    """An anchor member eligible for the grain-identity redirect: a handle of
    a plain reprojection rowset (single SelectLineage body) the statement
    never references outside the join declaration. A union / multiselect
    anchor (`subset join x = all_combos.b`) participates for real at its own
    multi-arm grain: its outputs span arms, so the relation axis carries
    multiplicity a reprojection at key grain cannot. An OUTPUT-authored
    anchor (any of its handles in the select closure; the outputs-only
    closure excludes the join declarations and WHERE) is a first-class row
    contributor whose canonical co-grain siblings must keep sharing, since
    redirecting breaks same-key zip narrowing."""
    lineage = concept.lineage
    if not (
        isinstance(lineage, BuildRowsetItem)
        and isinstance(lineage.rowset.select, SelectLineage)
    ):
        return False
    rowset_name = lineage.rowset.name
    for addr in environment.statement_output_addresses or ():
        authored = environment.concepts.get(addr)
        if authored is not None and rowset_of(authored) == rowset_name:
            return False
    return True


def _rowset_local_grain_identity(
    grain_concept: BuildConcept,
    rowset_name: str,
    environment: BuildEnvironment,
    keep_rowsets: frozenset[str],
) -> BuildConcept:
    """Map a rowset handle's grain key back to the handle's OWN rowset member
    when the scoped-merge canonicalization re-grained it onto the relation's
    other side (`subset join nov_data.k = qualifying.k` leaves nov_data
    handles at Grain<qualifying.k>). Demanding the canonical would drag the
    anchor rowset in as a real row contributor even when the query never
    references it; the row identity of a rowset handle is its rowset's grain
    expressed in its own handles. Only an identity-path mate redirects: a
    substituted member (address mismatch) is owned by the substitution plan
    and its canonical stays demanded. `keep_rowsets` names anchor rowsets the
    consuming aggregate already groups BY: those are first-class row
    contributors whose canonical the co-grain siblings must keep sharing
    (redirecting breaks the zip's same-key narrowing evidence)."""
    own_rowset = rowset_of(grain_concept)
    if own_rowset == rowset_name:
        return grain_concept
    if not _collapsible_anchor(grain_concept, environment):
        return grain_concept
    if own_rowset in keep_rowsets:
        return grain_concept
    for mate in sorted(_relation_mates(grain_concept.address, environment)):
        mate_concept = _own_concept(mate, environment)
        if mate_concept is not None and rowset_of(mate_concept) == rowset_name:
            return mate_concept
    return grain_concept


def _aggregate_by_rowsets(aggregate: BuildConcept) -> frozenset[str]:
    """Rowset names the aggregate's authored `by` keys belong to."""
    lineage = aggregate.lineage
    if not isinstance(lineage, BuildAggregateWrapper):
        return frozenset()
    return frozenset(n for by in lineage.by if (n := rowset_of(by)))


def _scoped_canonical(
    concept: BuildConcept, environment: BuildEnvironment
) -> BuildConcept:
    """The canonical a scoped-relation member coalesces to. An inherited member
    grain carries the canonical (the scoped-merge canonicalization re-grains
    handles onto it), so row-identity members must enter the redirect in the
    same space; handing the redirect a side member directly skips the
    `keep_rowsets` guard and breaks the zip's same-key narrowing evidence,
    widening the plan to FULL."""
    for canonical, members in environment.scoped_join_key_groups.items():
        if concept.address in members:
            canon = _own_concept(canonical, environment)
            if canon is not None:
                return canon
    return concept


def _expand_aggregate_row_identities(
    inputs: list[BuildConcept], environment: BuildEnvironment
) -> list[BuildConcept]:
    """A row-identity concept that is itself an aggregate stands in for that
    aggregate's output rows, which are keyed by its grouping grain, so its
    usable row identity is those grain keys (`max(lp_avg ? bucket_id = 1)`
    reads bucket-grain rows, not "one row per lp_avg"). Substituting the grain
    lets same-row-grain aggregates over sibling metrics share one input stream
    (avg/count/count-distinct pivot families all reading bucket-grain rows),
    matching how a DIRECT inner-aggregate arg already contributes its output
    grain in `_upstream_aggregate`. The abstract all-rows marker is never a
    real column; a grainless (global) aggregate is one row and contributes
    nothing."""
    out: list[BuildConcept] = []
    for c in inputs:
        if c.derivation != Derivation.AGGREGATE:
            out.append(c)
            continue
        out.extend(
            environment.concepts[g]
            for g in sorted(c.grain.components)
            if g in environment.concepts and g != ALL_ROWS_ADDRESS
        )
    return out


def _walk_scoped_aggregate_grain_inputs(
    aggregate: BuildConcept, concept: BuildConcept, environment: BuildEnvironment
) -> list[BuildConcept]:
    """`_walk_aggregate_grain_inputs`, with a rowset member contributing its
    rowset's row identity (not its own inherited FD grain) and a rowset
    handle's grain keys redirected to its own rowset members (see
    `_rowset_local_grain_identity`)."""
    lineage = concept.lineage
    if not isinstance(lineage, BuildRowsetItem):
        inputs = _expand_aggregate_row_identities(
            _walk_aggregate_grain_inputs(concept, environment), environment
        )
        # a member reached through an expression (a presence probe keyed on
        # it) is read at its rowset's identity, as a bare one is
        out: list[BuildConcept] = []
        for c in inputs:
            if rowset_of(c) is not None:
                out.extend(
                    _walk_scoped_aggregate_grain_inputs(aggregate, c, environment)
                )
            else:
                out.append(c)
        if _reads_value_set(aggregate, concept, out, environment):
            return [concept]
        return out
    # Counting a key counts its own values; anything else ranges over the
    # rowset's identity.
    counted = counted_key(aggregate)
    inputs = (
        []
        if counted is not None and counted.address == concept.address
        else environment.rowset_row_identity(lineage.rowset)
    )
    if inputs and environment.scoped_join_key_groups:
        inputs = [_scoped_canonical(c, environment) for c in inputs]
    if not inputs:
        inputs = _walk_aggregate_grain_inputs(concept, environment)
    if not inputs or not environment.scoped_join_key_groups:
        return inputs
    keep_rowsets = _aggregate_by_rowsets(aggregate) - {lineage.rowset.name}
    return [
        _rowset_local_grain_identity(c, lineage.rowset.name, environment, keep_rowsets)
        for c in inputs
    ]


def _reads_value_set(
    aggregate: BuildConcept,
    argument: BuildConcept,
    identity: list[BuildConcept],
    environment: BuildEnvironment,
) -> bool:
    """A repeat-blind aggregate over one column, bare or in a scalar of it
    alone, reads only the column's set of values (`ValueSet.value_set_min_exact`
    and its siblings), which a complete binding holds at whatever grain it is
    stored. The row identity stays the preferred read, since sibling
    aggregates share its stream; where no datasource binds a component of it,
    the column's own values are its identity. A repeat-sensitive aggregate has
    no such reading (`ValueSet.value_set_misses_repeats`)."""
    lineage = aggregate.lineage
    return (
        isinstance(lineage, BuildAggregateWrapper)
        and lineage.function.operator in REPEAT_BLIND_AGGREGATES
        and {c.address for c in lineage.function.concept_arguments}
        == {argument.address}
        and argument.canonical_address
        in environment.non_partial_materialized_canonical_concepts
        and any(root_is_unsourced(c, environment) for c in identity)
    )


def _aggregate_authored_grain(
    concept: BuildConcept, out_grain: frozenset[str], environment: BuildEnvironment
) -> frozenset[str]:
    """Redirect an aggregate's grain component the scoped-merge
    canonicalization moved onto the relation's other side back to the
    aggregate's own authored `by` key. `sum(x) by nov_data.k` under
    `subset join nov_data.k = qualifying.k` builds with
    Grain<qualifying.k> even though its `by` args stay `nov_data.k` (the
    identity path keeps both addresses alive); grouping the bucket on the
    canonical demands the anchor rowset as a real input. A SUBSTITUTED `by`
    arg already reads as the canonical itself, so a participating relation
    (union direct-join) keeps its coalesced-axis grain."""
    lineage = concept.lineage
    if not isinstance(lineage, BuildAggregateWrapper):
        return out_grain
    by_addrs = {c.address for c in lineage.by}
    if not by_addrs:
        return out_grain
    redirected: set[str] = set()
    for g in out_grain:
        if g in by_addrs:
            redirected.add(g)
            continue
        chosen = g
        g_concept = environment.concepts.get(g)
        if g_concept is not None and _collapsible_anchor(g_concept, environment):
            for mate in sorted(_relation_mates(g, environment) & by_addrs):
                if _own_concept(mate, environment) is not None:
                    chosen = mate
                    break
        redirected.add(chosen)
    return frozenset(redirected)


def is_grain_identity(node: object) -> bool:
    """The desugared form of `grain(a, b, ...)`: a hash over the members joined
    by `GRAIN_SEPARATOR` (`grain_hash`). The separator is a control character no
    author can write, so the shape identifies the desugar unambiguously; a
    hand-written `hash(x, md5)` never matches."""
    if not isinstance(node, BuildFunction) or node.operator != FunctionType.HASH:
        return False
    joined = node.arguments[0] if node.arguments else None
    return (
        isinstance(joined, BuildFunction)
        and joined.operator == FunctionType.CONCAT_WS
        and bool(joined.arguments)
        and joined.arguments[0] == GRAIN_SEPARATOR
    )


def _row_identity_components(
    concept: BuildConcept, environment: BuildEnvironment
) -> frozenset[str]:
    """Concepts an aggregate counts a `grain(...)` tuple over.

    `count(grain(a, b))` counts DISTINCT (a, b) combinations: the tuple members
    are the aggregate's own dedup key, consumed by the count, not an axis its
    value varies along. So a relation member reaching the axis widening only
    through one is a false axis: grouping the branch by it slices the count
    per member value, and the outer select can only dedup, never
    re-aggregate."""
    if not isinstance(concept.lineage, BuildAggregateWrapper):
        return frozenset()
    out: set[str] = set()
    stack: list[object] = list(concept.lineage.function.arguments)
    seen: set[int] = set()
    while stack:
        node = stack.pop()
        if id(node) in seen:
            continue
        seen.add(id(node))
        if is_grain_identity(node):
            assert isinstance(node, BuildFunction)
            out.update(
                arg.address
                for arg in node.concept_arguments
                if isinstance(arg, BuildConcept)
            )
            continue
        if isinstance(node, BuildConcept):
            # `count(grain(...) ? cond)` reaches the tuple through the filter's
            # content, and the desugar itself is hoisted to a virtual concept.
            resolved = _resolved(node, environment)
            stack.append(resolved.lineage)
        elif isinstance(node, BuildFilterItem):
            stack.append(node.content)
        elif isinstance(node, BuildFunction):
            stack.extend(node.arguments)
    return frozenset(out)


def _aggregate_relation_members(
    concept: BuildConcept,
    environment: BuildEnvironment,
    aggregate_input_grain: frozenset[str],
) -> frozenset[str]:
    """Statement-scoped relation members an aggregate's inputs ride: the axis
    columns its input stream pairs on (see the caller in `_add_concept`).

    The MEASURE the aggregate reads can itself be a relation member
    (`count(r_filtered.return_quantity)` under `union join quantity =
    r_filtered.return_quantity`). It never enters `aggregate_input_grain`
    (an argument contributes its own grain, not itself), but a measure the
    relation pairs on is an axis column like any other: the aggregate reads
    it per coalesced axis row, so the input stream has to pair on it or
    loses that leg of the pairing. Only the FUNCTION's arguments
    count: the wrapper's `by` grain is already the output grain, and feeding
    those back through here re-adds them as axis members and splits the
    answer per joined row.

    ...but never the ANCHOR-side member the aggregate itself reads. A rowset
    handle read per axis row is a presence measure (NULL on axis rows the
    boundary never matched, so `count(handle)` per axis is a meaningful 0/1).
    The anchor-side key is the axis, so grouping by the very key being
    counted is degenerate: `count(cust_id)` beside `region` becomes 1 per
    customer instead of the customers per region.

    Nor a member the aggregate names inside a counted `grain(...)` tuple:
    that is row identity, not an axis (`_row_identity_components`)."""
    candidates = set(aggregate_input_grain)
    read = (
        [
            c
            for arg in sourced_function_arguments(concept, environment.partial_sources)
            for c in get_concept_arguments(arg)
        ]
        if isinstance(concept.lineage, BuildAggregateWrapper)
        else []
    )
    candidates |= {arg.address for arg in read}
    own_anchor_args = {arg.address for arg in read if rowset_of(arg) is None}
    row_identity = _row_identity_components(concept, environment)
    return frozenset(
        addr
        for addr in candidates & _statement_scoped_relation_members(environment)
        if _relation_crosses_row_shape_barrier(addr, environment)
        and addr not in own_anchor_args
        and addr not in row_identity
    )


def _aggregates_a_coalescing_member(
    concept: BuildConcept, environment: BuildEnvironment
) -> bool:
    if not isinstance(concept.lineage, BuildAggregateWrapper):
        return False
    coalescing = environment.domain_graph.coalescing_relation_members()
    return any(
        isinstance(arg, BuildConcept) and arg.address in coalescing
        for arg in sourced_function_arguments(concept, environment.partial_sources)
    )


def _where_keeps_padded_rows(
    concept: BuildConcept, input_grain: frozenset[str], walk: "_Walk"
) -> bool:
    """A WHERE keeps a `union join` row its rowset pads where it tests the
    joined key, or holds on NULL over a column of that rowset: an aggregate
    of the rowset under it reads the joined rows
    (`Rowsets.total_reads_joined_rows`). One the WHERE reads sees every row,
    where the padded ones add nothing to it. Only a count: 0 over no rows,
    where any other is NULL, as the side's own total LEFT-joined on nothing
    reads on a row it never held (`_keyless_type`)."""
    return concept.zero_on_empty and _where_reads_padding(concept, input_grain, walk)


def _where_reads_padding(
    concept: BuildConcept,
    input_grain: frozenset[str],
    walk: "_Walk",
    by_key: bool = True,
    grouped: frozenset[str] = frozenset(),
) -> bool:
    """The WHERE tests the joined key of an axis `input_grain` rides
    (`by_key`), or holds on NULL over a column of a rowset the axis pads that
    is not one of the `grouped` columns, whose test keeps or drops whole
    groups, where a group holds more than one input row."""
    environment = walk.environment
    axis = input_grain & environment.domain_graph.coalescing_relation_members()
    if not axis or concept.address in walk.where_reads:
        return False
    reads = {
        (probe_member_address(a, environment) if is_presence_probe(a) else a)
        for a in walk.where_reads
    }
    if by_key and axis & reads:
        return True
    names = {n for a in axis if (n := environment.rowset_of(a))}
    # a WHERE aggregate keyed by a padded rowset's column over another
    # rowset's values has a group of the padded rows holding those values
    # (135371: `sum(r.v0) by t.tag`). One over its own rowset's is NULL there,
    # and the join drops the rows it rejects (`_narrow_rejected_padding`).
    if any(
        c.derivation == Derivation.AGGREGATE
        and c.grain
        and any(environment.rowset_of(k) in names for k in c.grain.components)
        and _reads_off_its_keys(c, environment)
        for a in walk.where_reads
        if (c := environment.concepts.get(a)) is not None
    ):
        return True
    # a group of one input row passes the WHERE as that row does; a group
    # coarser than the rows shown is read up, the rows kept decided elsewhere
    if grouped and (input_grain <= grouped or not walk.row_dimensions <= grouped):
        return False
    return any(
        environment.rowset_of(a) in names for a in walk.null_holding_reads - grouped
    )


def _reads_off_its_keys(concept: BuildConcept, environment: BuildEnvironment) -> bool:
    """An aggregate reads a rowset none of its keys is a column of, a join key
    standing for each of its spellings (87087: `sum(r.v0) by r.city` keyed by
    `t.city`)."""
    keys = set(concept.grain.components if concept.grain else ())
    for relation in environment.scoped_join_relations():
        if keys & relation:
            keys |= relation
    own = {environment.rowset_of(k) for k in keys}
    return any(
        environment.rowset_of(arg.address) not in own
        for arg in sourced_function_arguments(concept, environment.partial_sources)
        if isinstance(arg, BuildConcept)
    )


def _aggregate_axis_members(
    concept: BuildConcept,
    environment: BuildEnvironment,
    aggregate_input_grain: frozenset[str],
    out_grain: frozenset[str],
    padded: bool = False,
) -> tuple[frozenset[str], frozenset[str]]:
    """The relation members an aggregate's inputs ride, split by how they
    apply: (members to widen its grouping grain by, `union join` axis its input
    stream pairs on).

    Widen by a member whose relation the `by` already names, so widening keeps
    its grain. Not a SUBSET axis the `by` names under no spelling: `sum(rs.amt)`
    by `customer_id` under `subset join rs.oid = order_id` sums per customer,
    not per order.

    A `union join` axis the `by` does not name pairs the input stream with
    every side's member, but the answer stays at the authored grain. Widening
    the grouping grain instead splits `stddev(quantity)` by `state` into one
    row per axis row, which no merge above can recombine."""
    widen: set[str] = set()
    coalesced: set[str] = set()
    coalescing = environment.domain_graph.coalescing_relation_members()
    # a NULL-absorbing argument is evaluated on every axis row, padded ones too
    # and so is any argument where the WHERE keeps a padded row
    absorbing = null_sensitive(concept) or padded
    # a `by` rename of a member (`a.k as k`) names the member's relation
    named = {
        c.address
        for address in out_grain
        if (grain_concept := environment.concepts.get(address)) is not None
        for c in through_renames([grain_concept])
    } | set(out_grain)
    for addr in _aggregate_relation_members(
        concept, environment, aggregate_input_grain
    ):
        relation = {addr} | _relation_mates(addr, environment)
        if relation & named:
            widen.add(addr)
        if relation & coalescing and (absorbing or not relation & named):
            coalesced |= relation
    return frozenset(widen), frozenset(coalesced)


def _scalar_of_materialized(
    concept: BuildConcept,
    materialized_roots: frozenset[str],
    environment: BuildEnvironment,
) -> bool:
    """A scalar over stored columns only (`plant_year::int` beside a summary
    storing `plant_year`): evaluated on the rows those columns arrive on, it
    adds no row identity of its own."""
    if concept.derivation != Derivation.BASIC or concept.lineage is None:
        return False
    arguments = concept.lineage.concept_arguments
    return bool(arguments) and all(
        argument.address in materialized_roots
        or _scalar_of_materialized(
            _resolved(argument, environment), materialized_roots, environment
        )
        for argument in arguments
    )


def _composite_relation_sibling_axes(
    addresses: frozenset[str], environment: BuildEnvironment
) -> frozenset[str]:
    """Members of sibling key groups completing a composite scoped relation.

    A FULL/union join on a composite key pairs rows on ALL its legs at once,
    so the joined row identity is every leg's axis. An aggregate whose inputs
    ride one leg (a presence probe over `customer_id`) still consumes rows at
    the FULL composite grain; deduping its input to just the touched leg
    collapses distinct `(customer, item)` pairs into one row per customer and
    undercounts.

    Only authored joins have legs: a global identity `merge` makes its two
    concepts one, so two unrelated merges sharing a namespace are not one
    composite relation."""
    groups = environment.scoped_join_key_groups
    if not groups:
        return frozenset()
    authored = environment.domain_graph.authored_join_members()
    group_sets = {
        canonical: {canonical, *members}
        for canonical, members in groups.items()
        if authored & {canonical, *members}
    }
    # A group's sides are its members' namespaces (a rowset handle's is its
    # rowset); two groups with the same sides are legs of ONE composite
    # relation (`union join a.x = b.x and a.y = b.y`), one FULL JOIN on all legs.
    sides_of = {
        canonical: frozenset(addr.rsplit(".", 1)[0] for addr in g)
        for canonical, g in group_sets.items()
    }
    out: set[str] = set()
    for canonical, group in group_sets.items():
        if not group & addresses:
            continue
        for other, other_group in group_sets.items():
            if other == canonical or sides_of[other] != sides_of[canonical]:
                continue
            out |= other_group
    return frozenset(out - addresses)


def _aggregate_input_grain(
    concept: BuildConcept, environment: BuildEnvironment, out_grain: frozenset[str]
) -> frozenset[str]:
    """The row grain an aggregate's inputs must have before aggregation.

    Every aggregate has one: the aggregate's output grouping grain plus the
    natural grain of each aggregate argument. Aggregates sharing this grain can
    share one input stream; aggregates with different input grains need
    separate streams.
    """
    if not isinstance(concept.lineage, BuildAggregateWrapper):
        return frozenset()
    input_grain: set[str] = set(out_grain)
    for arg in sourced_function_arguments(concept, environment.partial_sources):
        # Descend into inline expressions: `sum(case when ... then
        # web_sales.price else 0)` arrives as a Function, not a BuildConcept, so
        # walking only top-level concept args would miss its fact inputs. Two
        # aggregates over different facts at the same output grain would then
        # look identical and co-source into one raw fact-to-fact join before
        # aggregating (fan-out). A referenced inner aggregate or window has
        # already collapsed to its own grain and is consumed opaquely; a
        # rowset member is read at its rowset's identity, as a bare one is.
        if isinstance(arg, BuildConcept):
            sub_args = [arg]
            input_grain.update(_filtered_row_grain(arg))
        elif isinstance(arg, BuildConceptArgs):
            sub_args = [
                c
                for c in arg.concept_arguments
                if isinstance(c, BuildConcept)
                and (
                    c.derivation == Derivation.ROWSET
                    or c.derivation not in ROW_SHAPE_BARRIER_DERIVATIONS
                )
            ]
            # An inner aggregate is read at its own grain, as a bare one is
            # (`sum(s + 0)` is `sum(s)`), and a scalar of those keys on its
            # rows; that scalar's own (finer) grain would fan them out.
            inner_grain = _inner_aggregate_grain(arg)
            if inner_grain:
                input_grain.update(inner_grain)
                sub_args = [c for c in sub_args if not _function_of(c, inner_grain)]
        else:
            continue
        for sub in sub_args:
            grain_inputs = _walk_scoped_aggregate_grain_inputs(
                concept, sub, environment
            )
            if grain_inputs:
                input_grain.update(c.address for c in grain_inputs)
            elif (
                sub.purpose == Purpose.KEY
                and sub.derivation != Derivation.ROOT
                and sub.keys
            ):
                # Aggregating a DERIVED key ranges over the key's distinct
                # domain, not its host scan's rows: its authored grain is the
                # row grain of the scan that computes it, but its identity is
                # its defining keys (`array_agg(derived_key)`: one entry per
                # distinct defining key).
                input_grain.update(sub.keys)
            elif sub.grain:
                input_grain.update(sub.grain.components)
    # GLOBAL aggregates only: their whole population IS the joined axis, so a
    # composite relation's row identity must include every leg (the presence
    # sums over `union join a.k = b.k and a.e = b.e` dedup per (k, e) pair).
    # A dimension-grained aggregate reading one side's member keeps its own
    # input stream; widening it would re-shape isolated two-pass aggregate
    # CTEs.
    if input_grain and not out_grain and environment.scoped_join_key_groups:
        input_grain |= _composite_relation_sibling_axes(
            frozenset(input_grain), environment
        )
    return minimize_build_grain(environment, input_grain)


def _filtered_row_grain(concept: BuildConcept) -> set[str]:
    """A filtered derived value (`label ? amount > 4`) is one per row its
    condition tests, named or inline; a filtered column stays its key's. One an
    expression reads (`case when label ? ... is null`) is read at its key."""
    lineage = concept.lineage
    if (
        not isinstance(lineage, BuildFilterItem)
        or not isinstance(lineage.content, BuildConcept)
        or lineage.content.derivation != Derivation.BASIC
        or lineage.content.purpose == Purpose.KEY
        or lineage_crosses_row_shape_barrier(concept)
    ):
        return set()
    return {k for c in lineage.where.row_arguments for k in c.grain.components}


def _inner_aggregate_grain(arg: BuildConceptArgs) -> set[str]:
    return {
        key
        for c in arg.concept_arguments
        if c.derivation == Derivation.AGGREGATE
        for key in c.grain.components
    }


def _function_of(concept: BuildConcept, keys: set[str]) -> bool:
    """`concept` is fixed once `keys` are: a key, an aggregate `by` some of
    them (`SelectGrain.fixed_on_keys`), or a scalar of those."""
    if concept.address in keys or concept.canonical_address in keys:
        return True
    if not keys:
        return False
    if concept.derivation == Derivation.AGGREGATE:
        return set(concept.grain.components) <= keys
    if concept.derivation != Derivation.BASIC:
        return False
    return all(_function_of(c, keys) for c in concept.concept_arguments)


def _grain_off_its_readers(
    concept: BuildConcept, grain: frozenset[str], environment: BuildEnvironment
) -> frozenset[str]:
    """A set written in a select target's `?` claims that select's grain, the
    filtered column it gates among it (`select tree_id, city ? city in (<set>)
    as f`: the set's grain names `f`). The column reads the set, so it is no
    key of it: planned standalone at that grain, the set would ask for the
    column that asks for it (`Filters.value_is_no_finer_than_its_reader`).
    Beside that reader, neither is a column reading another set: planned at it,
    that set asks for this one's reader in turn (`Filters.sets_key_no_readers`,
    256563)."""
    sets_read = {
        address: lineage_existence_parts(reader)[0]
        for address in grain
        if (reader := environment.concepts.get(address)) is not None
    }
    readers = {a for a, sets in sets_read.items() if concept.address in sets}
    if readers:
        readers |= {a for a, sets in sets_read.items() if sets}
    return grain - readers if readers else grain


@dataclass(frozen=True)
class _NodeGrains:
    """The grain a concept's node outputs at, and an aggregate's input grain
    with the `union join` axis it pairs on."""

    out: frozenset[str]
    aggregate_input: frozenset[str]
    coalesced_axis: frozenset[str]
    # re-aggregated from a partial: it reads that partial's rows, not its
    # function's own arguments
    reaggregated: bool


def _node_grains(
    concept: BuildConcept, walk: _Walk, is_materialized_root: bool
) -> _NodeGrains:
    environment = walk.environment
    out_grain = frozenset(concept.grain.components) if concept.grain else frozenset()
    if concept.derivation == Derivation.FILTER and concept.address in walk.demanded:
        out_grain = _grain_off_its_readers(concept, out_grain, environment)
    if is_materialized_root:
        if _scalar_of_materialized(concept, walk.materialized_roots, environment):
            out_grain = frozenset()
        return _NodeGrains(out_grain, frozenset(), frozenset(), False)
    if derived_key(concept):
        # A derived key's values are its own grain, but the stream deriving it
        # holds one per input row, and pairs with its siblings on those rows'
        # keys (`crown2` by `cls` and `genus` joins back to the trees on both).
        out_grain = derived_key_inputs(concept, environment.concepts)
    out_grain = axis_scalar_reads(concept, environment) or out_grain
    if _scalar_of_materialized(concept, walk.materialized_roots, environment):
        out_grain = frozenset()
    if (
        concept.derivation == Derivation.AGGREGATE
        and environment.scoped_join_key_groups
    ):
        out_grain = _aggregate_authored_grain(concept, out_grain, environment)
    aggregate_input_grain = _aggregate_input_grain(concept, environment, out_grain)
    reaggregated = concept.address in environment.partial_sources
    # Under a STATEMENT-scoped join to a ROWSET, an aggregate whose inputs
    # ride the relation reads them per relation row: a `union join` axis pairs
    # its input stream, a relation the `by` names widens its grain. Global
    # `merge` identities pair INNER 1:1 and are excluded, as are GLOBAL
    # aggregates (empty/all_rows grain: presence counts stay one total row
    # over the joined relation, never per-axis).
    dimension_grain = {addr for addr in out_grain if addr != ALL_ROWS_ADDRESS}
    coalesced_axis: frozenset[str] = frozenset()
    # A global aggregate reads the joined axis too when its value there differs
    # from one side's: over a NULL-absorbing expression (`sum(coalesce(b.x,
    # -1))`), or over a member itself, which reads as the coalesced axis
    # (`count(b.k)` counts the axis, as `select b.k` projects it).
    if (
        concept.derivation == Derivation.AGGREGATE
        and (
            dimension_grain
            or (not reaggregated and null_sensitive(concept))
            or _aggregates_a_coalescing_member(concept, environment)
            or _where_keeps_padded_rows(concept, aggregate_input_grain, walk)
        )
        # A grouping()/grouping_id() identity is a key of its pass, not a row
        # reader: widening it from its own argument (a grouping key) names
        # columns the pass never groups (BinderException).
        and not is_grouping_identity(concept)
        and aggregate_input_grain
    ):
        widen, coalesced_axis = _aggregate_axis_members(
            concept,
            environment,
            aggregate_input_grain,
            out_grain,
            # a key test keeps the padded rows a count reads as 0; any other
            # aggregate is NULL on them, as off the side's own rows
            _where_reads_padding(
                concept,
                aggregate_input_grain,
                walk,
                False,
                joined_fd_closure(environment, out_grain | (concept.keys or set())),
            ),
        )
        out_grain |= widen
        aggregate_input_grain |= coalesced_axis
    return _NodeGrains(out_grain, aggregate_input_grain, coalesced_axis, reaggregated)
