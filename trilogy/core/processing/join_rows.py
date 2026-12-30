"""What a join's sides hold row by row: preserved sources, a key's complete
domain, partial bindings, span padding, and the narrowings applied after
the walk (covered and unpadded joins, outer-null status)."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Callable, Collection, Mapping, Sequence
from collections.abc import Set as AbstractSet
from dataclasses import replace

from trilogy.constants import (
    RECURSIVE_GATING_CONCEPT,
)
from trilogy.core.domain_edges import ResolvedRelation
from trilogy.core.domain_graph import DomainGraph
from trilogy.core.enums import (
    Derivation,
    JoinType,
    Modifier,
    Purpose,
    SourceType,
)
from trilogy.core.graph_models import address_node, datasource_node, node_address
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.conditions import BoolExpr, BuildComparison
from trilogy.core.models.build.datasource import BuildDatasource
from trilogy.core.models.build.environment import (
    BuildEnvironment,
)
from trilogy.core.models.build.functional_dependency import (
    strict_fd_closure,
)
from trilogy.core.models.execute.datasource import QueryDatasource, SourceJoin
from trilogy.core.models.execute.joins import Join
from trilogy.core.models.execute.pairs import ConceptPair, preserved_key_pairs
from trilogy.core.models.execute.sources import UnnestJoin
from trilogy.core.processing.join_key_groups import (
    axis_scalar_reads,
    is_coalescing_axis,
)
from trilogy.core.processing.null_provenance import (
    provenance,
    side_nullable,
)
from trilogy.core.processing.utility import (
    PADS_LEFT_JOIN_TYPES,
    PADS_RIGHT_JOIN_TYPES,
    applied_atoms,
    join_left_sources,
    joined_right_ids,
    left_deep_joins,
    padded_before,
    padded_by,
    unpadded_join_type,
)

from .join_facts import (
    DIRECTIONAL_OUTER_JOIN_TYPES,
    OUTER_JOIN_TYPES,
    DataSource,
    JoinFacts,
    JoinOrderOutput,
    SideFacts,
    _MergePadding,
)


def compute_outer_null_status(
    joins: list[SourceJoin | UnnestJoin],
) -> dict[str, int]:
    """Score how often each datasource is null-extended by outer joins. A
    padded right side scores past every source it is joined from: down a
    chain of LEFT joins each side can only lose rows the earlier ones carry."""
    score: dict[str, int] = defaultdict(int)
    for join, left in left_deep_joins(joins):
        padded = padded_by(join, left)
        for identifier in padded:
            score[identifier] += 1
        right = join.right.identifier
        if right in padded and join.join_type not in PADS_LEFT_JOIN_TYPES:
            score[right] = max(
                score[right],
                1
                + max(
                    (score[s.identifier] for s in join_left_sources(join)), default=0
                ),
            )
    return score


def prune_outer_join_pairs(joins: list[SourceJoin | UnnestJoin]) -> None:
    """Drop redundant duplicate-key pairs from directional outer joins: a
    left side no earlier join pads equals the key on every row, so the
    others' pairs only bloat the coalesce. With every left side padded the
    coalesce IS the key, and all pairs stay. A join keyed off other lefts
    than it was typed against keeps no type of its own to restore: the left
    walked first, now pruned, decided it (`restore_unpadded_joins`)."""
    for join, _, padded in padded_before(joins):
        if join.pairs and join.join_type in DIRECTIONAL_OUTER_JOIN_TYPES:
            kept = preserved_key_pairs(join.pairs, padded, _pair_source)
            if len(kept) < len(join.pairs):
                join.own_type = None
            join.pairs = kept


def restore_unpadded_joins(joins: list[SourceJoin | UnnestJoin]) -> None:
    """A join widened to keep the rows an earlier join padded takes back its
    own type once narrowing made every such earlier join pad nothing: the
    widening only held rows that no longer arrive. A side it keeps is one
    both its own type and its narrowed one keep: a WHERE that dropped the
    right's unmatched rows from the widened FULL drops them from a RIGHT the
    walk planned on a covered left too."""
    for join, _, padded in padded_before(joins):
        own = join.own_type
        if own is None or own == join.join_type or own not in _TYPED:
            continue
        if join.join_type not in OUTER_JOIN_TYPES:
            continue
        lefts = {source.identifier for source in join_left_sources(join)}
        if not lefts & padded:
            join.join_type = unpadded_join_type(
                join.join_type,
                own not in PADS_LEFT_JOIN_TYPES,
                own not in PADS_RIGHT_JOIN_TYPES,
            )


_TYPED = frozenset({JoinType.INNER, *OUTER_JOIN_TYPES})


def _pair_source(pair: ConceptPair) -> str:
    return pair.node.identifier


def _pads_for_different_members(
    left: SideFacts,
    right: SideFacts,
    keys: set[str],
    families: Mapping[str, str] | None = None,
) -> bool:
    """Both sides NULL the connecting keys to carry extension members, and of
    different ``~`` spans: a product never sold beside a user who never
    ordered. Those NULLs name nothing in common, so pairing them invents a
    (product, user) row; each side's padding has to survive on its own.

    `families` spells the arm keys of one merged attribute as the attribute:
    each arm's undated rows are its NULL group, which the arms share."""
    if not (left.span_padding and right.span_padding):
        return False
    families = families or {}

    def spans(side: SideFacts) -> frozenset[str]:
        return frozenset(
            families.get(span, span)
            for key in keys
            for span in side.span_padding.get(key, frozenset())
        )

    left_spans, right_spans = spans(left), spans(right)
    return bool(left_spans and right_spans and left_spans.isdisjoint(right_spans))


def _passed_all(atoms: Sequence[BoolExpr], of: Sequence[BoolExpr]) -> bool:
    return all(any(a == b for b in atoms) for a in of)


def _full_keys(left: str, right: str, keys: set[str], facts: JoinFacts) -> set[str]:
    """The FULL-declared keys of a pair, bar EQUAL keys both sides carry
    every value of: those pair as any key does."""
    both = facts.side(left).complete_equal & facts.side(right).complete_equal
    return keys & facts.full_join_keys - both


def _covered_sides(
    left: str, right: str, keys: set[str], facts: JoinFacts
) -> list[bool]:
    """Each side (True for the left) every row of which has a partner on the
    other: each key the pair joins on that the side binds `~` is covered
    (`JoinFacts.covered`), and so is the whole ON, or the covering side's
    grain, made of covered keys, determines the rest. A FULL-declared key
    (`full_join_keys`) keeps both sides' rows whatever they bind, unless it is
    an EQUAL key (`equal_keys`): one value space, so a side the graph puts
    within the other's is covered as under any declared relation; or the
    graph proves the side within the other's anyway (`proven_covered`). Off
    their own rowset boundary only: a handle is complete for itself, not for
    a domain the declaration merges it into."""
    full = _full_keys(left, right, keys, facts)
    vetoed = full - facts.equal_keys
    out = []
    for sub_is_left in (True, False):
        sub, sup = (left, right) if sub_is_left else (right, left)
        covered = {
            k
            for k in keys
            if (sub, sup, k) in facts.covered
            and not (k in full and (sub, sup, k) in facts.boundary_covered)
            and (k not in vetoed or (sub, sup, k) in facts.proven_covered)
        }
        if vetoed - covered:
            continue
        if not covered or keys & facts.side(sub).partials - covered:
            continue
        sup_facts = facts.side(sup)
        if keys == covered or (
            bool(sup_facts.grain)
            and sup_facts.grain <= covered
            and keys <= sup_facts.determined | sup_facts.grain
        ):
            out.append(sub_is_left)
    return out


def narrow_covered_joins(
    joins: list[SourceJoin | UnnestJoin], datasets: Sequence[DataSource]
) -> None:
    """The cover proof (`Join.covers`) read once a WHERE has narrowed the
    joins before: a LEFT whose ON reads only covered sides no earlier join
    pads, or a RIGHT whose ON reads one side its right is covered by, every
    row of which is still in the stream, keeps no unmatched row. The walk
    types each join before the WHERE says which side an earlier FULL keeps,
    so a `union join` stream the WHERE cut to its covered side reads here."""
    streams = {id(join): left for join, left in left_deep_joins(joins)}
    padded: set[str] = set()
    for index, join in enumerate(joins):
        if not isinstance(join, Join):
            continue
        if (
            join.covers
            and join.pairs
            and _covered_join(join, padded, joins[:index], datasets)
        ):
            if join.join_type == JoinType.LEFT_OUTER:
                join.matched_left = True
            else:
                join.matched_right = True
            join.join_type = JoinType.INNER
        padded |= padded_by(join, streams[id(join)])


def _covered_join(
    join: Join,
    padded: set[str],
    prior: list[SourceJoin | UnnestJoin],
    datasets: Sequence[DataSource],
) -> bool:
    right = join.right.identifier
    nodes = {pair.node.identifier for pair in join.pairs}
    if join.join_type == JoinType.LEFT_OUTER:
        return not nodes & padded and all((n, right) in join.covers for n in nodes)
    if join.join_type != JoinType.RIGHT_OUTER or len(nodes) != 1:
        return False
    node = next(iter(nodes))
    return (right, node) in join.covers and node in preserved_sources(
        list(datasets), prior
    )


def _join_bases(ds: QueryDatasource) -> list[str]:
    right = joined_right_ids(ds.joins)
    return [sub.identifier for sub in ds.datasources if sub.identifier not in right]


def get_modifiers(
    left_concept: BuildConcept,
    right_concept: BuildConcept,
    left: DataSource | None,
    right: DataSource | None,
    anchored: bool = True,
    applied: Sequence[BoolExpr] = (),
    keys: Collection[str] = (),
) -> list[Modifier]:
    """Use null-safe equality only when both exposed join keys can be NULL.

    Asymmetric padding is the exception: when one side's NULLs are outer-join
    extension (absence) and the other's are values, they name nothing in
    common and null-safe equality cross-joins them. Both sides extended is the
    ordinary case again: the padding shares provenance, so those rows pair,
    as long as a solid key of the join says which padded row is which
    (`anchored`), both sides' rows passed the same filters, the ones the
    merge itself applies (`applied`) included, or one totals the other's rows
    by the join's `keys` (`_totals_rows_of`)."""
    if not (side_nullable(left_concept, left) and side_nullable(right_concept, right)):
        return []
    assert left is not None and right is not None
    values = provenance(left).values(left_concept)
    if values != provenance(right).values(right_concept):
        return []
    if (
        not values
        and not anchored
        and not _same_filters(left, right, applied)
        and not _totals_rows_of(right, keys, left)
        and not _totals_rows_of(left, keys, right)
    ):
        return []
    return [Modifier.NULLABLE]


def _same_filters(
    left: DataSource, right: DataSource, applied: Sequence[BoolExpr] = ()
) -> bool:
    """Whether both sides' rows passed the same filters. A padded NULL names
    no member, so a pairing on it does not restrict either side: a lookup
    that skipped the WHERE pairs every padded row it has (each customer with
    no order, of any nation) with the other side's."""
    return _same_atoms(
        [*applied_atoms(left), *applied], [*applied_atoms(right), *applied]
    )


def _totals_rows_of(total: DataSource, keys: Collection[str], rows: DataSource) -> bool:
    """`total` groups rows of the tables `rows` reads, and the join holds its
    grain (`max(x) by pop` beside the trees of `x > 6`): it has one row per
    group, the NULL one included, and nothing fans out."""
    grain = total.grain.components
    totalled, read = leaf_tables(total), leaf_tables(rows)
    return (
        isinstance(total, QueryDatasource)
        and total.group_required
        and bool(grain)
        and grain <= set(keys)
        and (totalled <= read or read <= totalled)
    )


def _same_atoms(lefts: Sequence[BoolExpr], rights: Sequence[BoolExpr]) -> bool:
    return all(any(a == b for b in rights) for a in lefts) and all(
        any(a == b for b in lefts) for a in rights
    )


def leaf_tables(source: DataSource) -> frozenset[str]:
    out: set[str] = set()
    stack = [source]
    while stack:
        current = stack.pop()
        if isinstance(current, QueryDatasource):
            stack.extend(current.datasources)
        else:
            out.add(current.identifier)
    return frozenset(out)


def preserved_sources(
    datasets: Sequence[DataSource],
    joins: list[SourceJoin | UnnestJoin],
    declared_only: bool = False,
) -> set[str]:
    """Identifiers of the sources whose every row survives the join tree.
    Joins are left-deep: a join that does not preserve its left side drops
    rows of everything joined so far, and an UNNEST can drop rows too. A
    right the join does not preserve keeps every row all the same when each
    has a partner (`_partners_every_right_row`). Under `declared_only` that
    takes a right binding the key `~`: a complete binding beside another
    complete one is no promise that each of the other's rows finds a partner,
    and neither is a match the twins proved (`matched_left`/`matched_right`)."""
    right_ids = joined_right_ids(joins)
    alive = {ds.identifier for ds in datasets if ds.identifier not in right_ids}
    for join in joins:
        if not isinstance(join, Join):
            alive = set()
            continue
        right_kept = (
            join.join_type in PADS_LEFT_JOIN_TYPES
            or not declared_only
            and join.matched_right
            or _partners_every_right_row(join, alive, declared_only)
        )
        left_kept = join.join_type in PADS_RIGHT_JOIN_TYPES or (
            not declared_only and join.matched_left
        )
        if not left_kept:
            alive = set()
        if right_kept:
            alive.add(join.right.identifier)
    return alive


def _partners_every_right_row(
    join: Join, alive: set[str], declared_only: bool = False
) -> bool:
    """A join from lefts whose every row survives and which hold each key's
    whole domain: every right row with a key has a partner, so only a NULL key
    on the right drops one (`trees LEFT JOIN ~species`). On several keys the
    right binds each `~`, the per-key subsets the author declared
    (`launches ~vehicle_name, ~vehicle_variant` beside the vehicles)."""
    pairs = join.pairs or []
    if not pairs:
        return False
    nullable = {c.address for c in join.right.nullable_concepts}
    return all(
        pair.node.identifier in alive
        and complete_key_domain(pair.node, pair.left.address)
        and pair.right.address not in nullable
        and (
            (len(pairs) == 1 and not declared_only)
            or _binds_partial(join.right, pair.right.address)
        )
        for pair in pairs
    )


def _narrowed_sources(joins: list[SourceJoin | UnnestJoin]) -> set[str]:
    """Sources a join keeps only where a partner binding the key `~` has a
    row: a customer table INNER (or padded) beside `~` sales keeps the
    customers who bought, so every column read off it alone holds a subset
    of its values. A join preserving the source keeps them all, and a source
    binding the key `~` itself is already partial on it."""
    out: set[str] = set()
    for join in joins:
        if not isinstance(join, Join):
            continue
        right_kept = join.matched_right or join.join_type in PADS_LEFT_JOIN_TYPES
        left_kept = join.matched_left or join.join_type in PADS_RIGHT_JOIN_TYPES
        for pair in join.pairs or []:
            right = _binds_partial(join.right, pair.right.address)
            left = _binds_partial(pair.node, pair.left.address)
            # two `~` bindings cover their own subsets; neither narrows the other
            if right and not left and not left_kept:
                out.add(pair.node.identifier)
            if left and not right and not right_kept:
                out.add(join.right.identifier)
    return out


def _binds_partial(source: DataSource, address: str) -> bool:
    return any(c.address == address for c in source.partial_concepts)


def merge_partial_addresses(
    datasets: Sequence[DataSource],
    joins: list[SourceJoin | UnnestJoin],
    outputs: list[BuildConcept],
    subsets: AbstractSet[str] = frozenset(),
) -> set[str]:
    """Output addresses a merge binds partially, from its sides' own stamps
    and the resolved join types. A fully preserved side binding the address
    (or a pseudonym of it that is no declared subset) complete makes it complete (the merge coalesces every present member);
    with no such side the rows come from the matched intersection, so any
    partial binding keeps the address partial."""
    preserved = preserved_sources(datasets, joins)
    narrowed = _narrowed_sources(joins)
    bound = [
        (
            ds.identifier in preserved,
            {c.address for c in ds.output_concepts},
            {c.address for c in ds.partial_concepts}
            | (
                {c.address for c in ds.output_concepts}
                if ds.identifier in narrowed
                else set()
            ),
        )
        for ds in datasets
    ]
    out: set[str] = set()
    for concept in outputs:
        address = concept.address
        # a side binding a pseudonym binds the address: a `subset join`'s
        # handle renders off the superset side's column
        names = {address} | (concept.pseudonyms - subsets)
        sides = [
            (kept, not (output - partial) & names)
            for kept, output, partial in bound
            if output & names
        ]
        if not sides:
            continue
        kept_sides = [partial for kept, partial in sides if kept]
        if kept_sides:
            if all(kept_sides):
                out.add(address)
        elif any(partial for _, partial in sides):
            out.add(address)
    return out


def complete_key_domain(
    ds: DataSource,
    address: str,
    rowset_boundaries: bool = False,
    relation_stamps: Collection[str] = frozenset(),
    declared_only: bool = False,
    aliases: frozenset[str] = frozenset(),
) -> bool:
    """Whether this source carries every value of ``address``: an unfiltered
    scan binding it complete, or an unfiltered, unlimited read keeping every
    row of one (a group over it, a join preserving it).

    The plan-time half of the optimizer's subset proof
    (``_pair_side_fully_matches``): a `~` binding joined to this side has a
    partner for every row. With `rowset_boundaries`, a rowset's boundary
    carries every value of its own handles (`_rowset_boundary`); not of a
    domain an EQUAL declaration merges a handle into. `relation_stamps` are
    the subset ends of declared relations: a read stamps one `~` for the
    relation, not for the rows it holds, so only its leaves and joins say,
    and a leaf only by a `~` authored on its column.
    `declared_only` keeps a joined source only where its join type or a
    declared subset does (`preserved_sources`). `aliases` are spellings the
    domain graph puts ``address`` within: a read carrying every value of one
    carries every value of ``address``."""
    names = aliases | {address}
    stamped = {c.address for c in ds.partial_concepts} & names
    if isinstance(ds, BuildDatasource):
        return (
            not stamped - (set(relation_stamps) - ds.column_level_partial_addresses)
            and ds.where is None
            and ds.non_partial_for is None
            and any(c.address in names for c in ds.output_concepts)
        )
    if stamped - set(relation_stamps):
        return False
    if ds.limit is not None:
        return False
    seed = _recursion_seed(ds)
    if seed is not None:
        return _walk_carries(ds, seed, names, rowset_boundaries, relation_stamps)
    if ds.condition is not None:
        return False
    if rowset_boundaries and _rowset_boundary(ds, address):
        return True
    unnests = [j for j in ds.joins if isinstance(j, UnnestJoin)]
    if unnests and len(unnests) == len(ds.joins) and len(ds.datasources) == 1:
        lists = _unnested_list(unnests, address)
        if lists is not None:
            return _carries_every_value(
                ds.datasources[0], lists, rowset_boundaries, relation_stamps, True
            )
    preserved = preserved_sources(ds.datasources, ds.joins, declared_only)
    return any(
        sub.identifier in preserved
        and complete_key_domain(
            sub, address, rowset_boundaries, relation_stamps, declared_only, aliases
        )
        for sub in ds.datasources
    )


def _recursion_seed(ds: QueryDatasource) -> DataSource | None:
    """The seed of the recursion whose finished walks `ds` keeps: the gate
    picks the one row each seed row's walk ends on, so it restricts no seed
    value."""
    gate = ds.condition
    if not (
        isinstance(gate, BuildComparison)
        and isinstance(gate.left, BuildConcept)
        and gate.left.name == RECURSIVE_GATING_CONCEPT
        and len(ds.datasources) == 1
    ):
        return None
    recursion = ds.datasources[0]
    if (
        not isinstance(recursion, QueryDatasource)
        or recursion.source_type != SourceType.RECURSIVE
        or len(recursion.datasources) != 1
    ):
        return None
    return recursion.datasources[0]


def _walk_carries(
    ds: QueryDatasource,
    seed: DataSource,
    names: frozenset[str],
    rowset_boundaries: bool,
    relation_stamps: Collection[str],
) -> bool:
    """A finished walk carries what its seed rows do, and a recursive value's
    domain is its image over them: the walk reads its edge column off the
    same rows, so only the seed's start column must be complete."""
    concept = next((c for c in ds.output_concepts if c.address in names), None)
    if concept is None:
        return False
    if concept.derivation == Derivation.RECURSIVE:
        concept = concept.concept_arguments[0]
    return _carries_every_value(seed, concept, rowset_boundaries, relation_stamps)


def _unnested_list(unnests: list[UnnestJoin], address: str) -> BuildConcept | None:
    """The list a source that only unnests reads into the element `address`:
    every element of every list read comes out, so the elements are complete
    when the lists are. An owner whose list is empty or NULL drops out, so
    nothing else read there is. The lists count only where the join types or
    a declared subset keep them: a list read INNER beside the trees keeps no
    treeless species', whatever the trees' complete binding claims
    (`test_unnest_filter_laws::test_element_pairs_with_the_row_it_expands`)."""
    for join in unnests:
        if any(c.address == address for c in join.concepts):
            target = join.object_to_unnest
            return target if isinstance(target, BuildConcept) else None
    return None


def _rowset_boundary(ds: QueryDatasource, address: str) -> bool:
    """`ds` renames a rowset's body into the handle `address`: its rows are
    the body's, 1:1, so it carries every value of the handle by construction
    (the body's WHERE defines the domain rather than filtering one)."""
    handle = next((c for c in ds.output_concepts if c.address == address), None)
    return (
        handle is not None
        and handle.derivation == Derivation.ROWSET
        and not any(
            c.address == address for sub in ds.datasources for c in sub.output_concepts
        )
    )


def _keyless_metric_grain(ds: DataSource) -> bool:
    """Every grain component is a metric this source emits with no keys."""
    output_by_addr = {c.address: c for c in ds.output_concepts}
    return all(
        (c := output_by_addr.get(component)) is not None
        and c.purpose == Purpose.METRIC
        and not c.keys
        for component in ds.grain.components
    )


def _span_spellings(
    spans: frozenset[str],
    environment: BuildEnvironment,
    witnessed: Mapping[str, str] | None = None,
) -> dict[str, str]:
    """Every address a join pair can spell one of `spans` with -> one name for
    it. A scoped join substitutes its canonical for the member bound `~`
    (`subset join pr.item.sk = ss.item.sk` keys the join on `ss.item.sk`); a
    rowset body pads under its own spelling of the handle the plan reads
    (`witnessed`), and a spelling the plan itself uses keeps its own name."""
    out = {span: span for span in spans}
    for canonical, members in environment.scoped_join_key_groups.items():
        group = {canonical, *members}
        if group & spans:
            out.update(dict.fromkeys(group, canonical))
    for below, handle in (witnessed or {}).items():
        out.setdefault(below, out.get(handle, handle))
    # a span that is a property names the same members as its dimension's key
    for span in sorted(spans):
        concept = environment.concepts.get(span)
        keys = concept.keys if concept else None
        if keys and len(keys) == 1:
            out.setdefault(next(iter(keys)), out[span])
    return out


def _span_padding_matrix(
    ds_node_map: dict[str, DataSource],
    nullables: Mapping[str, frozenset[str]],
    spellings: dict[str, str],
    canon_node: Callable[[str], str],
) -> dict[str, dict[str, frozenset[str]]]:
    """Per side, per nullable key: the spans (as `held_spans` spells them)
    whose extension rows NULL it."""
    out: dict[str, dict[str, frozenset[str]]] = {}
    for ds_node, datasource in ds_node_map.items():
        by_key: dict[str, set[str]] = defaultdict(set)
        for spelling in sorted(spellings):
            for address in provenance(datasource).padded_by(frozenset({spelling})):
                by_key[canon_node(address)].add(canon_node(spellings[spelling]))
        out[ds_node] = {
            key: frozenset(found)
            for key, found in by_key.items()
            if key in nullables[ds_node]
        }
    return out


def _merge_paddings(
    joins: list[JoinOrderOutput], facts: JoinFacts
) -> list[list[_MergePadding]]:
    """The padding each join adds for the regions of a side it pairs with: a
    LEFT pads its right for each left holding any, a RIGHT pads every side
    already joined for the right's; a FULL does both."""
    out: list[list[_MergePadding]] = []
    joined: set[str] = set()
    for join in joins:
        joined |= join.lefts | ({join.left} if join.left else set())
        added: list[_MergePadding] = []
        if join.type in PADS_RIGHT_JOIN_TYPES:
            added += [
                _MergePadding(
                    padded=frozenset({join.right}),
                    host=left,
                    spans=facts.side(left).held_spans,
                    keys={left: keys, join.right: keys},
                    absent={join.right},
                )
                for left, keys in sorted(join.keys.items())
                if facts.side(left).held_spans
            ]
        if join.type in PADS_LEFT_JOIN_TYPES and facts.side(join.right).held_spans:
            added.append(
                _MergePadding(
                    padded=frozenset(joined),
                    host=join.right,
                    spans=facts.side(join.right).held_spans,
                    keys={
                        **join.keys,
                        join.right: set().union(*join.keys.values()),
                    },
                    absent=set(joined),
                )
            )
        out.append(added)
        joined.add(join.right)
    return out


def _region_padded_sides(
    paddings: list[list[_MergePadding]],
) -> dict[str, frozenset[str]]:
    """Each side an earlier join of the merge null-extends, with the region
    spans the side preserved over it holds: the side's columns are NULL on
    those regions' rows in the joined stream, whatever the side says of
    itself."""
    padded: dict[str, frozenset[str]] = defaultdict(frozenset)
    for padding in (p for added in paddings for p in added):
        for side in padding.padded:
            padded[side] |= padding.spans
    return {side: held for side, held in padded.items() if held}


def _planned_pair_nodes(
    columns: Mapping[str, frozenset[str]],
    planned_pairs: Mapping[frozenset[str], frozenset[str]],
    environment: BuildEnvironment,
) -> tuple[dict[frozenset[str], frozenset[str]], dict[frozenset[str], frozenset[str]]]:
    """`planned_pairs` (datasource identifiers -> addresses) in the merge's
    spelling: a pair's keys are the columns both sides hold of the classes the
    plan pairs them on; its gaps, those only one side holds, the keys do not
    determine and a third side holds."""
    held = frozenset().union(*columns.values())
    roots = environment.address_roots(
        {node_address(node) for node in held}
        | frozenset().union(*planned_pairs.values())
    )
    out: dict[frozenset[str], frozenset[str]] = {}
    gaps: dict[frozenset[str], frozenset[str]] = {}
    for pair, keys in planned_pairs.items():
        planned = {roots.get(address, address) for address in keys}
        sides = [
            columns.get(datasource_node(identifier), frozenset()) for identifier in pair
        ]
        nodes = frozenset(datasource_node(identifier) for identifier in pair)
        both = frozenset.intersection(*sides)
        either = frozenset().union(*sides)
        out[nodes], gap = (
            frozenset(
                node
                for node in group
                if roots.get(node_address(node), node_address(node)) in planned
            )
            for group in (both, either - both)
        )
        determined = strict_fd_closure(
            environment, [node_address(node) for node in out[nodes]]
        )
        # only a third side holding the key can close the gap
        others = frozenset().union(
            *(cols for side, cols in columns.items() if side not in nodes)
        )
        gaps[nodes] = frozenset(
            node for node in gap & others if node_address(node) not in determined
        )
    return out, gaps


def _complete_equal(
    datasource: DataSource,
    equal_nodes: set[str],
    canon_node: Callable[[str], str],
    graph: DomainGraph,
) -> frozenset[str]:
    """The EQUAL-declared keys `datasource` carries every value of: a join on
    one between two such sides keeps every row of both, and a read of one
    spelling renamed into another carries what it read."""
    return frozenset(
        node
        for c in datasource.output_concepts
        if (node := canon_node(c.address)) in equal_nodes
        and _carries_every_value(datasource, c, graph=graph)
    )


def _wider_spellings(concept: BuildConcept, graph: DomainGraph) -> frozenset[str]:
    """Spellings the domain graph puts `concept` within: a read carrying every
    value of one carries every value of `concept` (`launch_info.id` read as
    `payload_launch_id` under `merge payload_launch_id into ~id`)."""
    return frozenset(
        s
        for s in concept.all_spellings
        if graph.relation(concept.address, s) in _WITHIN
    )


_COMPLETENESS_TRANSFERRING = (Derivation.BASIC, Derivation.ROWSET)


def _carries_every_value(
    datasource: DataSource,
    concept: BuildConcept,
    rowset_boundaries: bool = False,
    relation_stamps: Collection[str] = frozenset(),
    declared_only: bool = False,
    graph: DomainGraph | None = None,
) -> bool:
    """`complete_key_domain`, through BASIC and ROWSET lineage: a derived
    key's domain is the image of its inputs', and a handle's the image of its
    content over the body's rows, so a body reading every row of a complete
    binding carries it whole. With `graph`, a read of a spelling the graph
    puts a key within counts for the key (`_wider_spellings`)."""
    if complete_key_domain(
        datasource,
        concept.address,
        rowset_boundaries,
        relation_stamps,
        declared_only,
        _wider_spellings(concept, graph) if graph else frozenset(),
    ):
        return True
    if concept.derivation not in _COMPLETENESS_TRANSFERRING:
        return False
    args = concept.concept_arguments
    return bool(args) and all(
        _carries_every_value(
            datasource, arg, rowset_boundaries, relation_stamps, declared_only, graph
        )
        for arg in args
    )


_WITHIN = (ResolvedRelation.SUBSET, ResolvedRelation.EQUAL)


def _declared_subset_keys(environment: BuildEnvironment) -> frozenset[str]:
    """Every key a declared `subset` relation names, member or anchor."""
    graph = environment.domain_graph
    return frozenset(
        address
        for member, anchor in graph.declared_subset_pairs()
        for address in (member, anchor, graph.canonical(anchor))
    )


def _canon_node(canonical: Mapping[str, str], address: str) -> str:
    return address_node(canonical.get(address, address))


def _canonical_roots(
    datasources: Sequence[DataSource], environment: BuildEnvironment
) -> dict[str, str]:
    """Each pseudonym class is one graph node, named by a source's own output."""
    return environment.address_roots(
        {
            concept.address
            for datasource in datasources
            for concept in datasource.output_concepts
            if concept.address not in datasource.hidden_concepts
        }
    )


def _with_span_padding(
    sides: dict[str, SideFacts],
    ds_node_map: dict[str, DataSource],
    spellings: dict[str, str],
    canon_node: Callable[[str], str],
) -> dict[str, SideFacts]:
    """Beside the region contract: a FULL join between two families' padding
    must not pair NULL with NULL null-safely."""
    if sum(1 for side in sides.values() if side.nullables) <= 1:
        return sides
    matrix = _span_padding_matrix(
        ds_node_map,
        {ds_node: side.nullables for ds_node, side in sides.items()},
        spellings,
        canon_node,
    )
    return {
        ds_node: replace(side, span_padding=matrix.get(ds_node, {}))
        for ds_node, side in sides.items()
    }


def _full_join_nodes(
    datasources: Sequence[DataSource],
    environment: BuildEnvironment,
    canon_node: Callable[[str], str],
) -> set[str]:
    keys = {canon_node(a) for a in environment.domain_graph.outer_relation_keys()}
    if not keys:
        return keys
    # a scalar of a coalescing axis pairs its arms as the axis does
    return keys | {
        canon_node(c.address)
        for datasource in datasources
        for c in datasource.output_concepts
        if any(
            is_coalescing_axis(axis, environment)
            for axis in axis_scalar_reads(c, environment)
        )
    }


def _with_complete_equal(
    sides: dict[str, SideFacts],
    ds_node_map: dict[str, DataSource],
    equal_nodes: set[str],
    canon_node: Callable[[str], str],
    graph: DomainGraph,
) -> dict[str, SideFacts]:
    if not equal_nodes:
        return sides
    return {
        ds_node: replace(
            side,
            complete_equal=_complete_equal(
                ds_node_map[ds_node], equal_nodes, canon_node, graph
            ),
        )
        for ds_node, side in sides.items()
    }
