"""A twin's cover: whether one side's key rows cover its twin's."""

from __future__ import annotations

from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass, field

from trilogy.core.domain_graph import DomainGraph
from trilogy.core.enums import (
    BooleanOperator,
    Derivation,
    JoinType,
    Modifier,
    SourceType,
)
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.condition_atoms import (
    CONDITION_TYPES,
    decompose_condition,
)
from trilogy.core.models.build.condition_null_proofs import non_null_proofs
from trilogy.core.models.build.conditions import (
    BoolExpr,
    BuildConditional,
    BuildParenthetical,
)
from trilogy.core.models.build.datasource import BuildDatasource
from trilogy.core.models.execute.datasource import QueryDatasource, SourceJoin
from trilogy.core.models.execute.joins import Join
from trilogy.core.models.execute.sources import UnnestJoin
from trilogy.core.processing.condition_absence import zero_rejections
from trilogy.core.processing.null_provenance import side_nullable
from trilogy.core.processing.utility import (
    PADS_LEFT_JOIN_TYPES,
    PADS_RIGHT_JOIN_TYPES,
    joined_right_ids,
    padded_sources,
    set_sources,
)

from .join_facts import DataSource, SideFacts
from .join_key_carries import _Carries, _computed_unpadded
from .join_rows import _join_bases, _passed_all, get_modifiers


def _computes(ds: QueryDatasource, address: str) -> bool:
    """`ds` emits `address` and no source under it does: it derives it."""
    return any(c.address == address for c in ds.output_concepts) and not any(
        c.address == address for sub in ds.datasources for c in sub.output_concepts
    )


@dataclass(frozen=True)
class _CoverScan:
    """What `_covered_keys` reads of every ordered pair of sides."""

    sides: Mapping[str, SideFacts]
    nodes: Mapping[str, DataSource]
    concepts: Mapping[tuple[str, str], BuildConcept]
    graph: DomainGraph
    carries: _Carries
    vetoed: set[str]
    declared: frozenset[str]
    scoped_keys: frozenset[str]
    vetoed_nodes: frozenset[str]


@dataclass(frozen=True)
class _Covers:
    """`_covered_keys`' entries, filled pair by pair."""

    out: set[tuple[str, str, str]] = field(default_factory=set)
    boundary: set[tuple[str, str, str]] = field(default_factory=set)
    proven: set[tuple[str, str, str]] = field(default_factory=set)
    gated: set[tuple[str, str, str]] = field(default_factory=set)
    through: set[tuple[str, str, str]] = field(default_factory=set)


def _cover_twin(
    scan: _CoverScan, covers: _Covers, sub: str, sup: str, key: str, related: bool
) -> None:
    """One concept bound complete on both sides."""
    sides, carries = scan.sides, scan.carries
    if (
        _twins(key, sub, sup, sides, carries, related)
        or _within_stream(key, sub, sup, sides, carries)
        or _joined_within(key, sub, sup, sides, carries)
    ):
        covers.out.add((sub, sup, key))
    elif _gated_twins(key, sub, sup, sides, carries):
        covers.gated.add((sub, sup, key))


def _twins(
    key: str,
    a: str,
    b: str,
    sides: Mapping[str, SideFacts],
    carries: _Carries,
    related: bool,
) -> bool:
    """Two reads of one concept that each carry every value of it, and NULL it
    alike: on no row, or only as a value (a `?` column), which the pair
    matches null-safely (`get_modifiers`). Every row of either has a partner
    on the other. A NULL group is no value of the domain, so only a declared
    relation (`related`) or reading the same rows (`same_rows`) says both
    sides hold it. The plan-time half of the optimizer's twin key sets
    (`_pair_key_sets_equivalent`); `_one_read` is its filter-chain half."""
    if key in sides[b].partials:
        return False
    if _one_read(key, a, b, sides, carries):
        return True
    return (
        _null_alike(key, sides[a], sides[b])
        and (
            related
            or key not in sides[a].nullables | sides[b].nullables
            or carries.same_rows(a, b)
        )
        and carries(a, key)
        and carries(b, key)
    )


def _within_stream(
    key: str, sub: str, sup: str, sides: Mapping[str, SideFacts], carries: _Carries
) -> bool:
    """Both sides read the key off one table whose every row their filters
    pass each still holds (`_one_value_set`), and `sub` passed every filter
    `sup` did: each value of `sub` is one of `sup`'s. A filtered read beside
    an unfiltered group of the same table. No row is inferred from a complete
    binding, which a `?` key does not promise
    (`test_multi_fact_nullable_fk_extent`), and a NULL key has no partner."""
    if key in (
        sides[sub].nullables
        | sides[sup].nullables
        | sides[sub].rollup_padded
        | sides[sup].rollup_padded
    ):
        return False
    if not _passed_all(sides[sub].filters, sides[sup].filters):
        return False
    tables = _one_value_set(carries.nodes[sub], carries.concepts[(sub, key)])
    return bool(
        tables
        and tables & _one_value_set(carries.nodes[sup], carries.concepts[(sup, key)])
    )


def _joined_within(
    key: str, sub: str, sup: str, sides: Mapping[str, SideFacts], carries: _Carries
) -> bool:
    """`sub`'s rows are a merge's past row filters and groups (`_merged_rows`),
    and that merge joined `sup` itself INNER on `key`, padding no row in
    after: each `sub` key is one a `sup` row matched. Its key reads a side
    the INNER equated with `sup` (`_equated_on`). A NULL group was matched
    only null-safely, so it pairs only where this pair is null-safe too
    (`_nulls_pair`). Law 326039: the gated rows beside the per-`tree_form`
    count they were gated on."""
    if key in (
        sides[sub].rollup_padded
        | sides[sup].rollup_padded
        | sides[sub].partials
        | sides[sup].partials
    ):
        return False
    merge = _merged_rows(carries.nodes[sub])
    if merge is None:
        return False
    address = carries.concepts[(sub, key)].address
    target = carries.nodes[sup].identifier
    equated = _equated_on(merge, address, target)
    providers = merge.source_map.get(address, set())
    if not equated or not providers:
        return False
    return all(
        not isinstance(p, UnnestJoin) and p.identifier in equated for p in providers
    ) and _nulls_pair(key, sub, sup, sides, carries)


def _merged_rows(ds: DataSource) -> QueryDatasource | None:
    """The merge `ds` reads its rows off through wrappers that only drop or
    group rows (a filter, a group, a limit), else None."""
    while isinstance(ds, QueryDatasource):
        if ds.source_type in (SourceType.UNION, SourceType.RECURSIVE):
            return None
        if ds.joins:
            return ds if ds.source_type == SourceType.MERGE else None
        if len(ds.datasources) != 1:
            return None
        ds = ds.datasources[0]
    return None


def _equated_on(merge: QueryDatasource, address: str, target: str) -> frozenset[str]:
    """The sides of `merge` an INNER join equated with `target` on `address`,
    `target` included, when it was so joined and no join after padded rows
    of the stream in; empty otherwise."""
    edges: list[set[str]] = []
    joined = False
    for join in merge.joins:
        if not isinstance(join, Join):
            return frozenset()
        if joined and join.join_type in PADS_LEFT_JOIN_TYPES:
            return frozenset()
        if join.join_type != JoinType.INNER or join.condition:
            continue
        nodes = {
            p.node.identifier
            for p in join.pairs
            if p.left.address == address and p.right.address == address
        }
        if nodes:
            edges.append(nodes | {join.right.identifier})
            joined = joined or join.right.identifier == target
    if not joined:
        return frozenset()
    equated = {target}
    grown = True
    while grown:
        grown = False
        for edge in edges:
            if edge & equated and not edge <= equated:
                equated |= edge
                grown = True
    return frozenset(equated)


def _one_read(
    key: str, a: str, b: str, sides: Mapping[str, SideFacts], carries: _Carries
) -> bool:
    """Both sides read the key off the same leaf tables, every row of which
    their shared filters pass is still on each (`same_rows`, `key_providers`):
    one value set, NULL group included, however each groups or joins it.
    Twin aggregates of one filtered stream. A NULL group pairs only
    null-safely, and only where no span pads it for one side alone; a
    grouping set's subtotal NULL is no row of the stream."""
    na, nb = carries.nodes[a], carries.nodes[b]
    if key in sides[a].rollup_padded | sides[b].rollup_padded or not (
        carries.same_filters(a, b)
    ):
        return False
    providers, others = carries.providers(a, key), carries.providers(b, key)
    if not (
        providers
        and (providers == others and carries.same_rows(a, b))
        or providers
        and others
        and _shared_value_set(
            na, carries.concepts[(a, key)], nb, carries.concepts[(b, key)]
        )
    ):
        return False
    return _nulls_pair(key, a, b, sides, carries)


def _shared_value_set(
    a: DataSource, a_key: BuildConcept, b: DataSource, b_key: BuildConcept
) -> bool:
    """`_one_value_set` of each side names one table, or a table storing the
    other's groups on the key (`_stores_groups_of`)."""
    ours, theirs = _one_value_set(a, a_key), _one_value_set(b, b_key)
    if ours & theirs:
        return True
    a_leaves, b_leaves = _leaf_datasources(a), _leaf_datasources(b)
    return any(
        _stores_groups_of(a_leaves[t], b_leaves[u], a_key.address)
        or _stores_groups_of(b_leaves[u], a_leaves[t], b_key.address)
        for t in ours
        if t in a_leaves
        for u in theirs
        if u in b_leaves
    )


def _leaf_datasources(source: DataSource) -> dict[str, BuildDatasource]:
    out: dict[str, BuildDatasource] = {}
    stack = [source]
    while stack:
        current = stack.pop()
        if isinstance(current, QueryDatasource):
            stack.extend(current.datasources)
        elif isinstance(current, BuildDatasource):
            out[current.identifier] = current
    return out


def _stores_groups_of(
    table: BuildDatasource, rows: BuildDatasource, address: str
) -> bool:
    """`table` binds complete an aggregate over `rows`' own grain (`rows`
    binds its every input complete) on a grain holding `address`, each key of
    which `rows` binds complete: its grain tuples are `rows`' groups, as a
    summary table's (`count(tree_id)` by city, species) are its fact
    table's."""
    grain = table.grain.components
    if address not in grain or table.non_partial_for is not None:
        return False
    complete = {c.address for c in rows.output_concepts} - {
        c.address for c in rows.partial_concepts
    }
    if rows.non_partial_for is not None or not grain <= complete:
        return False
    partial = {c.address for c in table.partial_concepts}
    return any(
        concept.derivation == Derivation.AGGREGATE
        and concept.address not in partial
        and set(concept.grain.components) == grain
        and bool(rows.grain.components)
        and rows.grain.components
        <= (args := {arg.address for arg in concept.concept_arguments})
        and args <= complete
        for concept in table.output_concepts
    )


def _nulls_pair(
    key: str, a: str, b: str, sides: Mapping[str, SideFacts], carries: _Carries
) -> bool:
    """Two reads of one stream's key NULL it alike: neither does, or both
    do, padded by the same spans, and the pair matches NULL null-safely."""
    nullable = [key in sides[side].nullables for side in (a, b)]
    if not any(nullable):
        return True
    return (
        all(nullable)
        and sides[a].span_padding.get(key) == sides[b].span_padding.get(key)
        and _padded_carriers(carries.nodes[a], carries.concepts[(a, key)].address)
        == _padded_carriers(carries.nodes[b], carries.concepts[(b, key)].address)
        and bool(
            get_modifiers(
                carries.concepts[(a, key)],
                carries.concepts[(b, key)],
                carries.nodes[a],
                carries.nodes[b],
            )
        )
    )


def _padded_carriers(ds: DataSource, address: str) -> frozenset[str]:
    """The sources carrying `address` that a join NULL-pads: each adds a NULL
    group the stream never held (a `subset join` padding its subset side)."""
    if not isinstance(ds, QueryDatasource):
        return frozenset()
    padded = padded_sources(ds.joins)
    out: set[str] = set()
    for sub in ds.datasources:
        if any(c.address == address for c in sub.output_concepts):
            if sub.identifier in padded:
                out.add(sub.identifier)
            out |= _padded_carriers(sub, address)
    return frozenset(out)


def _gated_twins(
    key: str,
    rows: str,
    filtered: str,
    sides: Mapping[str, SideFacts],
    carries: _Carries,
) -> bool:
    """`filtered` reads the key off the stream `rows` reads it off
    (`key_providers`), past filters `rows` skipped, every input of which
    `rows`' grain determines and none of which holds on a NULL
    (`_null_rejecting`): a `rows` row passing them stands for stream rows
    that pass them too, so its key is one of `filtered`'s. A split-key
    gate beside the totals it gates (`test_split_key_gates`); the merge
    re-applying those filters makes it a cover (`_narrow_gated`)."""
    unfiltered, gated = sides[rows], sides[filtered]
    if key in unfiltered.rollup_padded | gated.rollup_padded | gated.partials:
        return False
    extra = [a for a in gated.filters if not any(a == b for b in unfiltered.filters)]
    if not extra or not _passed_all(gated.filters, unfiltered.filters):
        return False
    spelled = {
        concept.address: node
        for (side, node), concept in carries.concepts.items()
        if side == rows
    }
    within = unfiltered.grain | unfiltered.determined
    if not all(map(_null_rejecting, extra)) or not all(
        _determined_within(arg, spelled, within)
        for atom in extra
        for arg in atom.concept_arguments
    ):
        return False
    na, nb = carries.nodes[rows], carries.nodes[filtered]
    providers, others = carries.providers(rows, key), carries.providers(filtered, key)
    if not (
        providers
        and (providers == others and carries.same_leaves(rows, filtered))
        or providers
        and others
        and bool(
            _one_value_set(na, carries.concepts[(rows, key)])
            & _one_value_set(nb, carries.concepts[(filtered, key)])
        )
    ):
        return False
    return _nulls_pair(key, rows, filtered, sides, carries)


def _determined_within(
    arg: BuildConcept, spelled: Mapping[str, str], within: frozenset[str]
) -> bool:
    """`arg` is a function of columns in `within`: one of them, or an
    aggregate by keys each of which is (`count(x) by status` beside rows of
    `status`), whose one value per key the rows need not carry."""
    if spelled.get(arg.address) in within:
        return True
    keys = arg.grain.components
    return (
        arg.derivation == Derivation.AGGREGATE
        and bool(keys)
        and all(spelled.get(k) in within for k in keys)
    )


def _null_rejecting(atom: BoolExpr) -> bool:
    """`atom` is false wherever an input it reads is NULL, padding included:
    a later join padding the rows INNER dropped cannot pass it (`amount is
    null` beside an outer region would). A padded COUNT reads 0, so a
    comparison 0 fails rejects its padding too (`count(x) by k = 1`)."""
    proofs = _rejected_inputs(atom)
    return all(arg.address in proofs for arg in atom.concept_arguments)


def _rejected_inputs(atom: BoolExpr) -> set[str]:
    """The inputs whose NULL (or a padded COUNT's 0) fails `atom`: a
    disjunction fails only where each disjunct does (`s = 2 or s <= 8`)."""

    while isinstance(atom, BuildParenthetical) and isinstance(
        atom.content, CONDITION_TYPES
    ):
        atom = atom.content
    if (
        isinstance(atom, BuildConditional)
        and isinstance(atom.left, CONDITION_TYPES)
        and isinstance(atom.right, CONDITION_TYPES)
    ):
        left, right = _rejected_inputs(atom.left), _rejected_inputs(atom.right)
        return left & right if atom.operator == BooleanOperator.OR else left | right
    return non_null_proofs(atom) | zero_rejections(atom)


def _matched_kept(
    ds: QueryDatasource,
    regroups: Collection[str] = (),
    over: Sequence[BoolExpr] = (),
) -> set[str]:
    """`preserved_sources` on join types and the planner's own matches
    (`matched_left`/`matched_right`) alone: no partner is inferred from a
    complete binding, which a `?` key does not promise. A group of the
    source's own rows (`regroups`, `_regroups_own_rows`) keeps every row of
    either side its caller's filters pass, as does a join whose padding of
    the other side the filters `over` this source's rows reject
    (`_padding_rejected`)."""
    alive = {
        sub.identifier
        for sub in ds.datasources
        if sub.identifier not in joined_right_ids(ds.joins)
    }
    joined = set(alive)
    for join in ds.joins:
        if not isinstance(join, Join):
            alive = set()
            continue
        right = join.right.identifier
        regroup = right in regroups
        if not (
            join.matched_left
            or join.join_type in PADS_RIGHT_JOIN_TYPES
            or regroup
            or _padding_rejected(ds, {right}, over)
        ):
            alive = set()
        if (
            join.matched_right
            or join.join_type in PADS_LEFT_JOIN_TYPES
            or regroup
            or _padding_rejected(ds, joined, over)
        ):
            alive.add(right)
        joined.add(right)
    return alive


def _padding_rejected(
    ds: QueryDatasource, padded: Collection[str], over: Sequence[BoolExpr]
) -> bool:
    """A filter `over` `ds`'s rows is false where a column only `padded`
    provides is NULL: a row a join drops for want of a `padded` partner
    would hold NULL there, so the filter drops it anyway."""

    for atom in over:
        for address in non_null_proofs(atom):
            providers = ds.source_map.get(address, set())
            if providers and all(
                not isinstance(p, UnnestJoin)
                and p.identifier in padded
                and any(c.address == address for c in p.output_concepts)
                for p in providers
            ):
                return True
    return False


def _regroups_own_rows(
    ds: QueryDatasource, join: SourceJoin, applied: Sequence[BoolExpr]
) -> bool:
    """`join` INNER-joins `ds`'s other sides, on its keys, to a group of the
    rows those sides make: the same sources joined the same way, bar lookups
    that keep every row (`_row_aliases`), past row filters `applied` holds
    over `ds`'s rows. A row passing them is one the group read, so its keys
    are the group's: the join drops only rows `applied` rejects (law 4104: a
    per-species group of the gated rows beside the gate), and each group row
    is one of those rows' keys. A NULL key pairs only null-safely."""
    found = _group_rows(join.right)
    if found is None or join.join_type != JoinType.INNER or join.condition:
        return False
    rows, atoms = found
    alias = _row_aliases(
        [s for s in ds.datasources if s.identifier != join.right.identifier],
        {s.identifier: s for s in rows.datasources},
    )
    if alias is None or not all(any(a == b for b in applied) for a in atoms):
        return False
    shape = _inner_shape([j for j in ds.joins if j is not join], alias)
    if shape is None or shape != _inner_shape(rows.joins):
        return False
    grain = join.right.grain.components
    return bool(join.pairs) and all(
        pair.left.address == pair.right.address
        and pair.right.address in grain
        and any(
            not isinstance(s, UnnestJoin)
            and s.identifier == alias.get(pair.node.identifier)
            for s in rows.source_map.get(pair.left.address, ())
        )
        and (
            Modifier.NULLABLE in pair.modifiers
            or not side_nullable(pair.left, pair.node)
        )
        for pair in join.pairs
    )


def _row_aliases(
    sides: Sequence[DataSource], targets: Mapping[str, DataSource]
) -> dict[str, str] | None:
    """Each side as the one of `targets` whose rows it holds one for one: the
    target itself, or a merge of it with lookups that keep each of its rows
    and filter none. None unless the sides map onto `targets` exactly."""
    alias: dict[str, str] = {}
    for side in sides:
        base = side
        if side.identifier not in targets:
            if not isinstance(side, QueryDatasource) or (
                side.condition is not None
                or side.limit is not None
                or side.source_type != SourceType.MERGE
                or not all(
                    isinstance(j, Join)
                    and (j.matched_left or j.join_type in PADS_RIGHT_JOIN_TYPES)
                    for j in side.joins
                )
            ):
                return None
            bases = [s for s in side.datasources if s.identifier in _join_bases(side)]
            if len(bases) != 1:
                return None
            base = bases[0]
        target = targets.get(base.identifier)
        if target is None or _shape(target) != _shape(base):
            return None
        alias[side.identifier] = base.identifier
    if sorted(alias.values()) != sorted(targets):
        return None
    return alias


def _shape(ds: DataSource) -> object:
    return ds.shape if isinstance(ds, QueryDatasource) else ds.identifier


def _group_rows(ds: DataSource) -> tuple[QueryDatasource, list[BoolExpr]] | None:
    """The joined rows a group reads past row filters alone, and those
    filters' atoms. A group's own condition may read its aggregates, so it
    is no row filter."""
    if not isinstance(ds, QueryDatasource) or ds.source_type != SourceType.GROUP:
        return None
    atoms: list[BoolExpr] = []
    while isinstance(ds, QueryDatasource):
        if ds.limit is not None or ds.source_type in (
            SourceType.UNION,
            SourceType.RECURSIVE,
        ):
            return None
        if ds.condition is not None:
            if ds.source_type == SourceType.GROUP:
                return None
            atoms.extend(decompose_condition(ds.condition))
        if ds.joins:
            return ds, atoms
        if len(ds.datasources) != 1:
            return None
        ds = ds.datasources[0]
    return None


def _inner_shape(
    joins: Sequence[SourceJoin | UnnestJoin], alias: Mapping[str, str] | None = None
) -> frozenset | None:
    """Joins all INNER, as an order-free set, each side read through `alias`;
    None otherwise."""
    name = (lambda x: alias.get(x, x)) if alias else (lambda x: x)
    shape = set()
    for join in joins:
        if (
            not isinstance(join, Join)
            or join.join_type != JoinType.INNER
            or join.condition
        ):
            return None
        shape.add(
            (
                name(join.right.identifier),
                frozenset(
                    (p.left.address, p.right.address, name(p.node.identifier))
                    for p in join.pairs
                ),
            )
        )
    return frozenset(shape)


def _equated_binders(
    ds: DataSource,
    address: str,
    applied: Sequence[BoolExpr] = (),
    over: Sequence[BoolExpr] = (),
) -> list[frozenset[str]] | None:
    """The leaf tables under `ds` binding `address`, grouped where an INNER
    join on it equates them: every row of the source holds one value of it
    from each table of a group. None when a join drops rows of one, bar
    rows the row filters `applied` above reject. A source not emitting it
    binds none: its tables' values of it are no column of these rows."""
    if not any(c.address == address for c in ds.output_concepts):
        return []
    if not isinstance(ds, QueryDatasource):
        return [frozenset({ds.identifier})]
    if _computes(ds, address):
        return [frozenset({ds.identifier})]
    own: tuple[BoolExpr, ...] = ()
    if ds.condition is not None and ds.source_type != SourceType.GROUP:
        own = tuple(decompose_condition(ds.condition))
        applied = (*applied, *own)
    here = (*over, *own) if ds.source_type != SourceType.GROUP and not ds.limit else ()
    regroups = {
        join.right.identifier
        for join in ds.joins
        if isinstance(join, Join) and _regroups_own_rows(ds, join, applied)
    }
    kept = _matched_kept(ds, regroups, here)
    padded = padded_sources(ds.joins)
    sets = set_sources(ds)
    fed = [sub for sub in ds.datasources if sub.identifier not in sets]
    below = here if not ds.joins and len(fed) == 1 else ()
    groups: list[list[frozenset[str]]] = []
    dropped: set[int] = set()
    for i, sub in enumerate(ds.datasources):
        if sub.identifier in sets:
            groups.append([])
            continue
        found = _equated_binders(sub, address, applied, below)
        if found is None:
            return None
        if found and sub.identifier not in kept:
            dropped.add(i)
        if found and not _computed_unpadded(sub, frozenset().union(*found), padded):
            return None
        groups.append(found)
    # a group of the rows beside it binds only tables those rows bind
    rest = [
        group
        for sub, found in zip(ds.datasources, groups)
        if sub.identifier not in regroups
        for group in found
    ]
    for i, sub in enumerate(ds.datasources):
        if sub.identifier in regroups and all(g in rest for g in groups[i]):
            groups[i] = []
    slot = {sub.identifier: i for i, sub in enumerate(ds.datasources)}
    for join in ds.joins:
        if not isinstance(join, Join) or join.join_type != JoinType.INNER:
            continue
        for pair in join.pairs:
            if pair.left.address != address or pair.right.address != address:
                continue
            left = slot.get(pair.node.identifier)
            right = slot.get(join.right.identifier)
            if left is None or right is None or left == right:
                continue
            if len(groups[left]) == 1 and len(groups[right]) == 1:
                # a side the join thins holds only values the other keeps
                whole = [groups[i][0] for i in (left, right) if i not in dropped]
                if not whole:
                    continue
                groups[left] = [frozenset().union(*whole)]
                groups[right] = []
                dropped.discard(left)
                slot = {k: left if v == right else v for k, v in slot.items()}
    if any(groups[i] for i in dropped):
        return None
    return [group for found in groups for group in found]


def _one_value_set(ds: DataSource, concept: BuildConcept) -> frozenset[str]:
    """The tables binding `concept` under `ds` when every row of each is still
    in it and INNER joins on it equate them all: the source's values of it
    are any one of theirs that pass its filters. Empty otherwise."""
    groups = _equated_binders(ds, concept.address)
    return groups[0] if groups is not None and len(groups) == 1 else frozenset()


def _null_alike(key: str, a: SideFacts, b: SideFacts) -> bool:
    if key not in a.nullables | b.nullables:
        return True
    return all(
        key in side.value_nullables - side.guest_padded - side.rollup_padded
        and key not in side.span_padding
        for side in (a, b)
    )
