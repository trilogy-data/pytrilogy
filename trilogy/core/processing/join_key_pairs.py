"""A join's covered key pairs: a pair's cover, within, over every row and
past a filter."""

from __future__ import annotations

from collections.abc import Mapping
from collections.abc import Set as AbstractSet

from trilogy.core.enums import JoinType
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.condition_null_proofs import (
    lineage_reads_any,
    padding_disjuncts,
)
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.execute.datasource import QueryDatasource
from trilogy.core.models.execute.joins import Join
from trilogy.core.models.execute.sources import UnnestJoin
from trilogy.core.processing.utility import left_deep_joins

from .join_facts import DataSource, SideFacts
from .join_key_carries import _Carries
from .join_key_twins import _cover_twin, _Covers, _CoverScan, _merged_rows, _null_alike
from .join_rows import _WITHIN


def _cover_scan(
    sides: Mapping[str, SideFacts],
    ds_node_map: Mapping[str, DataSource],
    ds_concept_map: Mapping[tuple[str, str], BuildConcept],
    environment: BuildEnvironment,
    vetoed_nodes: frozenset[str],
) -> _CoverScan:
    graph = environment.domain_graph
    carries = _Carries(ds_node_map, ds_concept_map, graph)
    vetoed = graph.full_relation_keys()
    declared = graph.declared_relation_keys()
    return _CoverScan(
        sides,
        ds_node_map,
        ds_concept_map,
        graph,
        carries,
        vetoed,
        declared,
        environment.all_scoped_join_group_members(),
        vetoed_nodes,
    )


def _covered_keys(
    sides: Mapping[str, SideFacts],
    ds_node_map: Mapping[str, DataSource],
    ds_concept_map: Mapping[tuple[str, str], BuildConcept],
    environment: BuildEnvironment,
    vetoed_nodes: frozenset[str] = frozenset(),
) -> tuple[
    frozenset[tuple[str, str, str]],
    frozenset[tuple[str, str, str]],
    frozenset[tuple[str, str, str]],
    frozenset[tuple[str, str, str]],
    frozenset[tuple[str, str, str]],
]:
    """`JoinFacts.covered`: a side whose key is never NULL beside one carrying
    every value of it, whose spelling the domain graph puts the first's
    within. The first needs subset evidence: a `~` binding, or a relation
    between two concepts (an unfiltered rowset over its anchor). One concept
    bound complete on both sides covers only between twins (`_twins`): a
    side NULLing it where the other does not keeps rows no partner matches
    (`test_dim_peel_composite_grain_axis`). NULL is no value of a domain, so
    a NULL-key row is covered only under a declared relation, whose NULL
    groups pair by declaration. The plan-time half of the optimizer's subset
    proof (`_pair_side_fully_matches`). Also returns the entries only a rowset
    boundary carries (`JoinFacts.boundary_covered`) and those a FULL-declared
    key holds by a graph proof alone (`JoinFacts.proven_covered`), whether or
    not the graph also relates the two spellings (a `union join` member read
    off the column it joins is within it, and still vetoed), and those that
    hold only on the rows a side's extra filters pass
    (`JoinFacts.gated_covered`)."""
    scan = _cover_scan(sides, ds_node_map, ds_concept_map, environment, vetoed_nodes)
    covers = _Covers()
    for sub, sub_facts in sides.items():
        for key in sub_facts.columns:
            for sup, sup_facts in sides.items():
                if sup == sub or key not in sup_facts.columns:
                    continue
                _cover_pair(scan, covers, sub, sup, key)
    return (
        frozenset(covers.out),
        frozenset(covers.boundary),
        frozenset(covers.proven),
        frozenset(covers.gated),
        frozenset(covers.through),
    )


def _cover_pair(
    scan: _CoverScan, covers: _Covers, sub: str, sup: str, key: str
) -> None:
    """The entries `sub` beside `sup` on `key` adds."""
    sub_facts, sup_facts = scan.sides[sub], scan.sides[sup]
    sub_concept = scan.concepts[(sub, key)]
    sup_concept = scan.concepts[(sup, key)]
    if key in scan.vetoed_nodes and _read_every_row(
        key,
        sub,
        sup,
        scan.carries,
        _filtered_past(
            sub_facts,
            scan.nodes[sup],
            scan.scoped_keys,
            key in sup_facts.value_nullables,
        ),
    ):
        covers.through.add((sub, sup, key))
    related = scan.graph.canonical(sub_concept.address) in scan.declared
    if key not in sub_facts.partials and sub_concept.address == sup_concept.address:
        _cover_twin(scan, covers, sub, sup, key, related)
        return
    _cover_within(scan, covers, sub, sup, key, related)


def _cover_within(
    scan: _CoverScan, covers: _Covers, sub: str, sup: str, key: str, related: bool
) -> None:
    """Two spellings the domain graph relates, or a FULL-declared key's graph
    proof (rule b)."""
    graph = scan.graph
    sub_concept = scan.concepts[(sub, key)]
    sup_concept = scan.concepts[(sup, key)]
    within = graph.relation(sub_concept.address, sup_concept.address) in _WITHIN
    rule_b = bool(
        (sub_concept.all_spellings | sup_concept.all_spellings) & scan.vetoed
    ) and graph.proven_within(
        sub_concept.address,
        sup_concept.address,
        sup_concept.all_spellings,
    )
    if (
        (
            key not in scan.sides[sub].nullables
            or related
            and _null_alike(key, scan.sides[sub], scan.sides[sup])
        )
        and (within or rule_b)
        and scan.carries(sup, key)
    ):
        covers.out.add((sub, sup, key))
        if not scan.carries(sup, key, boundaries=False):
            covers.boundary.add((sub, sup, key))
        if rule_b:
            covers.proven.add((sub, sup, key))


def _read_every_row(
    key: str, rows: str, side: str, carries: _Carries, filtered: bool
) -> bool:
    """`rows` are a merge's past filters and groups (`_merged_rows`) that
    joined `side` on the coalesced `key` dropping none of its rows (FULL, or
    the preserved side of a LEFT/RIGHT the covered rule narrowed it to, when
    `rows` are `filtered`): every `side` row reached the merge, so one `rows`
    lacks was filtered away there.
    Joined back to `rows` on the key, `side` is a lookup; preserved, it padded
    the rows a WHERE gate rejected back in (`Rowsets.joined_rows_read_once`)."""
    merge = _merged_rows(carries.nodes[rows])
    if merge is None:
        return False
    target = carries.nodes[side].identifier
    address = carries.concepts[(rows, key)].address
    providers = merge.source_map.get(address, set())
    if target not in {p.identifier for p in providers if not isinstance(p, UnnestJoin)}:
        return False
    return _keeps_every_row(merge, target, filtered)


def _filtered_past(
    rows: SideFacts, side: DataSource, keys: AbstractSet[str], null_group: bool
) -> bool:
    """`rows` passed a filter, none of whose atoms holding on NULL reads
    `side`'s columns but the join keys (read alike off either side): one
    testing `side`'s own NULLs keeps the rows `side` pads, which a lookup into
    `rows` cannot bring back (18028: `r.species is null`). Where `side` keeps
    a NULL key group, no atom may read its columns: a row `rows` pads reads
    that group's values, non-null, whatever the atom rejects (139876)."""
    own = {c.address for c in side.output_concepts} - keys
    return bool(rows.filters) and not any(
        (null_group or not padding_disjuncts(atom))
        and lineage_reads_any(atom.concept_arguments, own)
        for atom in rows.filters
    )


def _keeps_every_row(merge: QueryDatasource, target: str, narrowed: bool) -> bool:
    """A FULL join of `merge` reads `target`; under `narrowed`, also any join
    sequence reading it that drops none of its rows."""
    if any(
        isinstance(join, Join)
        and join.join_type == JoinType.FULL
        and target
        in {join.right.identifier, *(p.node.identifier for p in join.pairs or [])}
        for join in merge.joins
    ):
        return True
    if not narrowed:
        return False
    joined = False
    for join, left in left_deep_joins(merge.joins):
        if target in left:
            drops = join.join_type in (JoinType.INNER, JoinType.RIGHT_OUTER)
            drops = drops and not join.matched_left
        elif target == join.right.identifier:
            drops = join.join_type in (JoinType.INNER, JoinType.LEFT_OUTER)
            drops = drops and not join.matched_right
        else:
            continue
        if drops:
            return False
        joined = True
    return joined
