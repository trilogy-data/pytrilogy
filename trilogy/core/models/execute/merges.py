"""Merging two CTEs or query datasources: their parents, partial sources,
padded sides, and the joins one absorbs from the other."""

from __future__ import annotations

from typing import TYPE_CHECKING

from trilogy.core.enums import JoinType
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.datasource import BuildDatasource
from trilogy.core.models.execute.pairs import ConceptPair
from trilogy.utility import UniqueList, assume_unique, unique

if TYPE_CHECKING:
    from trilogy.core.models.execute.cte import CTE, UnionCTE
    from trilogy.core.models.execute.datasource import QueryDatasource, SourceJoin
    from trilogy.core.models.execute.joins import Join
    from trilogy.core.models.execute.sources import UnnestJoin


def _reads_as_row(source: QueryDatasource, key: str) -> bool:
    return any(
        c.address == key for c in (*source.output_concepts, *source.input_concepts)
    )


def _merged_sources(
    a: QueryDatasource, b: QueryDatasource, key: str
) -> set[BuildDatasource | QueryDatasource | UnnestJoin]:
    """Both sides' sources for `key`. Where one side reads it as a row value
    and the other only by subselect (`count(x ? c)` beside `y ? id in (x ?
    c)`), the subselect's feeder is no column of the merged rows
    (`Filters.set_read_as_row_is_computed_on_the_row`)."""
    found = [a.source_map.get(key, set()), b.source_map.get(key, set())]
    if _reads_as_row(a, key) != _reads_as_row(b, key):
        found = [
            (
                sources
                if _reads_as_row(side, key)
                else sources - side.existence_source_map.get(key, set())
            )
            for side, sources in zip((a, b), found)
        ]
    return found[0] | found[1]


def _merged_partials(
    left: QueryDatasource, right: QueryDatasource
) -> list[BuildConcept]:
    """One set of rows: a concept either side holds in full is full."""
    full = {
        c.address
        for side in (left, right)
        for c in side.output_concepts
        if c.address not in {p.address for p in side.partial_concepts}
    }
    return [
        c
        for c in unique(left.partial_concepts + right.partial_concepts, "address")
        if c.address not in full
    ]


def _null_extended_sides(join: SourceJoin) -> list[str]:
    """The members a join may NULL-extend, whichever way it is written:
    `a LEFT JOIN b` and `b RIGHT JOIN a` are one relation."""
    left = {
        ds.identifier
        for ds in (join.left, *(pair.node for pair in join.pairs or []))
        if ds is not None
    }
    return _padded_sides(join.join_type, join.right.identifier, left)


def _padded_sides(join_type: JoinType, right: str, left: set[str]) -> list[str]:
    if join_type == JoinType.LEFT_OUTER:
        return [right]
    if join_type == JoinType.RIGHT_OUTER:
        return sorted(left)
    if join_type == JoinType.FULL:
        # pads both sides, so `a FULL JOIN b` and `b FULL JOIN a` are one
        return sorted({*left, right})
    return []


def _null_extended_names(join: Join) -> list[str]:
    """`_null_extended_sides` by CTE name: what a CTE-level join pads."""
    left = {n.name for n in (join.left, *(p.node for p in join.pairs)) if n is not None}
    return _padded_sides(join.join_type, join.right.name, left)


def _pair_norm(right_name: str, p: ConceptPair) -> frozenset[tuple[str, str]]:
    return frozenset({(p.node.name, p.left.address), (right_name, p.right.address)})


def _absorb_mirrored(existing: Join, join: Join) -> bool:
    """Fold `join` into `existing`, one relation over the same CTEs possibly
    written from the other side. A pair present in both orientations keeps the
    intersection of its modifiers: rendering both joins would AND both
    conditions, and the conjunction of `=` with `is not distinct from` is `=`.
    False when a pair of `join` cannot be oriented against `existing`."""
    assert existing.pairs is not None
    existing_right = existing.right.name
    by_norm = {_pair_norm(existing_right, p): p for p in existing.pairs}
    additions: list[ConceptPair] = []
    for pair in join.pairs:
        if _pair_norm(join.right.name, pair) in by_norm:
            continue
        if pair.node.name == existing_right:
            additions.append(
                ConceptPair(
                    left=pair.right,
                    right=pair.left,
                    modifiers=pair.modifiers,
                    node=join.right,
                )
            )
        elif join.right.name == existing_right:
            additions.append(pair)
        else:
            return False
    for pair in join.pairs:
        match = by_norm.get(_pair_norm(join.right.name, pair))
        if match is not None:
            match.modifiers = [m for m in match.modifiers if m in pair.modifiers]
    for addition in additions:
        existing.pairs.append(addition)
        by_norm[_pair_norm(existing_right, addition)] = addition
    _absorb_join(existing, join)
    return True


def _absorb_join(existing: Join, join: Join) -> None:
    """The coalesced join's rows satisfy both copies: their modifiers and
    their padding guards both hold."""
    for modifier in join.modifiers:
        if modifier not in existing.modifiers:
            existing.modifiers.append(modifier)
    held = {tuple(map(str, clause)) for clause in existing.guard}
    existing.guard = existing.guard + tuple(
        clause for clause in join.guard if tuple(map(str, clause)) not in held
    )


def merge_ctes(ctes: list[CTE | UnionCTE]) -> UniqueList[CTE | UnionCTE]:
    final_ctes_dict: dict[str, CTE | UnionCTE] = {}
    for cte in ctes:
        if cte.name not in final_ctes_dict:
            final_ctes_dict[cte.name] = cte
        else:
            final_ctes_dict[cte.name] = final_ctes_dict[cte.name] + cte

    return assume_unique(list(final_ctes_dict.values()))
