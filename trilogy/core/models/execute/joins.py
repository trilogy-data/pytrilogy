"""One join, whatever it joins (`Join`): its NULL guard, the sources it
names (`NamedSource`, `ResolvedSource`), and the folds that drop a
repeated join."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from dataclasses import dataclass, field, replace
from typing import TYPE_CHECKING, Generic

from trilogy.core.enums import JoinType, Modifier
from trilogy.core.exceptions import InvalidSyntaxException
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.conditions import BoolExpr
from trilogy.core.models.build.datasource import BuildDatasource
from trilogy.core.models.execute.merges import (
    _absorb_join,
    _absorb_mirrored,
    _null_extended_names,
    _pair_norm,
)
from trilogy.core.models.execute.pairs import ConceptPair, NodeT

if TYPE_CHECKING:
    from trilogy.core.models.execute.datasource import QueryDatasource
    from trilogy.core.models.execute.pairs import OtherNodeT
    from trilogy.core.models.execute.sources import UnnestJoin


class NamedSource:
    """A built row source a join names by its `name`: a CTE, or a resolved
    source. Planning's strategy nodes are not one."""

    if TYPE_CHECKING:

        @property
        def name(self) -> str: ...


class ResolvedSource(NamedSource):
    """A resolved row source: a join checks its keys against the outputs and
    refuses it on both of its sides."""

    if TYPE_CHECKING:

        @property
        def identifier(self) -> str: ...

        @property
        def output_concepts(self) -> Sequence[BuildConcept]: ...


def _node_name(node: object) -> str:
    if isinstance(node, (BuildDatasource, NamedSource)):
        return node.name
    return str(node)


def _node_key(node: object) -> object:
    """Identity for the self-join check; CTE joins are never checked."""
    if isinstance(node, (BuildDatasource, ResolvedSource)):
        return node.identifier
    if isinstance(node, NamedSource):
        return None
    return id(node)


def _bind_guard(
    guard: JoinGuard[NodeT], node_for: Callable[[NodeT], OtherNodeT]
) -> JoinGuard[OtherNodeT]:
    return tuple(
        tuple(
            GuardTerm(concept=t.concept, node=node_for(t.node), present=t.present)
            for t in clause
        )
        for clause in guard
    )


@dataclass(frozen=True)
class GuardTerm(Generic[NodeT]):
    """`concept` read off one side of a join, NOT NULL when `present`."""

    concept: BuildConcept
    node: NodeT
    present: bool

    def __str__(self) -> str:
        test = "is not null" if self.present else "is null"
        return f"{_node_name(self.node)}.{self.concept.address} {test}"


# A conjunction of disjunctions of side-bound NULL tests; empty is no guard.
JoinGuard = tuple[tuple[GuardTerm[NodeT], ...], ...]


def guard_text(guard: Sequence[Sequence[GuardTerm]]) -> str:
    return "".join(
        f" and ({' or '.join(str(term) for term in clause)})" for clause in guard
    )


def _pair_side(pair: ConceptPair) -> str:
    return _node_name(pair.node)


@dataclass
class Join(Generic[NodeT]):
    """One join, whatever it joins: strategy nodes while planning, datasources
    once resolved, CTEs once built. `bind` carries it from one to the next."""

    right: NodeT
    join_type: JoinType
    left: NodeT | None = None
    pairs: list[ConceptPair[NodeT]] = field(default_factory=list)
    # Keyed on concepts both sides carry, read off `left`, in place of pairs.
    # Planning reads it apart from pairs (a member with no pairing to read);
    # `bound_keys` folds it into pairs for the CTE.
    concepts: list[BuildConcept] | None = None
    modifiers: list[Modifier] = field(default_factory=list)
    # beside the key pairs: a padded row whose key is NULL by absence never
    # pairs with a value-NULL group (`join_padding._padding_guard`)
    guard: JoinGuard[NodeT] = ()
    # CTE joins only. `condition` decides matches beside the key pairs;
    # `left_local` is the rendering CTE's own base datasource its LHS keys
    # are read off (no parent alias), set when a rule moves a join into it.
    condition: BoolExpr | None = None
    left_local: BuildDatasource | QueryDatasource | None = None
    # planning only: the type the join had before an earlier join's padding
    # widened it (`join_rows.restore_unpadded_joins`)
    own_type: JoinType | None = None
    # planning only: the sides every row of which has a partner, so the join
    # drops none of their rows whatever its type (`join_narrowing._narrow_covered`)
    matched_left: bool = False
    matched_right: bool = False
    # planning only: (sub, sup) source identifiers, every row of `sub` having
    # a `sup` partner on the keys this join pairs them on
    # (`join_rows.narrow_covered_joins`)
    covers: frozenset[tuple[str, str]] = frozenset()
    # planning only: a keyless outer join stated for the row it keeps where the
    # other side has none (a total beside no rows, `final_totals.join_onto`)
    keeps_row: bool = False

    def __post_init__(self):
        key = _node_key(self.right)
        if self.left is not None and key is not None and _node_key(self.left) == key:
            raise SyntaxError(
                f"Cannot join a node to itself, joining {_node_name(self.left)}"
            )
        if self.pairs or not self.concepts:
            return
        for side in (self.left, self.right):
            if not isinstance(side, (BuildDatasource, ResolvedSource)):
                continue
            available = {c.address for c in side.output_concepts} | {
                p for c in side.output_concepts for p in c.pseudonyms
            }
            for concept in self.concepts:
                if concept.address not in available:
                    raise InvalidSyntaxException(
                        f"Invalid join, missing {concept} on {side.name}, have"
                        f" {[c.address for c in side.output_concepts]}"
                    )

    def bind(self, node_for: Callable[[NodeT], OtherNodeT]) -> Join[OtherNodeT]:
        return Join(
            right=node_for(self.right),
            join_type=self.join_type,
            left=node_for(self.left) if self.left is not None else None,
            pairs=[
                ConceptPair(
                    left=pair.left,
                    right=pair.right,
                    node=node_for(pair.node),
                    modifiers=pair.modifiers,
                )
                for pair in self.pairs
            ],
            concepts=self.concepts,
            modifiers=self.modifiers,
            guard=_bind_guard(self.guard, node_for),
            condition=self.condition,
            own_type=self.own_type,
            matched_left=self.matched_left,
            matched_right=self.matched_right,
            keeps_row=self.keeps_row,
        )

    def repoint(self, node_for: Callable[[NodeT], NodeT]) -> None:
        """Rebind every node this join names, in place."""
        self.right = node_for(self.right)
        if self.left is not None:
            self.left = node_for(self.left)
        for pair in self.pairs:
            pair.node = node_for(pair.node)
        self.guard = _bind_guard(self.guard, node_for)

    def bound_keys(self) -> Join[NodeT]:
        """The join with a concept key folded into pairs read off `left`."""
        if self.pairs or not self.concepts or self.left is None:
            return replace(self, concepts=None)
        left = self.left
        return replace(
            self,
            concepts=None,
            pairs=[ConceptPair(left=c, right=c, node=left) for c in self.concepts],
        )

    def participants(self) -> list[NodeT]:
        """Every node this join names: its right, its left, its key sources."""
        out = [self.right]
        if self.left is not None:
            out.append(self.left)
        out.extend(pair.node for pair in self.pairs)
        out.extend(term.node for term in self.guard_terms())
        return out

    def guard_terms(self) -> list[GuardTerm[NodeT]]:
        return [term for clause in self.guard for term in clause]

    @property
    def has_predicate(self) -> bool:
        """Something beside the key pairs decides which rows match."""
        return self.condition is not None or bool(self.guard)

    @property
    def input_concepts(self) -> list[BuildConcept]:
        keys = [concept for pair in self.pairs for concept in (pair.left, pair.right)]
        if not self.pairs:
            keys = list(self.concepts or [])
        return keys + [term.concept for term in self.guard_terms()]

    @property
    def right_name(self) -> str:
        return _node_name(self.right)

    @property
    def unique_id(self) -> str:
        # Order-independent: the SQL renderer AND-joins keys after sorting, so
        # two joins with the same pairs in different order produce identical
        # SQL. INNER is additionally orientation-independent: `a JOIN b ON
        # x=y` and `b JOIN a ON y=x` are one join, and two independently-built
        # merges over the same parents can pick opposite bases; keeping both
        # joins the same partner twice (duplicate alias).
        guard = guard_text(self.guard)
        if self.join_type == JoinType.INNER and self.pairs:
            partners = sorted(
                {_node_name(p.node) for p in self.pairs} | {self.right_name}
            )
            pair_keys = sorted(
                "=".join(sorted((p.left.address, p.right.address)))
                + f"[{','.join(sorted(m.value for m in p.modifiers))}]"
                for p in self.pairs
            )
            return f"{self.join_type.value} join {'&'.join(partners)} on {','.join(pair_keys)}{guard}"
        if (
            self.join_type == JoinType.INNER
            and not self.pairs
            and not self.concepts
            and self.left is not None
        ):
            # a keyless INNER is a cross product, whichever side it starts from
            partners = sorted({_node_name(self.left), self.right_name})
            return f"{self.join_type.value} join {'&'.join(partners)} on {guard}"
        if not self.pairs:
            return str(self) + guard
        pair_keys = sorted(
            f"{_node_name(p.node)}.{p.left.address}={p.right.address}"
            for p in self.pairs
        )
        return f"{self.join_type.value} join {self.right_name} on {','.join(pair_keys)}{guard}"

    def __str__(self):
        keys = ",".join(
            f"{_node_name(p.node)}.{p.left.address}={p.right.address}"
            for p in self.pairs
        ) or ",".join(c.address for c in self.concepts or [])
        return f"{self.join_type.value} join {self.right_name} on {keys}"


def _is_cross_join(join: Join | UnnestJoin) -> bool:
    """A keyless INNER join between two named CTEs: `a JOIN b on 1=1` and
    `b JOIN a on 1=1` are one cross product."""
    return (
        isinstance(join, Join)
        and join.join_type == JoinType.INNER
        and join.condition is None
        and not join.pairs
        and not join.concepts
        and not join.guard
        and join.left is not None
    )


def coalesce_duplicate_joins(
    joins: list[Join | UnnestJoin],
) -> list[Join | UnnestJoin]:
    """Coalesce keyed Joins sharing (type, left, right) into one join carrying
    the union of their key pairs. CTE-level joins have no aliasing, so a second
    join to the same right CTE re-joins the very same rows (never a self-join),
    and re-matching on a differing key subset multiplies rows and renders an
    ambiguous duplicate table reference. Both copies are plans for the same
    logical relation, so the joined rows must satisfy the union of their
    pairings.

    A join also merges into one written the other way round over the same
    CTEs: two independently-built plans for one logical merge can pick opposite
    bases (`a JOIN b` vs `b JOIN a`, `a LEFT JOIN b` vs `b RIGHT JOIN a`), and
    keeping both renders a duplicate table reference. They are one relation
    when they NULL-extend the same CTEs, which is what makes them one
    QueryDatasource identity."""
    merged: dict[tuple[JoinType, str | None, str], Join] = {}
    mirrored: dict[tuple[frozenset[str], tuple[str, ...]], Join] = {}
    crossed: set[frozenset[str]] = set()
    out: list[Join | UnnestJoin] = []
    for join in joins:
        if _is_cross_join(join):
            assert isinstance(join, Join) and join.left is not None
            sides = frozenset({join.left.name, join.right.name})
            if sides in crossed:
                continue
            crossed.add(sides)
        if not isinstance(join, Join) or join.condition is not None or not join.pairs:
            out.append(join)
            continue
        relation = (
            frozenset({join.right.name} | {p.node.name for p in join.pairs}),
            tuple(_null_extended_names(join)),
        )
        mirror = mirrored.get(relation)
        if mirror is not None and (
            join.join_type == JoinType.INNER or mirror.right.name != join.right.name
        ):
            if _absorb_mirrored(mirror, join):
                continue
            out.append(join)
            continue
        mirrored.setdefault(relation, join)
        if join.join_type == JoinType.INNER:
            out.append(join)
            continue
        key = (
            join.join_type,
            join.left.name if join.left else None,
            join.right.name,
        )
        existing = merged.get(key)
        if existing is None:
            merged[key] = join
            out.append(join)
            continue
        assert existing.pairs is not None
        seen = {(p.node.name, p.left.address, p.right.address) for p in existing.pairs}
        for pair in join.pairs:
            pair_key = (pair.node.name, pair.left.address, pair.right.address)
            if pair_key not in seen:
                existing.pairs.append(pair)
                seen.add(pair_key)
        _absorb_join(existing, join)
    return _fold_inner_rejoins(out)


def _fold_inner_rejoins(joins: list[Join | UnnestJoin]) -> list[Join | UnnestJoin]:
    """An INNER join to a CTE an earlier join already brought in, from a
    different left (two merged plans each paired `w` with their own side:
    `a JOIN w`, `u JOIN w`), is a cycle: rendered, `w` appears twice. Over
    INNER joins the pairs are one conjunction, so each moves onto the INNER
    join that introduced the later of its two sides, where both are in scope.
    Left as is when that join pads (its ON would filter what it preserves)."""
    introduced: dict[str, int] = {}
    out: list[Join | UnnestJoin] = []
    for join in joins:
        if (
            isinstance(join, Join)
            and join.right.name in introduced
            and join.join_type == JoinType.INNER
            and join.condition is None
            and join.pairs
            and not join.guard
            and _fold_pairs(out, introduced, join)
        ):
            continue
        # a cross join to a CTE an INNER join already brought in adds nothing
        if (
            isinstance(join, Join)
            and _is_cross_join(join)
            and join.right.name in introduced
            and _joins_inner(out[introduced[join.right.name]])
        ):
            continue
        if isinstance(join, Join):
            introduced.setdefault(join.right.name, len(out))
        out.append(join)
    return out


def _joins_inner(join: Join | UnnestJoin) -> bool:
    return (
        isinstance(join, Join)
        and join.join_type == JoinType.INNER
        and join.condition is None
    )


def _fold_pairs(
    out: list[Join | UnnestJoin], introduced: dict[str, int], join: Join
) -> bool:
    moves: list[tuple[Join, ConceptPair]] = []
    for pair in join.pairs:
        # the base is in scope before any join: index -1
        node_at = introduced.get(pair.node.name, -1)
        right_at = introduced[join.right.name]
        target = out[max(node_at, right_at)]
        if (
            not isinstance(target, Join)
            or target.join_type != JoinType.INNER
            or target.condition is not None
        ):
            return False
        if target.right.name == join.right.name:
            moves.append((target, pair))
        else:
            moves.append(
                (
                    target,
                    ConceptPair(
                        left=pair.right,
                        right=pair.left,
                        modifiers=pair.modifiers,
                        node=join.right,
                    ),
                )
            )
    for target, pair in moves:
        assert target.pairs is not None
        if _pair_norm(target.right.name, pair) not in {
            _pair_norm(target.right.name, p) for p in target.pairs
        }:
            target.pairs.append(pair)
        _absorb_join(target, join)
    return True


def _fold_rejoined_base(
    joins: list[Join | UnnestJoin], base: str
) -> list[Join | UnnestJoin]:
    """Two merged copies of one CTE can start from different parents, so the
    other copy INNER joins this one's base (`FROM a JOIN b` beside `FROM b JOIN
    a`). Rendered, the base is aliased twice; each pair belongs on the join
    that brings its other side in."""
    out: list[Join | UnnestJoin] = []
    for join in joins:
        if not (
            isinstance(join, Join)
            and join.right.name == base
            and join.join_type == JoinType.INNER
            and join.condition is None
            and not join.modifiers
            and not join.guard
            and join.pairs
            and all(_fold_pair(join, pair, joins) for pair in join.pairs)
        ):
            out.append(join)
    return out


def _fold_pair(join: Join, pair: ConceptPair, joins: list[Join | UnnestJoin]) -> bool:
    for other in joins:
        if (
            isinstance(other, Join)
            and other.right.name == pair.node.name
            and other.join_type == JoinType.INNER
            and other.condition is None
        ):
            return _absorb_mirrored(
                other, Join(right=join.right, join_type=JoinType.INNER, pairs=[pair])
            )
    return False


def _full_join_relation(join: Join) -> list:
    """A FULL join's columns by the source each is of, whichever side states it."""
    right = _node_key(join.right)
    return [
        (
            {(_node_key(p.node), p.left.address), (right, p.right.address)},
            set(p.modifiers),
        )
        for p in join.pairs
    ]


def mirrors_full_join(join: object, held: object) -> bool:
    """`join` is `held` stated from its other side (`a FULL b`, `b FULL a`):
    kept beside it, it would rename the source their readers join to."""
    return (
        isinstance(join, Join)
        and isinstance(held, Join)
        and join.join_type == held.join_type == JoinType.FULL
        and bool(join.pairs)
        and _node_key(join.right) != _node_key(held.right)
        and _full_join_relation(join) == _full_join_relation(held)
    )
