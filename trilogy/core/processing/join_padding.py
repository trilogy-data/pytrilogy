"""The joins a merge's sources need beside their scans, and the guards
that keep a padded side's NULLs from pairing as values."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Callable, Collection
from dataclasses import dataclass

from trilogy.constants import (
    DEFAULT_NAMESPACE,
    PRESENCE_MARKER_PREFIX,
    logger,
)
from trilogy.core.domain_graph import DomainGraph
from trilogy.core.enums import (
    Derivation,
    FunctionType,
    JoinType,
    Modifier,
    Purpose,
    SourceType,
)
from trilogy.core.graph_models import datasource_node
from trilogy.core.models.build.concept import BuildConcept, BuildGrain
from trilogy.core.models.build.environment import (
    BuildEnvironment,
)
from trilogy.core.models.build.functions import BuildFunction
from trilogy.core.models.core import DataType
from trilogy.core.models.execute.datasource import QueryDatasource, SourceJoin
from trilogy.core.models.execute.joins import GuardTerm, Join, JoinGuard
from trilogy.core.models.execute.pairs import ConceptPair, coalesced_key_groups
from trilogy.core.processing.null_provenance import (
    provenance,
    side_nullable,
)
from trilogy.core.processing.utility import (
    PADS_LEFT_JOIN_TYPES,
    PADS_RIGHT_JOIN_TYPES,
)
from trilogy.utility import string_to_hash

from .join_facts import (
    OUTER_JOIN_TYPES,
    DataSource,
    JoinFacts,
    JoinOrderOutput,
    SideFacts,
    _Merge,
    _MergePadding,
    whole_groups,
)
from .join_rows import (
    _covered_sides,
    _pads_for_different_members,
    _pair_source,
    get_modifiers,
)


def _join_covers(join: JoinOrderOutput, facts: JoinFacts) -> frozenset[tuple[str, str]]:
    """(sub, sup) of `join`'s right and each left it pairs on, a redundant
    one included, every row of `sub` having a `sup` partner on what the two
    pair on (`_covered_sides`)."""
    out: set[tuple[str, str]] = set()
    for left, keys in {**join.redundant, **join.keys}.items():
        for sub_is_left in _covered_sides(left, join.right, set(keys), facts):
            out.add((left, join.right) if sub_is_left else (join.right, left))
    return frozenset(out)


def _pairs_solid(
    left_concept: BuildConcept,
    right_concept: BuildConcept,
    left: DataSource,
    right: DataSource,
) -> bool:
    return not side_nullable(left_concept, left) and not side_nullable(
        right_concept, right
    )


def _is_authored_pair(pair: ConceptPair, members: Collection[str]) -> bool:
    return pair.left.address in members or pair.right.address in members


class _Agreement:
    """Which left nodes earlier joins equated on a column: a pair read off one
    node is implied by another node's pairs only where the two agree. Not
    `strict`, every node agrees (a lone left side, or no join history)."""

    def __init__(self, strict: bool = False) -> None:
        self.strict = strict
        self.parent: dict[tuple[str, str], tuple[str, str]] = {}

    def _find(self, item: tuple[str, str]) -> tuple[str, str]:
        while (up := self.parent.get(item, item)) != item:
            item = up
        return item

    def union(self, a: tuple[str, str], b: tuple[str, str]) -> None:
        self.parent[self._find(a)] = self._find(b)

    def same(self, left: str, right: str, address: str) -> bool:
        return (
            not self.strict
            or left == right
            or self._find((left, address)) == self._find((right, address))
        )


def _whole_coalesce_groups(
    pairs: list[ConceptPair], kept: list[ConceptPair]
) -> list[ConceptPair]:
    """`kept` with every pair of a key group it keeps any of: an outer join
    renders the group `coalesce(a.k, b.k) = c.k`, and dropping `a.k` alone
    leaves `b.k`, which a padded `b` holds NULL on every row it missed
    (`prune_outer_join_pairs` then keeps the side nothing pads)."""
    kept_ids = {id(pair) for pair in kept}
    restore = {
        id(pair)
        for group in coalesced_key_groups(pairs, _pair_source)
        if any(id(p) in kept_ids for p in group)
        for pair in group
    }
    seen: set[tuple[str, str]] = set()
    out: list[ConceptPair] = []
    for pair in pairs:
        key = (pair.right.address, pair.node.identifier)
        if (id(pair) in kept_ids or id(pair) in restore) and key not in seen:
            seen.add(key)
            out.append(pair)
    return out


def _aggregate_beside_its_grain(pair: ConceptPair, pairs: list[ConceptPair]) -> bool:
    """An aggregate paired with itself beside every key of its grain: the
    grain's pairs decide it, NULL groups included, where its own `=` would drop
    a group whose value is NULL."""
    concept = pair.left
    if (
        concept.address != pair.right.address
        or concept.derivation != Derivation.AGGREGATE
    ):
        return False
    grain = set(concept.grain.components)
    others = [
        o
        for o in pairs
        if o.node.identifier == pair.node.identifier
        and o.left.address == o.right.address
        and o.left.address != concept.address
    ]
    return bool(others) and grain <= {o.left.address for o in others}


@dataclass(frozen=True)
class _PairReduction:
    """The facts one join's pair reduction reads."""

    pairs: list[ConceptPair]
    right_grain: set[str]
    # An authored join key member (`subset`/`equal`/`union`) pairs by its own
    # physical column as part of the join's semantics. FD/grain implication
    # holds within one entity, not across independently-authored sides, so
    # inferring such a pair away changes which rows match.
    authored_members: Collection[str]
    null_safe_left: set[str]
    null_safe_right: set[str]
    agree: _Agreement

    @classmethod
    def of(
        cls,
        pairs: list[ConceptPair],
        right_source: DataSource,
        domain_graph: DomainGraph | None,
        agreement: _Agreement | None,
    ) -> _PairReduction:
        return cls(
            pairs,
            set(right_source.grain.components),
            domain_graph.authored_join_members() if domain_graph else frozenset(),
            {pair.left.address for pair in pairs if pair.is_nullable},
            {pair.right.address for pair in pairs if pair.is_nullable},
            agreement or _Agreement(),
        )


def _fd_pruned(facts: _PairReduction, domain_graph: DomainGraph) -> set[int]:
    """FD-closure pruning (docs/domain_graph_design.md step 4): a pair both of
    whose sides are functionally determined by the SURVIVING joined keys is
    redundant, since equality on the determinants implies equality here.
    A property paired beside its own keys is the simplest case (its keys ->
    property FD is declared); the closure also sees transitive dependencies
    and grain FDs carried through complete bindings. Greedy over a working
    determinant set so mutually-dependent keys keep exactly one pair; grain
    pairs are never pruned (the grain restriction relies on them).
    Only a key paired on plain equality vouches for its dependents. A
    null-safe pair also matches NULL to NULL, and an FD says nothing about
    rows with no key: two extension families both pad `item_id`, and
    `product_id` is the one pair that still tells them apart.
    Equality on one left node's keys says nothing about another left node's
    columns unless an earlier join equated the two nodes on them
    (`agreement`): `d0.species = r.species` leaves `gate.tree_form` free
    when the gate joined on `city` alone."""
    pairs = facts.pairs
    left_keys = {
        pair.left.address for pair in pairs if pair.left.purpose == Purpose.KEY
    }
    right_keys = {
        pair.right.address for pair in pairs if pair.right.purpose == Purpose.KEY
    }
    working = [
        pair
        for pair in pairs
        if pair.left.address in left_keys - facts.null_safe_left
        and pair.right.address in right_keys - facts.null_safe_right
    ]
    fd_pruned: set[int] = set()
    for index, pair in enumerate(pairs):
        left_addr, right_addr = pair.left.address, pair.right.address
        if right_addr in facts.right_grain:
            continue
        if _is_authored_pair(pair, facts.authored_members):
            continue
        node = pair.node.identifier
        determinants = [
            other
            for other in working
            if facts.agree.same(node, other.node.identifier, other.left.address)
        ]
        determinant_left = {o.left.address for o in determinants} - {left_addr}
        determinant_right = {o.right.address for o in determinants} - {right_addr}
        if not (determinant_left and determinant_right):
            continue
        if domain_graph.determines(
            determinant_left, left_addr
        ) and domain_graph.determines(determinant_right, right_addr):
            fd_pruned.add(index)
            working = [
                o
                for o in working
                if (o.left.address, o.right.address) != (left_addr, right_addr)
            ]
    return fd_pruned


def _distinct_pairs(
    facts: _PairReduction, fd_pruned: set[int], is_outer: bool
) -> list[ConceptPair]:
    pairs, agree = facts.pairs, facts.agree
    final: list[ConceptPair] = []
    seen: set[tuple[str, str]] = set()
    # one column paired from two left nodes is one pair only where an earlier
    # join equated them on it (`agreement`): met on another key alone, each
    # node's own equality is what ties its rows to the right's
    right_left_seen: dict[tuple[str, str], tuple[bool, str]] = {}
    for index, pair in enumerate(pairs):
        dedup_key = (pair.right.address, pair.node.identifier)
        if dedup_key in seen:
            continue
        rl_key = (pair.right.address, pair.left.address)
        prior = right_left_seen.get(rl_key)
        if (
            prior is not None
            and not is_outer
            and not (prior[0] or pair.is_partial)
            and agree.same(prior[1], pair.node.identifier, pair.left.address)
        ):
            continue
        if index in fd_pruned or _aggregate_beside_its_grain(pair, pairs):
            continue

        seen.add(dedup_key)
        right_left_seen[rl_key] = (
            (prior is not None and prior[0]) or pair.is_partial,
            prior[1] if prior else pair.node.identifier,
        )
        final.append(pair)
    return final


def _grain_restricted(
    facts: _PairReduction, final: list[ConceptPair]
) -> list[ConceptPair]:
    """Where every right grain column is paired, none null-safely, a pair off
    the grain (and not authored) is dropped once the grain pairs tie its left
    node to the right."""
    grain = facts.right_grain
    all_keys = {x.right.address for x in final}
    if not grain or not grain.issubset(all_keys) or grain & facts.null_safe_right:
        return final
    grain_pairs = [x for x in final if x.right.address in grain]
    return [
        x
        for x in final
        if x.right.address in grain
        or _is_authored_pair(x, facts.authored_members)
        or not all(
            any(
                y.right.address == component
                and facts.agree.same(
                    x.node.identifier, y.node.identifier, y.left.address
                )
                for y in grain_pairs
            )
            for component in grain
        )
    ]


def reduce_concept_pairs(
    pairs: list[ConceptPair],
    right_source: DataSource,
    join_type: JoinType = JoinType.INNER,
    domain_graph: DomainGraph | None = None,
    agreement: _Agreement | None = None,
) -> list[ConceptPair]:
    facts = _PairReduction.of(pairs, right_source, domain_graph, agreement)
    fd_pruned = (
        _fd_pruned(facts, domain_graph)
        if domain_graph is not None and domain_graph.fd_edges
        else set()
    )
    is_outer = join_type in OUTER_JOIN_TYPES
    final = _grain_restricted(facts, _distinct_pairs(facts, fd_pruned, is_outer))
    return _whole_coalesce_groups(pairs, final) if is_outer else final


def _hidden_addresses(datasource: DataSource) -> set[str]:
    return {
        h.address if isinstance(h, BuildConcept) else h
        for h in datasource.hidden_concepts
    }


def _padding_witness(
    merge: _Merge, node: str, spans: frozenset[str]
) -> list[BuildConcept]:
    """Columns of side `node` that are NULL exactly on the rows padded for
    `spans`: one per span, a KEY padded by it that carries no value NULL (the
    solid grain's, absent on a row standing in for a region's member; a
    property is NULL on a `~?` NULL member's row too) and no extent NULL (a
    key an outer join found no partner for is NULL on solid rows too). Empty
    when a span has none."""
    datasource = merge.sources[node]
    out: list[BuildConcept] = []
    hidden = _hidden_addresses(datasource)
    stamp = provenance(datasource)
    extent = stamp.extent
    for span in sorted(spans):
        padded: set[str] = set()
        for spelling, named in merge.spellings.items():
            if merge.canon_node(named) == span:
                padded |= stamp.padded_by(frozenset({spelling}))
        witnesses = sorted(
            (
                c
                for c in datasource.output_concepts
                if c.purpose == Purpose.KEY
                and c.address in padded
                and c.address not in hidden
                and c.address not in extent
                and not stamp.values(c)
            ),
            key=lambda c: c.address,
        )
        if not witnesses:
            return []
        if witnesses[0] not in out:
            out.append(witnesses[0])
    return out


def _row_witness(
    datasource: DataSource, prefer: list[BuildConcept]
) -> BuildConcept | None:
    """A column of `datasource` NULL exactly where the side has no row: a KEY
    it never emits NULL for, the join key it was paired on first."""
    hidden = _hidden_addresses(datasource)
    emitted = {c.address for c in datasource.output_concepts}
    for c in (*prefer, *sorted(datasource.output_concepts, key=lambda c: c.address)):
        if (
            c.purpose == Purpose.KEY
            and c.address in emitted
            and c.address not in hidden
            and not side_nullable(c, datasource)
        ):
            return c
    return None


def _mark_present(datasource: QueryDatasource, marker: BuildConcept) -> None:
    """A UNION's arms each project the marker, so the union has it."""
    datasource.presence_marker = marker
    if datasource.source_type == SourceType.UNION:
        for arm in datasource.datasources:
            assert isinstance(arm, QueryDatasource)
            _mark_present(arm, marker)


def _presence_marker(datasource: DataSource) -> BuildConcept | None:
    """A constant `datasource` projects so a join can tell its padded rows
    from its rows: the side had no column NULL exactly there."""
    if not isinstance(datasource, QueryDatasource):
        return None
    if datasource.presence_marker is not None:
        return datasource.presence_marker
    name = f"{PRESENCE_MARKER_PREFIX}{string_to_hash(datasource.identifier)}"
    marker = BuildConcept(
        name=name,
        canonical_name=name,
        namespace=DEFAULT_NAMESPACE,
        datatype=DataType.INTEGER,
        purpose=Purpose.CONSTANT,
        derivation=Derivation.CONSTANT,
        grain=BuildGrain(),
        build_is_aggregate=False,
        lineage=BuildFunction(
            operator=FunctionType.CONSTANT,
            arguments=[1],
            output_data_type=DataType.INTEGER,
            output_purpose=Purpose.CONSTANT,
        ),
    )
    _mark_present(datasource, marker)
    return marker


def _padded_before(joins: list[JoinOrderOutput]) -> list[frozenset[str]]:
    """Per join, the sides an earlier join NULL-pads: a left read off one is
    NULL on rows the stream keeps, so where two lefts an earlier join equated
    pair one key, the unpadded one speaks for both (`reduce_concept_pairs`
    keeps the first)."""
    out: list[frozenset[str]] = []
    joined: set[str] = set()
    padded: set[str] = set()
    for join in joins:
        out.append(frozenset(padded))
        joined |= join.lefts | ({join.left} if join.left else set())
        if join.type in PADS_LEFT_JOIN_TYPES:
            padded |= joined
        if join.type in PADS_RIGHT_JOIN_TYPES:
            padded.add(join.right)
        joined.add(join.right)
    return out


def _side_witness(
    side: str, keys: Collection[str], merge: _Merge
) -> BuildConcept | None:
    source = merge.sources[side]
    paired = [
        merge.concepts[(side, k)] for k in sorted(keys) if (side, k) in merge.concepts
    ]
    return _row_witness(source, paired) or _presence_marker(source)


def _padding_clause(
    padding: _MergePadding, presence: set[frozenset[str]], merge: _Merge
) -> tuple[GuardTerm, ...] | None:
    """False exactly on the padding's rows: some padded side has a row (the
    fewest whose rows cover every row any of them has, paired sides first),
    or the host has none (tested only when some row lacks it and every
    padded side). None when a side to test has no witness."""
    rows = [present & padding.padded for present in presence]
    covered: set[str] = set()
    terms: list[tuple[str, bool]] = []
    for side in sorted(padding.padded, key=lambda s: (s not in padding.keys, s)):
        if any(side in row and not row & covered for row in rows):
            covered.add(side)
            terms.append((side, True))
    if any(
        padding.host not in present and not row for present, row in zip(presence, rows)
    ):
        terms.append((padding.host, False))
    tested: list[GuardTerm] = []
    for side, present in terms:
        witness = _side_witness(side, padding.keys.get(side, ()), merge)
        if witness is None:
            return None
        tested.append(GuardTerm(witness, merge.sources[side], present))
    return tuple(tested) or None


def _absent_key_groups(
    pairs: list[ConceptPair], absent: set[str]
) -> list[list[ConceptPair]]:
    """The join's keys (its pairs grouped by right concept, as they render
    coalesced) NULL by absence on rows where no `absent` side has a row:
    every left side providing them is one of those."""
    groups: dict[str, list[ConceptPair]] = defaultdict(list)
    for pair in pairs:
        groups[pair.right.address].append(pair)
    return [
        group
        for group in groups.values()
        if all(datasource_node(p.node.identifier) in absent for p in group)
    ]


def _pads_beside(other: SideFacts, key: str, spans: frozenset[str]) -> bool:
    """`other` holds those regions' rows too: its NULL group on `key` is the
    same rows, and pairs."""
    return bool(
        other.held_spans & spans or other.span_padding.get(key, frozenset()) & spans
    )


def _equality_drops_padding(
    pairs: list[ConceptPair],
    padded: SideFacts,
    spans: frozenset[str],
    canon_node: Callable[[str], str],
) -> bool:
    """The join compares with `=` a key those regions also pad: the padded
    rows are NULL on it and pair with nothing."""
    return any(
        not pair.is_nullable
        and spans
        <= padded.span_padding.get(canon_node(pair.right.address), frozenset())
        for pair in pairs
    )


def _one_group_each(left: SideFacts, right: SideFacts, keys: set[str]) -> bool:
    """The sides are `whole_groups` on `keys`, so each holds one NULL group,
    whatever it was padded for: the select's one row of no key
    (`select name, count(o_code), count(model)`). A NULL one side holds as a
    value (a flight of no tail) is a group of its own beside the padding."""
    return whole_groups(left, right, keys) and bool(
        keys & left.value_nullables
    ) == bool(keys & right.value_nullables)


def _padding_guard(
    join: JoinOrderOutput,
    merge: _Merge,
    earlier: list[_MergePadding],
    pairs: list[ConceptPair],
    presence: set[frozenset[str]],
) -> JoinGuard:
    """A key NULL by absence never pairs with a value-NULL group.

    A side whose NULLs on a key are both (`pstatus`, a no-ELSE CASE, on a
    stream a region padded) keeps the null-safe pairing for its value NULLs
    and excludes its padded rows: `order_id is not null`, a column NULL
    exactly there. Padding an earlier join of this merge added (`customers
    LEFT orders`, then `orders.bucket` paired with `targets.bucket`) is the
    rows where the host has a row and the padded side none:
    `orders.customer_id is not null or customers.customer_id is null`, the
    second test dropped when no row lacks both sides. The
    other side's NULL group is a value of rows that are not the region's,
    unless it holds the region too (`_pads_beside`), or both sides group to
    the keys: their GROUP BY already united the two NULLs (`_one_group_each`)."""
    facts = merge.facts
    if all(
        _one_group_each(facts.side(left), facts.side(join.right), keys)
        for left, keys in join.keys.items()
    ):
        return ()
    clauses: list[tuple[GuardTerm, ...]] = []
    for left_node, keys in join.keys.items():
        if _one_group_each(facts.side(left_node), facts.side(join.right), keys):
            continue
        for padded_node, other_node in (
            (left_node, join.right),
            (join.right, left_node),
        ):
            padded, other = facts.side(padded_node), facts.side(other_node)
            for key in sorted(keys):
                spans = padded.span_padding.get(key, frozenset())
                if (
                    not spans
                    or key not in padded.value_nullables
                    or key not in other.value_nullables
                    or _pads_beside(other, key, spans)
                    or _equality_drops_padding(pairs, padded, spans, merge.canon_node)
                ):
                    continue
                witnesses = _padding_witness(merge, padded_node, spans)
                if not witnesses:
                    logger.info(
                        f"[JOIN_RESOLUTION] no row witness to keep {padded_node}'s"
                        f" padding on {key} from pairing with {other_node}"
                    )
                for witness in witnesses:
                    clause = (GuardTerm(witness, merge.sources[padded_node], True),)
                    if clause not in clauses:
                        clauses.append(clause)
    for coalesced in _coalesced_padding_clauses(join.right, pairs, presence, merge):
        if coalesced not in clauses:
            clauses.append(coalesced)
    right = facts.side(join.right)
    for padding in earlier:
        absent = _absent_key_groups(pairs, padding.absent)
        if not absent:
            continue
        if any(
            _pads_beside(right, merge.canon_node(group[0].right.address), padding.spans)
            for group in absent
        ):
            # the right's NULL group is those rows: paired there, its key is
            # their NULL too, and a later side reading it pairs the padding
            padding.absent.add(join.right)
            continue
        if not all(any(p.is_nullable for p in group) for group in absent):
            # a key compared with `=` never pairs a NULL
            padding.absent.add(join.right)
            continue
        tested = _padding_clause(padding, presence, merge)
        if tested is None:
            logger.info(
                f"[JOIN_RESOLUTION] no row witness to keep {sorted(padding.padded)}'s"
                f" padding from pairing on {join.right}"
            )
            continue
        clauses.append(tested)
        padding.absent.add(join.right)
    return tuple(clauses)


def _names_facts(side: SideFacts, key: str) -> bool:
    """`side`'s NULL `key` is a row of its own, a value NULL or a guest's (a
    tree of no city), not padding for a member no row names (a customer of no
    order), which no total has a group of."""
    return key in side.value_nullables | side.guest_padded


def _holds_null_group(side: SideFacts, other: SideFacts, key: str) -> bool:
    """`side` has the rows of `other`'s NULL group on `key`: a value NULL of
    both, or one region's padding (`_pads_beside`)."""
    return key in side.value_nullables & other.value_nullables or _pads_beside(
        other, key, side.span_padding.get(key, frozenset())
    )


def _coalesced_padding_clauses(
    right: str,
    pairs: list[ConceptPair],
    presence: set[frozenset[str]],
    merge: _Merge,
) -> list[tuple[GuardTerm, ...]]:
    """A key the join compares null-safely off several lefts (a FULL key,
    coalesced) pairs every left's NULL so: one whose NULLs are only padding
    (`addresses LEFT customers`) beside one that has the right's NULL group
    (`_holds_null_group`) would pair its padded rows with that group. Each
    such left's rows pair only where it holds the key, or has no row."""
    facts = merge.facts
    other = facts.side(right)
    groups: dict[str, list[ConceptPair]] = defaultdict(list)
    for pair in pairs:
        groups[pair.right.address].append(pair)
    out: list[tuple[GuardTerm, ...]] = []
    for group in groups.values():
        key = merge.canon_node(group[0].right.address)
        if not any(p.is_nullable for p in group):
            continue
        sides = {
            datasource_node(p.node.identifier): (
                p,
                facts.side(datasource_node(p.node.identifier)),
            )
            for p in group
        }
        if not any(_holds_null_group(side, other, key) for _, side in sides.values()):
            continue
        for node, (pair, side) in sides.items():
            spans = side.span_padding.get(key, frozenset())
            if (
                not spans
                or key in side.value_nullables
                or _pads_beside(other, key, spans)
            ):
                continue
            clause: tuple[GuardTerm, ...] = (GuardTerm(pair.left, pair.node, True),)
            if any(node not in present for present in presence):
                absent = _row_witness(pair.node, []) or _presence_marker(pair.node)
                if absent is None:
                    continue
                clause += (GuardTerm(absent, pair.node, False),)
            out.append(clause)
    return out


def _presence_after(
    presence: set[frozenset[str]], join: JoinOrderOutput
) -> set[frozenset[str]]:
    """Which sides have a row, over the rows of the stream once `join` is
    applied: one set per pattern a row can show."""
    right = frozenset({join.right})
    out = {present | right for present in presence}
    if join.type in PADS_RIGHT_JOIN_TYPES:
        out |= presence
    if join.type in PADS_LEFT_JOIN_TYPES:
        out.add(right)
    return out


def _padding_guards(
    joins: list[JoinOrderOutput],
    base_joins: list[SourceJoin],
    paddings: list[list[_MergePadding]],
    merge: _Merge,
) -> list[JoinGuard]:
    """Each join's guard, in join order: a join is guarded against the
    padding the joins before it added, read off the key pairs it renders."""
    earlier: list[_MergePadding] = []
    presence = {frozenset(joins[0].lefts)} if joins else set()
    out: list[JoinGuard] = []
    for join, base, added in zip(joins, base_joins, paddings):
        out.append(_padding_guard(join, merge, earlier, base.pairs or [], presence))
        earlier += added
        presence = _presence_after(presence, join)
    return out


def _pairs_region_padding(
    padded_for: frozenset[str], right: SideFacts, key: str
) -> bool:
    """The left key is NULL on rows padded for a region `right` holds too: an
    aggregate over the region's rows grouped by a key absent there
    (`count(customer_id) by status`) puts them in its NULL group. The two
    NULLs are the same rows and pair."""
    return bool(padded_for & right.held_spans) and key in right.nullables


def _pairs_solid_padding(
    outer_padded: bool, left: SideFacts, right: SideFacts, key: str
) -> bool:
    """`_pairs_region_padding` with the sides swapped: `left` holds a region
    and no NULL `key` of its own, and an earlier join padded it on a solid row
    with no member there (a tree of no city). A group over the same region's
    rows beside the solid ones, or over solid rows NULL on `key` for want of
    that member, holds that row in its NULL group."""
    return (
        outer_padded
        and bool(
            left.held_spans
            & (right.held_spans | right.span_padding.get(key, frozenset()))
        )
        and key not in left.nullables
        and key in right.nullables & right.grain
    )


def _pairs_implied_padding(
    outer_padded: bool,
    left: SideFacts,
    right: SideFacts,
    key: str,
    keys: Collection[str],
) -> bool:
    """The join's other keys hold `left`'s grain, which determines `key`, and
    an earlier join padded it: they name the row, and the right's NULL there
    is the value `left` lacks (the population of a tree's absent city)."""
    return (
        outer_padded
        and bool(left.grain)
        and left.grain <= set(keys) - {key}
        and key in left.determined - left.nullables
        and key in right.nullables
    )


def _padded_alike(
    left: SideFacts,
    right: SideFacts,
    key: str,
    keys: Collection[str],
    absent_beside: frozenset[tuple[str, str]],
) -> bool:
    """Both sides NULL `key` for one span, and a key of the join is present on
    a region `key` is absent on: the two NULLs are that region's rows, which
    the present key tells apart (the aircraft-less model's `tail_num`, paired
    beside its `model_code`)."""
    return any((key, other) in absent_beside for other in keys) and bool(
        left.span_padding.get(key, frozenset())
        & right.span_padding.get(key, frozenset())
    )


def _pair_modifiers(
    merge: _Merge,
    left: str,
    right: str,
    key: str,
    keys: set[str],
    padded_for: frozenset[str],
    outer_padded: bool = False,
) -> list[Modifier]:
    """How `key` pairs `left` with `right`, one of the `keys` the join is on;
    `padded_for` is the regions earlier joins padded `left` for, and
    `outer_padded` whether an earlier join null-extends `left` at all."""
    facts = merge.facts
    left_facts, right_facts = facts.side(left), facts.side(right)
    partial = [Modifier.PARTIAL] if key in left_facts.partials else []
    # a key both sides NULL as a value too pairs its value NULLs;
    # `_padding_guard` keeps the padding out
    if (
        key not in left_facts.value_nullables & right_facts.value_nullables
        and _pads_for_different_members(
            left_facts, right_facts, keys, facts.span_families
        )
    ):
        if _one_group_each(left_facts, right_facts, keys):
            return [Modifier.NULLABLE, *partial]
        return partial
    if (
        _pairs_region_padding(padded_for, right_facts, key)
        or _pairs_solid_padding(outer_padded, left_facts, right_facts, key)
        or _pairs_implied_padding(outer_padded, left_facts, right_facts, key, keys)
        or _padded_alike(left_facts, right_facts, key, keys, facts.absent_beside)
        or _pairs_relation_padding(merge, left, key, outer_padded, right_facts)
    ):
        return [Modifier.NULLABLE, *partial]
    left_source, right_source = merge.sources[left], merge.sources[right]
    return (
        get_modifiers(
            merge.concepts[(left, key)],
            merge.concepts[(right, key)],
            left_source,
            right_source,
            anchored=any(
                _pairs_solid(
                    merge.concepts[(left, other)],
                    merge.concepts[(right, other)],
                    left_source,
                    right_source,
                )
                for other in keys - {key}
            ),
            applied=facts.applied,
            keys={
                merge.concepts[(right, k)].address
                for k in keys
                if _names_facts(left_facts, k) and _names_facts(right_facts, k)
            },
        )
        + partial
    )


def _pairs_relation_padding(
    merge: _Merge, left: str, key: str, outer_padded: bool, right: SideFacts
) -> bool:
    """A rowset column read off a side the relation's outer join padded is
    NULL on the other rowset's rows alone; a side grouping the joined rows by
    it holds those rows in its NULL group (`Rowsets.total_column_padded`)."""
    return (
        outer_padded
        and key in right.nullables
        and merge.concepts[(left, key)].derivation == Derivation.ROWSET
    )


def _source_join(
    j: JoinOrderOutput,
    padded_sides: dict[str, frozenset[str]],
    outer_padded: frozenset[str],
    merge: _Merge,
    environment: BuildEnvironment,
    agreement: _Agreement,
) -> SourceJoin:
    ds_node_map, ds_concept_map = merge.sources, merge.concepts
    return Join(
        left=ds_node_map[j.left] if j.left else None,
        right=ds_node_map[j.right],
        join_type=j.type,
        own_type=j.own_type,
        matched_left=j.matched_left,
        matched_right=j.matched_right,
        covers=frozenset(
            (ds_node_map[sub].identifier, ds_node_map[sup].identifier)
            for sub, sup in _join_covers(j, merge.facts)
        ),
        concepts=[] if not j.keys else None,
        pairs=reduce_concept_pairs(
            [
                ConceptPair(
                    left=ds_concept_map[(k, concept)],
                    right=ds_concept_map[(j.right, concept)],
                    node=ds_node_map[k],
                    modifiers=_pair_modifiers(
                        merge,
                        k,
                        j.right,
                        concept,
                        v,
                        padded_sides.get(k, frozenset()),
                        k in outer_padded,
                    ),
                )
                for k, v in sorted(j.keys.items(), key=lambda kv: kv[0] in outer_padded)
                # sorted: v is a set, and reduce_concept_pairs prunes
                # greedily in input order, so unordered iteration would
                # make the surviving pair set vary run to run.
                for concept in sorted(v)
                if j.on is None or concept in j.on
            ],
            ds_node_map[j.right],
            j.type,
            domain_graph=environment.domain_graph,
            agreement=agreement,
        ),
    )


def _agree_on(agreement: _Agreement, join: SourceJoin) -> None:
    for pair in join.pairs or []:
        if not pair.is_nullable:
            agreement.union(
                (pair.node.identifier, pair.left.address),
                (join.right.identifier, pair.right.address),
            )


def _source_joins(
    joins: list[JoinOrderOutput],
    paddings: list[list[_MergePadding]],
    region_padded: list[dict[str, frozenset[str]]],
    merge: _Merge,
    environment: BuildEnvironment,
) -> list[SourceJoin]:
    agreement = _Agreement(strict=True)
    base_joins: list[SourceJoin] = []
    for j, padded_sides, outer_padded in zip(
        joins, region_padded, _padded_before(joins)
    ):
        base = _source_join(
            j, padded_sides, outer_padded, merge, environment, agreement
        )
        _agree_on(agreement, base)
        base_joins.append(base)
    for base, guard in zip(
        base_joins, _padding_guards(joins, base_joins, paddings, merge)
    ):
        base.guard = guard
    return base_joins
