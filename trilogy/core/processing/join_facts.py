"""The records a merge's join resolution reads and returns: what each side
holds (`SideFacts`), what the merge knows about its sides (`JoinFacts`),
the ordered joins (`JoinOrderOutput`) and the merge's padding."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Callable, Collection, Mapping
from dataclasses import dataclass, field
from functools import cached_property
from itertools import permutations

from trilogy.core.enums import (
    JoinType,
)
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.conditions import BoolExpr
from trilogy.core.models.build.datasource import BuildDatasource
from trilogy.core.models.execute.datasource import QueryDatasource

DataSource = QueryDatasource | BuildDatasource


@dataclass
class JoinOrderOutput:
    right: str
    type: JoinType
    keys: dict[str, set[str]]
    left: str | None = None
    # left sources providing the same keys, left out as redundant: a FULL
    # join needs them back (`restore_full_join_providers`)
    redundant: dict[str, set[str]] = field(default_factory=dict, compare=False)
    # the type before `ensure_content_preservation` widened it
    own_type: JoinType | None = None
    # every row of the left stream (the right) has a partner (`_narrow_covered`)
    matched_left: bool = False
    matched_right: bool = False
    # the left stream's rows the right lacks failed the WHERE
    # (`_narrow_rejected_padding`): no later join keeps them
    rejects_left: bool = False
    # the keys the ON keeps, when the walk narrowed on them alone (`_grain_keys`)
    on: frozenset[str] | None = None

    @property
    def lefts(self) -> set[str]:
        return set(self.keys.keys())


OUTER_JOIN_TYPES = (JoinType.FULL, JoinType.LEFT_OUTER, JoinType.RIGHT_OUTER)


DIRECTIONAL_OUTER_JOIN_TYPES = (JoinType.LEFT_OUTER, JoinType.RIGHT_OUTER)


@dataclass(frozen=True)
class SideFacts:
    """What a merge knows about ONE of its sides, in the merge's node spelling.

    Several fields classify the same keys: ``nullables`` is every key the side
    can emit NULL for, and ``value_nullables`` / ``extent_nullables`` /
    ``guest_padded`` / ``rollup_padded`` are the provenances that decide
    whether such a NULL pairs with another side's.
    """

    # every column the side emits, in this merge's spelling
    columns: frozenset[str] = frozenset()
    # keys the side binds as a declared SUBSET (`~`)
    partials: frozenset[str] = frozenset()
    nullables: frozenset[str] = frozenset()
    value_nullables: frozenset[str] = frozenset()
    extent_nullables: frozenset[str] = frozenset()
    guest_padded: frozenset[str] = frozenset()
    rollup_padded: frozenset[str] = frozenset()
    # the side's axes in this merge's spelling; the join ordering breaks ties
    # on how many there are
    grain: frozenset[str] = frozenset()
    # what that grain determines (its FD closure), in this merge's spelling
    determined: frozenset[str] = frozenset()
    # covers every `~`-licensed key the node emits, so extension rows ride it
    hosts: bool = False
    # every column is a one-row value computed here (a `by *` total, a
    # constant): never empty beside rows, as a stored one may be
    one_row: bool = False
    # every column is a stored one-row value or computed off one: at most a row
    scalar: bool = False
    # reads one datasource partial on its own grain (an arm of a union): its
    # rows are a subset of a whole relation's, so its partials bind no key
    arm: bool = False
    # spans the side holds a region's rows on
    held_spans: frozenset[str] = frozenset()
    # EQUAL-declared keys the side carries every value of
    complete_equal: frozenset[str] = frozenset()
    # the filter atoms every row of the side passed
    filters: tuple[BoolExpr, ...] = ()
    # the tables the side reads
    leaves: frozenset[str] = frozenset()
    # the tables every row of the side holds a row of (no join pads them)
    row_tables: frozenset[str] = frozenset()
    # its rows come through the statement's own join of rowsets, so hold the
    # rows that join pads; a rowset's own rows do not
    reads_scoped_join: bool = False
    # the one table a one-row total reads every row of, bare: the total holds
    # its row exactly when that table holds one (`_total_input`)
    total_of: str | None = None
    # held span or `~` key -> the leaf tables whose own `~` column
    # binds it here
    span_bindings: Mapping[str, frozenset[str]] = field(default_factory=dict)
    # nullable key -> the spans whose extension rows NULL it
    span_padding: Mapping[str, frozenset[str]] = field(default_factory=dict)


_NO_FACTS = SideFacts()


def whole_groups(left: SideFacts, right: SideFacts, keys: set[str]) -> bool:
    """Both sides group to one grain and the join is on all of it: at most one
    row a side for each value of `keys`, a NULL among them. A key past the grain
    is one it determines (`model` of a `tail`), which each side groups by too."""
    return left.grain == right.grain and all(
        side.grain <= keys <= side.grain | side.determined for side in (left, right)
    )


@dataclass(frozen=True)
class JoinFacts:
    """What a merge knows about every side, for typing any pair of them.

    One object because these are merge-wide: only `left`, `right` and the
    connecting keys change from pair to pair, and `get_node_joins` builds this
    once per merge.
    """

    sides: Mapping[str, SideFacts] = field(default_factory=dict)
    # keys of query-scoped FULL joins (`full`/`union join`, EQUAL/∦ declared
    # edges): neither side's domain contains the other's
    full_join_keys: frozenset[str] = frozenset()
    # the EQUAL-declared ones among them: one value space, so a side whose
    # key the graph puts within the other's has a partner for every row
    equal_keys: frozenset[str] = frozenset()
    # keys an authored relation in the environment declares: scoped partial
    # derived keys and scoped join key groups
    scoped_keys: frozenset[str] = frozenset()
    # anchor keys of query-scoped LEFT joins (declared-subset anchors)
    anchor_keys: frozenset[str] = frozenset()
    # anchors of the statement's own `subset join`s: a subset side's row with
    # no anchor partner is not in the relation
    statement_anchor_keys: frozenset[str] = frozenset()
    # keys of ROOT-member authored join groups
    authored_join_keys: frozenset[str] = frozenset()
    # each side of every authored join declaration: a pair on one is never
    # implied by another
    authored_members: frozenset[str] = frozenset()
    # the plan's regions in this merge's spelling: a holder unions the spans of
    # every region it reads, so only this says how many families the merge has
    region_partition: tuple[frozenset[str], ...] = ()
    # domains the node emits and its scope extends (less
    # `SpanScope.unextended`): a `~` key outside this set licenses no
    # extension rows here, so empty means none of them do
    demanded_domains: frozenset[str] = frozenset()
    # spans whose rows another group holds (`SpanScope.held`)
    held_keys: frozenset[str] = frozenset()
    # (absent, present): a live extension region holds `present` and lacks
    # `absent`, so `absent` determines nothing on its rows
    absent_beside: frozenset[tuple[str, str]] = frozenset()
    # an arm key of a merged attribute -> the attribute it reaches
    span_families: Mapping[str, str] = field(default_factory=dict)
    # the statement declares a `union` or `subset` join: its stream holds rows
    # of one side a total over the other never read
    padded_join: bool = False
    # two sides -> the keys the join plan pairs them on, each a column both
    # hold; a pair it does not name pairs on nothing
    pair_keys: Mapping[frozenset[str], frozenset[str]] = field(default_factory=dict)
    # two sides -> the columns of what the plan pairs them on that only one of
    # them holds: met on the rest, the pairing waits for a side holding them
    pair_gaps: Mapping[frozenset[str], frozenset[str]] = field(default_factory=dict)
    # each side's place in the one order the walk joins the merge's sides in
    # (`_stated_order`)
    side_ranks: Mapping[str, int] = field(default_factory=dict)
    # the side holding the merge's rows, when the merge states one: the walk
    # starts from it
    seed: str | None = None
    # the filter atoms the merge applies over its joined rows
    applied: tuple[BoolExpr, ...] = ()
    # the ones every consumer applies to the merge's rows instead
    # (`ConsumerProofs.atoms`): a gated join narrows on them as on its own
    consumer_applied: tuple[BoolExpr, ...] = ()
    # (sub, sup, key): `sub` holds `key` within what `sup` carries every
    # value of, so every `sub` row has a `sup` partner on it
    covered: frozenset[tuple[str, str, str]] = frozenset()
    # the ones only a rowset boundary carries: complete for its own handle,
    # not for a domain an EQUAL declaration merges the handle into
    boundary_covered: frozenset[tuple[str, str, str]] = frozenset()
    # the ones on a FULL-declared key the graph proves anyway (rule B): a
    # directed subset path between the two concepts overrides the declaration
    proven_covered: frozenset[tuple[str, str, str]] = frozenset()
    # (rows, filtered, key): `filtered` reads `rows`' stream past filters each
    # a function of `rows`' grain, so every `rows` row passing them has a
    # `filtered` partner on `key` (`_gated_twins`)
    gated_covered: frozenset[tuple[str, str, str]] = frozenset()
    # (rows, side, key): `rows` are a merge's past filters and groups that
    # preserved every row of `side` on the coalesced `key`, so a `side` row
    # `rows` lacks is one they rejected (`_read_every_row`)
    read_through: frozenset[tuple[str, str, str]] = frozenset()

    def side(self, node: str) -> SideFacts:
        return self.sides.get(node) or _NO_FACTS

    def rank(self, node: str) -> tuple[int, str]:
        """Where the merge states a side; the name decides only between two
        sides it states alike (projections of one split group)."""
        return (self.side_ranks.get(node, len(self.side_ranks)), node)

    @cached_property
    def authored_keys(self) -> frozenset[str]:
        """Keys whose typing an authored relation owns (`subset join` anchors,
        scoped coalescing members): the host/dimension direction inference
        stands down on these."""
        return self.scoped_keys | self.anchor_keys | self.authored_join_keys

    @cached_property
    def axis_keys(self) -> frozenset[str]:
        """Keys an authored FULL declares row intent for on BOTH sides, facts
        hanging off either included (``ensure_content_preservation``)."""
        return self.full_join_keys | self.anchor_keys | self.authored_join_keys

    @cached_property
    def held_spans(self) -> frozenset[str]:
        """Every span some side of the merge holds a region's rows on."""
        return frozenset().union(*(s.held_spans for s in self.sides.values()))

    def authored(self, keys: set[str]) -> bool:
        return bool(keys & self.authored_keys)

    def paired(self, a: str, b: str) -> frozenset[str]:
        """What the plan pairs two sides on."""
        return self.pair_keys.get(frozenset({a, b}), frozenset())

    @cached_property
    def stitches(self) -> Mapping[str, frozenset[str]]:
        """The sides each side must join after: a side holding a region's
        rows on a span the plan pairs it on with no side holds the padded
        rows of a stitch other sides make on that span, and a padded row a
        later join mints pairs back with nothing. The sides the plan pairs
        on such a span are that stitch. So does a lookup keyed by something
        the region's rows carry (a total by region beside the cities), after
        the holders too, or the rows a holder adds meet no value of it."""
        holders = _key_holders(self.pair_keys)
        out: dict[str, frozenset[str]] = {}
        for node, side in self.sides.items():
            own = frozenset().union(
                *(keys for pair, keys in self.pair_keys.items() if node in pair)
            )
            spans = side.held_spans - own
            beside: frozenset[str] = frozenset()
            if side.grain and side.grain <= own and not side.held_spans:
                beside = self._holders_beside(node)
                spans |= self._spans_beside(node, beside)
            after = beside.union(*(holders.get(span, set()) for span in spans))
            if after - {node}:
                out[node] = after - {node}
        return out

    def _holders_beside(self, node: str) -> frozenset[str]:
        """The region holders the plan pairs `node` with on less than they hold."""
        return frozenset(
            other
            for other, side in self.sides.items()
            if other != node
            and (keys := self.paired(node, other))
            and side.held_spans - keys
        )

    def _spans_beside(self, node: str, holders: frozenset[str]) -> frozenset[str]:
        """The spans `holders` hold beside what the plan pairs `node` with
        them on."""
        return frozenset().union(
            *(self.side(h).held_spans - self.paired(node, h) for h in holders)
        )

    @cached_property
    def transits(self) -> Mapping[frozenset[str], frozenset[str]]:
        """Each pairing of a `~` side with a coarser one that an anchor of the
        `~` side implies, with those anchors: returns pair sales on (order,
        item) and both pair orders on order. Every return has its sale, so
        returns ⋈ orders on order says nothing the sale does not, but met
        before the sale it pads orders to the returns' rows, and the sale
        beside a padded return pairs back on no item. A NULL key has no
        anchor partner, so a pairing either side can NULL is no transit."""
        out: dict[frozenset[str], frozenset[str]] = {}
        for pair, keys in self.pair_keys.items():
            if len(pair) != 2 or not keys:
                continue
            if any(keys & self.side(side).nullables for side in pair):
                continue
            anchors = frozenset(
                anchor
                for member, other in permutations(pair)
                for anchor in self.sides.keys() - pair
                if keys < (wider := self.paired(member, anchor))
                and keys <= self.paired(other, anchor)
                and _anchors(self.side(anchor), self.side(member), wider)
            )
            if anchors:
                out[pair] = anchors
        return out

    def walked_pair(self, a: str, b: str, walked: Collection[str]) -> frozenset[str]:
        """What the plan pairs two sides on, in a tree holding `walked`: a
        transit only once one of its anchors is in it."""
        anchors = self.transits.get(frozenset({a, b}))
        if anchors is not None and not anchors & set(walked):
            return frozenset()
        return self.paired(a, b)

    @cached_property
    def chords(self) -> Mapping[frozenset[str], frozenset[str]]:
        """Each pairing whose sides both determine a key the plan pairs
        other sides on, which neither holds: two facts sharing `sku` whose
        customers' ids the plan pairs. The pairing is only part of what
        relates their rows; the rest is the key their lookups pair on. A
        pairing on either side's whole grain equates all that side
        determines, so it leaves nothing out."""
        planned = frozenset().union(*self.pair_keys.values())
        out: dict[frozenset[str], frozenset[str]] = {}
        for pair, keys in self.pair_keys.items():
            if len(pair) != 2 or not keys:
                continue
            a, b = (self.side(side) for side in pair)
            if any(side.grain and side.grain <= keys for side in (a, b)):
                continue
            missing = (
                (a.determined & b.determined & planned) - keys - a.columns - b.columns
            )
            if missing:
                out[pair] = missing
        return out

    def whole(self, side: str, walked: Collection[str]) -> bool:
        """`side` joins the tree holding `walked` on all that relates them:
        every key a chord pairing (`chords`) leaves out, and every planned
        key one of the two lacks (`pair_gaps`), is held by a walked side it
        pairs with in the same join. Met on the chord alone, an
        outer join keeps the rows the missing key would have told apart."""
        lefts = [left for left in walked if self.walked_pair(side, left, walked)]
        held = frozenset().union(*(self.side(left).columns for left in lefts))
        return all(
            self.chords.get(frozenset({side, left}), frozenset())
            | self.pair_gaps.get(frozenset({side, left}), frozenset())
            <= held
            for left in lefts
        )

    def awaits_its_key(self, side: str, walked: Collection[str]) -> bool:
        """`side` determines a planned key a walked side holds and it lacks
        (`max(t.w0) by r.species, t.city` reaches `t.tree_form` only through
        `r.species`), and still pairs with a side not walked: joined before
        that side, it meets the walked rows on the rest of the key alone and
        fans out (84804). Only a preference among whole sides: one passed over
        alone hands the step to a side that is not whole."""
        lefts = [left for left in walked if self.walked_pair(side, left, walked)]
        planned = frozenset().union(*self.pair_keys.values())
        facts = self.side(side)
        return any(
            (facts.determined & self.side(left).columns & planned)
            - self.paired(side, left)
            - facts.columns
            for left in lefts
        ) and any(
            self.paired(side, other)
            for other in self.sides
            if other != side and other not in walked
        )


def _anchors(anchor: SideFacts, member: SideFacts, keys: frozenset[str]) -> bool:
    """`anchor` binds every one of `keys` completely and `member` some as
    `~`: every member row has an anchor partner on them."""
    return bool(keys & member.partials) and not keys & anchor.partials


@dataclass(frozen=True)
class _Merge:
    """A merge's sides as its joins are built: by node name, in the merge's
    spelling (`canon_node`)."""

    facts: JoinFacts
    sources: dict[str, DataSource]
    # (side, key) -> the concept the side spells the key with
    concepts: dict[tuple[str, str], BuildConcept]
    spellings: dict[str, str]
    canon_node: Callable[[str], str]


@dataclass
class _MergePadding:
    """Rows an earlier join of this merge null-extended every `padded` side
    on, to carry the regions `host` holds (`spans`). `keys`: what each side
    was paired on. `absent`: every side with no row there, the padded ones
    and each later side that could not pair with them, or paired with them
    only through its own NULL group of those rows."""

    padded: frozenset[str]
    host: str
    spans: frozenset[str]
    keys: dict[str, set[str]]
    absent: set[str]


def _key_holders(
    pair_keys: Mapping[frozenset[str], frozenset[str]],
) -> dict[str, set[str]]:
    """Each planned key's holders: the sides the plan pairs on it."""
    out: dict[str, set[str]] = defaultdict(set)
    for pair, keys in pair_keys.items():
        if len(pair) == 2:
            for key in keys:
                out[key] |= pair
    return out


@dataclass
class _MergeSides:
    """Each side by node name: its source, its spelling of each key and its
    facts."""

    sources: dict[str, DataSource]
    concepts: dict[tuple[str, str], BuildConcept]
    facts: dict[str, SideFacts]
