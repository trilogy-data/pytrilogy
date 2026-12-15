from __future__ import annotations

from collections import defaultdict
from collections.abc import Callable, Collection, Iterable, Mapping, Sequence
from collections.abc import Set as AbstractSet
from dataclasses import dataclass, field, replace
from functools import cached_property, partial
from itertools import permutations
from typing import Any

from trilogy.constants import (
    DEFAULT_NAMESPACE,
    PRESENCE_MARKER_PREFIX,
    RECURSIVE_GATING_CONCEPT,
    logger,
)
from trilogy.core.domain_graph import DomainGraph, ResolvedRelation
from trilogy.core.enums import (
    BooleanOperator,
    Derivation,
    FunctionType,
    Granularity,
    JoinType,
    Modifier,
    Purpose,
    SourceType,
)
from trilogy.core.exceptions import UnresolvableQueryException
from trilogy.core.graph_models import address_node, datasource_node, node_address
from trilogy.core.models.build import (
    BoolExpr,
    BuildAggregateWrapper,
    BuildComparison,
    BuildConcept,
    BuildConditional,
    BuildDatasource,
    BuildFunction,
    BuildGrain,
    BuildParenthetical,
    BuildRowsetItem,
    BuildUnionDatasource,
    get_grouped_aggregate_wrapper,
    rowset_of,
)
from trilogy.core.models.build_environment import (
    BuildEnvironment,
    SpanScope,
)
from trilogy.core.models.core import DataType
from trilogy.core.models.execute import (
    ConceptPair,
    GuardTerm,
    Join,
    JoinGuard,
    QueryDatasource,
    SourceJoin,
    UnnestJoin,
    coalesced_key_groups,
    preserved_key_pairs,
)
from trilogy.core.models.keyspace import Keyspace
from trilogy.core.processing import plan_trace
from trilogy.core.processing.aggregate_rollup import pending_rollups
from trilogy.core.processing.condition_utility import (
    CONDITION_TYPES,
    args_holding_on_absent,
    decompose_condition,
    is_scalar_condition,
    lineage_reads_any,
    non_null_proofs,
    padding_disjuncts,
    zero_rejections,
)
from trilogy.core.processing.functional_dependency import (
    row_keys,
    strict_fd_closure,
)
from trilogy.core.processing.join_key_groups import (
    authored_join_pair_candidates,
    axis_member_keys,
    axis_scalar_reads,
    is_coalescing_axis,
)
from trilogy.core.processing.null_provenance import (
    NullProvenance,
    provenance,
    side_nullable,
)
from trilogy.core.processing.utility import (
    PADS_LEFT_JOIN_TYPES,
    PADS_RIGHT_JOIN_TYPES,
    applied_atoms,
    equivalent_addresses,
    join_left_sources,
    joined_right_ids,
    left_deep_joins,
    padded_before,
    padded_by,
    padded_sources,
    set_sources,
    unpadded_join_type,
)
from trilogy.utility import string_to_hash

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


def held_region_spans(source: DataSource) -> frozenset[str]:
    """Spans a source holds a region's rows on; a leaf holds none."""
    return source.region_spans if isinstance(source, QueryDatasource) else frozenset()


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


@dataclass(frozen=True)
class PlannedPairs:
    """A merge's join plan, pair by pair of its parents."""

    # id of each planned parent -> the planned groups whose rows it holds
    sides: Mapping[int, frozenset[str]]
    # two groups (one, for a group split into projections) -> what they may
    # pair on
    keys: Mapping[frozenset[str], frozenset[str]]
    # groups whose rows are finer than what the plan knows of them (a derived
    # connector's subplan): each also pairs on its resolved grain
    grain_paired: frozenset[str] = frozenset()
    # the groups in the order the plan joins them when nothing else decides;
    # a group it leaves out comes after, in no stated order
    order: tuple[str, ...] = ()

    @classmethod
    def star(
        cls, hub: object, spokes: Sequence[tuple[object, frozenset[str]]]
    ) -> PlannedPairs:
        """`hub` joined to each spoke on that spoke's keys: two spokes pair
        only on keys both join the hub on."""
        sides = ["hub", *(f"spoke{i}" for i in range(len(spokes)))]
        keys = {side: spoke[1] for side, spoke in zip(sides[1:], spokes)}
        # the hub's rows are the merge's: each spoke hangs off them
        return cls(
            {
                id(node): frozenset({side})
                for node, side in zip([hub, *(n for n, _ in spokes)], sides)
            },
            {
                frozenset({a, b}): keys[b] if a == "hub" else keys[a] & keys[b]
                for i, a in enumerate(sides)
                for b in sides[i + 1 :]
            },
            order=("hub",),
        )

    @classmethod
    def over_scans(
        cls,
        sides: Mapping[int, frozenset[str]],
        keys: Mapping[frozenset[str], frozenset[str]],
        datasources: Mapping[str, BuildDatasource | BuildUnionDatasource],
        grain_paired: frozenset[str] = frozenset(),
    ) -> PlannedPairs:
        """A plan between datasource scans, stating `scan_precedence` over
        each scan's declared grain. A side no datasource names (a derived
        connector, whose rows are its subplan's) states none."""
        grains = {
            name: frozenset(datasources[name].grain.components)
            for name in sorted(frozenset().union(*sides.values()))
            if name in datasources
        }
        return cls(
            sides,
            keys,
            grain_paired=grain_paired,
            order=scan_precedence(keys, grains),
        )

    def rank(self, groups: frozenset[str]) -> int:
        """Where a side holding `groups` comes in the plan's order: the join
        walk breaks the ties its facts leave on it before any spelling."""
        return min(
            (i for i, gid in enumerate(self.order) if gid in groups),
            default=len(self.order),
        )

    @property
    def permitted(self) -> frozenset[str]:
        """Everything the merge may pair on, across all of its sides."""
        return frozenset().union(*self.keys.values())

    def rebound(self, ids: Mapping[int, int]) -> PlannedPairs:
        """The plan over parents replaced by others: `ids` maps a replaced
        parent's id to its replacement's."""
        return replace(
            self, sides={ids.get(key, key): side for key, side in self.sides.items()}
        )

    def joined(
        self, key: int, side: frozenset[str], keys: frozenset[str]
    ) -> PlannedPairs:
        """The plan with one more parent, holding `side`, paired with every
        planned group on `keys`."""
        others = frozenset().union(*self.sides.values()) - side
        return replace(
            self,
            sides={**self.sides, key: side},
            keys={
                **self.keys,
                **{
                    frozenset({a, b}): self.keys.get(frozenset({a, b}), frozenset())
                    | keys
                    for a in side
                    for b in others
                },
            },
        )

    def between(self, left: frozenset[str], right: frozenset[str]) -> frozenset[str]:
        return frozenset().union(
            *(
                self.keys.get(frozenset({a, b}), frozenset())
                for a in left
                for b in right
            )
        )


def scan_precedence(
    keys: Mapping[frozenset[str], frozenset[str]],
    grains: Mapping[str, frozenset[str]],
) -> tuple[str, ...]:
    """The order a merge of scans joins them in when nothing else decides,
    as `JoinPlan.precedence` states it for groups: a scan of rows before
    the lookups its pairings identify (a scan whose grain lies inside the
    keys it pairs on), finer rows first. A scan of no declared grain is
    stated with the coarsest. Where a `~` binding puts a scan is resolve's
    to state (`_binding_tiers`)."""
    looked_up = {
        side
        for pair, pairs in keys.items()
        if len(pair) == 2
        for side in pair
        if grains.get(side) and grains[side] <= pairs
    }
    return tuple(
        sorted(sorted(grains), key=lambda s: (s in looked_up, -len(grains[s])))
    )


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
        on such a span are that stitch."""
        holders = _key_holders(self.pair_keys)
        out: dict[str, frozenset[str]] = {}
        for node, side in self.sides.items():
            own = frozenset().union(
                *(keys for pair, keys in self.pair_keys.items() if node in pair)
            )
            after = frozenset().union(
                *(holders.get(span, set()) for span in side.held_spans - own)
            )
            if after - {node}:
                out[node] = after - {node}
        return out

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


def _preserving(left: bool) -> JoinType:
    """The directional join keeping the left side's rows, else the right's."""
    return JoinType.LEFT_OUTER if left else JoinType.RIGHT_OUTER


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


def _is_nullable_grain_aligned_merge(
    left: SideFacts, right: SideFacts, all_connecting_keys: set[str]
) -> bool:
    """Both sides are complete group-sets at the merge grain (each side's
    grain sits within the connecting keys, so each row is a result in its own
    right rather than feeder content for the other side) and no side can pair
    completely on intact keys. Only extent nullability (a `?` binding, outer
    join padding) weakens a domain claim; when the keys free of it still cover
    one side's grain, that side's intact claim makes the pairing total (a
    value-nullable attribute riding a solid key that determines it) and the
    ordinary directional/INNER typing stands."""
    if not (
        left.grain
        and right.grain
        and left.grain <= all_connecting_keys
        and right.grain <= all_connecting_keys
    ):
        return False
    solid = all_connecting_keys - left.extent_nullables - right.extent_nullables
    return not (left.grain <= solid or right.grain <= solid)


def _unpaired_value_nulls(
    keys: set[str], held: frozenset[str], feeder: SideFacts, holder: SideFacts
) -> bool:
    """A NULL the feeder carries on a join key with nothing to pair it.

    On the region's own key (``held``) an extent NULL always vetoes: a guest
    names no member. Otherwise a value NULL vetoes only when the holder has no
    value NULL of its own, since two value NULLs pair null-safely. A key the
    feeder NULLs for a `~?` guest pairs only with a holder padded for the same
    guests."""
    for key in keys:
        feeder_value = key in feeder.value_nullables
        feeder_extent = key in feeder.extent_nullables
        if not (feeder_value or feeder_extent):
            continue
        if key in held and feeder_extent:
            return True
        if key in feeder.guest_padded:
            if key not in holder.guest_padded:
                return True
            continue
        if not (feeder_value and key in holder.value_nullables):
            return True
    return False


def _sole_host(left: str, right: str, keys: set[str], facts: JoinFacts) -> str | None:
    """The side that ALONE hosts the node's extension rows, when there is one.

    Preservation exists to keep those rows, and they ride the HOST: the side
    covering every `~`-licensed key the node emits (or the node's grain when
    none are in play). The other side is then a feeder whose unmatched rows
    carry no reachable content. Symmetric or absent hosting, and an authored
    axis, leave the typing to the rules below.
    """
    if facts.authored(keys):
        return None
    left_hosts = facts.side(left).hosts
    if left_hosts == facts.side(right).hosts:
        return None
    return left if left_hosts else right


def _holds_another_family(
    held: frozenset[str], sides: Collection[str], facts: JoinFacts
) -> bool:
    """Some side holds a region other than the one ``held`` spans. Counted
    over the plan's regions, not the spans held: one composite-key region
    contributes every span of its grain."""
    theirs: frozenset[str] = frozenset().union(
        *(facts.side(side).held_spans for side in sides)
    )
    return any(
        region & theirs and not region & held for region in facts.region_partition
    )


def _region_contract_join(
    left: str, right: str, keys: set[str], facts: JoinFacts, joined: Collection[str]
) -> tuple[JoinType | None, bool]:
    """The region contract: a side holding a region's rows, joined on that
    region's span, is preserved; the other side is too only where its key
    carries a value NULL (a guest order), else its unmatched rows are members
    nobody referenced.

    Returns the type when the contract decides the pair, and whether hosting
    is suppressed for the rules below: two holders of one region (its domain
    and a reader of it) pair on what they hold, and neither out-hosts the
    other by its bindings.
    """
    if facts.authored(keys):
        return None, False
    left_facts, right_facts = facts.side(left), facts.side(right)
    left_holds = bool(left_facts.held_spans & keys)
    right_holds = bool(right_facts.held_spans & keys)
    if left_holds and right_holds:
        return None, True
    if not (left_holds or right_holds):
        return None, False
    holder, feeder = (
        (left_facts, right_facts) if left_holds else (right_facts, left_facts)
    )
    # Another family's extension rows are NULL on this key, so only FULL
    # keeps them, and only the stream joined against the holder can carry
    # them: the side being added when the holder is already joined (whatever
    # else is joined rides the preserved side), everything joined when the
    # holder is the one being added.
    against = {right} if left_holds else {left, *joined}
    if _unpaired_value_nulls(
        keys, holder.held_spans, feeder, holder
    ) or _holds_another_family(holder.held_spans & keys, against, facts):
        return JoinType.FULL, False
    return _preserving(left_holds), False


def _bound_alike(left: SideFacts, right: SideFacts, key: str) -> bool:
    """Both sides bind `key` through the same leaf `~` columns."""
    bound = left.span_bindings.get(key)
    return bool(bound) and bound == right.span_bindings.get(key)


def _unextended_join(
    left: str, right: str, keys: set[str], facts: JoinFacts
) -> tuple[JoinType | None, set[str] | None]:
    """A `~` key this merge does not extend (`_unextended`): another group
    owns its extension members (v4_helper/extent_ownership.py), or no one
    here asks for them. Its `~` mark grants no row intent: anchor the side
    holding rows that reference it and let equality shed the members they
    never referenced.

    Returns the type when the key decides the pair, else the keys partiality
    should be re-read over (the key excluded) when both sides bind it.
    """
    left_facts, right_facts = facts.side(left), facts.side(right)
    span_keys = (
        keys & _unextended(keys, facts) & (left_facts.partials | right_facts.partials)
    )
    if not span_keys:
        return None, None
    left_binds = bool(span_keys & left_facts.partials)
    right_binds = bool(span_keys & right_facts.partials)
    if left_binds != right_binds:
        binder = left_facts if left_binds else right_facts
        # A binder keyed by the span itself (a `~` notes table beside the
        # customers) is a lookup, not a fact referencing it: its rows the
        # other side lacks are extension rows, so the other side anchors.
        if binder.grain and binder.grain <= span_keys:
            return _preserving(right_binds), None
        # A binder partial on the other side's own row keys holds a slice of
        # its rows (an unnest of the trees with a list), not facts referencing
        # the span: the slice is no row anchor.
        other = right_facts if left_binds else left_facts
        if (own := other.grain - span_keys) and own <= binder.partials:
            return None, None
        # A binder the other side covers (`JoinFacts.covered`) is INNER in
        # the walk, before the anchoring's stamp reaches the merges above.
        return _preserving(left_binds), None
    # Both sides bind it. Two projections of ONE binding cover the same subset,
    # so the span carries no row intent between them and the remaining keys
    # decide the typing. PEER facts (sales and returns each referencing their
    # own slice of the group domain) each hold rows the other lacks, and
    # dropping either side's is a chasm, not an extension: their typing stands
    # whoever owns the extent.
    if all(_bound_alike(left_facts, right_facts, key) for key in span_keys):
        return None, keys - span_keys
    # A side keyed by the span itself is its dimension, not a peer fact: the
    # members it holds and the other side lacks are the region's extension
    # rows (`aircraft_model` and `aircraft` both binding `~model_code`)
    left_dim = bool(left_facts.grain) and left_facts.grain <= span_keys
    right_dim = bool(right_facts.grain) and right_facts.grain <= span_keys
    if left_dim != right_dim:
        return _preserving(right_dim), None
    return None, None


def _unextended(keys: set[str], facts: JoinFacts) -> frozenset[str]:
    """The keys this merge does not extend: spans another group holds and,
    unless an authored relation types the pair, every key outside the
    demanded domains (a span of a region with no row for the merge's scope,
    a `~` key the node never emits)."""
    if facts.authored(keys):
        return facts.held_keys
    return facts.held_keys | (frozenset(keys) - facts.demanded_domains)


def _one_binding(left: SideFacts, right: SideFacts) -> frozenset[str]:
    """`~` keys both sides bind through the same leaf `~` columns: two
    projections of one binding cover the same subset, so the `~` carries no
    row intent between them and the other rules type the pair."""
    return frozenset(
        key for key in left.partials & right.partials if _bound_alike(left, right, key)
    )


def _partial_domain_join(
    left: str, right: str, keys: set[str], facts: JoinFacts, host: str | None
) -> JoinType:
    """A partial side declares a SUBSET domain. Subset speaks to VALUES and
    NULL is not a value, so partiality and nullability never interact here:
    render preserving. The walk drops the subset side's preservation when the
    other side carries the key's whole domain (`_narrow_covered`); the
    optimizer's narrowing pass proves what only the rendered plan shows."""
    left_facts, right_facts = facts.side(left), facts.side(right)
    left_sub = bool(keys & left_facts.partials)
    if (
        keys
        and keys <= facts.statement_anchor_keys
        and left_sub != bool(keys & right_facts.partials)
    ):
        return _preserving(not left_sub)
    # Preserving the feeder of a sole host (``_sole_host``) manufactures padded
    # join keys the FINAL merge then null-pairs across extension families. A
    # feeder carrying VALUE nulls (`~?`) on the key stays row-preserving
    # though: its NULL-keyed rows are real fact rows equality would drop.
    # Padding NULLs on the feeder are exactly what the direction exists to
    # shed, so only value nulls veto.
    if host is not None:
        # a key null-extended off a value-null one below (a guest order's
        # address) is a value null here too
        feeder = right_facts if host == left else left_facts
        if not _unpaired_value_nulls(keys, frozenset(), feeder, facts.side(host)):
            return _preserving(host == left)
    return JoinType.FULL


def _nullable_join(
    left: str, right: str, keys: set[str], facts: JoinFacts, host: str | None
) -> JoinType:
    """Neither side partial: each binding declares the key's full domain
    (EQUAL, mutual subset), whose narrowed form is INNER. NULL-key rows must
    still never drop: when both sides are nullable the null-safe equality
    (get_modifiers) pairs the NULL groups, and a nullable side with no
    null-safe partner keeps the join preserving toward it."""
    left_facts, right_facts = facts.side(left), facts.side(right)
    if _gate_passes_padding(left_facts, right_facts, facts.applied):
        return JoinType.INNER
    # a NULL key on one side is a row the other side's own filters rejected
    left_is_nullable = bool(
        keys & left_facts.nullables - _rejected_nulls(right_facts, left_facts)
    )
    right_is_nullable = bool(
        keys & right_facts.nullables - _rejected_nulls(left_facts, right_facts)
    )
    if left_is_nullable and right_is_nullable:
        if host is not None:
            return _hosted_null_join(left, keys, facts, host, left_facts, right_facts)
        return _both_nullable_join(keys, facts, left_facts, right_facts)
    if left_is_nullable != right_is_nullable:
        return _one_nullable_join(
            keys, facts, left_facts, right_facts, left_is_nullable
        )
    unfiltered = _unfiltered_copy(left_facts, right_facts, facts.applied)
    if unfiltered is not None:
        return _preserving(unfiltered)
    return JoinType.INNER


def _hosted_null_join(
    left: str,
    keys: set[str],
    facts: JoinFacts,
    host: str,
    left_facts: SideFacts,
    right_facts: SideFacts,
) -> JoinType:
    """Null-pairing is only sound when the padded rows name the same thing.
    The host's padding is the grain-bearing extension family; the feeder's
    padding lacks grain columns entirely, so pairing the two invents rows
    (extension-family cross products). Preserve the host and let plain
    equality drop the feeder's padding. A feeder's guest NULL is a fact row,
    not extension padding: it pairs only with the host's NULL for the same
    rows."""
    feeder, held = (
        (right_facts, left_facts) if host == left else (left_facts, right_facts)
    )
    if keys & feeder.guest_padded and (
        _null_groups_unanchored(keys, left_facts, right_facts)
        or _padding_unheld(keys, feeder, held, facts)
    ):
        return JoinType.FULL
    return _preserving(host == left)


def _both_nullable_join(
    keys: set[str], facts: JoinFacts, left_facts: SideFacts, right_facts: SideFacts
) -> JoinType:
    """Both sides nullable on `keys`, neither hosting: the null-safe equality
    pairs the NULL groups unless they name different rows."""
    by_extent = _extent_null_join(keys, facts, left_facts, right_facts)
    if by_extent is not None:
        return by_extent
    # Padding for different spans never pairs (`get_node_joins` drops the
    # null-safe equality), so INNER would shed both extension families.
    if _pads_for_different_members(left_facts, right_facts, keys, facts.span_families):
        return JoinType.FULL
    # Grain-aligned sides both weakened their EQUAL-domain claims on the
    # merge axis itself, so INNER would drop each side's exclusive members;
    # preserve both and let the null-safe equality pair the NULL groups.
    if _is_nullable_grain_aligned_merge(left_facts, right_facts, keys):
        return JoinType.FULL
    return _value_null_join(keys, facts, left_facts, right_facts)


def _extent_null_join(
    keys: set[str], facts: JoinFacts, left_facts: SideFacts, right_facts: SideFacts
) -> JoinType | None:
    """A value NULL on one side (a guest order's address, grouped) names a
    real row; the other side's padding names nothing. Keep the row. An
    authored axis declines this like every other direction inference: the
    relation declares the pairing, so a NULL a side happens to carry on the
    declared key is not this rule's to read."""
    left_values = bool(keys & left_facts.extent_nullables)
    if left_values == bool(keys & right_facts.extent_nullables) or facts.authored(keys):
        return None
    padded, other = (
        (left_facts, right_facts) if left_values else (right_facts, left_facts)
    )
    if not _guest_padding_only(keys, padded, facts) or _padding_unheld(
        keys, padded, other, facts
    ):
        return _preserving(left_values)
    # the groups an atom over the joined rows kept pair only with the
    # rows it kept (83855; 131051 dropped padded ones)
    if facts.applied or facts.consumer_applied:
        return JoinType.INNER
    return _preserving(not left_values)


def _value_null_join(
    keys: set[str], facts: JoinFacts, left_facts: SideFacts, right_facts: SideFacts
) -> JoinType:
    """A value NULL group the other side has none of pairs with nothing,
    null-safe or not: keep it. Off a declared relation, whether each of two
    sides reading other rows holds rows naming no member (a `?` binding) is
    data: keep both. A NULL the concept declares is a member like any other,
    which a complete binding holds: that pairing stays INNER."""
    left_value = bool(keys & left_facts.value_nullables)
    if left_value != bool(keys & right_facts.value_nullables) and not facts.authored(
        keys
    ):
        return _preserving(left_value)
    if (
        left_value
        and bool(keys & (left_facts.extent_nullables | right_facts.extent_nullables))
        and not facts.authored(keys)
        and _null_groups_unanchored(keys, left_facts, right_facts)
    ):
        return JoinType.FULL
    return JoinType.INNER


def _one_nullable_join(
    keys: set[str],
    facts: JoinFacts,
    left_facts: SideFacts,
    right_facts: SideFacts,
    left_is_nullable: bool,
) -> JoinType:
    """A nullable key weakens that side's EQUAL-domain claim to "some subset,
    plus a NULL group". Between a fact and its lookup that still directs the
    join: the other side is a feeder whose unmatched rows carry no content.
    But when both sides are complete group-sets at the merge grain and the
    nullability rides the merge axis, a directional join would silently drop
    the non-nullable side's exclusive members, the very rows its intact
    domain claim promises. Preserve both, padded."""
    if _is_nullable_grain_aligned_merge(left_facts, right_facts, keys):
        return JoinType.FULL
    # A nullable side whose rows the other side's rows determine is that
    # side's lookup, not its fact: a NULL key it holds without being a
    # value names no row of the other side's (a species dimension beside
    # the trees a WHERE kept, #972), so the fact's rows are the ones kept.
    lookup = left_facts if left_is_nullable else right_facts
    fact = right_facts if left_is_nullable else left_facts
    if (
        _dimension_of(lookup, fact)
        and not keys & (lookup.value_nullables | lookup.guest_padded)
        and not facts.authored(keys)
    ):
        return _preserving(not left_is_nullable)
    return _preserving(left_is_nullable)


def _guest_padding_only(keys: set[str], side: SideFacts, facts: JoinFacts) -> bool:
    """`side`'s NULL group on `keys` is minted only where a query-scoped join
    padded the other side (`p0 by r.big` over the rows of `t` that `r`
    lacks), so it pairs null-safe with those padded rows of the stream
    (`Rowsets.padded_key_groups_read_once`)."""
    extent = keys & side.extent_nullables
    return bool(facts.scoped_keys and extent) and extent <= side.guest_padded


def _padding_unheld(
    keys: set[str], padded: SideFacts, other: SideFacts, facts: JoinFacts
) -> bool:
    """`padded`'s NULL group on `keys` holds rows a query-scoped join padded,
    and `other` holds a rowset's own rows, which that join never padded, nor
    does this merge pair them with their partner: no row of `other` pairs with
    that group (`Rowsets.own_rows_hold_no_padding`)."""
    return (
        bool(keys & padded.guest_padded)
        and not other.reads_scoped_join
        and not any(pair & facts.scoped_keys for pair in facts.pair_keys.values())
    )


def _null_groups_unanchored(keys: set[str], left: SideFacts, right: SideFacts) -> bool:
    """Each side's NULL-key group is its own data: no key of the join is
    solid on both sides (one would say which row is which), and the sides
    read other tables through the same filters. Sides whose filters differ
    may be a gate and its gated rows (a WHERE over an aggregate the join
    applies), whose INNER drops rows by intent."""
    if keys - left.nullables - right.nullables:
        return False
    return (
        left.leaves != right.leaves
        and all(any(a == b for b in right.filters) for a in left.filters)
        and all(any(a == b for b in left.filters) for a in right.filters)
    )


def _rejected_nulls(passed: SideFacts, skipped: SideFacts) -> set[str]:
    """The keys, as join nodes, that filters `passed` went through and
    `skipped` did not force non-null: a NULL there is a row they rejected."""

    return {
        address_node(a)
        for atom in passed.filters
        if not any(atom == b for b in skipped.filters)
        for a in non_null_proofs(atom)
    }


def _gated_pair(
    left: SideFacts, right: SideFacts, applied: Sequence[BoolExpr]
) -> tuple[bool, list[BoolExpr]] | None:
    """One side past filters the other skipped, which the merge applies itself
    after every join, its grain determined by the other's rows (a
    WHERE-filtered total over them, or a filtered copy): whether the left is
    the unfiltered side, and the filters only the other passed."""
    left_in_right = _passed_all(right.filters, left.filters)
    if left_in_right == _passed_all(left.filters, right.filters):
        return None
    rows, filtered = (left, right) if left_in_right else (right, left)
    if not filtered.grain or not filtered.grain <= rows.grain | rows.determined:
        return None
    extra = [a for a in filtered.filters if not any(a == b for b in rows.filters)]
    if not _passed_all(applied, extra):
        return None
    return left_in_right, extra


def _gate_passes_padding(
    left: SideFacts, right: SideFacts, applied: Sequence[BoolExpr]
) -> bool:
    """A gated pair (`_gated_pair`) one of whose filters holds on its padding
    (`sum(x) by k is null`): a row the gated side lacks failed the gate, and
    preserved it would pass it (`NullReject.gated_side_padding_passes_gate`)."""
    pair = _gated_pair(left, right, applied)
    return pair is not None and any(map(_passes_on_padding, pair[1]))


def _passed_all(atoms: Sequence[BoolExpr], of: Sequence[BoolExpr]) -> bool:
    return all(any(a == b for b in atoms) for a in of)


def _unfiltered_copy(
    left: SideFacts, right: SideFacts, applied: Sequence[BoolExpr]
) -> bool | None:
    """A gated pair (`_gated_pair`) none of whose filters holds on its
    padding: whether the left is the unfiltered side. INNER would apply those
    filters to the unfiltered rows before a later join reads them, so the
    unfiltered rows are kept."""
    pair = _gated_pair(left, right, applied)
    if pair is None or any(map(_passes_on_padding, pair[1])):
        return None
    return pair[0]


def _passes_on_padding(atom: BoolExpr) -> bool:
    """Whether `atom` can hold on a row the filtered side pads: re-applied
    after the join it would pass the rows it rejected
    (`SelectGrain.gate_on_padding_passes_rejected`)."""
    return bool(args_holding_on_absent(atom))


def _dimension_of(lookup: SideFacts, fact: SideFacts) -> bool:
    """`fact`'s rows determine `lookup`'s grain, and not conversely."""
    return (
        bool(lookup.grain)
        and bool(fact.grain)
        and lookup.grain <= fact.grain | fact.determined
        and not fact.grain <= lookup.grain | lookup.determined
    )


def get_join_type(
    left: str,
    right: str,
    all_connecting_keys: set[str],
    facts: JoinFacts,
    joined: Collection[str] = frozenset(),
) -> JoinType:
    """Type one pair of a merge's sides, by the first rule that decides it.
    ``joined`` is every side the join tree holds when ``right`` is added.

    Rendering is row-preserving by default: a relation declares DOMAIN
    knowledge, never row intent, and no join silently drops a row
    (docs/subset_union_join_design.md). The walk's cover proofs
    (`_narrow_covered`, `narrow_covered_joins`) restore a directional/INNER
    form only when provably row-identical.
    """
    join_type, rule = _decide_join_type(left, right, all_connecting_keys, facts, joined)
    if plan_trace.active():
        _trace_join_type(
            left, right, all_connecting_keys, facts, joined, join_type, rule
        )
    return join_type


def _trace_join_type(
    left: str,
    right: str,
    keys: set[str],
    facts: JoinFacts,
    joined: Collection[str],
    join_type: JoinType,
    rule: str,
) -> None:
    plan_trace.record(
        f"{left} ~ {right}: {join_type.value}",
        plan_trace.JoinTypeStep(
            left=left,
            right=right,
            keys=sorted(keys),
            joined=sorted(joined),
            type=join_type.value,
            rule=rule,
            left_facts=plan_trace.jsonable(facts.side(left)),
            right_facts=plan_trace.jsonable(facts.side(right)),
            merge_facts=plan_trace.jsonable(replace(facts, sides={})),
        ),
    )


def _full_keys(left: str, right: str, keys: set[str], facts: JoinFacts) -> set[str]:
    """The FULL-declared keys of a pair, bar EQUAL keys both sides carry
    every value of: those pair as any key does."""
    both = facts.side(left).complete_equal & facts.side(right).complete_equal
    return keys & facts.full_join_keys - both


def _independent_full_keys(
    left: str, right: str, keys: set[str], facts: JoinFacts
) -> bool:
    """A FULL-declared key the pair joins on as an axis of its own. One both
    sides' grains, among the pair's other keys, determine (`parent` beside
    `id`) pairs no row the grain does not, and the pairing drops it."""
    full = _full_keys(left, right, keys, facts)
    if not full:
        return False
    rest = keys - full
    return not all(
        side.grain and side.grain <= rest and full <= side.determined
        for side in (facts.side(left), facts.side(right))
    )


def _decide_join_type(
    left: str,
    right: str,
    all_connecting_keys: set[str],
    facts: JoinFacts,
    joined: Collection[str],
) -> tuple[JoinType, str]:
    """`get_join_type`'s answer and the name of the rule that decided it."""
    # UNION-declared keys (query-scoped `full join` / `union join`, non-partial
    # merges): neither domain contains the other, so FULL with the key
    # coalesced; the registry also vetoes narrowing, and keeps the key complete.
    if all_connecting_keys and all(
        (left, right, k) in facts.read_through for k in all_connecting_keys
    ):
        return JoinType.LEFT_OUTER, "read_through"
    if all_connecting_keys and all(
        (right, left, k) in facts.read_through for k in all_connecting_keys
    ):
        return JoinType.RIGHT_OUTER, "read_through"
    if _independent_full_keys(left, right, all_connecting_keys, facts):
        return JoinType.FULL, "full_join_keys"

    region_type, region_hosts_equally = _region_contract_join(
        left, right, all_connecting_keys, facts, joined
    )
    if region_type is not None:
        return region_type, "region_contract"
    # two holders of one region (its domain and a reader of it) pair on what
    # they hold, and neither out-hosts the other by its bindings
    host = (
        None
        if region_hosts_equally
        else _sole_host(left, right, all_connecting_keys, facts)
    )

    extent_type, typed_keys = _unextended_join(left, right, all_connecting_keys, facts)
    if extent_type is not None:
        return extent_type, "unextended"
    left_facts, right_facts = facts.side(left), facts.side(right)
    partial_keys = all_connecting_keys if typed_keys is None else typed_keys
    partial_keys = partial_keys - _one_binding(left_facts, right_facts)
    if partial_keys & (left_facts.partials | right_facts.partials):
        return (
            _partial_domain_join(left, right, all_connecting_keys, facts, host),
            "partial_domain",
        )

    # A grouping-set NULL is padding, not a value: the subtotal/grand-total row
    # a ROLLUP/CUBE/GROUPING SETS emits has no counterpart on a side that does
    # not pad the same key, so null-safe equality has nothing to pair it with
    # and the INNER form below would silently drop it. Preserve toward the
    # padded side. Both sides padded is the ordinary case again: same grouping
    # sets, so the NULL groups do pair.
    left_pads = bool(all_connecting_keys & left_facts.rollup_padded)
    if left_pads != bool(all_connecting_keys & right_facts.rollup_padded):
        return _preserving(left_pads), "rollup_padding"
    return _nullable_join(left, right, all_connecting_keys, facts, host), "nullable"


def reduce_join_types(join_types: set[JoinType]) -> JoinType:
    if JoinType.FULL in join_types:
        return JoinType.FULL
    has_left = JoinType.LEFT_OUTER in join_types
    has_right = JoinType.RIGHT_OUTER in join_types
    if has_left and has_right:
        return JoinType.FULL
    if has_left:
        return JoinType.LEFT_OUTER
    if has_right:
        return JoinType.RIGHT_OUTER
    return JoinType.INNER


def ensure_content_preservation(
    joins: list[JoinOrderOutput],
    authored_axis_keys: frozenset[str] = frozenset(),
    demanded_domains: frozenset[str] = frozenset(),
    grains: Mapping[str, frozenset[str]] | None = None,
    read_through: frozenset[tuple[str, str, str]] = frozenset(),
) -> None:
    """`grains` is each side's grain: a right its join's keys identify is a
    lookup, whose unmatched rows are its domain's, not an axis's content. A
    right that read every row of the stream (`JoinFacts.read_through`) keeps
    its own rows only: the stream's others are the ones it rejected."""
    for idx, review_join in enumerate(joins):
        predecessors = joins[:idx]
        if review_join.type == JoinType.FULL or review_join.rejects_left:
            continue
        if review_join.type == JoinType.RIGHT_OUTER and all(
            keys and all((review_join.right, left, k) in read_through for k in keys)
            for left, keys in review_join.keys.items()
        ):
            continue
        has_prior_left = False
        has_prior_right = False
        review_keys: set[str] = set().union(*review_join.keys.values())
        right_grain = (grains or {}).get(review_join.right, frozenset())
        lookup_off_axis = bool(
            right_grain
            and right_grain <= review_keys
            and not review_keys & authored_axis_keys
        )
        # a stream every row of which has a partner keeps its padded rows
        # without being preserved
        matched = review_join.matched_left and _stream_matched(
            review_join, predecessors
        )
        for pred in predecessors:
            on_pred_right = pred.right in review_join.lefts
            on_pred_left = any(x in review_join.lefts for x in pred.lefts)
            # A prior FULL padded rows into the accumulated stream, so this
            # join preserves its LEFT stream. It preserves its RIGHT relation
            # too when the FULL is an AUTHORED axis (row intent for both
            # sides' content), or when this join is keyed ON the FULL's own
            # spine (coalesced across both families) and the spine is a domain
            # this merge demands. A join keyed OFF the spine hangs off one
            # family: only get_join_type can license preserving it. Nor is a
            # lookup off the axis the axis's content: a date no sale fell on
            # is no customer's row, however the customers were merged.
            if pred.type == JoinType.FULL and (on_pred_right or on_pred_left):
                has_prior_left = True
                pred_keys: set[str] = set().union(*pred.keys.values())
                if (
                    review_keys
                    and review_keys <= pred_keys
                    and review_keys <= demanded_domains
                ) or (pred_keys & authored_axis_keys and not lookup_off_axis):
                    has_prior_right = True
                continue
            # Either way the padded relation is in the ACCUMULATED stream,
            # the left of this join, so that is the side to preserve.
            # Preserving this join's own right relation after a prior RIGHT
            # handed it unmatched rows nothing licensed: the users dimension
            # padded into a solid fact stream (`orders RIGHT JOIN items`, then
            # users keyed off orders), and a CASE over its columns took its
            # ELSE on the padding.
            if (pred.type == JoinType.LEFT_OUTER and on_pred_right) or (
                pred.type == JoinType.RIGHT_OUTER and on_pred_left
            ):
                has_prior_left = True
        # a prior right preservation only comes with a prior left one
        if has_prior_left:
            widened = unpadded_join_type(
                JoinType.FULL,
                review_join.type not in PADS_LEFT_JOIN_TYPES and not has_prior_right,
                review_join.type not in PADS_RIGHT_JOIN_TYPES and matched,
            )
            if widened != review_join.type:
                review_join.own_type = review_join.type
                review_join.type = widened


def _keyless_order(facts: JoinFacts, ds: str) -> tuple[bool, tuple[int, str]]:
    """A keyless side joins in the stated order; one holding no column of
    its own joins after."""
    others = frozenset().union(
        *(side.columns for node, side in facts.sides.items() if node != ds)
    )
    return (not facts.side(ds).columns - others, facts.rank(ds))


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


def _join_covers(join: JoinOrderOutput, facts: JoinFacts) -> frozenset[tuple[str, str]]:
    """(sub, sup) of `join`'s right and each left it pairs on, a redundant
    one included, every row of `sub` having a `sup` partner on what the two
    pair on (`_covered_sides`)."""
    out: set[tuple[str, str]] = set()
    for left, keys in {**join.redundant, **join.keys}.items():
        for sub_is_left in _covered_sides(left, join.right, set(keys), facts):
            out.add((left, join.right) if sub_is_left else (join.right, left))
    return frozenset(out)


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


def _without_preserving(join_type: JoinType, sub_is_left: bool) -> JoinType:
    """`join_type` keeping none of the subset side's unmatched rows."""
    keeps_sub = PADS_RIGHT_JOIN_TYPES if sub_is_left else PADS_LEFT_JOIN_TYPES
    if join_type not in keeps_sub:
        return join_type
    if join_type == JoinType.FULL:
        return _preserving(not sub_is_left)
    return JoinType.INNER


def _keeps(join: JoinOrderOutput, left: bool) -> bool:
    """Whether `join` keeps every row of its left stream (else its right):
    it preserves that side, or each of its rows has a partner."""
    if left:
        return join.matched_left or join.type in PADS_RIGHT_JOIN_TYPES
    return join.matched_right or join.type in PADS_LEFT_JOIN_TYPES


def _intact(side: str, walked: list[str], joins: list[JoinOrderOutput]) -> bool:
    """Every row of `side` is still in the stream walked so far: no join since
    it was walked dropped one."""
    present = bool(walked) and walked[0] == side
    for join in joins:
        if join.right == side:
            if not _keeps(join, False):
                return False
            present = True
        elif present and not _keeps(join, True):
            return False
    return present


def _lookup(side: str, keys: set[str], facts: JoinFacts) -> bool:
    """`side` is keyed by the ON: a row of it the stream does not match is a
    member of the key's domain. Under a cover the covering side holds that
    member, so the row is one an earlier join dropped, not an extension the
    `~` licenses, and preserving it would bring back what the walk shed."""
    grain = facts.side(side).grain
    return bool(grain) and grain <= keys


def _grain_keys(left: str, right: str, keys: set[str], facts: JoinFacts) -> set[str]:
    """The `keys` an ON between `left` and `right` keeps: the right's grain
    alone when the ON holds all of it, since one right row per value of it
    leaves every other pair to that row (`reduce_concept_pairs`). Not a grain
    either side NULLs, which may pair null-safely and decides nothing, nor
    past a pair an author declared, which no grain implies."""
    grain = facts.side(right).grain
    if (
        not grain
        or not grain < keys
        or grain & (facts.side(left).nullables | facts.side(right).nullables)
        or (keys - grain) & facts.authored_members
    ):
        return keys
    return set(grain)


def _narrow_covered(
    join: JoinOrderOutput,
    walked: list[str],
    joins: list[JoinOrderOutput],
    facts: JoinFacts,
) -> None:
    """The planner's half of the subset proof: a join whose whole ON pairs a
    subset side with one carrying its key's whole domain keeps none of the
    subset side's unmatched rows, since it has none. A right subset side
    needs the covering left's rows all still in the stream, unless it is a
    lookup (`_lookup`) or an authored `subset` side: either's unmatched rows
    are ones an earlier join shed with their partner (95660); a subset side
    padded in earlier is kept by `ensure_content_preservation`. Of several
    lefts, the one holding every key decides (`_equated_lead`), with each
    other left covered alike unless it was joined onto the lead
    (`_joined_onto`), which leaves the ON the lead's key. A side the
    whole ON does not cover may be covered on the keys the right's grain
    keeps of it (`_grain_keys`): the ON is then those keys (`join.on`)."""
    left = _equated_lead(join, joins)
    if left is None:
        _narrow_lefts_alone(join, walked, facts)
        return
    keys = join.keys[left]
    others = [
        set(_covered_sides(other, join.right, other_keys, facts))
        for other, other_keys in join.keys.items()
        if other != left and not _joined_onto(left, other, other_keys, joins)
    ]
    whole = _covered_sides(left, join.right, keys, facts)
    kept = keys if others else _grain_keys(left, join.right, keys, facts)
    on_grain = (
        [s for s in _covered_sides(left, join.right, kept, facts) if s not in whole]
        if kept != keys
        else []
    )
    narrowed = join.type
    for sub_is_left in whole + on_grain:
        if not all(sub_is_left in covered for covered in others):
            continue
        if sub_is_left:
            join.matched_left = True
        elif _intact(left, walked, joins):
            join.matched_right = True
        elif not _lookup(join.right, keys, facts) and not facts.authored(keys):
            continue
        narrowed = _without_preserving(narrowed, sub_is_left)
        if sub_is_left in on_grain:
            join.on = frozenset(kept)
    if narrowed != join.type and plan_trace.active():
        _trace_join_type(left, join.right, keys, facts, walked, narrowed, "covered")
    join.type = narrowed


def _narrow_rejected_padding(join: JoinOrderOutput, facts: JoinFacts) -> None:
    """Under a padding join, a side past WHERE atoms the other skipped and the
    merge never re-applies, one rejecting that side's padding: a row of the
    other with no partner there is one the WHERE rejected
    (`Rowsets.padded_rows_fail_keyed_where`, 53709)."""
    lefts = list(join.keys)
    right = facts.side(join.right)
    narrowed = join.type
    if all(_rejects_its_padding(facts.side(x), right, facts) for x in lefts):
        narrowed = _without_preserving(narrowed, True)
        join.rejects_left = True
    if len(lefts) == 1 and _rejects_its_padding(right, facts.side(lefts[0]), facts):
        narrowed = _without_preserving(narrowed, False)
    if narrowed != join.type and plan_trace.active():
        _trace_join_type(lefts[0], join.right, set(), facts, [], narrowed, "rejected")
    join.type = narrowed


def _rejects_its_padding(
    rows: SideFacts, filtered: SideFacts, facts: JoinFacts
) -> bool:
    applied = facts.applied + facts.consumer_applied
    extra = [
        a
        for a in filtered.filters
        if not any(a == b for b in rows.filters) and not any(a == b for b in applied)
    ]
    return any(_null_on_padding(a, filtered) for a in extra)


def _null_on_padding(atom: BoolExpr, side: SideFacts) -> bool:
    """`atom` rejects every row `side` pads: it forces non-null a value NULL
    there, a column of the side or an aggregate keyed by columns the side
    never holds NULL in, whose NULL group is the padded rows alone."""
    by_address = {c.address: c for c in atom.row_arguments}
    proofs = padding_disjuncts(atom)
    return bool(proofs) and all(
        any(
            (c := by_address.get(a)) is not None
            and (
                isinstance(c.lineage, BuildRowsetItem)
                if not c.is_aggregate
                else _null_group_is_padding(c, side)
            )
            for a in proof
        )
        for proof in proofs
    )


def _null_group_is_padding(concept: BuildConcept, side: SideFacts) -> bool:
    """An aggregate of one rowset's columns keyed by columns `side` never holds
    NULL in: its NULL group holds only rows the side pads, where it reads NULL.
    One reading another rowset reads that rowset's values there (135371)."""
    wrapper = concept.lineage
    if not isinstance(wrapper, BuildAggregateWrapper) or not wrapper.by:
        return False
    names = {rowset_of(c) for c in wrapper.function.concept_arguments}
    return (
        len(names) == 1
        and None not in names
        and all(rowset_of(k) in names for k in wrapper.by)
        and not {address_node(k.address) for k in wrapper.by} & side.nullables
    )


def _narrow_lefts_alone(
    join: JoinOrderOutput, walked: list[str], facts: JoinFacts
) -> None:
    """Lefts that are every side walked, each joining on the same keys it
    never NULLs and each covered by the right: every row holds one of them,
    and the ON's coalesce of their keys is that left's key, so the stream
    has no unmatched row."""
    every = set().union(*join.keys.values())
    if not set(walked) <= join.keys.keys() or any(
        keys != every or keys & facts.side(left).nullables
        for left, keys in join.keys.items()
    ):
        return
    if not all(
        True in _covered_sides(left, join.right, keys, facts)
        for left, keys in join.keys.items()
    ):
        return
    join.matched_left = True
    narrowed = _without_preserving(join.type, True)
    if narrowed != join.type and plan_trace.active():
        _trace_join_type(
            walked[0], join.right, every, facts, walked, narrowed, "covered_lefts"
        )
    join.type = narrowed


def _narrow_gated(
    join: JoinOrderOutput,
    walked: list[str],
    joins: list[JoinOrderOutput],
    facts: JoinFacts,
) -> None:
    """A join keeping the unfiltered side of a pair whose filtered side holds
    the key of each unfiltered row its extra filters pass
    (`JoinFacts.gated_covered`), read off it or a side an earlier INNER
    equated it with on the key: the merge or every consumer re-applies those
    filters after its joins (`_unfiltered_copy`), so INNER drops only rows a
    WHERE drops. Several lefts only where the ON reads as one
    (`_equated_lead`): otherwise they coalesce their keys. A filtered right
    is within its unfiltered rows besides (`_gated_within`)."""
    left = _equated_lead(join, joins)
    if left is None:
        return
    keys = join.keys[left]
    for sub_is_left in (True, False):
        if not _gated_keys(left, join.right, keys, sub_is_left, joins, facts) and not (
            not sub_is_left
            and _gated_within(left, join.right, keys, walked, joins, facts)
        ):
            continue
        narrowed = _without_preserving(join.type, sub_is_left)
        if narrowed != join.type and plan_trace.active():
            _trace_join_type(left, join.right, keys, facts, [], narrowed, "gated")
        join.type = narrowed


def _gated_within(
    left: str,
    right: str,
    keys: set[str],
    walked: list[str],
    joins: list[JoinOrderOutput],
    facts: JoinFacts,
) -> bool:
    """`right` reads the stream of a side whose every row is still walked past
    extra filters (`JoinFacts.gated_covered`), so each key of it is one of
    that side's: read off `left`, or a side an INNER equated `left` with on
    it. A key `right` NULLs may pair null-safely, which proves nothing."""
    return bool(keys) and all(
        key not in facts.side(right).nullables
        and any(
            (witness, right, key) in facts.gated_covered
            and _intact(witness, walked, joins)
            and (witness == left or _inner_equated(left, witness, {key}, joins))
            for witness in facts.sides
        )
        for key in keys
    )


def _gated_keys(
    left: str,
    right: str,
    keys: set[str],
    sub_is_left: bool,
    joins: list[JoinOrderOutput],
    facts: JoinFacts,
) -> bool:
    """Each key read off `left`'s unfiltered rows, or a witness an INNER
    equated them with, which only a key `rows` never NULLs speaks for: the
    witness may pair a NULL null-safely that this join's own pair does not."""
    rows, filtered = (left, right) if sub_is_left else (right, left)
    return bool(keys) and all(
        any(
            (witness, filtered, key) in facts.gated_covered
            and _unfiltered_copy(
                facts.side(witness),
                facts.side(filtered),
                facts.applied + facts.consumer_applied,
            )
            is True
            for witness in facts.sides
            if witness == rows
            or key not in facts.side(rows).nullables
            and _inner_equated(rows, witness, {key}, joins)
        )
        for key in keys
    )


def _equated_lead(join: JoinOrderOutput, joins: list[JoinOrderOutput]) -> str | None:
    """The left a join's whole ON reads as one: its only left, or one holding
    every key that an earlier join equated each other left with on the keys
    that left joins on (`_inner_equated`, `_joined_onto`). The ON's
    `coalesce(a.k, b.k)` is then `a.k` on every row, so the pair is that
    left's."""
    if len(join.keys) == 1:
        return next(iter(join.keys))
    every = set().union(*join.keys.values())
    for lead, keys in join.keys.items():
        if keys == every and all(
            _inner_equated(lead, other, other_keys, joins)
            or _joined_onto(lead, other, other_keys, joins)
            for other, other_keys in join.keys.items()
            if other != lead
        ):
            return lead
    return None


def _joined_onto(a: str, b: str, keys: set[str], joins: list[JoinOrderOutput]) -> bool:
    """A join of `a` and `b` alone on every one of `keys` after which a row
    holds `b` only beside the `a` row it matched (`b` LEFT joined onto `a`,
    or `a` RIGHT joined onto `b`), so `b.k` is NULL or `a.k`."""
    for join in joins:
        if join.right == b and join.type == JoinType.LEFT_OUTER:
            left = a
        elif join.right == a and join.type == JoinType.RIGHT_OUTER:
            left = b
        else:
            continue
        if join.keys.keys() == {left} and keys <= join.keys[left]:
            return True
    return False


def _stream_matched(join: JoinOrderOutput, joins: list[JoinOrderOutput]) -> bool:
    """No join before `join` padded a row the proof that its left stream is
    matched (`JoinOrderOutput.matched_left`) does not hold for: one without
    the left its ON reads (`_equated_lead`), or, of lefts that are the
    stream's only sides, one without any of them."""
    lead = _equated_lead(join, joins)
    if lead is None:
        return all({j.right, *j.lefts} <= join.keys.keys() for j in joins)
    stream = set(joins[0].lefts) if joins else set()
    for pred in joins:
        if lead in stream and pred.type in PADS_LEFT_JOIN_TYPES:
            return False
        if pred.right == lead and pred.type in PADS_RIGHT_JOIN_TYPES:
            return False
        stream.add(pred.right)
    return True


def _inner_equated(
    a: str, b: str, keys: set[str], joins: list[JoinOrderOutput]
) -> bool:
    """An INNER join between `a` and `b` paired every one of `keys`: on every
    row since, the two hold the same value of each (both padded alike after)."""
    return any(
        join.type == JoinType.INNER
        and (
            join.right == b
            and keys <= join.keys.get(a, set())
            or join.right == a
            and keys <= join.keys.get(b, set())
        )
        for join in joins
    )


def _join_onto(right: str, walked: list[str], facts: JoinFacts) -> JoinOrderOutput:
    """`right` joined onto every side already walked that the plan pairs it
    with, on what the plan pairs them on. Of two lefts on the same keys, the
    one walked first is kept and the other is redundant."""
    joinkeys: dict[str, set[str]] = {}
    join_types: set[JoinType] = set()
    deduped: list[tuple[str, set[str]]] = []
    for left in walked:
        keys = set(facts.walked_pair(left, right, walked))
        if not keys:
            continue
        # A FULL-join key must keep EVERY left source that provides it: the
        # row may exist on only one of them, so the ON clause has to coalesce
        # across all (`coalesce(l1.k, l2.k) = r.k`). Non-FULL keys dedup, and
        # so does an EQUAL key both sides carry whole (`_full_keys`).
        if not _full_keys(left, right, keys, facts) and any(
            v == keys
            and not (
                keys & facts.side(left).partials and keys & facts.side(prior).partials
            )
            for prior, v in joinkeys.items()
        ):
            deduped.append((left, keys))
            continue
        join_types.add(get_join_type(left, right, keys, facts, walked))
        joinkeys[left] = keys
    return JoinOrderOutput(
        right=right,
        type=reduce_join_types(join_types),
        keys=joinkeys,
        redundant=dict(deduped),
    )


def _equate_redundant_lefts(
    join: JoinOrderOutput, joins: list[JoinOrderOutput]
) -> None:
    """A left left out as redundant beside one holding its keys reads the
    key off that one only when an earlier join equated the two on it. A join
    onto both equates them through `join.right`: the INNER join that brought
    the later one in onto the first takes the keys too
    (`Filters.gate_equates_both_lefts`)."""
    if join.type not in (JoinType.INNER, JoinType.LEFT_OUTER):
        return
    for left, keys in join.redundant.items():
        prior = next(p for p, v in join.keys.items() if v == keys)
        if _inner_equated(prior, left, keys, joins):
            continue
        for earlier in joins:
            if earlier.type == JoinType.INNER and earlier.right == left:
                if prior in earlier.keys:
                    earlier.keys[prior] |= keys
                break


def _preserved_past_inner(joins: list[JoinOrderOutput]) -> str | None:
    """The first right a join preserves against the sides walked before it
    (RIGHT OUTER) when an earlier join between them is INNER: on the right's
    rows that INNER already dropped every walked side's values wherever its
    partner missed, which no later promotion gives back."""
    inner = False
    for join in joins:
        if join.type == JoinType.RIGHT_OUTER and inner:
            return join.right
        inner = inner or (join.type == JoinType.INNER and bool(join.keys))
    return None


def resolve_join_order_v2(facts: JoinFacts) -> list[JoinOrderOutput]:
    """Order the merge's sides (`facts.sides`) into a join tree by walking
    the plan's pairings (`facts.pair_keys`): two sides pair on what it pairs
    them on, and on nothing else. Each step joins the side stated first
    (`facts.rank`) among the unjoined ones the plan pairs with a joined one;
    a side pairing with none seeds a tree only when none does. The walk
    chooses nothing itself, so the plan is deterministic across runs.

    The stated order (`_stated_order`) is shape: no term of it decides
    rows. Two facts about rows outrank it. A merge whose rows are one
    side's states that side (`facts.seed`), and the walk starts from it.
    And the walk repairs a side preserved past an INNER join among the
    sides walked before it (`_preserved_past_inner`): that
    side seeds the walk instead, so each of them hangs off its rows on its
    own pairing.
    ``ensure_content_preservation`` keeps every later join from dropping the
    rows an earlier one preserved.
    """
    output = _walk(facts, facts.seed)
    seed = None if facts.seed else _preserved_past_inner(output)
    if seed is not None:
        output = _walk(facts, seed)
    ensure_content_preservation(
        output,
        facts.axis_keys,
        facts.demanded_domains,
        {node: side.grain for node, side in facts.sides.items()},
        facts.read_through,
    )
    output = _lookups_past_padding(_read_through_lookups(output, facts.read_through))
    restore_full_join_providers(output)
    return output


def _read_through_lookups(
    joins: list[JoinOrderOutput], read_through: frozenset[tuple[str, str, str]]
) -> list[JoinOrderOutput]:
    """A FULL join of a side the stream's root read every row of
    (`JoinFacts.read_through`) is a lookup off the root, whichever left the walk
    paired it with: the side's rows the root lacks are ones its WHERE rejected,
    and preserved they come back padded (23072)."""
    if not joins or len(joins[0].lefts) != 1:
        return joins
    first = joins[0]
    root = (
        first.right if first.type == JoinType.RIGHT_OUTER else next(iter(first.lefts))
    )
    out = [first]
    for index, join in enumerate(joins[1:], 1):
        keys = set().union(*join.keys.values())
        if (
            join.type == JoinType.FULL
            and keys
            and all((root, join.right, k) in read_through for k in keys)
            and not any(
                prior.type in (JoinType.INNER, JoinType.RIGHT_OUTER)
                for prior in joins[1:index]
            )
        ):
            join = replace(join, type=JoinType.LEFT_OUTER, keys={root: keys})
        out.append(join)
    return out


def _lookups_past_padding(joins: list[JoinOrderOutput]) -> list[JoinOrderOutput]:
    """A LEFT lookup nothing later joins onto moves past a later join that
    pads the stream it reads its key off: on the padded rows the key reads
    NULL, which the lookup's own NULL group answers (`min(r.v0) by t.w0` on
    a row of `r` alone, `Rowsets.padded_key_groups_read_once`). Joined
    before, it met no padded row."""
    out = list(joins)
    for join in list(joins):
        index = out.index(join)
        rest = out[index + 1 :]
        if (
            join.type != JoinType.LEFT_OUTER
            or any(join.right in later.lefts | set(later.redundant) for later in rest)
            or not any(later.type in PADS_LEFT_JOIN_TYPES for later in rest)
        ):
            continue
        out.remove(join)
        out.append(join)
    return out


def _stitched(facts: JoinFacts, sides: Iterable[str], walked: set[str]) -> list[str]:
    """The `sides` whose stitches (`JoinFacts.stitches`) are all walked."""
    return [s for s in sides if facts.stitches.get(s, frozenset()) <= walked]


def _unawaited(
    facts: JoinFacts, sides: Iterable[str], unjoined: Collection[str]
) -> list[str]:
    """The `sides` not awaiting a guest: a side's NULL group on a guest-padded
    key stands for the rows of a side lacking that key that hosts them or
    carries a scoped join key, so it pairs only once that side has padded the
    stream (`juicy` grouped by `t.w1` holds a NULL group for rows of `r`
    alone; `min(t.w0) by r.city` for rows keyed by `t.tag` alone)."""
    return [
        side
        for side in sides
        if not any(
            (facts.side(other).hosts or facts.side(other).columns & facts.scoped_keys)
            and not facts.side(side).guest_padded & facts.side(other).columns
            for other in unjoined
            if other != side and facts.side(side).guest_padded
        )
    ]


def _paired_sides(facts: JoinFacts) -> set[str]:
    """The sides the plan pairs with another on some key."""
    return {
        side
        for pair, keys in facts.pair_keys.items()
        if len(pair) == 2 and keys
        for side in pair
    }


def _touching(facts: JoinFacts, unjoined: set[str], walked: list[str]) -> list[str]:
    """The unjoined sides the plan pairs with a walked one, those not awaiting
    a guest (`_unawaited`) when there are any."""
    touching = [
        side
        for side in unjoined
        if any(facts.walked_pair(side, left, walked) for left in walked)
    ]
    return _unawaited(facts, touching, unjoined) or touching


def _island_seeds(facts: JoinFacts, unjoined: set[str]) -> Collection[str]:
    """A NULL group on a guest-padded key stands for rows a later join pads,
    so a side awaiting that join seeds no tree unless it holds a scoped key:
    seeded, it met the guest's rows before any were padded (74623, 12995);
    keyed, it pairs on the key first (96964)."""
    unawaited = _unawaited(facts, unjoined, unjoined)
    return [
        s
        for s in unjoined
        if s in unawaited or facts.side(s).columns & facts.scoped_keys
    ] or unjoined


def _next_right(
    facts: JoinFacts, unjoined: set[str], walked: list[str], eligible_left: set[str]
) -> tuple[str, bool]:
    """The side the walk joins next, and whether it pairs with a walked one."""
    touching = _touching(facts, unjoined, walked)
    whole = [side for side in touching if facts.whole(side, walked)]
    whole = [s for s in whole if not facts.awaits_its_key(s, walked)] or whole
    seeds = _island_seeds(facts, unjoined)
    right = min(
        _stitched(facts, whole, eligible_left)
        or whole
        or _stitched(facts, touching, eligible_left)
        or touching
        or _stitched(facts, seeds, eligible_left)
        or seeds,
        key=facts.rank,
    )
    return right, bool(touching)


def _walked_join(
    right: str, walked: list[str], output: list[JoinOrderOutput], facts: JoinFacts
) -> JoinOrderOutput:
    """`right` joined onto the walked sides, narrowed against the joins so far."""
    join = _join_onto(right, walked, facts)
    _equate_redundant_lefts(join, output)
    if facts.covered:
        _narrow_covered(join, walked, output, facts)
    if facts.gated_covered:
        _narrow_gated(join, walked, output, facts)
    if facts.padded_join:
        _narrow_rejected_padding(join, facts)
    return join


def _join_unpaired(
    facts: JoinFacts, eligible_left: set[str], output: list[JoinOrderOutput]
) -> None:
    """Every side the plan pairs is joined; the rest pair with nothing, so
    they join on nothing and the keyless-join guard judges them. A one-row
    side (a `by *` total) is empty only when its input is, or a gate on it
    failed: it cross-joins, never pads."""
    for ds in sorted(
        (x for x in facts.sides if x not in eligible_left),
        key=partial(_keyless_order, facts),
    ):
        if eligible_left:
            one_row = facts.side(ds).one_row or all(
                facts.side(x).one_row for x in eligible_left
            )
            output.append(
                JoinOrderOutput(
                    left=min(eligible_left, key=facts.rank),
                    right=ds,
                    type=_keyless_type(ds, one_row, facts),
                    keys={},
                    matched_left=_total_beside_its_rows(ds, eligible_left, facts),
                )
            )
        eligible_left.add(ds)


def _walk(facts: JoinFacts, seed: str | None = None) -> list[JoinOrderOutput]:
    """One walk over the plan's pairings, from `seed` when given. Each step
    joins the side the merge states first (`facts.rank`) among those the plan
    pairs with a joined one on all that relates them (`JoinFacts.whole`)
    whose stitches are walked (`_stitched`), then among the rest of them;
    when it pairs none, the first of the rest seeds another island the same
    way."""
    paired = _paired_sides(facts)
    output: list[JoinOrderOutput] = []
    walked: list[str] = [seed] if seed else []
    eligible_left: set[str] = set(walked)

    while unjoined := paired - eligible_left:
        right, touching = _next_right(facts, unjoined, walked, eligible_left)
        if touching:
            output.append(_walked_join(right, walked, output, facts))
        elif eligible_left:
            # a second island: its seed joins on nothing and the keyless-join
            # guard judges it
            output.append(
                JoinOrderOutput(
                    right=right, type=_island_type(right, eligible_left, facts), keys={}
                )
            )
        eligible_left.add(right)
        walked.append(right)
    _join_unpaired(facts, eligible_left, output)
    return output


def _keyless_type(total: str, one_row: bool, facts: JoinFacts) -> JoinType:
    """A one-row side cross-joins, never pads: empty, its input was. Not under
    a `union` or `subset` join, whose stream holds rows a total of one side
    never read (a row of `r` alone beside `avg(t.w0) by *`; 138254): there it
    is a lookup, NULL on those rows; `narrow_keyless_joins` makes a WHERE
    gate's INNER again."""
    if not one_row:
        return JoinType.FULL
    if facts.padded_join and facts.side(total).one_row:
        return JoinType.LEFT_OUTER
    return JoinType.INNER


def _island_type(right: str, walked: Collection[str], facts: JoinFacts) -> JoinType:
    """A second island joins on nothing: INNER, unless one side is a total
    under a padding join and the other holds rows (`_keyless_type`)."""
    totals = [facts.side(x).one_row for x in walked]
    if not facts.padded_join or facts.side(right).one_row == all(totals):
        return JoinType.INNER
    return JoinType.LEFT_OUTER if facts.side(right).one_row else JoinType.RIGHT_OUTER


def _total_beside_its_rows(
    total: str, walked: Collection[str], facts: JoinFacts
) -> bool:
    """A one-row total over a bare table, joined onto sides every row of which
    holds a row of that table: the stream having a row means the table does,
    so the total has its row and the join keeps every row of the stream."""
    table = facts.side(total).total_of
    return (
        table is not None
        and facts.side(total).one_row
        and all(table in facts.side(side).row_tables for side in walked)
    )


def _row_tables(ds: DataSource) -> frozenset[str]:
    """The leaf tables every row of `ds` holds a row of: those under a source
    no join of `ds` NULL-pads, bar a set only a subselect reads. A union's
    rows are either arm's."""
    if not isinstance(ds, QueryDatasource):
        return frozenset({ds.identifier})
    if ds.source_type in (SourceType.UNION, SourceType.RECURSIVE):
        return frozenset()
    skipped = padded_sources(ds.joins, _join_bases(ds)) | set_sources(ds)
    return frozenset().union(
        *(_row_tables(sub) for sub in ds.datasources if sub.identifier not in skipped)
    )


def _reads_scoped_join(ds: DataSource, members: frozenset[str]) -> bool:
    if not members or not isinstance(ds, QueryDatasource):
        return False
    return any(
        pair.left.address in members or pair.right.address in members
        for join in ds.joins
        if isinstance(join, Join)
        for pair in join.pairs or []
    ) or any(_reads_scoped_join(sub, members) for sub in ds.datasources)


def _join_bases(ds: QueryDatasource) -> list[str]:
    right = joined_right_ids(ds.joins)
    return [sub.identifier for sub in ds.datasources if sub.identifier not in right]


def _total_input(ds: DataSource) -> str | None:
    """The table a total reads every row of with no join, filter or limit
    between: a total holds its row exactly when its input does (an empty
    input's group is no row), so it has one wherever that table has one."""
    while isinstance(ds, QueryDatasource):
        if (
            ds.joins
            or ds.condition is not None
            or ds.limit is not None
            or len(ds.datasources) != 1
            or ds.source_type in (SourceType.UNION, SourceType.RECURSIVE)
        ):
            return None
        ds = ds.datasources[0]
    return ds.identifier


def restore_full_join_providers(joins: list[JoinOrderOutput]) -> None:
    """A FULL join's ON clause coalesces across every left source providing
    its keys, as `is_full_key` pre-empts for registry keys: the row may exist
    on only one of them (a customer whose orders a WHERE rejected is on the
    orders stream, not on the aggregate over them). So does any join whose
    kept provider an earlier join padded, if it preserves rows itself: on the
    padded rows the key is read off the provider left out (a product a
    user's lines name, beside a total the WHERE emptied). Read after the types are final, so a join
    `ensure_content_preservation` widened gets its providers back too;
    `prune_preserved_join_keys` drops the ones no join padded."""
    padded: set[str] = set()
    joined: set[str] = set()
    for join in joins:
        joined |= join.lefts
        if join.type == JoinType.FULL or (
            join.type in OUTER_JOIN_TYPES and padded & set(join.keys)
        ):
            for left, keys in join.redundant.items():
                join.keys.setdefault(left, keys)
        if join.type in PADS_RIGHT_JOIN_TYPES:
            padded.add(join.right)
        if join.type in PADS_LEFT_JOIN_TYPES:
            padded |= joined
        joined.add(join.right)


def get_modifiers(
    left_concept: BuildConcept,
    right_concept: BuildConcept,
    left: DataSource | None,
    right: DataSource | None,
    anchored: bool = True,
) -> list[Modifier]:
    """Use null-safe equality only when both exposed join keys can be NULL.

    Asymmetric padding is the exception: when one side's NULLs are outer-join
    extension (absence) and the other's are values, they name nothing in
    common and null-safe equality cross-joins them. Both sides extended is the
    ordinary case again: the padding shares provenance, so those rows pair,
    as long as a solid key of the join says which padded row is which
    (`anchored`) or both sides' rows passed the same filters."""
    if not (side_nullable(left_concept, left) and side_nullable(right_concept, right)):
        return []
    assert left is not None and right is not None
    values = provenance(left).values(left_concept)
    if values != provenance(right).values(right_concept):
        return []
    if not values and not anchored and not _same_filters(left, right):
        return []
    return [Modifier.NULLABLE]


def _pairs_solid(
    left_concept: BuildConcept,
    right_concept: BuildConcept,
    left: DataSource,
    right: DataSource,
) -> bool:
    return not side_nullable(left_concept, left) and not side_nullable(
        right_concept, right
    )


def _same_filters(left: DataSource, right: DataSource) -> bool:
    """Whether both sides' rows passed the same filters. A padded NULL names
    no member, so a pairing on it does not restrict either side: a lookup
    that skipped the WHERE pairs every padded row it has (each customer with
    no order, of any nation) with the other side's."""
    return _same_atoms(applied_atoms(left), applied_atoms(right))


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


def partial_binding_sources(ds: DataSource, address: str) -> frozenset[str]:
    """Identifiers of the leaf tables whose own ``~`` column on ``address``
    makes this source partial against it.

    Two sides with the SAME set are two projections of one binding: whatever
    subset of the key they cover, they cover the same one, and neither holds
    members the other lacks. Different sets are peer facts (sales and returns
    each referencing their own slice of the group domain), and a join between
    them owes both sides' rows."""
    if isinstance(ds, BuildDatasource):
        return (
            frozenset({ds.identifier})
            if address in ds.column_level_partial_addresses
            else frozenset()
        )
    out: frozenset[str] = frozenset()
    for sub in ds.datasources:
        out |= partial_binding_sources(sub, address)
    stamped = any(c.address == address for c in ds.partial_concepts)
    # an unnest drops the owners whose list is empty: its own subset
    if stamped and any(isinstance(j, UnnestJoin) for j in ds.joins):
        return out | {ds.identifier}
    # a rowset boundary built not to extend a span (its reader holds the
    # region) is partial on the handle with no leaf `~` behind it: the
    # boundary is the binding, and two projections of it are one
    if not out and stamped:
        return frozenset({ds.identifier})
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


def key_providers(
    ds: DataSource,
    address: str,
    relation_stamps: Collection[str] = frozenset(),
    computed: bool = False,
) -> frozenset[str]:
    """The leaf tables binding ``address`` complete whose every row passing
    this source's filters is still in it: the key's values here are theirs.
    Empty when a LIMIT, a `~` stamp or a join drops a row of every one. Under
    `computed`, a source emitting the key where none of those survives (it
    derives the key, or its joins drop rows of every table binding it) is
    the leaf: two reads of every row of that one source read one value
    set, where no join pads it (`_computed_unpadded`)."""
    stamped = any(c.address == address for c in ds.partial_concepts)
    if isinstance(ds, BuildDatasource):
        binds = any(c.address == address for c in ds.output_concepts)
        if stamped or ds.non_partial_for is not None or not binds:
            return frozenset()
        return frozenset({ds.identifier})
    if (stamped and address not in relation_stamps) or ds.limit is not None:
        return frozenset()
    preserved = preserved_sources(ds.datasources, ds.joins)
    padded = padded_sources(ds.joins) if computed else set()
    out: frozenset[str] = frozenset().union(
        *(
            _computed_unpadded(
                sub, key_providers(sub, address, relation_stamps, computed), padded
            )
            for sub in ds.datasources
            if sub.identifier in preserved
        )
    )
    if out or not computed:
        return out
    if any(c.address == address for c in ds.output_concepts):
        return frozenset({ds.identifier})
    return out


def _computed_unpadded(
    sub: DataSource, found: frozenset[str], padded: Collection[str]
) -> frozenset[str]:
    """`found` unless it names a source computing the key (no leaf table) and
    a join pads `sub`: a row with `sub` padded holds a NULL key that source
    never computed (`derived_attribute` in the null-group matrix)."""
    if sub.identifier in padded and found - leaf_tables(sub):
        return frozenset()
    return found


def _computes(ds: QueryDatasource, address: str) -> bool:
    """`ds` emits `address` and no source under it does: it derives it."""
    return any(c.address == address for c in ds.output_concepts) and not any(
        c.address == address for sub in ds.datasources for c in sub.output_concepts
    )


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


def _sole_projected_relation(ds: DataSource) -> str | None:
    """The identifier of the one relation this source only projects (and
    possibly dedups): a single parent, and nothing it computes itself changes
    the row set. Two such sources over the same relation hold the SAME rows
    under different columns, so pairing them is never a cross product no matter
    what their axes look like. An aggregating source is excluded: `sum(x) by k1`
    beside `sum(y) by k2` over one scan is an authored fan-out, not a lost key.
    """
    if not isinstance(ds, QueryDatasource) or len(ds.datasources) != 1:
        return None
    if any(
        concept.purpose == Purpose.METRIC or concept.derivation == Derivation.AGGREGATE
        for concept in ds.output_concepts
    ):
        return None
    return ds.datasources[0].identifier


def _keyless_metric_grain(ds: DataSource) -> bool:
    """Every grain component is a metric this source emits with no keys."""
    output_by_addr = {c.address: c for c in ds.output_concepts}
    return all(
        (c := output_by_addr.get(component)) is not None
        and c.purpose == Purpose.METRIC
        and not c.keys
        for component in ds.grain.components
    )


def _row_independent(ds: DataSource) -> bool:
    """True when cross-joining this source cannot fan out row counts: no
    grain, an authored literal fan-out, or every column it exposes is
    single-row (the `utility.calculate_graph_relevance` rule: a single-row
    concept can always be crossjoined)."""
    if not ds.grain.components:
        return True
    # An UNNEST source here is the standalone literal flavor (`unnest([1,2,3])
    # as value` beside an unrelated scan): its fan-out is authored by the
    # query, not a lost join key. A row-correlated unnest rides an UnnestJoin,
    # never a keyless SourceJoin. One carrying its parent's columns beside
    # the elements (`group_id` beside `unnest(group_regions)`) is correlated.
    if isinstance(ds, QueryDatasource) and ds.source_type == SourceType.UNNEST:
        elements = {c.address for c in ds.join_derived_concepts}
        return all(c.address in elements for c in ds.output_concepts)
    outputs = ds.output_concepts
    if bool(outputs) and all(c.granularity == Granularity.SINGLE_ROW for c in outputs):
        return True
    # A global-aggregate scalar carries a SELF-grain (grain = the metric
    # itself) rather than an empty grain; with no keys there is no row axis to
    # pair on and the cross join is the plan (the `calculate_graph_relevance`
    # metric rule). A KEYED metric is a per-group aggregate with a real axis,
    # so it stays subject to the guard.
    return _keyless_metric_grain(ds)


def _closure_keys(
    concept: BuildConcept, environment: BuildEnvironment | None
) -> frozenset[str]:
    """The keys whose rows determine `concept`: its declared keys, or for a
    bare key the rows of every table binding it."""
    if environment is None:
        return frozenset(concept.keys or ())
    return row_keys(concept, environment)


def _key_closure(
    ds: DataSource, environment: BuildEnvironment | None
) -> frozenset[str]:
    """The source's outputs plus everything reachable through row keys
    (`_closure_keys`) and pseudonyms, to fixpoint, before canonicalization."""
    frontier: set[str] = set()
    for concept in ds.output_concepts:
        frontier.add(concept.address)
        frontier.update(concept.pseudonyms)
        frontier.update(_closure_keys(concept, environment))
    closure: set[str] = set()
    while frontier:
        addr = frontier.pop()
        if addr in closure:
            continue
        closure.add(addr)
        if environment is None:
            continue
        concept_ref = environment.concepts.get(
            addr
        ) or environment.alias_origin_lookup.get(addr)
        if concept_ref is None:
            continue
        frontier.update(_closure_keys(concept_ref, environment))
        frontier.update(concept_ref.pseudonyms)
    return frozenset(closure)


@dataclass(frozen=True)
class _JoinAxes:
    """The axis views of a join tree's sources. Every keyless join re-asks
    them for the same sources; memoized so the guard stays proportional to
    the tree rather than to joins x tree."""

    ds_node_map: dict[str, DataSource]
    canonical: dict[str, str]
    environment: BuildEnvironment | None
    direct_cache: dict[str, frozenset[str]] = field(default_factory=dict)
    closure_cache: dict[str, frozenset[str]] = field(default_factory=dict)
    independent_cache: dict[str, bool] = field(default_factory=dict)

    def _canon(self, addresses: Iterable[str]) -> frozenset[str]:
        return frozenset(self.canonical.get(a, a) for a in addresses)

    def row_independent(self, node: str) -> bool:
        if node not in self.independent_cache:
            self.independent_cache[node] = _row_independent(self.ds_node_map[node])
        return self.independent_cache[node]

    def direct_axis(self, node: str) -> frozenset[str]:
        """Addresses this source can actually be JOINED ON: the columns it
        projects. Hidden outputs count (rendered, just masked). A grain
        component the source never emits does NOT count: you cannot join on a
        column that isn't there."""
        if node not in self.direct_cache:
            # pseudonyms are same-value addresses (an alias output IS its
            # source column): the axis a sibling renders under the original name
            self.direct_cache[node] = self._canon(
                equivalent_addresses(self.ds_node_map[node].output_concepts)
            )
        return self.direct_cache[node]

    def key_closure(self, node: str) -> frozenset[str]:
        """The addresses whose rows FD-determine this source's PROJECTED
        values (`_key_closure`). A rename chain can hide its key several
        environment hops deep. Seeded from outputs only, for the same reason
        as `direct_axis`."""
        if node not in self.closure_cache:
            self.closure_cache[node] = self._canon(
                _key_closure(self.ds_node_map[node], self.environment)
            )
        return self.closure_cache[node]


def _keyless_offenders(axes: _JoinAxes, right: str, tree: set[str]) -> list[str]:
    """The row-bearing sources in `tree` a keyless join of `right` would
    cross with though they share an axis or a relation."""
    right_direct = axes.direct_axis(right)
    right_closure = axes.key_closure(right)
    right_relation = _sole_projected_relation(axes.ds_node_map[right])
    return sorted(
        d
        for d in tree
        if not axes.row_independent(d)
        and (
            right_closure & axes.direct_axis(d)
            or right_direct & axes.key_closure(d)
            # Axis-disjoint but the same rows: two projections of one
            # relation are correlated by construction, so the shared
            # axis test never sees them (a union-TVF arm's key and
            # value close over different domains).
            or (
                right_relation is not None
                and right_relation == _sole_projected_relation(axes.ds_node_map[d])
            )
        )
    )


def _raise_if_keyless_row_bearing_join(
    joins: list[JoinOrderOutput],
    ds_node_map: dict[str, DataSource],
    canonical: dict[str, str],
    environment: BuildEnvironment | None,
) -> None:
    """A keyless join between row-bearing sources is a planner bug when the
    sides SHARE a join axis the planner failed to use, or when they are two
    projections of ONE relation (``_sole_projected_relation``) and so hold the
    same rows however their axes look. The axis test is FD-aware: one side's
    outputs (hidden included, since hiding is how an axis gets lost) closed
    over row keys and pseudonyms, intersected with the
    other side's direct addresses, after canonicalization. Axis-DISJOINT
    row-bearing sides off DIFFERENT relations cross-join legitimately
    (selecting an aggregate without its grouping key is an authored fan-out),
    as does a row-independent side (constant / global-aggregate scalar).

    Hard failure by design: silently shipping the cartesian is the worse
    outcome. When this fires, the fix belongs upstream in the demand/contract
    passes that let the axis go missing, not in relaxing the check."""
    axes = _JoinAxes(ds_node_map, canonical, environment)
    # the tree's base is no join's right side: a keyless join onto it names
    # no left
    tree = set(ds_node_map) - {j.right for j in joins}
    for j in joins:
        if j.left is not None:
            tree.add(j.left)
        tree.update(j.lefts)
        if not j.keys and not axes.row_independent(j.right):
            offenders = _keyless_offenders(axes, j.right, tree)
            if offenders:
                raise UnresolvableQueryException(
                    "Planner emitted a keyless join between row-bearing sources "
                    "that share a join axis or one source relation: "
                    f"{ds_node_map[j.right].identifier} onto "
                    f"{', '.join(ds_node_map[d].identifier for d in offenders)}. "
                    "This would render as a cross join (ON 1=1) and fan out; "
                    "the join axis was lost upstream. This is a planner bug."
                )
        tree.add(j.right)


def single_row_source(ds: DataSource) -> bool:
    """True when ``ds`` provably emits exactly one row: an ungrouped
    aggregate computing every output here (a passed-through column would be
    a group key), with no LIMIT, no ROLLUP and at most a scalar WHERE (which
    filters the aggregate's input, never its single output row), or an
    unfiltered, unjoined projection over one such source. A HAVING can
    delete that row, so a non-scalar condition disqualifies."""
    if not isinstance(ds, QueryDatasource):
        return False
    if ds.source_type in (SourceType.UNION, SourceType.RECURSIVE, SourceType.UNNEST):
        return False
    # a re-aggregate of a parent's partials is computed here, as any
    # aggregate is; one of a summary's stored column is not claimed
    reaggregated = ds.partial_sources.keys()
    if ds.limit is not None or any(
        c.address not in reaggregated for c in ds.rollup_concepts
    ):
        return False
    if not ds.group_required:
        return (
            not ds.joins
            and ds.condition is None
            and len(ds.datasources) == 1
            and single_row_source(ds.datasources[0])
        )
    outputs = ds.output_concepts
    if any(
        ds.source_map.get(c.address) and c.address not in reaggregated for c in outputs
    ):
        return False
    if not _keyless_metric_grain(ds):
        return False
    if not any(get_grouped_aggregate_wrapper(c) is not None for c in outputs):
        return False
    if ds.condition is None:
        return True
    materialized = {address for address, v in ds.source_map.items() if v}
    return is_scalar_condition(ds.condition, materialized=materialized)


def _gate_total(source: DataSource, gates: Collection[str], single: bool) -> bool:
    """A total only the WHERE reads holds a row wherever its atom can keep one:
    on no rows the atom reads NULL and keeps none, so it pairs as one row,
    however it was computed (a re-sum of stored partials included)."""
    return single or (source.identifier in gates and not source.grain.components)


def narrow_keyless_joins(
    joins: list[SourceJoin | UnnestJoin], gates: Collection[str] = frozenset()
) -> None:
    """A keyless outer join (``ON 1=1``) pairs every row with every row, so it
    only differs from INNER when a side is EMPTY. A side that provably holds
    one row pairs with every row of the other, and when the other is empty
    there is no row for it to pair with: a statement-wide gate (`count(x) by *
    > 2`, FULL narrowed to RIGHT by the WHERE's proof) beside a WHERE that
    empties the row stream must not come back as one NULL-padded row, so the
    join is INNER. Walk the joins in order carrying whether the relation built
    so far provably has rows. While only keyless outer joins precede, a join's
    explicit left is part of that relation and its rows count; a keyed or
    unnest join can empty the relation, so after one only the keyless right
    sides accumulate.

    Grand totals joined only to each other stay outer: each is the `()`
    group of its own rows, so the result has that group when any of them
    does, as a union-merged key keeps a key from either side. A `gates`
    total (one only the WHERE reads) is not the select's group: it holds a
    row whether or not the WHERE keeps any, so it never keeps the join outer.
    A total LEFT-joined as a lookup (`_keyless_type`) stays LEFT: it pads no
    row when the stream is empty. Not off a stream of gates alone: a gate's
    row stands for no row of the select, so a padded total would be one."""
    left_has_rows = False
    all_totals = True
    keyed_seen = False
    gates_only = True
    for join in joins:
        if (
            not isinstance(join, Join)
            or join.join_type not in OUTER_JOIN_TYPES
            or join.pairs
            or join.concepts
        ):
            left_has_rows = False
            all_totals = False
            keyed_seen = True
            gates_only = False
            continue
        if join.left is not None and not keyed_seen:
            left_single = single_row_source(join.left)
            left_has_rows = left_has_rows or _gate_total(join.left, gates, left_single)
            all_totals = all_totals and left_single
            all_totals = all_totals and join.left.identifier not in gates
            gates_only = gates_only and join.left.identifier in gates
        right_single = single_row_source(join.right)
        right_has_rows = _gate_total(join.right, gates, right_single)
        all_totals = all_totals and right_single
        all_totals = all_totals and join.right.identifier not in gates
        if (left_has_rows or right_has_rows) and not all_totals:
            join.join_type = (
                JoinType.LEFT_OUTER
                if right_single
                and not gates_only
                and join.right.identifier not in gates
                and join.join_type == JoinType.LEFT_OUTER
                else JoinType.INNER
            )
        left_has_rows = left_has_rows or right_has_rows
        gates_only = gates_only and join.right.identifier in gates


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


def _hidden_addresses(datasource: DataSource) -> set[str]:
    return {
        h.address if isinstance(h, BuildConcept) else h
        for h in datasource.hidden_concepts
    }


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
    unless it holds the region too (`_pads_beside`)."""
    facts = merge.facts
    clauses: list[tuple[GuardTerm, ...]] = []
    for left_node, keys in join.keys.items():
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


def _coalesced_padding_clauses(
    right: str,
    pairs: list[ConceptPair],
    presence: set[frozenset[str]],
    merge: _Merge,
) -> list[tuple[GuardTerm, ...]]:
    """A key the join compares null-safely off several lefts (a FULL key,
    coalesced) pairs every left's NULL so: one whose NULLs are only padding
    (`addresses LEFT customers`) beside one whose NULL group is a value would
    pair its padded rows with the right's value NULL group. Each such left's
    rows pair only where it holds the key, or has no row."""
    facts = merge.facts
    other = facts.side(right)
    groups: dict[str, list[ConceptPair]] = defaultdict(list)
    for pair in pairs:
        groups[pair.right.address].append(pair)
    out: list[tuple[GuardTerm, ...]] = []
    for group in groups.values():
        key = merge.canon_node(group[0].right.address)
        if key not in other.value_nullables or not any(p.is_nullable for p in group):
            continue
        sides = {
            datasource_node(p.node.identifier): (
                p,
                facts.side(datasource_node(p.node.identifier)),
            )
            for p in group
        }
        if not any(key in side.value_nullables for _, side in sides.values()):
            continue
        for node, (pair, side) in sides.items():
            spans = side.span_padding.get(key, frozenset())
            if not spans or key in side.value_nullables:
                continue
            if _pads_beside(other, key, spans):
                continue
            clause: tuple[GuardTerm, ...] = (GuardTerm(pair.left, pair.node, True),)
            if any(node not in present for present in presence):
                absent = _row_witness(pair.node, [])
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


def _absent_beside(
    keyspace: Keyspace, canon_node: Callable[[str], str]
) -> frozenset[tuple[str, str]]:
    """`JoinFacts.absent_beside` over the requested concepts: a unique
    property (`tail_num` of `aircraft_id`) is absent where its key is. The
    region's own keys are present on it, requested or not (`model_code`
    beside a model no aircraft flies)."""
    keyed = [a for a in keyspace.keys_by_address if keyspace.keys_of(a)]
    return frozenset(
        (canon_node(absent), canon_node(present))
        for region in keyspace.live_regions
        if region.spans
        for absent in keyed
        if not keyspace.defined_on(absent, region)
        for present in (
            *region.present,
            *(p for p in keyed if keyspace.defined_on(p, region)),
        )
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
        return partial
    if (
        _pairs_region_padding(padded_for, right_facts, key)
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


@dataclass(frozen=True)
class _SideNodes:
    """The nodes a side's datasource marks partial, nullable and rollup-padded,
    in the merge's spelling."""

    own_partials: set[str]
    partials: set[str]
    nullables: set[str]
    padded: set[str]


def _side_nodes(
    datasource: DataSource,
    environment: BuildEnvironment,
    canon_node: Callable[[str], str],
    stamp: NullProvenance,
    held: frozenset[str],
) -> _SideNodes:
    own_partials = {canon_node(c.address) for c in datasource.partial_concepts}
    # A LEFT scoped join on a derived key has no datasource column binding
    # to carry Modifier.PARTIAL. The merge keeps that key as a distinct
    # output present ONLY on the partial side (the complete side outputs
    # the canonical), so intersecting outputs with scoped_partial_derived
    # marks exactly the partial side. Root/rowset partial keys carry
    # partiality through the column-partial / rowset machinery and are
    # excluded, since a rowset key also survives as a distinct output.
    partial_nodes = own_partials | {
        canon_node(c.address)
        for c in datasource.output_concepts
        if c.address in environment.scoped_partial_derived
    }
    nullable_nodes = {canon_node(c.address) for c in datasource.nullable_concepts}
    if held:
        # a `?` binding's NULL is a value (an undated sale), not padding
        value_null = {c.address for c in datasource.output_concepts if stamp.values(c)}
        nullable_nodes -= {
            canon_node(a) for a in stamp.padded_by(held) if a not in value_null
        }
    padded_nodes = {canon_node(a) for a in stamp.rollup}
    return _SideNodes(own_partials, partial_nodes, nullable_nodes, padded_nodes)


def _unfinished_rollups(datasource: DataSource) -> set[str]:
    """A partial still to be re-aggregated is not a value of any key
    (`Rollup.partial_is_not_a_key`)."""
    if not isinstance(datasource, QueryDatasource):
        return set()
    return {
        c.address for c in pending_rollups(datasource.rollup_concepts, datasource.grain)
    }


@dataclass(frozen=True)
class _SideKeys:
    """A side's visible columns by node, and which of them its datasource
    marks partial, nullable (a value NULL or not) and rollup-padded."""

    concepts: dict[str, BuildConcept] = field(default_factory=dict)
    partials: set[str] = field(default_factory=set)
    nullables: set[str] = field(default_factory=set)
    values: set[str] = field(default_factory=set)
    rollups: set[str] = field(default_factory=set)


def _side_keys(
    visible: list[BuildConcept],
    unfinished: set[str],
    canon_node: Callable[[str], str],
    nodes: _SideNodes,
    stamp: NullProvenance,
) -> _SideKeys:
    out = _SideKeys()
    for concept in visible:
        if concept.address in unfinished:
            continue
        node = canon_node(concept.address)
        out.concepts.setdefault(node, concept)
        if node in nodes.partials:
            out.partials.add(node)
        # the FIRST concept spelling the node decides the provenance
        if node in nodes.nullables and node not in out.nullables:
            out.nullables.add(node)
            if stamp.values(concept):
                out.values.add(node)
        if node in nodes.padded:
            out.rollups.add(node)
    return out


def _hosts_domain(
    datasource: DataSource,
    canon_node: Callable[[str], str],
    host_canon: set[str] | None,
    own_partials: set[str],
) -> bool:
    """Hosting a domain requires binding it COMPLETELY: a side carrying a `~`
    key only partially (the fact's FK column) exposes the address but not the
    domain, so it can never out-host the preserved span. Own-level marks, not
    the deep collection: a span that completed a key against its dimension
    clears its own mark while the raw fact scan below it keeps one."""
    return (
        host_canon is not None
        and host_canon
        <= {canon_node(c.address) for c in datasource.output_concepts} - own_partials
    )


def _held_spans(
    datasource: DataSource, canon_node: Callable[[str], str], held: frozenset[str]
) -> frozenset[str]:
    """A side holding a region's rows (its domain, or whatever read it) hosts
    that region's extension rows on the join keyed by its span, whatever
    columns it emits: the contract, not an inference from the bindings. Not on
    a span this merge is built not to extend (a rowset body whose reader holds
    the region): those rows are not this plan's to return."""
    return frozenset(
        canon_node(span) for span in held_region_spans(datasource) if span not in held
    )


def _side_facts(
    datasource: DataSource,
    environment: BuildEnvironment,
    canon_node: Callable[[str], str],
    host_canon: set[str] | None,
    held: frozenset[str],
) -> tuple[SideFacts, dict[str, BuildConcept]]:
    """One side's facts (bar `span_padding`, which reads every side), and the
    concept it spells each of its columns with."""
    stamp = provenance(datasource)
    nodes = _side_nodes(datasource, environment, canon_node, stamp, held)
    unfinished = _unfinished_rollups(datasource)
    visible = [
        c
        for c in datasource.output_concepts
        if c.address not in datasource.hidden_concepts
    ]
    keys = _side_keys(visible, unfinished, canon_node, nodes, stamp)
    facts = SideFacts(
        columns=frozenset(keys.concepts),
        partials=frozenset(keys.partials),
        nullables=frozenset(keys.nullables),
        value_nullables=frozenset(keys.values),
        extent_nullables=frozenset(
            keys.nullables & {canon_node(a) for a in stamp.extent}
        ),
        guest_padded=frozenset(keys.nullables & {canon_node(a) for a in stamp.guest}),
        rollup_padded=frozenset(keys.rollups),
        grain=frozenset(canon_node(a) for a in datasource.grain.components),
        determined=frozenset(
            canon_node(a)
            for a in strict_fd_closure(environment, datasource.grain.components)
        ),
        hosts=_hosts_domain(datasource, canon_node, host_canon, nodes.own_partials),
        one_row=bool(keys.concepts) and all(_computes_one_row(c) for c in visible),
        arm=_reads_arm(datasource),
        held_spans=_held_spans(datasource, canon_node, held),
        filters=tuple(applied_atoms(datasource)),
        leaves=leaf_tables(datasource),
        row_tables=_row_tables(datasource),
        reads_scoped_join=_reads_scoped_join(
            datasource, environment.all_scoped_join_group_members()
        ),
        total_of=_total_input(datasource),
        span_bindings={
            canon_node(c.address): partial_binding_sources(datasource, c.address)
            for c in datasource.partial_concepts
        },
    )
    return facts, keys.concepts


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


def _concept_providers(
    datasource: DataSource, concept: BuildConcept, relation_stamps: Collection[str]
) -> frozenset[str]:
    """`key_providers`, through BASIC and ROWSET lineage, else the source
    deriving the key (`computed`)."""
    out = key_providers(datasource, concept.address, relation_stamps)
    if out:
        return out
    if concept.derivation in _COMPLETENESS_TRANSFERRING:
        args = [
            _concept_providers(datasource, arg, relation_stamps)
            for arg in concept.concept_arguments
        ]
        if args and all(args):
            return frozenset().union(*args)
    return key_providers(datasource, concept.address, relation_stamps, computed=True)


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


_WITHIN = (ResolvedRelation.SUBSET, ResolvedRelation.EQUAL)


@dataclass
class _Carries:
    """`_carries_every_value` per (side, key), memoized across the pairs."""

    nodes: Mapping[str, DataSource]
    concepts: Mapping[tuple[str, str], BuildConcept]
    graph: DomainGraph
    memo: dict[tuple[str, str, bool], bool] = field(default_factory=dict)
    atoms: dict[str, list[BoolExpr]] = field(default_factory=dict)
    filter_memo: dict[tuple[str, str], bool] = field(default_factory=dict)
    leaves: dict[str, frozenset[str]] = field(default_factory=dict)

    @cached_property
    def relation_stamps(self) -> frozenset[str]:
        return frozenset(self.graph.subset_sources())

    def _atoms(self, side: str) -> list[BoolExpr]:
        if side not in self.atoms:
            self.atoms[side] = applied_atoms(self.nodes[side])
        return self.atoms[side]

    def same_filters(self, a: str, b: str) -> bool:
        """`_same_filters` of two sides, walked once per side and pair."""
        entry = (a, b)
        if entry not in self.filter_memo:
            self.filter_memo[entry] = self.filter_memo[(b, a)] = _same_atoms(
                self._atoms(a), self._atoms(b)
            )
        return self.filter_memo[entry]

    def same_leaves(self, a: str, b: str) -> bool:
        for side in (a, b):
            if side not in self.leaves:
                self.leaves[side] = leaf_tables(self.nodes[side])
        return self.leaves[a] == self.leaves[b]

    def same_rows(self, a: str, b: str) -> bool:
        """Both sides read the same tables through the same filters, so a
        NULL key group one holds the other holds too."""
        return self.same_leaves(a, b) and self.same_filters(a, b)

    def providers(self, side: str, key: str) -> frozenset[str]:
        return _concept_providers(
            self.nodes[side], self.concepts[(side, key)], self.relation_stamps
        )

    def __call__(self, side: str, key: str, boundaries: bool = True) -> bool:
        entry = (side, key, boundaries)
        if entry not in self.memo:
            self.memo[entry] = _carries_every_value(
                self.nodes[side],
                self.concepts[(side, key)],
                boundaries,
                self.relation_stamps,
                graph=self.graph,
            )
        return self.memo[entry]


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
        and bool(
            get_modifiers(
                carries.concepts[(a, key)],
                carries.concepts[(b, key)],
                carries.nodes[a],
                carries.nodes[b],
            )
        )
    )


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


def _computes_one_row(concept: BuildConcept) -> bool:
    """A one-row value this query computes: a constant, a `by *` total, or an
    expression over those. One a datasource stores (`property <*>.watermark`)
    has the rows its table holds, which may be none."""
    if concept.granularity != Granularity.SINGLE_ROW:
        return False
    if concept.derivation in (Derivation.CONSTANT, Derivation.AGGREGATE):
        return True
    if concept.lineage is None:
        return False
    return all(_computes_one_row(arg) for arg in concept.lineage.concept_arguments)


def _declared_subset_keys(environment: BuildEnvironment) -> frozenset[str]:
    """Every key a declared `subset` relation names, member or anchor."""
    graph = environment.domain_graph
    return frozenset(
        address
        for member, anchor in graph.declared_subset_pairs()
        for address in (member, anchor, graph.canonical(anchor))
    )


def _reads_arm(datasource: DataSource) -> bool:
    if isinstance(datasource, BuildDatasource):
        grain = datasource.grain.components
        return bool(grain) and grain <= {c.address for c in datasource.partial_concepts}
    return len(datasource.datasources) == 1 and _reads_arm(datasource.datasources[0])


def _subset_bindings(side: SideFacts, declared: frozenset[str]) -> frozenset[str]:
    """The keys a side binds as `~`: its partials, or for an arm of a union
    only those a `declared` subset relation names."""
    return side.partials & declared if side.arm else side.partials


def _binding_tiers(
    sides: Mapping[str, SideFacts],
    pair_keys: Mapping[frozenset[str], frozenset[str]],
    declared: frozenset[str],
) -> dict[str, int]:
    """Where a side's `~` bindings put it: one partial on a key it pairs on
    after every side that is not, and after those one binding a key as `~`
    whose partner binds it completely (its anchor: the member's rows hang off
    the anchor's)."""
    tier: dict[str, int] = defaultdict(int)
    for pair, keys in pair_keys.items():
        if len(pair) != 2:
            continue
        for side, other in permutations(pair):
            if _subset_bindings(sides[side], declared) & keys - sides[other].partials:
                tier[side] = 2
            elif sides[side].partials & keys:
                tier[side] = max(tier[side], 1)
    return tier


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


def _solid_holders(
    facts: JoinFacts, holders: Mapping[str, set[str]]
) -> dict[str, set[str]]:
    """Each value-nullable key's holders that hold no region, in a merge
    where some side holds one: they pair on it before a region's rows unite.
    A padded NULL is no member of the NULL group an aggregate the region does
    not feed computes on the key."""
    if not facts.held_spans:
        return {}
    out: dict[str, set[str]] = {}
    for key, held_by in holders.items():
        solid = {s for s in held_by if not facts.side(s).held_spans}
        if len(solid) > 1 and any(key in facts.side(s).value_nullables for s in solid):
            out[key] = solid
    return out


# a key's shape: not authored, not a value-nullable key between region-free
# holders, not a held span, the most other spans a holder holds, how many
# sides the plan pairs on it
KeyShape = tuple[bool, bool, bool, int, int]
# where a key comes: its shape, and the holders it places
KeyTerm = tuple[KeyShape, set[str]]


def _key_terms(facts: JoinFacts, holders: Mapping[str, set[str]]) -> list[KeyTerm]:
    """Where each planned key comes, with the holders it places. It is
    shape, and reverses without moving rows: an authored key (scoped join /
    merge relation), then a value-nullable key between the sides holding no
    region (`_solid_holders`), then a span some side holds a region on, then
    the key held by a side holding the fewest other spans, then the key the
    plan pairs the fewest sides on.

    What decides rows the walk waits for whatever the order: a side holding
    the rows of a span it pairs on with no side joins after that stitch
    (`JoinFacts.stitches`), a `~` side meets a coarser one only through its
    anchor (`JoinFacts.transits`), and a side joins on all that relates it
    to the tree where it can (`JoinFacts.whole`)."""
    out: list[KeyTerm] = []
    for key, held_by in holders.items():
        others = max(len(facts.side(s).held_spans - {key}) for s in held_by)
        authored = key not in facts.authored_join_keys
        shape = (authored, True, key not in facts.held_spans, others, len(held_by))
        out.append((shape, held_by))
    for solid in _solid_holders(facts, holders).values():
        out.append(((True, False, False, 0, len(solid)), solid))
    return out


def _shape_terms(
    ranks: Mapping[str, int],
    sides: Mapping[str, SideFacts],
    pair_keys: Mapping[frozenset[str], frozenset[str]],
    declared: frozenset[str],
) -> dict[str, tuple[int, int, bool]]:
    """Where a side comes for the plan's shape alone: its `~` bindings
    (`_binding_tiers`), then `ranks` (the plan's order), then, between sides
    the plan ranks alike, the one holding the merge's rows, whose feeders
    hang LEFT off it instead of meeting FULL before it arrives."""
    tiers = _binding_tiers(sides, pair_keys, declared)
    # a side the plan left out comes after the ones it states
    last = max(ranks.values(), default=-1) + 1
    return {
        node: (tiers[node], ranks.get(node, last), not side.hosts)
        for node, side in sides.items()
    }


def _places(terms: Mapping[str, Any]) -> dict[str, int]:
    """Each side's place under its term; sides of one term share a place."""
    place = {term: i for i, term in enumerate(sorted(set(terms.values())))}
    return {node: place[term] for node, term in terms.items()}


def _stated_order(
    ranks: Mapping[str, int], facts: JoinFacts, declared: frozenset[str]
) -> dict[str, int]:
    """The one order the walk joins a merge's sides in. A side comes where
    the best key the plan pairs it on puts it: a key is placed by its shape
    (`_key_terms`), then by where the plan's
    shape puts its holders (`_shape_terms`, over `ranks`, the plan's
    order), so a lookup follows the rows it hangs off. Sides one key places
    alike come in the shape's order. All of it reads the built sides, so no
    plan states it: resolve does, once for the merge, before the walk."""
    sides, pair_keys = facts.sides, facts.pair_keys
    shape = _places(_shape_terms(ranks, sides, pair_keys, declared))
    best: dict[str, tuple[KeyShape, tuple[int, ...]]] = {}
    for key_shape, held_by in _key_terms(facts, _key_holders(pair_keys)):
        places = tuple(sorted(shape[side] for side in held_by))
        term = (key_shape, places)
        for side in held_by:
            best[side] = min(best.get(side, term), term)
    # a side the plan pairs on nothing comes after the ones it pairs
    return _places(
        {node: (node not in best, best.get(node, ()), shape[node]) for node in sides}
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


@dataclass
class _MergeSides:
    """Each side by node name: its source, its spelling of each key and its
    facts."""

    sources: dict[str, DataSource]
    concepts: dict[tuple[str, str], BuildConcept]
    facts: dict[str, SideFacts]


def _merge_sides(
    datasources: Sequence[DataSource],
    environment: BuildEnvironment,
    canon_node: Callable[[str], str],
    host_grain: set[str] | None,
    held: frozenset[str],
) -> _MergeSides:
    out = _MergeSides({}, {}, {})
    host_canon = {canon_node(a) for a in host_grain} if host_grain else None
    for datasource in datasources:
        ds_node = datasource_node(datasource.identifier)
        out.sources[ds_node] = datasource
        out.facts[ds_node], spelled = _side_facts(
            datasource, environment, canon_node, host_canon, held
        )
        for node, concept in spelled.items():
            out.concepts.setdefault((ds_node, node), concept)
    return out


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


def _join_facts(
    sides: dict[str, SideFacts],
    merge_sides: _MergeSides,
    environment: BuildEnvironment,
    canon_node: Callable[[str], str],
    scope: SpanScope,
    declared: frozenset[str],
    full_join_keys: set[str],
    equal_nodes: set[str],
    pairs: tuple[
        dict[frozenset[str], frozenset[str]], dict[frozenset[str], frozenset[str]]
    ],
    demanded_domains: Collection[str],
    seed: str | None,
    applied: Sequence[BoolExpr],
    consumer_applied: Sequence[BoolExpr],
) -> JoinFacts:
    covered, boundary_covered, proven_covered, gated_covered, read_through = (
        _covered_keys(
            sides,
            merge_sides.sources,
            merge_sides.concepts,
            environment,
            frozenset(full_join_keys) | declared,
        )
    )
    span_families = {
        canon_node(key): canon_node(axis)
        for axis in environment.scoped_join_key_groups
        for key in axis_member_keys(axis, environment)
    }
    keyspace = scope.keyspace
    return JoinFacts(
        sides=sides,
        full_join_keys=frozenset(full_join_keys),
        equal_keys=frozenset(equal_nodes),
        # scoped_partial_derived is a subset: every merge source is a group member
        scoped_keys=frozenset(
            canon_node(a) for a in environment.all_scoped_join_group_members()
        ),
        statement_anchor_keys=frozenset(
            canon_node(a) for a in environment.domain_graph.statement_subset_anchors()
        ),
        # the join tree bases on the complete source providing an anchor key so
        # co-anchored optional sources stay LEFT
        anchor_keys=frozenset(
            canon_node(a) for a in environment.domain_graph.left_anchor_keys()
        ),
        # ROOT-member authored join groups pivot the join tree first, so the
        # authored equality is the pairing between the sides regardless of
        # cheaper shared-key edges. Derived/rowset-keyed groups are excluded;
        # their ordering rides the rowset exposure machinery.
        authored_join_keys=frozenset(
            canon_node(pair.canonical.address)
            for pair in authored_join_pair_candidates(environment)
        ),
        authored_members=frozenset(
            canon_node(a) for a in environment.domain_graph.authored_join_members()
        ),
        region_partition=tuple(
            frozenset(canon_node(span) for span in spans) for spans in keyspace.families
        ),
        # a visible dim attribute licenses its key only when the STATEMENT
        # demands that region: `name` under `label` does not
        demanded_domains=frozenset(
            canon_node(a) for a in set(demanded_domains) - scope.unextended
        ),
        held_keys=frozenset(canon_node(a) for a in scope.held),
        absent_beside=_absent_beside(keyspace, canon_node),
        span_families=span_families,
        padded_join=bool(environment.domain_graph.padded_members()),
        pair_keys=pairs[0],
        pair_gaps=pairs[1],
        seed=datasource_node(seed) if seed else None,
        applied=tuple(applied),
        consumer_applied=tuple(consumer_applied),
        covered=covered,
        boundary_covered=boundary_covered,
        proven_covered=proven_covered,
        gated_covered=gated_covered,
        read_through=read_through,
    )


def _ranked(
    facts: JoinFacts, side_ranks: Mapping[str, int] | None, declared: frozenset[str]
) -> JoinFacts:
    ranks = {
        datasource_node(identifier): rank
        for identifier, rank in (side_ranks or {}).items()
    }
    return replace(facts, side_ranks=_stated_order(ranks, facts, declared))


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


def get_node_joins(
    datasources: Sequence[DataSource],
    environment: BuildEnvironment,
    host_grain: set[str] | None = None,
    demanded_domains: Collection[str] = frozenset(),
    scope: SpanScope | None = None,
    *,
    planned_pairs: Mapping[frozenset[str], frozenset[str]],
    side_ranks: Mapping[str, int] | None = None,
    seed: str | None = None,
    applied: Sequence[BoolExpr] = (),
    consumer_applied: Sequence[BoolExpr] = (),
) -> list[SourceJoin]:
    """`scope` is the merge's `~` routing: its keyspace (the spans the plan
    can pad for, the spellings a rowset body pads them under, its region
    partition), the spans another group owns and those of regions nothing
    demands, which leave the demanded domains. `planned_pairs` is
    the merge's join plan pair by pair of sides (by datasource identifier):
    two sides pair only on what the plan pairs them on, and a column two sides
    merely share is no key. `side_ranks` is each side's place in the plan's
    order (by identifier), which the order the walk reads is stated over
    (`_stated_order`). `seed` is the side the walk
    starts from when the merge's rows are that side's. Resolve orders and
    types the joins; it never chooses a key."""
    scope = scope or SpanScope()
    keyspace = scope.keyspace
    canonical = _canonical_roots(datasources, environment)
    canon_node = partial(_canon_node, canonical)
    merge_sides = _merge_sides(
        datasources, environment, canon_node, host_grain, scope.held
    )
    ds_node_map = merge_sides.sources
    pairs = _planned_pair_nodes(
        {node: side.columns for node, side in merge_sides.facts.items()},
        planned_pairs,
        environment,
    )
    spellings = _span_spellings(keyspace.in_play_spans, environment, keyspace.witnessed)
    sides = _with_span_padding(merge_sides.facts, ds_node_map, spellings, canon_node)
    # an EQUAL key (`merge a into b`, `merge equal a = b`) declares one domain,
    # not that every side carries all of it: the join preserves both until each
    # side proves complete (a side built from part of the domain pads the rest,
    # `test_unnest_filter_laws`). Sides complete here (`complete_equal`) pair as
    # on any key; the optimizer proves what only the rendered plan shows.
    full_join_keys = _full_join_nodes(datasources, environment, canon_node)
    equal_nodes = {
        canon_node(a) for a in environment.domain_graph.equal_narrowable_keys()
    }
    sides = _with_complete_equal(
        sides, ds_node_map, equal_nodes, canon_node, environment.domain_graph
    )
    declared = frozenset(canon_node(a) for a in _declared_subset_keys(environment))
    facts = _join_facts(
        sides,
        merge_sides,
        environment,
        canon_node,
        scope,
        declared,
        full_join_keys,
        equal_nodes,
        pairs,
        demanded_domains,
        seed,
        applied,
        consumer_applied,
    )
    facts = _ranked(facts, side_ranks, declared)
    merge = _Merge(facts, ds_node_map, merge_sides.concepts, spellings, canon_node)
    joins = resolve_join_order_v2(facts)
    paddings = _merge_paddings(joins, facts)
    # Per join, only what the joins BEFORE it padded: a join's own padding of
    # the joined sides is absence it introduces, not the region's rows.
    region_padded = [_region_padded_sides(paddings[:i]) for i in range(len(joins))]
    _raise_if_keyless_row_bearing_join(joins, ds_node_map, canonical, environment)
    return _source_joins(joins, paddings, region_padded, merge, environment)
