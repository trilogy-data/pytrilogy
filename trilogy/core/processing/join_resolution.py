"""A merge's joins: `get_node_joins` reads each side's facts (`join_sides`),
the keys that cover them (`join_key_cover`), orders the joins
(`join_order`) and guards the padding between scans (`join_padding`).
Also the merge's planned pairs and the keyless narrowing it applies after."""

from __future__ import annotations

from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass, replace
from functools import partial

from trilogy.core.constants import ALL_ROWS_ADDRESS, is_kept_row
from trilogy.core.enums import (
    JoinType,
    SourceType,
)
from trilogy.core.models.build.condition_utility import is_scalar_condition
from trilogy.core.models.build.conditions import BoolExpr
from trilogy.core.models.build.datasource import BuildDatasource, BuildUnionDatasource
from trilogy.core.models.build.environment import (
    BuildEnvironment,
    SpanScope,
)
from trilogy.core.models.build.lineage import get_grouped_aggregate_wrapper
from trilogy.core.models.execute.datasource import QueryDatasource, SourceJoin
from trilogy.core.models.execute.joins import Join
from trilogy.core.models.execute.sources import UnnestJoin
from trilogy.core.padding import pads_allowed

from .join_facts import (
    OUTER_JOIN_TYPES,
    DataSource,
    _Merge,
)
from .join_key_cover import _join_facts
from .join_order import resolve_join_order_v2
from .join_padding import _source_joins
from .join_rows import (
    _canon_node,
    _canonical_roots,
    _declared_subset_keys,
    _full_join_nodes,
    _keyless_metric_grain,
    _merge_paddings,
    _planned_pair_nodes,
    _region_padded_sides,
    _span_spellings,
    _with_complete_equal,
    _with_span_padding,
)
from .join_sides import (
    _merge_sides,
    _raise_if_keyless_row_bearing_join,
    _ranked,
)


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


def _joins_on_nothing(join: SourceJoin | UnnestJoin) -> bool:
    return (
        isinstance(join, Join)
        and not join.pairs
        and not join.concepts
        and join.condition is None
    )


def scalar_scan(ds: DataSource) -> bool:
    """An unfiltered read of a `<*>` source."""
    if isinstance(ds, QueryDatasource):
        return (
            ds.condition is None
            and ds.limit is None
            and not ds.joins
            and len(ds.datasources) == 1
            and scalar_scan(ds.datasources[0])
        )
    return isinstance(ds, BuildDatasource) and not ds.grain.components


def _aggregates_scalars(ds: QueryDatasource) -> bool:
    """`count(1)`, `sum(fun)`: aggregates computed inline over constants or a
    `<*>` source's one row."""
    outputs = [c for c in ds.output_concepts if c.address != ALL_ROWS_ADDRESS]
    return (
        bool(outputs)
        and all(
            get_grouped_aggregate_wrapper(c) is not None
            and not ds.source_map.get(c.address)
            for c in outputs
        )
        and all(scalar_scan(d) for d in ds.datasources)
    )


def _kept_row_source(ds: DataSource) -> bool:
    """The one row a WHERE kept, or none; a total beside it is still its row."""
    return all(is_kept_row(c.address) for c in ds.output_concepts)


def single_row_source(ds: DataSource) -> bool:
    """True when ``ds`` provably emits exactly one row: an ungrouped
    aggregate computing every output here (a passed-through column would be
    a group key), with no LIMIT, no ROLLUP and at most a scalar WHERE (which
    filters the aggregate's input, never its single output row), or an
    unfiltered projection over such sources joined on nothing. A HAVING can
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
            ds.condition is None
            and all(_joins_on_nothing(j) for j in ds.joins)
            and (
                _aggregates_scalars(ds)
                or (
                    any(single_row_source(d) for d in ds.datasources)
                    and all(
                        single_row_source(d) or _kept_row_source(d)
                        for d in ds.datasources
                    )
                )
            )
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
    however it was computed (a re-sum of stored partials included). A
    selected total pads beside empty rows unless the statement's filters
    reject the padded row (`trilogy.core.padding`)."""
    return (single and not pads_allowed()) or (
        source.identifier in gates and not source.grain.components
    )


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
