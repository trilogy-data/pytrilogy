from collections.abc import Collection, Iterable
from dataclasses import dataclass, field
from dataclasses import replace as dc_replace
from typing import TYPE_CHECKING

from trilogy.constants import logger
from trilogy.core.enums import (
    JoinType,
    Modifier,
    SourceType,
)
from trilogy.core.models.build import (
    BoolExpr,
    BuildConcept,
    BuildConceptArgs,
    BuildDatasource,
    BuildFilterItem,
    BuildGrain,
    BuildOrderBy,
)
from trilogy.core.models.build_environment import BuildEnvironment, SpanScope
from trilogy.core.models.execute import (
    Join,
    QueryDatasource,
    SourceJoin,
    UnnestJoin,
)
from trilogy.core.processing.aggregate_rollup import pending_rollups
from trilogy.core.processing.condition_absence import holds_on_absent_group
from trilogy.core.processing.condition_atoms import decompose_condition
from trilogy.core.processing.condition_null_proofs import (
    condition_proves_non_null,
    gather_non_null_proofs,
    gather_or_groups,
    non_null_proofs,
    side_padding_proofs,
)
from trilogy.core.processing.functional_dependency import (
    row_keys,
)
from trilogy.core.processing.grain_utility import (
    anti_join_preserved_grain,
    calculate_joined_pregrain,
    condition_key_grain,
    grain_satisfied_by_pregrain,
    has_condition_key_outside_grain,
    is_identity_group,
    rows_unique_at_outputs,
)
from trilogy.core.processing.join_facts import OUTER_JOIN_TYPES
from trilogy.core.processing.join_proofs import JoinProofs
from trilogy.core.processing.join_resolution import (
    PlannedPairs,
    get_node_joins,
    narrow_keyless_joins,
)
from trilogy.core.processing.join_rows import (
    compute_outer_null_status,
    merge_partial_addresses,
    narrow_covered_joins,
    preserved_sources,
    prune_outer_join_pairs,
    restore_unpadded_joins,
)
from trilogy.core.processing.join_sides import held_region_spans
from trilogy.core.processing.join_type_narrowing import (
    narrow_directional_join_types,
    narrow_join_types,
)
from trilogy.core.processing.nodes.base_node import (
    NodeJoin,
    StrategyNode,
    region_reads,
    resolve_concept_map,
    resolve_existence_map,
)
from trilogy.core.processing.null_provenance import side_nullable
from trilogy.core.processing.utility import (
    JoinSequence,
    collect_applied_conditions,
    find_nullable_concepts,
    keep_planned_join_types,
    left_deep_joins,
    padded_sources,
    row_applied_atoms,
)
from trilogy.core.union_find import find
from trilogy.utility import unique

if TYPE_CHECKING:
    from trilogy.core.processing.consumer_proofs import ConsumerProofs

LOGGER_PREFIX = "[CONCEPT DETAIL - MERGE NODE]"


def _limited(source: QueryDatasource) -> bool:
    return source.limit is not None


def _has_applied_condition(source: QueryDatasource | BuildDatasource) -> bool:
    if isinstance(source, QueryDatasource):
        return bool(source.condition) or any(
            _has_applied_condition(parent) for parent in source.datasources
        )
    # a `complete where` binding holds only the rows its clause selects
    return bool(source.where or source.non_partial_for)


def _join_padded_addresses(
    source_map: dict[str, set[BuildDatasource | QueryDatasource | UnnestJoin]],
    joins: list[SourceJoin | UnnestJoin],
) -> frozenset[str]:
    """Addresses an outer join here leaves NULL on some row: every source of
    the address is padded, and no FULL join coalesces it as its key."""
    padded_ids = padded_sources(joins)
    if not padded_ids:
        return frozenset()
    full_keys = {
        address
        for join in joins
        if isinstance(join, Join) and join.join_type == JoinType.FULL
        for pair in join.pairs or []
        for address in (pair.left.address, pair.right.address)
    }
    return frozenset(
        address
        for address, sources in source_map.items()
        if sources
        and address not in full_keys
        and all(
            isinstance(source, (BuildDatasource, QueryDatasource))
            and source.identifier in padded_ids
            for source in sources
        )
    )


def _key_equivalence_classes(pairs: list[tuple[str, str]]) -> list[set[str]]:
    """Union-find the join-key address pairs into connected equivalence classes,
    so a chain (`a=b`, `c=b`) yields the single class {a, b, c}."""
    parent: dict[str, str] = {}

    for a, b in pairs:
        parent[find(parent, a)] = find(parent, b)

    classes: dict[str, set[str]] = {}
    for addr in parent:
        classes.setdefault(find(parent, addr), set()).add(addr)
    return list(classes.values())


def deduplicate_nodes(
    merged: dict[str, QueryDatasource],
    logging_prefix: str,
    environment: BuildEnvironment,
) -> tuple[bool, dict[str, QueryDatasource], dict[str, str]]:
    """Drop one parent another binds completely; `removed` maps it to the
    parent that subsumes it."""
    duplicates = False
    removed: dict[str, str] = {}
    set_map: dict[str, set[str]] = {}
    all_map: dict[str, set[str]] = {}
    for k, v in merged.items():
        # A parent that hides a concept does not supply it downstream, so it
        # must not shadow another parent that exposes the same concept.
        hidden = set(v.hidden_concepts)
        # a rowset's concept may live in a different environment
        exposed = [
            (
                (environment.concepts.get(x.address) or x).address,
                x in v.partial_concepts,
            )
            for x in v.output_concepts
            if x.address not in hidden
        ]
        set_map[k] = {address for address, partial in exposed if not partial}
        all_map[k] = {address for address, _ in exposed}
    for k1, v1 in set_map.items():
        found = False
        for k2, v2 in set_map.items():
            if k1 == k2:
                continue
            # k1 is redundant when k2 binds everything it exposes, its complete
            # bindings complete; a partial binding k2 lacks is a side k1 supplies.
            if (
                v1.issubset(v2)
                and all_map[k1].issubset(all_map[k2])
                and merged[k1].grain.issubset(merged[k2].grain)
                and not _has_applied_condition(merged[k2])
                and not _has_applied_condition(merged[k1])
                # a region domain's rows are the region's, whatever it projects
                and held_region_spans(merged[k1]) <= held_region_spans(merged[k2])
                # a row-limited source is a proper row subset, never
                # interchangeable with a superset source
                and not _limited(merged[k1])
                and not _limited(merged[k2])
            ):
                og = merged[k1]
                subset_to = merged[k2]
                logger.info(
                    f"{logging_prefix}{LOGGER_PREFIX} extraneous parent node that is subset of another parent node {og.grain.issubset(subset_to.grain)} {og.grain.components} {subset_to.grain.components}"
                )
                merged = {k: v for k, v in merged.items() if k != k1}
                removed[k1] = k2
                duplicates = True
                found = True
                break
        if found:
            break

    return duplicates, merged, removed


def deduplicate_nodes_and_joins(
    joins: list[NodeJoin] | None,
    merged: dict[str, QueryDatasource],
    logging_prefix: str,
    environment: BuildEnvironment,
) -> tuple[
    list[NodeJoin] | None,
    dict[str, QueryDatasource],
    dict[str, str],
]:
    """Also returns each folded parent's survivor, followed through later folds."""
    folded: dict[str, str] = {}
    duplicates = True
    while duplicates:
        duplicates, merged, removed = deduplicate_nodes(
            merged, logging_prefix, environment=environment
        )
        folded = {k: removed.get(v, v) for k, v in folded.items()} | removed
        if joins is not None:
            joins = [
                j
                for j in joins
                if all(
                    side.resolve().identifier not in removed
                    for side in (j.left, j.right)
                    if side is not None
                )
            ]
    return joins, merged, folded


def _held_groups(
    held: frozenset[str] | None,
    parent: StrategyNode,
    planned: PlannedPairs | None,
    existence_only: bool,
) -> frozenset[str] | None:
    """What a merged source holds once `parent` is merged into it. A set read
    only as a subselect holds no rows of the merge, so it adds no group."""
    if existence_only:
        return held
    side = planned.sides.get(id(parent)) if planned is not None else None
    return None if held is None or side is None else held | side


def _credit_folded(
    held: dict[str, frozenset[str] | None], folded: dict[str, str]
) -> dict[str, frozenset[str] | None]:
    """A parent folded away as redundant is bound completely by its survivor,
    so the survivor stands for its groups too."""
    out = {key: groups for key, groups in held.items() if key not in folded}
    for gone, survivor in folded.items():
        mine, theirs = out[survivor], held[gone]
        out[survivor] = None if mine is None or theirs is None else mine | theirs
    return out


def _planned_source_pairs(
    merged: dict[str, QueryDatasource],
    held: dict[str, frozenset[str] | None],
    planned: PlannedPairs | None,
) -> dict[frozenset[str], frozenset[str]] | None:
    """What each two joined sources may pair on, by identifier. Every joined
    source holds planned groups: one the plan does not name is a planner bug.
    An existence-only source is no side: it is read as a subselect, never
    paired."""
    if planned is None:
        return None
    unattributed = sorted(key for key in merged if not held[key])
    if len(merged) > 1 and unattributed:
        raise ValueError(
            f"Merge sources {unattributed} hold no planned group, so their "
            "join keys are unplanned. This is a planner bug."
        )
    grains = {
        key: (
            frozenset(source.grain.components)
            if (held[key] or frozenset()) & planned.grain_paired
            else frozenset()
        )
        for key, source in merged.items()
    }
    out: dict[frozenset[str], frozenset[str]] = {}
    keys = sorted(merged)
    for i, left in enumerate(keys):
        for right in keys[i + 1 :]:
            out[frozenset({merged[left].identifier, merged[right].identifier})] = (
                planned.between(held[left] or frozenset(), held[right] or frozenset())
                | grains[left]
                | grains[right]
            )
    return out


def _supplied_elsewhere(
    source: QueryDatasource,
    sources: Iterable[QueryDatasource],
) -> set[str]:
    return {
        c.address
        for other in sources
        if other is not source
        for c in other.output_concepts
    }


def _forced_seed(forced: JoinType | None, ranks: dict[str, int]) -> str | None:
    """A forced LEFT keeps the rows of the side walked first (a star's hub),
    so the side the plan states first seeds the walk: its place is a fact
    about rows, not a tie-break."""
    if forced != JoinType.LEFT_OUTER or not ranks:
        return None
    first = min(ranks.values())
    firsts = [key for key, rank in ranks.items() if rank == first]
    return firsts[0] if len(firsts) == 1 else None


def _planned_source_ranks(
    merged: Iterable[str],
    held: dict[str, frozenset[str] | None],
    planned: PlannedPairs | None,
) -> dict[str, int]:
    """Where each merged source comes in the plan's order, by identifier."""
    if planned is None:
        return {}
    return {key: planned.rank(held[key] or frozenset()) for key in merged}


def _full_join_concepts(
    joins: list[SourceJoin | UnnestJoin],
    sources: list[QueryDatasource],
) -> list[BuildConcept]:
    """What a FULL join's rows read off every source supplying it: its keys,
    and each column its right shares with a source joined before. A FULL pads
    either side, so one provider's column is NULL on the rows only the other
    holds (a product no filtered aggregate kept), whichever the walk joined
    first."""
    by_id = {source.identifier: source for source in sources}
    out: list[BuildConcept] = []
    for join, left in left_deep_joins(joins):
        if join.join_type != JoinType.FULL:
            continue
        out += join.input_concepts
        held = {
            c.address
            for identifier in left
            if identifier in by_id
            for c in _visible_outputs(by_id[identifier])
        }
        out += [c for c in _visible_outputs(join.right) if c.address in held]
    return out


def _visible_outputs(
    source: QueryDatasource | BuildDatasource,
) -> list[BuildConcept]:
    hidden = source.hidden_concepts if isinstance(source, QueryDatasource) else set()
    return [c for c in source.output_concepts if c.address not in hidden]


def _keep_no_right_row(join: Join) -> None:
    """The right side keeps no row of its own: RIGHT becomes INNER, FULL LEFT."""
    if join.join_type == JoinType.RIGHT_OUTER:
        join.join_type = JoinType.INNER
    elif join.join_type == JoinType.FULL:
        join.join_type = JoinType.LEFT_OUTER


def _cap_lookup_joins(
    joins: list[SourceJoin | UnnestJoin], lookups: Collection[str]
) -> None:
    """A lookup keyed off another lookup keeps no row of its own: RIGHT
    becomes INNER, FULL LEFT. The first one's padding is no domain to
    preserve, and a WHERE over the second's value that holds on NULL passes
    the rows it alone holds (`SelectGrain.lookup_preserved_passes_padding`).
    One keyed off the sides' rows may still be what supplies a key's domain."""
    for join in joins:
        if not isinstance(join, Join) or join.right.identifier not in lookups:
            continue
        if not any(pair.node.identifier in lookups for pair in join.pairs):
            continue
        _keep_no_right_row(join)


def _cap_gate_joins(
    joins: list[SourceJoin | UnnestJoin],
    gates: Collection[str],
    coalescing: Collection[str] = frozenset(),
) -> None:
    """A WHERE aggregate's own group read beside the statement's rows keeps no
    row of its own: its groups are every row's, never the rows the WHERE kept,
    and a restated gate that holds on NULL passes its padding
    (`Filters.gate_group_keeps_no_row`). One paired across a `union join`
    is keyed by its side's member: its groups are that side's rows of the
    join (`Rowsets.side_gate_keeps_its_side`)."""
    for join in joins:
        if not isinstance(join, Join) or join.right.identifier not in gates:
            continue
        if any(
            {p.left.address, p.right.address} & set(coalescing)
            for p in join.pairs or []
        ):
            continue
        _keep_no_right_row(join)


def _resolve_node(node: StrategyNode) -> BuildDatasource | QueryDatasource:
    return node.resolve()


def joined_scope(scope: SpanScope, sides: list[StrategyNode]) -> SpanScope:
    """The scope a merge of `sides` types its joins under. A holder span its
    group reads through a parent (`SpanScope.reads`) is extended only where a
    side reads the holder's node (`region_reads`), which source search plans
    in place of a re-scan of the holder's table
    (`source_holders._read_holders`). Anywhere else the merge holds it."""
    if not scope.reads:
        return scope
    joined = scope.reads - frozenset().union(*(region_reads(side) for side in sides))
    return dc_replace(scope, held=scope.held | joined) if joined else scope


@dataclass
class _SourceKeys:
    """Merged source identifiers by the role their parents play."""

    lookups: set[str] = field(default_factory=set)
    rows: set[str] = field(default_factory=set)
    gates: set[str] = field(default_factory=set)


@dataclass(frozen=True)
class _MergeSides:
    """The merge's deduplicated sources: the existence-only ones, and what
    the plan says the joined ones pair on and in which order."""

    final_joins: list[NodeJoin] | None
    keys: _SourceKeys
    final_datasets: list[QueryDatasource]
    existence_final: list[QueryDatasource]
    planned_pairs: dict[frozenset[str], frozenset[str]] | None
    side_ranks: dict[str, int]


@dataclass(frozen=True)
class _JoinedRows:
    """The settled joins and the grain, before outputs are mapped to sources."""

    joins: list[SourceJoin | UnnestJoin]
    zero_filled: frozenset[str]
    null_status: dict[str, int]
    full_join_concepts: list[BuildConcept]
    joined: BuildGrain
    grain: BuildGrain
    grain_basis: Iterable[BuildConcept | str] | None
    force_group: bool | None
    grain_forced: bool


@dataclass(frozen=True)
class _SourceMaps:
    source_map: dict[str, set[BuildDatasource | QueryDatasource | UnnestJoin]]
    existence_map: dict[str, set[BuildDatasource | QueryDatasource]]
    nullable_concepts: list[str]


@dataclass(frozen=True)
class _OwnProofs:
    """What this merge's WHERE and its consumers' filters prove, past the
    columns a COUNT zero-fills."""

    proofs: set[str]
    side_proofs: set[str]
    or_groups: list[list[set[str]]]
    key_proofs: set[str]
    key_sources: dict[str, str]
    domain_keys: set[str]


def _own_proofs(
    conditions: BoolExpr | None,
    consumer: "ConsumerProofs | None",
    key_reads: dict[str, str] | None,
    zero: frozenset[str],
) -> _OwnProofs:
    proofs: set[str] = set()
    side_proofs: set[str] = set()
    or_groups: list[list[set[str]]] = []
    key_proofs: set[str] = set()
    key_sources: dict[str, str] = {}
    domain_keys: set[str] = set()
    if conditions:
        proofs = non_null_proofs(conditions)
        side_proofs = gather_non_null_proofs(conditions)
        or_groups = gather_or_groups(conditions)
    if consumer is not None:
        proofs |= consumer.proofs
        side_proofs |= consumer.side_proofs
        or_groups += [[set(d) for d in group] for group in consumer.or_groups]
        key_proofs = set(consumer.keys) - zero
        domain_keys = {k for k, own in consumer.keys.items() if own} - zero
        key_sources = {a: s for a, s in (key_reads or {}).items() if a in key_proofs}
    if zero:
        proofs -= zero
        side_proofs -= zero
        or_groups = [[d - zero for d in group] for group in or_groups]
    return _OwnProofs(
        proofs, side_proofs, or_groups, key_proofs, key_sources, domain_keys
    )


@dataclass(frozen=True)
class _BranchProofs:
    """What the filters applied inside the branches prove of the outputs, and
    the outputs one branch holds complete and another partial."""

    proofs: set[str]
    mixed: set[str]


def _branch_proofs(
    final_datasets: list[QueryDatasource], output_addresses: set[str]
) -> _BranchProofs:
    # A query-level filter pushed into the single branch that exposes its
    # columns still constrains the FINAL output: any output concept it
    # proves non-null must not be re-nulled by an outer join. That holds
    # only when no other branch supplies the column completely; with one
    # branch COMPLETE and another PARTIAL on it, the merge legitimately
    # spans rows outside the filter and the outer join must keep them.
    branch_proofs: set[str] = set()
    complete_addresses: set[str] = set()
    partial_addresses: set[str] = set()
    for source in final_datasets:
        for condition in collect_applied_conditions(source):
            branch_proofs |= non_null_proofs(condition)
        source_partial = {c.address for c in source.partial_concepts}
        source_outputs = {c.address for c in source.output_concepts}
        complete_addresses |= source_outputs - source_partial
        partial_addresses |= source_outputs & source_partial
    mixed = complete_addresses & partial_addresses
    return _BranchProofs((branch_proofs & output_addresses) - mixed, mixed)


def _request_filtered(
    conditions: BoolExpr | None,
    preexisting_conditions: BoolExpr,
    final_datasets: list[QueryDatasource],
) -> tuple[set[str], dict[str, list[list[set[str]]]]]:
    """The branches carrying an atom of the merge's PRE-APPLIED request WHERE
    (preexisting_conditions the merge itself does not re-render), and per
    branch the padding proofs of those atoms. Such a branch is the
    population: every final row must have a match there. Branch-local
    filters (a rowset's internal WHERE) are not request atoms and keep their
    deliberate preservation."""
    rendered = list(decompose_condition(conditions)) if conditions else []
    # a rendered atom that holds on an absent group passes a side's
    # padding: the side that applied it is the population too
    # (`Filters.padding_passes_a_restated_gate`)
    request_atoms = [
        atom
        for atom in decompose_condition(preexisting_conditions)
        if not any(atom == r for r in rendered)
    ] + [atom for atom in rendered if holds_on_absent_group(atom)]
    filtered_ids: set[str] = set()
    padding_proofs: dict[str, list[list[set[str]]]] = {}
    for source in final_datasets:
        applied = row_applied_atoms(source)
        own = [a for a in request_atoms if any(a == b for b in applied)]
        if own:
            filtered_ids.add(source.identifier)
            columns = {c.address for c in source.output_concepts}
            padding_proofs[source.identifier] = [
                side_padding_proofs(atom, columns) for atom in own
            ]
    return filtered_ids, padding_proofs


def _drop_self_joins(node_joins: list[NodeJoin]) -> list[NodeJoin]:
    return [
        join
        for join in node_joins
        if not (
            join.left is not None
            and join.left.resolve().name == join.right.resolve().name
        )
    ]


class MergeNode(StrategyNode):
    source_type = SourceType.MERGE
    # Emit the joined relation row by row rather than collapsing to the
    # declared grain (a bare axis-member projection keeps its fan-out).
    whole_grain: bool
    node_joins: list[NodeJoin] | None
    # A deliberately-assembled multi-side merge (coalescing axis, presence
    # probe): every parent is a distinct SIDE of a declared relation, so
    # the single-parent/duplicate collapse shortcuts must not fire; same
    # addresses across sides are different domains, not redundancy.
    preserve_parents: bool
    # An assembly stitch between sibling contributors: extension-family
    # ownership (per_group span routing) applies, so join inference gets a
    # host basis and preserves only the span owner. Mid-plan merges keep
    # plain domain-preserving semantics.
    host_stitch: bool
    # The planner's join plan: which two parents pair on which keys. Join
    # inference pairs on these alone.
    planned_pairs: PlannedPairs | None
    # parents (by id) that only supply values to rows the others hold (a
    # WHERE's argument): a join never preserves a row of theirs
    lookups: frozenset[int]
    # parents (by id) holding only a WHERE aggregate's own groups
    gates: frozenset[int]
    # what every consumer's filter rejects (`consumer_proofs`): narrows
    # the joins like this node's own WHERE, never rendered here. The rows
    # it drops are rows every consumer drops, so an address the merge
    # bound completely before stays complete for them
    consumer_proofs: "ConsumerProofs | None"
    unfiltered_partials: set[str] | None
    # the columns it rendered off one source alone when it took them
    # (`single_source_reads`): a consumer's join on one rejects that
    # source's padded rows
    key_reads: dict[str, str] | None
    # the join types it planned before a parent narrowed, by the right
    # parent's position (`consumer_proofs._pin_join_types`)
    planned_join_types: JoinSequence | None

    def __init__(
        self,
        input_concepts: list[BuildConcept],
        output_concepts: list[BuildConcept],
        environment,
        whole_grain: bool = False,
        parents: list["StrategyNode"] | None = None,
        node_joins: list[NodeJoin] | None = None,
        force_join_type: JoinType | None = None,
        partial_concepts: list[BuildConcept] | None = None,
        rollup_concepts: list[BuildConcept] | None = None,
        nullable_concepts: list[BuildConcept] | None = None,
        force_group: bool | None = None,
        depth: int = 0,
        grain: BuildGrain | None = None,
        conditions: BoolExpr | None = None,
        preexisting_conditions: BoolExpr | None = None,
        hidden_concepts: set[str] | None = None,
        existence_concepts: list[BuildConcept] | None = None,
        ordering: BuildOrderBy | None = None,
        preserve_parents: bool = False,
        host_stitch: bool = False,
        span_scope: SpanScope | None = None,
        planned_pairs: PlannedPairs | None = None,
        lookups: frozenset[int] = frozenset(),
        gates: frozenset[int] = frozenset(),
    ):
        super().__init__(
            input_concepts=input_concepts,
            output_concepts=output_concepts,
            environment=environment,
            parents=parents,
            depth=depth,
            partial_concepts=partial_concepts,
            rollup_concepts=rollup_concepts,
            nullable_concepts=nullable_concepts,
            force_group=force_group,
            grain=grain,
            conditions=conditions,
            preexisting_conditions=preexisting_conditions,
            hidden_concepts=hidden_concepts,
            existence_concepts=existence_concepts,
            ordering=ordering,
        )
        self.whole_grain = whole_grain
        self.force_join_type = force_join_type
        self.node_joins = None if node_joins is None else _drop_self_joins(node_joins)
        self.preserve_parents = preserve_parents
        self.host_stitch = host_stitch
        self.span_scope = environment.span_scope if span_scope is None else span_scope
        self.planned_pairs = planned_pairs
        self.lookups = lookups
        self.gates = gates
        self.consumer_proofs = None
        self.unfiltered_partials = None
        self.key_reads = None
        self.planned_join_types = None

    def translate_node_joins(self, node_joins: list[NodeJoin]) -> list[SourceJoin]:
        joins: list[SourceJoin] = []
        for join in node_joins:
            bound = join.bind(_resolve_node)
            # generator-authored joins carry no null-safety analysis; compute it
            # here as inferred joins do, else a nullable join key drops its NULL
            # matches through the plain equality
            left, right = bound.left, bound.right
            if (
                Modifier.NULLABLE not in bound.modifiers
                and bound.concepts
                and left is not None
                and all(
                    side_nullable(concept, left) and side_nullable(concept, right)
                    for concept in bound.concepts
                )
            ):
                bound.modifiers = [*bound.modifiers, Modifier.NULLABLE]
            joins.append(bound)
        return joins

    def create_full_joins(self, dataset_list: list[QueryDatasource]):
        joins = []
        seen = set()
        for left_value in dataset_list:
            for right_value in dataset_list:
                if left_value.identifier == right_value.identifier:
                    continue
                if left_value.identifier in seen and right_value.identifier in seen:
                    continue
                joins.append(
                    Join(
                        left=left_value,
                        right=right_value,
                        join_type=JoinType.FULL,
                        concepts=[],
                    )
                )
                seen.add(left_value.identifier)
                seen.add(right_value.identifier)
        return joins

    def _host_grain(self, grain: BuildGrain) -> set[str] | None:
        """The host side carries extension rows: when this node emits
        `~`-licensed keys, the side covering ALL of them owns every extension
        family; a feeder exposing only the stitch key is not a host even when
        it covers the merge grain. With no licensed keys in play, grain
        coverage decides. This plan's spans only: a rowset below is a row
        source, its extension rows are not this plan's to host. Beside the
        region contract, hosting keeps a domain merge from FULL-joining its
        readers on coalesced keys."""
        if not self.host_stitch:
            return None
        in_play = self.span_scope.keyspace.in_play_spans
        licensed_outputs = {
            c.address for c in self.output_concepts if c.address in in_play
        }
        return licensed_outputs or set(grain.components)

    def _demanded_domains(
        self, grain: BuildGrain, environment: BuildEnvironment
    ) -> set[str]:
        """Domains this node emits: visible outputs and the grain, each
        expanded to its declared keys (a visible dim attribute demands its
        key's domain even when a later wrapper does the grouping). A `~` key
        outside this set licenses no extension rows here (get_join_type's
        fact-to-dim anchoring)."""
        hidden = self.hidden_concepts or set()
        demanded_domains: set[str] = set()
        for concept in self.output_concepts:
            if concept.address in hidden:
                continue
            demanded_domains.add(concept.address)
            demanded_domains |= row_keys(concept, environment)
        for component in grain.components:
            demanded_domains.add(component)
            component_concept = environment.concepts.get(component)
            if component_concept is not None:
                demanded_domains |= row_keys(component_concept, environment)
        return demanded_domains

    def _inferred_joins(
        self,
        dataset_list: list[QueryDatasource],
        grain: BuildGrain,
        environment: BuildEnvironment,
        planned_pairs: dict[frozenset[str], frozenset[str]] | None,
        side_ranks: dict[str, int],
    ) -> list[SourceJoin]:
        host_grain = self._host_grain(grain)
        demanded_domains = self._demanded_domains(grain, environment)
        if planned_pairs is None:
            raise ValueError(
                f"Merge of {[d.identifier for d in dataset_list]} carries "
                "no join plan, so its keys would be found by column "
                "overlap. This is a planner bug."
            )
        return get_node_joins(
            dataset_list,
            environment=environment,
            host_grain=host_grain,
            demanded_domains=demanded_domains,
            scope=joined_scope(self.span_scope, self.parents),
            planned_pairs=planned_pairs,
            side_ranks=side_ranks,
            seed=_forced_seed(self.force_join_type, side_ranks),
            applied=(decompose_condition(self.conditions) if self.conditions else ()),
            consumer_applied=(
                self.consumer_proofs.restrict(self._row_reads(dataset_list)).atoms
                if self.consumer_proofs
                else ()
            ),
        )

    def generate_joins(
        self,
        final_datasets,
        final_joins: list[NodeJoin] | None,
        pregrain: BuildGrain,
        grain: BuildGrain,
        environment: BuildEnvironment,
        planned_pairs: dict[frozenset[str], frozenset[str]] | None = None,
        side_ranks: dict[str, int] | None = None,
    ) -> list[SourceJoin | UnnestJoin]:
        dataset_list: list[QueryDatasource] = sorted(
            final_datasets,
            key=lambda x: (-len(x.grain.components), x.identifier),
        )

        logger.info(
            f"{self.logging_prefix}{LOGGER_PREFIX} Merge node has {len(dataset_list)} parents, starting merge"
        )
        if final_joins is None:
            if not pregrain.components:
                logger.info(
                    f"{self.logging_prefix}{LOGGER_PREFIX} no grain components, doing full join"
                )
                joins = self.create_full_joins(dataset_list)
            else:
                logger.info(
                    f"{self.logging_prefix}{LOGGER_PREFIX} inferring node joins to target grain {grain!s}"
                )
                joins = self._inferred_joins(
                    dataset_list, grain, environment, planned_pairs, side_ranks or {}
                )
        elif final_joins:
            logger.info(
                f"{self.logging_prefix}{LOGGER_PREFIX} translating provided node joins {len(final_joins)}"
            )
            joins = self.translate_node_joins(final_joins)
        else:
            logger.info(
                f"{self.logging_prefix}{LOGGER_PREFIX} Final joins is not null {final_joins} but is empty, skipping join generation"
            )
            return []
        if self.force_join_type is not None:
            for j in joins:
                if isinstance(j, Join):
                    j.join_type = self.force_join_type
        return joins

    def _zero_filled_counts(self) -> frozenset[str]:
        """COUNTs evaluated off a region's rows and padded here onto them:
        they count an empty group there, 0. A count reading one region is
        still padded onto another's (a customer's orders beside a bucket no
        order has). The dialect coalesces them
        (`QueryDatasource.region_zero_filled`), so a WHERE over one
        (`count(order_id) by customer_id = 0`) accepts the padded row and
        proves nothing about the side that padded it. The
        WHERE's own inputs count: such a count need not be an output. A parent
        partial on a key another parent holds completely (`~order_id`) is
        padded the same way."""
        reads = [region_reads(p) for p in self.parents]
        regions = frozenset().union(*reads)
        complete = [
            {o.address for o in p.output_concepts}
            - {c.address for c in p.partial_concepts}
            for p in self.parents
        ]
        short = [
            p
            for idx, (p, read) in enumerate(zip(self.parents, reads))
            if regions - read
            or any(
                c.address in other
                for c in p.partial_concepts
                for o_idx, other in enumerate(complete)
                if o_idx != idx
            )
        ]
        if not short:
            return frozenset()
        solid_outputs = {o.address for p in short for o in p.output_concepts}
        read = list(self.output_concepts)
        if isinstance(self.conditions, BuildConceptArgs):
            read.extend(self.conditions.row_arguments)
        return frozenset(
            c.address for c in read if c.address in solid_outputs and c.zero_on_empty
        )

    def _gate_sources(self, final_datasets: list[QueryDatasource]) -> set[str]:
        """Parents that supply only what the WHERE reads, none of the outputs."""
        if not self.conditions:
            return set()
        hidden = self.hidden_concepts or set()
        visible = {c.address for c in self.output_concepts if c.address not in hidden}
        return {
            ds.identifier
            for ds in final_datasets
            if not visible & {c.address for c in ds.output_concepts}
        }

    def _row_reads(self, final_datasets: list[QueryDatasource]) -> set[str]:
        """What this merge reads as a row value off its parents: not a partial
        aggregate a regroup here rolls up."""
        rolled = {c.address for c in self.rollup_concepts}
        for source in final_datasets:
            rolled |= {
                c.address for c in pending_rollups(source.rollup_concepts, source.grain)
            }
        return {
            c.address for source in final_datasets for c in source.output_concepts
        } - rolled

    def _join_proofs(
        self,
        final_datasets: list[QueryDatasource],
        zero: frozenset[str],
    ) -> JoinProofs:
        consumer = (
            self.consumer_proofs.restrict(self._row_reads(final_datasets))
            if self.consumer_proofs
            else None
        )
        own = _own_proofs(self.conditions, consumer, self.key_reads, zero)
        # A MULTISELECT align supplies explicit ``node_joins`` whose FULL is
        # intentional (each arm's rows survive even where the other arm, with
        # its own HAVING, has none), so arm-local evidence must not narrow it.
        if self.node_joins is not None:
            return JoinProofs(
                proofs=own.proofs,
                side_proofs=own.side_proofs,
                or_groups=own.or_groups,
                key_proofs=own.key_proofs,
                key_sources=own.key_sources,
            )
        branch = _branch_proofs(
            final_datasets, {c.address for c in self.output_concepts}
        )
        # The same for this merge's own WHERE over a `~` key whose extension
        # rows the plan returns: the extension row carries the
        # dimension's key, so `customer_id in (2, 3)` keeps the customer with
        # no order and says nothing about the fact side. Proven non-null is
        # the coalesced key, not a side's column.
        coalesced = branch.mixed & self.span_scope.keyspace.output_demanded_spans
        filtered_ids, padding_proofs = (
            _request_filtered(
                self.conditions, self.preexisting_conditions, final_datasets
            )
            if self.preexisting_conditions is not None
            else (set(), {})
        )
        # Authored coalescing (union/full) relations declare row intent: only
        # the provably-row-identical narrowing pass may tighten them, the same
        # registry veto `get_join_type` honors. A `merge` declares identity,
        # not row intent: its FULL is licensed by domains that are equal
        # UNFILTERED, and a WHERE only one side can apply breaks that.
        graph = self.environment.domain_graph
        return JoinProofs(
            proofs=own.proofs - coalesced,
            branch_proofs=branch.proofs,
            side_proofs=own.side_proofs - coalesced,
            or_groups=own.or_groups,
            key_proofs=own.key_proofs,
            key_sources=own.key_sources,
            filtered_ids=filtered_ids,
            padding_proofs=padding_proofs,
            coalescing_keys=(
                graph.full_relation_keys() | graph.coalescing_relation_members()
            ),
            relation_keys=set(self.environment.all_scoped_join_group_members()),
            domain_keys=own.domain_keys,
        )

    def _group_decision(
        self,
        pregrain: BuildGrain,
        grain: BuildGrain,
        join_candidates: list[QueryDatasource],
        joins: list[SourceJoin | UnnestJoin],
        final_datasets: list[QueryDatasource],
    ) -> tuple[bool | None, bool]:
        """Whether the joined rows regroup to `grain` (None: the parents'
        grain decides), and whether that was forced by no parent carrying
        the full grain."""
        condition_key_requires_group = has_condition_key_outside_grain(
            self.conditions, grain, self.environment
        )
        grain_forced = False

        if self.force_group is True:
            force_group = True
        elif self.whole_grain:
            force_group = False
        elif condition_key_requires_group:
            force_group = True
        elif self.force_group is False:
            force_group = not grain_satisfied_by_pregrain(
                pregrain, grain, self.environment
            )
        elif not grain_satisfied_by_pregrain(pregrain, grain, self.environment):
            logger.info(
                f"{self.logging_prefix}{LOGGER_PREFIX} no parents include full grain {grain} and pregrain {pregrain} does not match, assume must group to grain. Have {[str(d.grain) for d in final_datasets]}"
            )
            force_group = True
            grain_forced = True
        else:
            force_group = None
        # A regroup is an identity when the joined rows are already unique at
        # the output grain: nothing to collapse (a row filter on keys outside
        # the grain cannot create duplicates), so render a plain projection.
        if force_group and is_identity_group(
            join_candidates,
            joins,
            BuildGrain.from_concepts(
                self.output_concepts, environment=self.environment
            ),
            self.conditions,
            self.output_concepts,
            self.rollup_concepts,
        ):
            force_group = False
        # Rows passed through from a ROLLUP/CUBE/GROUPING SETS parent are already
        # final-shape: a regroup would re-aggregate the subtotal rows away.
        if force_group and any(d.grouping_sets for d in final_datasets):
            force_group = False
        return force_group, grain_forced

    def _existence_only(
        self,
        source: QueryDatasource,
        merge_outputs: set[str],
        elsewhere: set[str],
    ) -> bool:
        """`source` only feeds this merge's memberships: every row output it
        provides is an existence concept. Incidental extra columns must not
        promote it to a joined row source: it has no join key, only a
        subselect, and would dangle in the FROM.

        A coalescing (union/full) key the feeder exposes only as the KEY of
        its own semijoin probe is likewise incidental: the feeder reaches its
        rows through the EXISTS subselect, not a row join. A feeder exposing
        OTHER coalescing keys is a real bridge row source and stays a join
        candidate. So is the column a filtered set is drawn from (`city` of
        `city ? c`): a feeder grouped on it holds the set, not rows. And a
        column the set's own condition reads, when another source of the
        merge supplies it: the feeder's copy holds only the kept rows."""
        existence = {c.address for c in self.existence_concepts}
        out_addrs = {y.address for y in source.output_concepts}
        provided = out_addrs & existence
        if not provided:
            return False
        sets = [
            c.lineage
            for c in self.existence_concepts
            if c.address in provided and isinstance(c.lineage, BuildFilterItem)
        ]
        existence |= {
            s.content.address for s in sets if isinstance(s.content, BuildConcept)
        }
        existence |= {
            a.address for s in sets for a in s.where.concept_arguments
        } & elsewhere
        coalescing = self.environment.domain_graph.coalescing_relation_members()
        probe_keys = {
            k
            for c in self.existence_concepts
            if c.address in provided
            for k in (c.keys or set())
            if k in coalescing
        }
        return all(
            a in existence or a in probe_keys for a in out_addrs if a in merge_outputs
        )

    def _resolve(self) -> QueryDatasource:
        sides = self._merge_sides()
        if isinstance(sides, QueryDatasource):
            return sides
        rows = self._joined_rows(sides)
        maps = self._source_maps(sides, rows)
        force_group, grain, rollups = self._final_grain(sides, rows, maps)
        return self._merged_datasource(sides, rows, maps, force_group, grain, rollups)

    def _merge_sides(self) -> _MergeSides | QueryDatasource:
        """The deduplicated sources and how they pair, or the parent that
        already answers this merge."""
        parent_sources: list[QueryDatasource] = [p.resolve() for p in self.parents]
        final_joins: list[NodeJoin] | None = self.node_joins
        # a condition's row argument is read by the row stream like an output
        merge_output_addresses = {c.address for c in self.output_concepts} | (
            {c.address for c in self.conditions.row_arguments}
            if self.conditions
            else set()
        )
        merged, held, keys = self._merged_sources(
            parent_sources, merge_output_addresses
        )

        # drop redundant sources, unless every parent is a deliberate side of a
        # coalescing relation
        if not self.preserve_parents:
            final_joins, merged, folded = deduplicate_nodes_and_joins(
                final_joins, merged, self.logging_prefix, self.environment
            )
            held = _credit_folded(held, folded)
        final_datasets: list[QueryDatasource] = sorted(
            merged.values(), key=lambda source: source.identifier
        )
        existence_final = [
            x
            for x in final_datasets
            if self._existence_only(
                x, merge_output_addresses, _supplied_elsewhere(x, final_datasets)
            )
        ]
        joined_sources = {
            k: v for k, v in merged.items() if all(v is not x for x in existence_final)
        }
        planned_pairs = _planned_source_pairs(joined_sources, held, self.planned_pairs)
        side_ranks = {
            merged[k].identifier: rank
            for k, rank in _planned_source_ranks(
                joined_sources, held, self.planned_pairs
            ).items()
        }
        # ``force_group is True`` means this merge exists to regroup its finer
        # parent to the output grain; returning a parent that merely covers the
        # output columns would drop that group. ``preserve_parents`` marks a
        # multi-side assembly where a covering parent is one side's domain,
        # never good enough for the unified axis. Both skip the short-circuits.
        can_drop_merge = self.force_group is not True and not self.preserve_parents
        dropped = (
            self._dropped_merge(merged, final_datasets) if can_drop_merge else None
        )
        if dropped is not None:
            return dropped
        return _MergeSides(
            final_joins,
            keys,
            final_datasets,
            existence_final,
            planned_pairs,
            side_ranks,
        )

    def _joined_rows(self, sides: _MergeSides) -> _JoinedRows:
        """The joins, the grain they leave and whether that regroups."""
        final_datasets = sides.final_datasets
        raw_pregrain_components = self._pregrain_components(final_datasets)
        raw_pregrain = BuildGrain.from_concepts(
            raw_pregrain_components, environment=self.environment
        )

        grain = self.grain if self.grain else raw_pregrain
        # what the claim was reduced from, re-reduced below once padding is known
        grain_basis: Iterable[BuildConcept | str] | None = (
            None if self.grain else raw_pregrain_components
        )
        logger.info(
            f"{self.logging_prefix}{LOGGER_PREFIX} has pre grain {raw_pregrain} and final merge node grain {grain}"
        )
        join_candidates = [x for x in final_datasets if x not in sides.existence_final]
        zero_filled = self._zero_filled_counts()
        joins = self._settled_joins(
            sides, join_candidates, zero_filled, raw_pregrain, grain
        )
        # Per-datasource NULL-ability from the final join types: orders
        # ``final_datasets`` so the preserved side wins ``resolve_concept_map``'s
        # first pass, which reduces redundant ``coalesce``. Taken after every
        # narrowing, so a FULL narrowed to RIGHT reads no key off its left.
        null_status = compute_outer_null_status(joins)
        # FULL JOINs only: both sides may be NULL, so source_map needs every
        # input supplying the address. For LEFT/RIGHT the preserved-side
        # ordering above suffices.
        full_join_concepts = _full_join_concepts(joins, final_datasets)
        joined = calculate_joined_pregrain(
            join_candidates, joins, grain, self.environment
        )
        pregrain = BuildGrain.from_concepts(
            joined.components, environment=self.environment
        )
        pregrain += condition_key_grain(self.conditions, self.environment)
        anti_grain = anti_join_preserved_grain(final_datasets, joins, self.conditions)
        if anti_grain is not None:
            grain = anti_grain
            pregrain = anti_grain
            grain_basis = None
        logger.debug(
            f"{self.logging_prefix}{LOGGER_PREFIX} effective joined pregrain is {pregrain}"
        )
        force_group, grain_forced = self._group_decision(
            pregrain, grain, join_candidates, joins, final_datasets
        )
        return _JoinedRows(
            joins,
            zero_filled,
            null_status,
            full_join_concepts,
            joined,
            grain,
            grain_basis,
            force_group,
            grain_forced,
        )

    def _settled_joins(
        self,
        sides: _MergeSides,
        join_candidates: list[QueryDatasource],
        zero_filled: frozenset[str],
        raw_pregrain: BuildGrain,
        grain: BuildGrain,
    ) -> list[SourceJoin | UnnestJoin]:
        join_proofs = self._join_proofs(sides.final_datasets, zero_filled)
        joins: list[SourceJoin | UnnestJoin] = (
            self.generate_joins(
                join_candidates,
                sides.final_joins,
                raw_pregrain,
                grain,
                self.environment,
                sides.planned_pairs,
                sides.side_ranks,
            )
            if len(join_candidates) > 1
            else []
        )
        logger.info(
            f"{self.logging_prefix}{LOGGER_PREFIX} Final join count for CTE parent count {len(join_candidates)} is {len(joins)}"
        )
        self._settle_join_types(joins, sides.keys, join_proofs, sides.final_datasets)
        return joins

    def _source_maps(self, sides: _MergeSides, rows: _JoinedRows) -> _SourceMaps:
        """Where each output reads from, and which outputs the joins pad."""
        final_datasets, joins = sides.final_datasets, rows.joins
        # Preserved sides first: first-wins inside ``resolve_concept_map`` then
        # picks the non-NULL source for a shared concept. Existence-only sources
        # sort LAST: their columns are reachable only through a subselect, so a
        # row source_map entry pointing at one renders an unresolvable FROM
        # alias whenever a joined parent also supplies the concept; last keeps
        # them as the fallback provider only.
        ordered_datasets = sorted(
            final_datasets,
            key=lambda ds: (
                ds in sides.existence_final,
                rows.null_status.get(ds.identifier, 0),
                ds.identifier,
            ),
        )
        source_map = resolve_concept_map(
            ordered_datasets,
            targets=self.output_concepts,
            inherited_inputs=self.input_concepts + self.existence_concepts,
            full_joins=rows.full_join_concepts,
        )
        existence_map = resolve_existence_map(final_datasets, self.existence_concepts)
        self._coalesce_key_classes(source_map, joins)
        nullable_concepts = find_nullable_concepts(
            source_map=source_map, joins=joins, datasources=final_datasets
        )
        # this merge's own WHERE filters its output rows, rendered through the
        # same source map as the outputs, as `StrategyNode._resolve` refines
        if self.conditions:
            proven = condition_proves_non_null(self.conditions)
            nullable_concepts = [a for a in nullable_concepts if a not in proven]
        return _SourceMaps(source_map, existence_map, nullable_concepts)

    def _final_grain(
        self, sides: _MergeSides, rows: _JoinedRows, maps: _SourceMaps
    ) -> tuple[bool | None, BuildGrain, list[BuildConcept]]:
        """Whether the joined rows regroup, the grain they are claimed at and
        the rollups they carry."""
        force_group, grain, grain_basis = rows.force_group, rows.grain, rows.grain_basis
        # A grain the contributors pinned is the domains' spans alone on a
        # plain row merge (the fact's `id` is nobody's projection grain), and
        # the pregrain folds `user.id` under the `id` a FULL pads; the rows
        # themselves decide whether a group would collapse anything.
        if (
            rows.grain_forced
            and force_group
            and rows_unique_at_outputs(
                rows.joined,
                self.output_concepts,
                [
                    self.environment.concepts[address]
                    for address in maps.nullable_concepts
                ],
                self.environment,
            )
        ):
            logger.info(
                f"{self.logging_prefix}{LOGGER_PREFIX} joined rows {rows.joined} are unique at the outputs, no group required"
            )
            force_group = None
            grain = BuildGrain.from_concepts(
                self.output_concepts, environment=self.environment
            )
            grain_basis = self.output_concepts
        rollup_concepts = self._rollups(sides.final_datasets)
        if force_group:
            grain = BuildGrain.from_concepts(
                self.output_concepts, environment=self.environment
            )
            grain_basis = self.output_concepts
            logger.info(
                f"{self.logging_prefix}{LOGGER_PREFIX} forcing group by to achieve grain {grain}"
            )
        # a key this merge NULL-pads determines nothing: after `lines FULL
        # returns`, `return_id` names a line only where a return is present
        padded = _join_padded_addresses(maps.source_map, rows.joins)
        if grain_basis is not None and grain.components & padded:
            grain = BuildGrain.from_concepts(
                grain_basis, environment=self.environment, padded=padded
            )
        return force_group, grain, rollup_concepts

    def _merged_datasource(
        self,
        sides: _MergeSides,
        rows: _JoinedRows,
        maps: _SourceMaps,
        force_group: bool | None,
        grain: BuildGrain,
        rollup_concepts: list[BuildConcept],
    ) -> QueryDatasource:
        final_datasets, joins = sides.final_datasets, rows.joins
        final_output_concepts = self.output_concepts
        joined_partials = merge_partial_addresses(
            final_datasets,
            joins,
            final_output_concepts,
            self.environment.domain_graph.subset_sources(),
        )
        if self.unfiltered_partials is not None:
            joined_partials &= self.unfiltered_partials
        return QueryDatasource(
            input_concepts=self.input_concepts,
            output_concepts=final_output_concepts,
            datasources=[*final_datasets],
            source_type=self.source_type,
            source_map=maps.source_map,
            existence_source_map=maps.existence_map,
            joins=joins,
            grain=grain,
            # node-level nullables carry inferred nullability for concepts
            # COMPUTED at this node (e.g. a derived join key over a nullable
            # column) that join analysis cannot see
            nullable_concepts=[
                x
                for x in final_output_concepts
                if x.address in maps.nullable_concepts
                or any(x.address == n.address for n in self.nullable_concepts)
            ],
            partial_concepts=unique(
                self.partial_concepts
                + [c for c in final_output_concepts if c.address in joined_partials]
                + self._declined_partials(final_datasets, final_output_concepts, joins),
                "address",
            ),
            rollup_concepts=rollup_concepts,
            force_group=force_group,
            condition=self.conditions,
            hidden_concepts=self.hidden_concepts,
            ordering=self.ordering,
            region_zero_filled=rows.zero_filled,
        )

    def _merged_sources(
        self, parent_sources: list[QueryDatasource], output_addresses: set[str]
    ) -> tuple[
        dict[str, QueryDatasource], dict[str, frozenset[str] | None], _SourceKeys
    ]:
        """Parents by source identifier, the planned groups each holds (None
        for rows no planned group's) and which are lookups, rows or gates."""
        merged: dict[str, QueryDatasource] = {}
        held: dict[str, frozenset[str] | None] = {}
        keys = _SourceKeys()
        for parent, source in zip(self.parents, parent_sources):
            elsewhere = _supplied_elsewhere(source, parent_sources)
            key = source.identifier
            (keys.lookups if id(parent) in self.lookups else keys.rows).add(key)
            if id(parent) in self.gates:
                keys.gates.add(key)
            held[key] = _held_groups(
                held.get(key, frozenset()),
                parent,
                self.planned_pairs,
                self._existence_only(source, output_addresses, elsewhere),
            )
            if key in merged:
                logger.info(
                    f"{self.logging_prefix}{LOGGER_PREFIX} merging parent node with {source.identifier} into existing"
                )
                merged[key] = merged[key] + source
            else:
                merged[key] = source
        return merged, held, keys

    def _dropped_merge(
        self,
        merged: dict[str, QueryDatasource],
        final_datasets: list[QueryDatasource],
    ) -> QueryDatasource | None:
        """A parent that already answers this merge, which then drops."""
        if len(merged.keys()) == 1:
            final: QueryDatasource = next(iter(merged.values()))
            if (
                {c.address for c in final.output_concepts}
                == {c.address for c in self.output_concepts}
                and not self.conditions
                and not self.force_group
            ):
                logger.info(
                    f"{self.logging_prefix}{LOGGER_PREFIX} Merge node has only one parent with the same"
                    " outputs as this merge node, dropping merge node "
                )
                final.ordering = self.ordering
                return final

        for dataset in final_datasets:
            if any(
                other.identifier != dataset.identifier and _has_applied_condition(other)
                for other in final_datasets
            ):
                continue
            withheld = {x.address for x in dataset.partial_concepts}
            output_set = {
                c.address for c in dataset.output_concepts if c.address not in withheld
            }
            if (
                all(c.address in output_set for c in self.all_concepts)
                and not self.conditions
                and not self.force_group
            ):
                logger.info(
                    f"{self.logging_prefix}{LOGGER_PREFIX} Merge node not required as parent node {dataset.source_type}"
                    f" has all required output properties with partial {[c.address for c in dataset.partial_concepts]}"
                    f" and self has no conditions ({self.conditions})"
                )
                dataset.ordering = self.ordering
                return dataset
        return None

    def _pregrain_components(self, final_datasets: list[QueryDatasource]) -> set[str]:
        """Grain components of the non-existence sources; rebuilt via
        from_concepts, which drops where_clauses anyway."""
        raw_pregrain_components: set[str] = set()
        for source in final_datasets:
            if all(
                x.address in self.existence_concepts for x in source.output_concepts
            ):
                logger.debug(
                    f"{self.logging_prefix}{LOGGER_PREFIX} skipping existence-only source {source.identifier}"
                )
                continue
            raw_pregrain_components.update(source.grain.components)
            logger.debug(
                f"{self.logging_prefix}{LOGGER_PREFIX} added grain {source.grain} from {source.identifier}; pregrain components now {raw_pregrain_components}"
            )
        return raw_pregrain_components

    def _settle_join_types(
        self,
        joins: list[SourceJoin | UnnestJoin],
        keys: _SourceKeys,
        join_proofs: JoinProofs,
        final_datasets: list[QueryDatasource],
    ) -> None:
        _cap_lookup_joins(joins, keys.lookups - keys.rows)
        _cap_gate_joins(
            joins,
            keys.gates,
            self.environment.domain_graph.coalescing_relation_members(),
        )
        if self.planned_join_types is not None:
            keep_planned_join_types(
                joins,
                [p.resolve().identifier for p in self.parents],
                self.planned_join_types,
            )
        narrow_join_types(joins, join_proofs, final_datasets)
        prune_outer_join_pairs(joins)
        narrow_directional_join_types(joins, join_proofs, final_datasets)
        restore_unpadded_joins(joins)
        narrow_covered_joins(joins, final_datasets)
        narrow_keyless_joins(joins, self._gate_sources(final_datasets))

    def _coalesce_key_classes(
        self,
        source_map: dict[str, set[BuildDatasource | QueryDatasource | UnnestJoin]],
        joins: list[SourceJoin | UnnestJoin],
    ) -> None:
        # Scoped OUTER joins can bind different physical key addresses for one
        # merged key. A chain of joins (`a.k=b.k`, `c.k=b.k`) makes those
        # addresses one equivalence class; the merged key on any row is the
        # coalesce of every present member, so each member must render from the
        # union of all class sources (a pairwise merge leaves a 3-way class only
        # partly coalesced). Same-address keys are handled by normal
        # shared-column resolution.
        outer_pairs: list[tuple[str, str]] = [
            (pair.left.address, pair.right.address)
            for join in joins
            if isinstance(join, Join) and join.join_type in OUTER_JOIN_TYPES
            for pair in join.pairs or []
            if pair.left.address != pair.right.address
        ]
        # A chained authored group (a=b=c) can reach this node with one pairing
        # already fused a level down, so this node's joins name only (b,c) and
        # (a) never learns c's source. Seed the classes with the authored
        # groups' co-present members.
        if outer_pairs:
            present = set(source_map.keys())
            for (
                member,
                group_mates,
            ) in self.environment.distinct_scoped_join_group_mates().items():
                if member not in present:
                    continue
                outer_pairs.extend(
                    (member, mate) for mate in group_mates if mate in present
                )
        for key_class in _key_equivalence_classes(outer_pairs):
            combined: set[BuildDatasource | QueryDatasource | UnnestJoin] = set()
            for addr in key_class:
                combined |= source_map.get(addr, set())
            if len(combined) <= 1:
                continue
            for addr in key_class:
                source_map[addr] = set(combined)

    def _rollups(self, final_datasets: list[QueryDatasource]) -> list[BuildConcept]:
        outputs = {out.address for out in self.output_concepts}
        return unique(
            self.rollup_concepts
            + [
                c
                for source in final_datasets
                for c in pending_rollups(source.rollup_concepts, source.grain)
                if c.address in outputs
            ],
            "address",
        )

    def _declined_partials(
        self,
        sources: list[QueryDatasource],
        outputs: list[BuildConcept],
        joins: list[SourceJoin | UnnestJoin],
    ) -> list[BuildConcept]:
        """Span keys this merge covers only PARTIALLY.

        Declining to extend a span (docs/extent_ownership.md) means the key
        column holds just the members the facts below bound; the unmatched
        members belong to the elected owner, or to no row of the statement.
        Marking them partial makes the assembly above preserve the owner's
        rows instead of INNER-joining them away. A side the joins preserve that
        binds the span complete (the customers beside a `~` notes table) holds
        every member here."""
        scope = joined_scope(self.span_scope, self.parents)
        declined = scope.declined
        if not declined:
            return []
        preserved = preserved_sources(sources, joins)
        partial = {
            source.identifier: {c.address for c in source.partial_concepts}
            for source in sources
        }
        bound_partially = {
            span
            for span in declined
            if any(span in partial[source.identifier] for source in sources)
            and not any(
                source.identifier in preserved
                and span in {c.address for c in source.output_concepts}
                and span not in partial[source.identifier]
                for source in sources
            )
        }
        # what the span's region domain carries is held here for those same
        # members only (the names of customers WITH an order)
        return [
            concept
            for concept in outputs
            if scope.carries(concept.address, bound_partially)
        ]

    def replace_parents(self, parents: list[StrategyNode]) -> None:
        """Swap in `parents` for the current ones, position by position; the
        authored joins and the join plan name parents, so they follow."""
        original, self.parents = self.parents, parents
        swap = {id(old): new for old, new in zip(original, parents)}
        if self.node_joins:
            self.node_joins = [
                join.bind(lambda n: swap.get(id(n), n)) for join in self.node_joins
            ]
        if self.planned_pairs is not None:
            self.planned_pairs = self.planned_pairs.rebound(
                {key: id(new) for key, new in swap.items()}
            )
        self.lookups = frozenset(
            id(swap[key]) if key in swap else key for key in self.lookups
        )
        self.gates = frozenset(
            id(swap[key]) if key in swap else key for key in self.gates
        )

    def copy(self) -> "MergeNode":
        node = type(self)(
            input_concepts=list(self.input_concepts),
            output_concepts=list(self.output_concepts),
            environment=self.environment,
            whole_grain=self.whole_grain,
            parents=self.parents,
            depth=self.depth,
            partial_concepts=list(self.partial_concepts),
            rollup_concepts=list(self.rollup_concepts),
            force_group=self.force_group,
            grain=self.grain,
            conditions=self.conditions,
            preexisting_conditions=self.preexisting_conditions,
            nullable_concepts=list(self.nullable_concepts),
            hidden_concepts=set(self.hidden_concepts),
            node_joins=list(self.node_joins) if self.node_joins else None,
            force_join_type=self.force_join_type,
            existence_concepts=list(self.existence_concepts),
            ordering=self.ordering,
            preserve_parents=self.preserve_parents,
            host_stitch=self.host_stitch,
            span_scope=self.span_scope,
            planned_pairs=self.planned_pairs,
            lookups=self.lookups,
            gates=self.gates,
        )
        return self.with_marks(node)
