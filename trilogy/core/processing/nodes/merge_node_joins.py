"""A merge's fields and its joins: given, inferred from the planned pairs,
narrowed by its proofs, and settled (`MergeNodeJoins`)."""

from collections.abc import Collection
from dataclasses import dataclass
from dataclasses import replace as dc_replace
from typing import TYPE_CHECKING

from trilogy.constants import logger
from trilogy.core.enums import JoinType, Modifier, SourceType
from trilogy.core.models.build.concept import (
    BuildConcept,
    BuildConceptArgs,
    BuildGrain,
)
from trilogy.core.models.build.condition_atoms import decompose_condition
from trilogy.core.models.build.condition_null_proofs import (
    gather_non_null_proofs,
    gather_or_groups,
    non_null_proofs,
    side_padding_proofs,
)
from trilogy.core.models.build.conditions import BoolExpr
from trilogy.core.models.build.datasource import BuildDatasource
from trilogy.core.models.build.environment import BuildEnvironment, SpanScope
from trilogy.core.models.build.functional_dependency import row_keys
from trilogy.core.models.build.lineage import BuildOrderBy
from trilogy.core.models.execute.datasource import QueryDatasource, SourceJoin
from trilogy.core.models.execute.joins import Join
from trilogy.core.models.execute.sources import UnnestJoin
from trilogy.core.processing.aggregate_rollup import pending_rollups
from trilogy.core.processing.condition_absence import holds_on_absent_group
from trilogy.core.processing.join_proofs import JoinProofs
from trilogy.core.processing.join_resolution import (
    PlannedPairs,
    get_node_joins,
    narrow_keyless_joins,
)
from trilogy.core.processing.join_rows import (
    narrow_covered_joins,
    prune_outer_join_pairs,
    restore_unpadded_joins,
)
from trilogy.core.processing.join_type_narrowing import (
    narrow_directional_join_types,
    narrow_join_types,
)
from trilogy.core.processing.nodes.base_node import NodeJoin, StrategyNode, region_reads
from trilogy.core.processing.nodes.merge_node_records import (
    LOGGER_PREFIX,
    _MergeSides,
    _SourceKeys,
)
from trilogy.core.processing.null_provenance import side_nullable
from trilogy.core.processing.utility import (
    JoinSequence,
    collect_applied_conditions,
    keep_planned_join_types,
    row_applied_atoms,
)

if TYPE_CHECKING:
    from trilogy.core.processing.consumer_proofs import ConsumerProofs


def _forced_seed(forced: JoinType | None, ranks: dict[str, int]) -> str | None:
    """A forced LEFT keeps the rows of the side walked first (a star's hub),
    so the side the plan states first seeds the walk: its place is a fact
    about rows, not a tie-break."""
    if forced != JoinType.LEFT_OUTER or not ranks:
        return None
    first = min(ranks.values())
    firsts = [key for key, rank in ranks.items() if rank == first]
    return firsts[0] if len(firsts) == 1 else None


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
    (`source_holders._read_holders`). Anywhere else the merge holds it, unless
    the group is a holder itself (`SpanScope.own`)."""
    borrowed = scope.reads - scope.own
    if not borrowed:
        return scope
    joined = borrowed - frozenset().union(*(region_reads(side) for side in sides))
    return dc_replace(scope, held=scope.held | joined) if joined else scope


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
    request_atoms = [a for a in request_atoms if not _reads_no_row(a)]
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


def _reads_no_row(atom: BoolExpr) -> bool:
    """A constant atom (`1 = 1`) passes a side's padding as it passes its
    rows: it makes no side the population."""
    return isinstance(atom, BuildConceptArgs) and not atom.concept_arguments


def _drop_self_joins(node_joins: list[NodeJoin]) -> list[NodeJoin]:
    return [
        join
        for join in node_joins
        if not (
            join.left is not None
            and join.left.resolve().name == join.right.resolve().name
        )
    ]


class MergeNodeJoins(StrategyNode):
    """A merge's fields and its joins: given, inferred from the planned pairs,
    narrowed by its proofs, and settled."""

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
            rendered=tuple(
                decompose_condition(self.conditions) if self.conditions else ()
            ),
            padding_proofs=padding_proofs,
            coalescing_keys=(
                graph.full_relation_keys() | graph.coalescing_relation_members()
            ),
            relation_keys=set(self.environment.all_scoped_join_group_members()),
            domain_keys=own.domain_keys,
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
