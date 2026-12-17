from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterable
from dataclasses import dataclass, field, replace
from typing import TYPE_CHECKING, Any

from trilogy.constants import CONFIG, DEFAULT_NAMESPACE, logger
from trilogy.core.constants import CONSTANT_DATASET
from trilogy.core.enums import (
    Derivation,
    FunctionClass,
    FunctionType,
    JoinType,
    Purpose,
)
from trilogy.core.exceptions import UnionOutputResolutionError
from trilogy.core.models.build import (
    BoolExpr,
    BuildAggregateWrapper,
    BuildConcept,
    BuildConceptArgs,
    BuildFilterItem,
    BuildFunction,
    BuildGrain,
    BuildMultiSelectLineage,
    LooseBuildConceptList,
    get_concept_row_arguments,
)
from trilogy.core.models.build_datasource import BuildDatasource
from trilogy.core.models.build_lineage import (
    BuildGroupingSets,
    BuildOrderBy,
    BuildRowsetItem,
)
from trilogy.core.models.datasource import Address, RawColumnExpr
from trilogy.core.models.execute_datasource import QueryDatasource
from trilogy.core.models.execute_filters import (
    _computed_over,
    _reads_same_sets,
    _same_conjunction,
    _spells,
    collapsed_filters,
    zero_filled_counts,
)
from trilogy.core.models.execute_joins import (
    Join,
    NamedSource,
    _fold_rejoined_base,
    _pair_side,
    coalesce_duplicate_joins,
)
from trilogy.core.models.execute_merges import merge_ctes
from trilogy.core.models.execute_pairs import coalesced_key_groups
from trilogy.core.models.execute_sources import (
    ConditionPlacement,
    SourceBinding,
    _datasource_column_for_concept,
)
from trilogy.core.utility import safe_quote
from trilogy.utility import UniqueList, assume_unique, unique

if TYPE_CHECKING:
    from trilogy.core.models.execute_sources import (
        InputProvider,
        SemiJoinFilter,
        UnnestJoin,
    )

INVALID_ALIAS_PREFIX = "INVALID_ALIAS"


def filter_case_elided(cte: CTE | UnionCTE, lineage: BuildFilterItem) -> bool:
    """A filter's per-row CASE WHEN is redundant, and renders as bare content,
    when every AND-atom of its predicate holds on every row this CTE reads
    (`_atom_holds`). One predicate may be held partly by the CTE's own WHERE
    and partly by parents, as when pushdown moves some atoms of the WHERE
    into a parent's HAVING."""
    from trilogy.core.processing.condition_atoms import decompose_condition
    from trilogy.core.processing.condition_implication import condition_implies

    where_cond = lineage.where.conditional
    own = cte.condition
    if own is not None and (own == where_cond or condition_implies(own, where_cond)):
        return True
    return all(
        _atom_holds(cte, atom, lineage) for atom in decompose_condition(where_cond)
    )


def _atom_holds(cte: CTE | UnionCTE, atom: BoolExpr, lineage: BuildFilterItem) -> bool:
    """The CTE's own condition implies the atom, or, under no join that could
    NULL-pad a row (INNER only), every column the atom reads comes from plain
    CTE parents where it holds: a group parent's HAVING holding the filter's
    aggregate condition, or a projection passing that column through from
    one."""
    from trilogy.core.processing.condition_implication import condition_implies

    if not isinstance(cte, CTEFields):
        return False
    if cte.condition is not None and (
        atom == cte.condition or condition_implies(cte.condition, atom)
    ):
        return True
    if any(
        not isinstance(join, Join) or join.join_type != JoinType.INNER
        for join in cte.joins
    ):
        return False
    parents = {parent.name: parent for parent in cte.parent_ctes}
    refs = get_concept_row_arguments(atom)
    return bool(refs) and all(
        (sources := cte.source_map.get(r.address))
        and all(
            isinstance(parent := parents.get(source), CTEFields)
            and _reads_same_sets(cte, parent, lineage)
            and _atom_holds(parent, atom, lineage)
            for source in sources
        )
        for r in refs
    )


@dataclass
class CTEFields(NamedSource):
    """A CTE's fields. Every CTE is one (`CTE`, `DatasourceCTE`); a
    `UnionCTE` is not."""

    name: str
    source: QueryDatasource
    output_columns: UniqueList[BuildConcept]
    source_map: dict[str, list[str]]
    grain: BuildGrain
    group_to_grain: bool = False
    existence_source_map: dict[str, list[str]] = field(default_factory=dict)
    # Generated semi-join restrictions (see SemiJoinFilter). Deliberately not
    # part of ``condition``: these are derived row restrictions, not authored
    # predicates, and must stay invisible to the condition-rewriting rules
    # (pushdown, dedup, nullability refinement) that reason about author intent.
    semi_join_filters: list[SemiJoinFilter] = field(default_factory=list)
    parent_ctes: UniqueList[CTE | UnionCTE] = field(default_factory=UniqueList)
    joins: list[Join | UnnestJoin] = field(default_factory=list)
    condition: BoolExpr | None = None
    partial_concepts: list[BuildConcept] = field(default_factory=list)
    rollup_concepts: list[BuildConcept] = field(default_factory=list)
    nullable_concepts: list[BuildConcept] = field(default_factory=list)
    join_derived_concepts: list[BuildConcept] = field(default_factory=list)
    hidden_concepts: set[str] = field(default_factory=set)
    # See `QueryDatasource.region_zero_filled` and `.zero_filled`.
    region_zero_filled: frozenset[str] = frozenset()
    zero_filled: frozenset[str] = frozenset()
    # See `QueryDatasource.distinct_counts`.
    distinct_counts: frozenset[str] = frozenset()
    # See `QueryDatasource.at_grain_aggregates`.
    at_grain_aggregates: frozenset[str] = frozenset()
    # See `QueryDatasource.partial_sources`.
    partial_sources: dict[str, BuildConcept] = field(default_factory=dict)
    # See `QueryDatasource.grouping_sets`.
    grouping_sets: BuildGroupingSets | None = None
    # The filters this CTE collapses to its grain (`collapsed_filters`),
    # decided on the grain it is born with; None until then.
    collapsed_filters: frozenset[str] | None = None
    order_by: BuildOrderBy | None = None
    limit: int | None = None
    base_name_override: Address | str | None = None
    base_alias_override: str | None = None
    # Datasource leaves folded into this consumer by inline-datasource.
    # Render-only: deliberately *not* in ``parent_ctes`` so optimizer rules
    # see the consumer exactly as if the datasource were scanned directly.
    inlined_parents: list[DatasourceCTE] = field(default_factory=list)
    # For a CTE reading a source whose inputs a joined source supplies: that
    # source, and (once the query runs, where a call cannot be made per row)
    # the distinct input values, one dict of input column -> value each.
    input_provider: InputProvider | None = None
    input_values: list[dict[str, Any]] | None = None

    def __post_init__(self):
        if len(self.join_derived_concepts) > 1:
            raise NotImplementedError(
                "Multiple join derived concepts not yet supported."
            )
        # Own the list: callers pass a node's or a source's, which the
        # optimizers grow in place.
        self.output_columns = assume_unique(list(self.output_columns))
        if self.collapsed_filters is None:
            self.collapsed_filters = collapsed_filters(self)


class CTE(CTEFields):
    @classmethod
    def from_datasource(cls, datasource: BuildDatasource) -> DatasourceCTE:
        qds = QueryDatasource.from_datasource(datasource)
        return DatasourceCTE(
            name=datasource.name,
            source=qds,
            output_columns=qds.output_concepts,
            source_map={
                c.address: [datasource.safe_identifier] for c in qds.output_concepts
            },
            grain=datasource.grain,
            partial_concepts=datasource.partial_concepts,
            nullable_concepts=datasource.nullable_concepts,
            hidden_concepts={c.address for c in datasource.hidden_concepts},
            base_alias_override=datasource.safe_identifier,
            datasource=datasource,
        )

    @property
    def identifier(self):
        return self.name

    @property
    def safe_identifier(self):
        return self.name

    @property
    def output_lcl(self) -> LooseBuildConceptList:
        return LooseBuildConceptList(concepts=self.output_columns)

    @property
    def comment(self) -> str:
        base = f"Target: {self.grain!s}. Group: {self.group_to_grain}"
        base += f" Source: {self.source.source_type}. Grains: {[str(ds.grain) for ds in self.parent_ctes]}"
        if self.parent_ctes:
            base += f" References: {', '.join([x.name for x in self.parent_ctes])}."
        if self.joins and CONFIG.comments.joins:
            base += f"\n-- Joins: {', '.join([str(x) for x in self.joins])}."
        if self.partial_concepts and CONFIG.comments.partial:
            base += (
                f"\n-- Partials: {', '.join([str(x) for x in self.partial_concepts])}."
            )
        if self.rollup_concepts:
            base += (
                f"\n-- Rollups: {', '.join([str(x) for x in self.rollup_concepts])}."
            )
        if CONFIG.comments.source_map:
            base += f"\n-- Source Map: {self.source_map}."
        base += f"\n-- Output: {', '.join([str(x) for x in self.output_columns])}."
        if self.source.input_concepts:
            base += f"\n-- Inputs: {', '.join([str(x) for x in self.source.input_concepts])}."
        if self.hidden_concepts:
            base += f"\n-- Hidden: {', '.join([str(x) for x in self.hidden_concepts])}."
        if self.nullable_concepts and CONFIG.comments.nullable:
            base += (
                f"\n-- Nullable: {', '.join([str(x) for x in self.nullable_concepts])}."
            )
        base += "\n"
        return base

    def inline_parent_datasource(self, parent: CTE, force_group: bool = False) -> bool:
        """Fold a single-datasource parent into this consumer.

        The parent QDS is replaced by its ``BuildDatasource`` in
        ``source.datasources``, ``base_datasource`` and the source maps are
        repointed, and the parent leaves ``parent_ctes``, so downstream
        optimizer rules (predicate placement, ``is_root_datasource``, grouping)
        see the consumer as if the datasource were scanned directly. The folded
        leaf is parked on ``inlined_parents`` and rendered from the raw
        datasource in this consumer's scope.
        """
        if not isinstance(parent, DatasourceCTE):
            return False
        qds_being_inlined = parent.source
        ds_being_inlined = parent.datasource
        existing_aliases = {
            x.safe_identifier
            for x in self.source.datasources
            if x is not qds_being_inlined
        }
        inline_datasource = ds_being_inlined
        if ds_being_inlined.safe_identifier in existing_aliases:
            inline_datasource = replace(
                ds_being_inlined, name=parent.name, namespace=DEFAULT_NAMESPACE
            )
        self.source.datasources = sorted(
            [
                inline_datasource,
                *[
                    x
                    for x in self.source.datasources
                    if x is not qds_being_inlined
                    and x.safe_identifier != inline_datasource.safe_identifier
                ],
            ],
            key=lambda ds: ds.identifier,
        )
        if (
            self.source.base_datasource is not None
            and self.source.base_datasource.safe_identifier
            == qds_being_inlined.safe_identifier
        ):
            self.source.base_datasource = inline_datasource
        if self.base_name == parent.name:
            self.base_name_override = inline_datasource.safe_location
            self.base_alias_override = inline_datasource.safe_identifier
        # An entry the consumer only carried as metadata (never rendered off
        # this parent) names a column the raw table lacks: drop it rather than
        # point it at the table, where a later pass would trust it.
        renders = set(inline_datasource.output_lcl.addresses)
        for c in inline_datasource.output_concepts:
            renders |= c.pseudonyms
        for k, v in list(self.source_map.items()):
            if parent.safe_identifier not in v:
                continue
            kept = [x for x in v if x != parent.safe_identifier]
            if k in renders:
                kept.append(inline_datasource.safe_identifier)
            if kept:
                self.source_map[k] = kept
            else:
                del self.source_map[k]
        for k, v in self.existence_source_map.items():
            self.existence_source_map[k] = [
                inline_datasource.safe_identifier if x == parent.safe_identifier else x
                for x in v
            ]
        for k in inline_datasource.output_lcl.addresses:
            if self.source_map.get(k):
                continue
            self.source_map[k] = [inline_datasource.safe_identifier]
        self.parent_ctes = assume_unique(
            [x for x in self.parent_ctes if x.safe_identifier != parent.safe_identifier]
        )
        if force_group:
            self.regroup(True)
        rendered_parent = parent
        if inline_datasource is not ds_being_inlined:
            rendered_parent = replace(parent, datasource=inline_datasource)
        self.add_inlined_datasource(rendered_parent)
        return True

    def __add__(self, other: CTE | UnionCTE):
        return self.merge(other)

    def merge(self, other: CTE | UnionCTE, merge_parents: bool = True) -> CTE:
        """Fold `other`, a copy of this CTE, into it. A caller that merges
        every CTE of the tree by name itself passes `merge_parents=False`:
        merging the parents here as well repeats that work at every depth."""
        if isinstance(other, UnionCTE):
            # ValueError asserted by tests/test_execute_models.py.
            raise ValueError("cannot merge CTE and union CTE")  # noqa: TRY004
        logger.info('Merging two copies of CTE "%s"', self.name)
        if self.grain != other.grain:
            error = (
                "Attempting to merge two ctes of different grains"
                f" {self.name} {other.name} grains {self.grain} {other.grain}| {self.group_to_grain} {other.group_to_grain}| {self.output_lcl} {other.output_lcl}"
            )
            raise ValueError(error)
        if not _same_conjunction(self.condition, other.condition):
            error = (
                "Attempting to merge two ctes with different conditions"
                f" {self.name} {other.name} conditions {self.condition} {other.condition}"
            )
            raise ValueError(error)
        mutually_hidden = set()
        for concept in self.hidden_concepts:
            if concept in other.hidden_concepts:
                mutually_hidden.add(concept)
        self.partial_concepts = unique(
            self.partial_concepts + other.partial_concepts, "address"
        )
        parents = self.parent_ctes + other.parent_ctes
        self.parent_ctes = (
            merge_ctes(parents) if merge_parents else unique(parents, "name")
        )
        self.inlined_parents = unique(
            self.inlined_parents + other.inlined_parents, "name"
        )

        self.source_map = {**self.source_map, **other.source_map}

        self.output_columns = unique(
            self.output_columns + other.output_columns, "address"
        )
        self.joins = _fold_rejoined_base(
            coalesce_duplicate_joins(unique(self.joins + other.joins, "unique_id")),
            self.base_name,
        )
        self.rollup_concepts = unique(
            self.rollup_concepts + other.rollup_concepts, "address"
        )
        self.join_derived_concepts = unique(
            self.join_derived_concepts + other.join_derived_concepts, "address"
        )

        self.source.source_map = {**self.source.source_map, **other.source.source_map}
        self.source.output_concepts = unique(
            self.source.output_concepts + other.source.output_concepts, "address"
        )
        self.source.rollup_concepts = unique(
            self.source.rollup_concepts + other.source.rollup_concepts, "address"
        )
        self.nullable_concepts = unique(
            self.nullable_concepts + other.nullable_concepts, "address"
        )
        self.region_zero_filled = self.region_zero_filled | other.region_zero_filled
        self.zero_filled = self.zero_filled | other.zero_filled
        self.collapsed_filters = self.collapsed | other.collapsed
        self.distinct_counts = self.distinct_counts | other.distinct_counts
        self.at_grain_aggregates = self.at_grain_aggregates | other.at_grain_aggregates
        self.partial_sources = {**self.partial_sources, **other.partial_sources}
        self.hidden_concepts = mutually_hidden
        self.existence_source_map = {
            **self.existence_source_map,
            **other.existence_source_map,
        }
        self.semi_join_filters = unique(
            self.semi_join_filters + other.semi_join_filters, "identity"
        )
        # copies of one logical CTE carry the same limit; keep it
        if self.limit is None:
            self.limit = other.limit

        return self

    @property
    def relevant_base_ctes(self):
        return self.parent_ctes

    @property
    def is_root_datasource(self) -> bool:
        base = self.source.base_datasource
        return isinstance(base, BuildDatasource) and base.name != CONSTANT_DATASET

    @property
    def source_address(self) -> Address | str:
        if self.base_name_override:
            return self.base_name_override
        base = self.source.base_datasource
        if isinstance(base, BuildDatasource) and base.name != CONSTANT_DATASET:
            if isinstance(base.address, Address):
                return base.address
            return base.safe_location
        elif len(self.source.datasources) == 1 and len(self.parent_ctes) == 1:
            return self.parent_ctes[0].name
        elif self.relevant_base_ctes:
            return self.relevant_base_ctes[0].name
        return self.source.name

    @property
    def base_name(self) -> str:
        addr = self.source_address
        if isinstance(addr, Address):
            return addr.location
        return addr

    @property
    def quote_address(self) -> bool:
        base = self.source.base_datasource
        if isinstance(base, BuildDatasource) and base.name != CONSTANT_DATASET:
            if isinstance(base.address, Address):
                return not base.address.is_query
            return True
        if not self.source.datasources:
            return False
        # No explicit base: the first listed datasource decides quoting.
        first = self.source.datasources[0]
        if isinstance(first, BuildDatasource):
            if isinstance(first.address, Address):
                return not first.address.is_query
            return True
        return True

    @property
    def base_alias(self) -> str:
        if self.base_alias_override:
            return self.base_alias_override
        base = self.source.base_datasource
        if isinstance(base, BuildDatasource) and base.name != CONSTANT_DATASET:
            return base.identifier
        elif self.relevant_base_ctes:
            return self.relevant_base_ctes[0].name
        elif self.parent_ctes:
            return self.parent_ctes[0].name
        return self.name

    def get_concept(self, address: str) -> BuildConcept | None:
        for cte in self.parent_ctes:
            if address in cte.output_columns:
                match = [x for x in cte.output_columns if x.address == address].pop()
                if match:
                    return match

        for array in [self.source.input_concepts, self.source.output_concepts]:
            match_list = [x for x in array if x.address == address]
            if match_list:
                return match_list.pop()
        match_list = [x for x in self.output_columns if x.address == address]
        if match_list:
            return match_list.pop()
        return None

    def outer_join_key_class(self, address: str) -> list[BuildConcept]:
        """Transitive equivalence class of ``address`` under this CTE's
        outer-join keys (LEFT/RIGHT/FULL). More than one member means no
        single side is guaranteed non-null, so the key must render null-safely
        (coalesced across members)."""
        adjacent: dict[str, set[str]] = defaultdict(set)
        for join in self.joins:
            if not isinstance(join, Join) or join.join_type not in (
                JoinType.LEFT_OUTER,
                JoinType.RIGHT_OUTER,
                JoinType.FULL,
            ):
                continue
            for pair in join.pairs or []:
                left = pair.left.address
                right = pair.right.address
                if left == right:
                    continue
                adjacent[left].add(right)
                adjacent[right].add(left)
        if address not in adjacent:
            return []
        pending = [address]
        seen: set[str] = set()
        concepts: list[BuildConcept] = []
        while pending:
            current = pending.pop()
            if current in seen:
                continue
            seen.add(current)
            concept = self.get_concept(current)
            if concept is not None:
                concepts.append(concept)
            pending.extend(adjacent[current] - seen)
        return concepts

    def inner_join_key_sources(self, address: str) -> set[str]:
        """Sources this CTE's INNER joins equate on ``address`` (or a
        pseudonym of it, a merged key spelled at its own side): on every
        surviving row the sides agree, so any one of them renders the key."""
        concept = self.get_concept(address)
        spellings = {address} | (set(concept.pseudonyms) if concept else set())
        out: set[str] = set()
        for join in self.joins:
            if not isinstance(join, Join) or join.join_type is not JoinType.INNER:
                continue
            for group in coalesced_key_groups(
                (
                    pair
                    for pair in join.pairs or []
                    if _spells(pair.left, spellings) and _spells(pair.right, spellings)
                ),
                _pair_side,
            ):
                out.add(join.right.name)
                names = {pair.node.name for pair in group}
                if len(names) == 1:
                    out |= names
        return out

    def column_reads(self, concept: BuildConcept) -> list[tuple[BuildConcept, str]]:
        """The parent columns, as (concept, source), that ``concept`` renders
        from in this CTE; more than one renders coalesced. An outer-join key
        reads every in-scope member of its class, since any side may be the
        padded NULL. A bound column reads its in-scope sources, or one of them
        when an INNER join equates them all on this key. Empty when unbound."""
        scope = self.from_scope_aliases()
        key_class = self.outer_join_key_class(concept.address)
        if len(key_class) > 1:
            reads: dict[tuple[str, str], tuple[BuildConcept, str]] = {}
            for member in key_class:
                for source in self.source_map.get(member.address, []):
                    key = self.source_key_for(source)
                    alias = self.get_alias(member, source)
                    if key not in scope or (
                        isinstance(alias, str)
                        and alias.startswith(INVALID_ALIAS_PREFIX)
                    ):
                        continue
                    # a non-column alias renders the same off any source
                    column = key if isinstance(alias, str) else ""
                    reads.setdefault((column, str(alias)), (member, source))
            if len(reads) > 1:
                return self._preserved_own_read(concept, list(reads.values()))
        sources = list(self.source_map.get(concept.address, []))
        if len(sources) > 1:
            # An existence-only parent (the HAVING semijoin CTE) can leak into
            # source_map; prefer FROM-scope providers whenever any exist.
            sources = [s for s in sources if self.source_key_for(s) in scope] or sources
        if len(sources) > 1 and self.inner_join_key_sources(concept.address) >= set(
            sources
        ):
            sources = sorted(sources, key=self._plan_of)[:1]
        return [(concept, source) for source in sources]

    def _plan_of(self, source: str) -> str:
        """The plan a source name stands for: a parent CTE's name is drawn
        from the session's name map, so choosing by it follows history."""
        for parent in self.parent_ctes:
            if parent.name == source:
                return parent.source.identifier
        return source

    def _preserved_own_read(
        self, concept: BuildConcept, reads: list[tuple[BuildConcept, str]]
    ) -> list[tuple[BuildConcept, str]]:
        """Under a lone LEFT/RIGHT join the preserved side is never padded, and
        a padded side's key equals it whenever present, so the class coalesces
        to its preserved reads alone: the concept's own column there, else the
        one preserved read."""
        if len(self.joins) != 1 or not isinstance(self.joins[0], Join):
            return reads
        join = self.joins[0]
        right = self.alias_of(join.right)
        if join.join_type is JoinType.RIGHT_OUTER:
            preserved = {right}
        elif join.join_type is JoinType.LEFT_OUTER:
            preserved = self.from_scope_aliases() - {right}
        else:
            return reads
        kept = [r for r in reads if self.source_key_for(r[1]) in preserved]
        own = [r for r in kept if r[0].address == concept.address]
        return own[:1] or kept or reads

    def from_scope_aliases(self) -> set[str]:
        """Alias tokens referenceable in this CTE's rendered FROM clause: the
        base plus every join participant. A parent wired in only through an
        EXISTS subquery (the post-aggregation HAVING semijoin) is in
        parent_ctes, and can appear in source_map, but is not in scope."""
        scope = {self.base_alias}
        for join in self.joins:
            if not isinstance(join, Join):
                continue
            scope.update(self.alias_of(c) for c in join.participants())
        return scope

    def get_alias(
        self, concept: BuildConcept, source: str | None = None
    ) -> str | RawColumnExpr | BuildFunction | BuildAggregateWrapper:
        for cte in self.parent_ctes:
            if concept.address in cte.output_columns:
                if source and source != cte.name:
                    continue
                # A normal parent (incl. a materialized DatasourceCTE) is
                # referenced as ``name.safe_address``. Inlined datasources are
                # not in parent_ctes; the fallback below handles them.
                return concept.safe_address

        # A derived-key FULL join coalesces the canonical key across both sides;
        # the null-extendable side outputs it under a pseudonym column, so
        # render that side's own column. Walk the pseudonym closure so a
        # transitively-equivalent key resolves (an OUTER merge key whose only
        # pseudonym is a binding key that is itself a pseudonym of the rendered
        # join-key alias), and prefer a non-hidden member: a hidden column is
        # absent from the source's SELECT, so referencing it is invalid SQL.
        for cte in self.parent_ctes:
            if source and source != cte.name:
                continue
            by_address = {col.address: col for col in cte.output_columns}
            # Pseudonym sets on chained merged keys (`a=b=c`) are pairwise, not
            # closed: a and c may relate only through an ABSENT intermediate b
            # (both list b as a pseudonym), so walk undirected pseudonym edges
            # rather than requiring direct adjacency to a present column.
            edges: dict[str, set[str]] = defaultdict(set)
            for col in cte.output_columns:
                for pseudonym in col.pseudonyms:
                    edges[col.address].add(pseudonym)
                    edges[pseudonym].add(col.address)
            for pseudonym in concept.pseudonyms:
                edges[concept.address].add(pseudonym)
                edges[pseudonym].add(concept.address)
            seen: set[str] = set()
            frontier = [concept.address]
            hidden_match: str | None = None
            while frontier:
                addr = frontier.pop()
                if addr in seen:
                    continue
                seen.add(addr)
                # sorted: several equivalent members can match and the first
                # non-hidden one wins, so traversal order must be stable.
                frontier.extend(sorted(edges.get(addr, set()) - seen))
                match = by_address.get(addr)
                if match is None or addr == concept.address:
                    continue
                if addr not in cte.hidden_concepts:
                    return match.safe_address
                hidden_match = match.safe_address
            if hidden_match is not None:
                return hidden_match

        # An inlined datasource exposes *all* its raw columns to the consumer,
        # not just the leaf's pruned projection (e.g. ``_raw_name`` backing a
        # derived ``name``). Resolve those through the underlying datasource.
        inlined = self.inlined_parent_providing(concept)
        if inlined is not None and (source is None or source == inlined.name):
            return inlined.consumer_column(concept)

        try:
            return self.source.get_alias(concept, source=source)
        except ValueError as e:
            return f"{INVALID_ALIAS_PREFIX}: {e!s}"

    def zero_fills_count(self, c: BuildConcept) -> bool:
        """A COUNT this CTE renders coalesced to 0, as its source decided
        (``QueryDatasource.zero_filled``). A predicate over such a count
        accepts the padded rows, so it proves nothing about the side that
        padded them."""
        return c.address in self.zero_filled

    def zero_filled_counts(self, concepts: Iterable[BuildConcept]) -> set[str]:
        return {c.address for c in concepts if c.address in self.zero_filled}

    def regroup(self, group: bool) -> None:
        """Turn this CTE's GROUP BY on or off after planning. Its source's
        zero-fill decision assumed the old shape: a CTE that now groups
        computes its own counts and pads only those it re-sums; one that no
        longer groups passes every padded count through."""
        kept = (
            self.region_zero_filled
            if group and not self.group_to_grain
            else self.zero_filled
        )
        self.group_to_grain = group
        self.collapsed_filters = collapsed_filters(self)
        self.zero_filled = zero_filled_counts(
            self.output_columns,
            self.nullable_concepts,
            self.rollup_concepts if group else None,
            kept,
        )

    @property
    def collapsed(self) -> frozenset[str]:
        return self.collapsed_filters or frozenset()

    def filter_collapses_to_grain(self, c: BuildConcept) -> bool:
        """A filter virtual this CTE collapses to its grain (`collapsed_filters`)
        renders as ``MAX(CASE ...)`` and stays out of the GROUP BY, unless its
        CASE never fans out here: this CTE's own WHERE reads it, or its
        predicate holds on every row (`filter_case_elided`), so the bare
        content, which the grain determines, stays a group key.

        The grain half is the planner's: decided on the grain the CTE is born
        with, re-decided where the optimizer regroups it (`regroup`), and
        carried where it folds a child in (`carry_child_state`). The WHERE and
        elision half reads the final CTE, since pushdown moves conditions
        after planning (seams 47-49 of
        `docs/query_gen_simplification_audit_2026_10.md`)."""
        if c.address not in self.collapsed or not isinstance(
            c.lineage, BuildFilterItem
        ):
            return False
        if self.source_map.get(c.address, []):
            # this CTE's own WHERE runs before the GROUP BY and reads the row
            return not (
                isinstance(self.condition, BuildConceptArgs)
                and c.address in {a.address for a in self.condition.row_arguments}
            )
        return not filter_case_elided(self, c.lineage)

    @property
    def condition_placement(self) -> ConditionPlacement:
        from trilogy.core.processing.condition_atoms import decompose_condition
        from trilogy.core.processing.condition_utility import (
            contains_window,
            is_scalar_condition,
            references_any_concept,
        )

        if not self.condition:
            return ConditionPlacement()
        materialized = {
            address for address, sources in self.source_map.items() if sources
        }
        # Rollup carriers render as SUM(input) here, so an atom reading one is
        # aggregated even though its input column is materialized.
        aggregated = (
            {concept.address for concept in self.rollup_concepts}
            if self.group_to_grain
            else set()
        )
        # A filtered column collapsed to the grain renders as MAX(CASE ...)
        # (`filter_collapses_to_grain`): an atom on it is a HAVING
        # (`having f is not null`).
        aggregated |= {
            c.address for c in self.output_columns if self.filter_collapses_to_grain(c)
        }
        aggregated |= self.rowset_aggregates()
        # so is an atom reading a value computed here off one
        # (`count(id) by city / count(id)` over a re-summed count)
        aggregated |= {
            c.address
            for c in self.output_columns
            if c.address not in materialized
            and _computed_over(c, aggregated, materialized)
        }
        where: BoolExpr | None = None
        having: BoolExpr | None = None
        qualify: BoolExpr | None = None
        for atom in decompose_condition(self.condition):
            if contains_window(atom, materialized=materialized):
                qualify = qualify + atom if qualify else atom
            elif self.group_to_grain and (
                not is_scalar_condition(atom, materialized=materialized)
                or references_any_concept(atom, aggregated)
            ):
                having = having + atom if having else atom
            else:
                where = where + atom if where else atom
        if having is None and qualify is None:
            return ConditionPlacement(where=self.condition)
        return ConditionPlacement(where=where, having=having, qualify=qualify)

    def render_binding(
        self, concept: BuildConcept, seen: frozenset[str] = frozenset()
    ) -> tuple[str, ...]:
        """What ``concept`` renders as in this CTE: the parent column it reads,
        or the expression it computes. Aliases, ``group(x, ...)``, rowset items
        and aligned multiselect columns render as their content, so they bind
        to it; an unbound column renders through a pseudonym or canonical
        sibling this CTE does bind."""
        seen = seen | {concept.address}
        reads = self.column_reads(concept)
        if reads:
            return (
                "columns",
                *sorted(
                    f"{self.source_key_for(source)}.{self.get_alias(member, source)}"
                    for member, source in reads
                ),
            )
        lineage = concept.lineage
        if isinstance(lineage, BuildRowsetItem):
            return self.render_binding(lineage.content, seen)
        if (
            isinstance(lineage, BuildFunction)
            and lineage.operator in (FunctionType.ALIAS, FunctionType.GROUP)
            and isinstance(lineage.arguments[0], BuildConcept)
        ):
            return self.render_binding(lineage.arguments[0], seen)
        if isinstance(lineage, BuildMultiSelectLineage):
            try:
                return self.render_binding(lineage.find_source(concept, self), seen)
            except UnionOutputResolutionError:
                return ("address", concept.address)
        if lineage is not None:
            return ("expression", str(lineage))
        for other in self.output_columns:
            if other.address in seen or not self.source_map.get(other.address, []):
                continue
            if (
                other.address in concept.pseudonyms
                or concept.address in other.pseudonyms
                or other.canonical_address == concept.canonical_address
            ):
                return self.render_binding(other, seen)
        return ("address", concept.address)

    @property
    def group_concepts(self) -> list[BuildConcept]:
        if not self.group_to_grain:
            return []
        rollup_addresses = {c.address for c in self.rollup_concepts}
        # Two keys that render as one column or expression are one key
        # (distinct aliases over the same column).
        keys: list[BuildConcept] = []
        bindings: set[tuple[str, ...]] = set()
        outputs = self.output_columns
        candidates = outputs + [
            value
            for c in outputs
            if c.derivation == Derivation.BASIC
            and self._has_local_aggregate(c, rollup_addresses)
            for value in self._read_values(c, rollup_addresses)
        ]
        for c in unique(candidates, "address"):
            if self._check_is_not_in_group(c, rollup_addresses) or (
                c.address in self.hidden_concepts
                and c.derivation == Derivation.MULTISELECT
            ):
                continue
            binding = self.render_binding(c)
            if binding in bindings:
                continue
            bindings.add(binding)
            keys.append(c)
        return keys

    def rowset_aggregates(self) -> set[str]:
        """Rowset outputs rendering an aggregate this grouped CTE computes."""
        if not self.group_to_grain:
            return set()
        rollup = {c.address for c in self.rollup_concepts}
        return {
            c.address
            for c in self.output_columns
            if c.derivation == Derivation.ROWSET
            and self._has_local_aggregate(c, rollup)
        }

    def _has_local_aggregate(self, c: BuildConcept, rollup_addresses: set[str]) -> bool:

        # does the rendered column value of `c` contain an aggregate computed
        # in this CTE? A concept sourced from a parent is a plain column here,
        # so any aggregate in its lineage was already materialized upstream,
        # unless it is a partial this CTE re-sums.
        if c.address in rollup_addresses:
            return True
        if len(self.source_map.get(c.address, [])) > 0:
            return False
        if c.derivation == Derivation.AGGREGATE:
            return True
        # a rowset output renders as its underlying content here; mirror
        # check_is_not_in_group and recurse so a rowset aggregate is still
        # recognized as aggregate-bearing (e.g. inside a `agg / dim` ratio).
        if c.derivation == Derivation.ROWSET and isinstance(c.lineage, BuildRowsetItem):
            return self._has_local_aggregate(c.lineage.content, rollup_addresses)
        if (
            c.purpose == Purpose.METRIC
            and isinstance(c.lineage, BuildFunction)
            and c.lineage.operator in FunctionClass.AGGREGATE_FUNCTIONS.value
        ):
            return True
        # A predicate input a parent materializes is a plain column above;
        # one folded into this CTE (`min(height) ? ...` collapsed into the
        # `min`'s GROUP) is computed here like the content.
        # An elided CASE renders the content alone.
        if c.derivation == Derivation.FILTER and isinstance(c.lineage, BuildFilterItem):
            args = (
                c.lineage.content_concept_arguments
                if filter_case_elided(self, c.lineage)
                else c.lineage.rendered_concept_arguments
            )
            return any(self._has_local_aggregate(x, rollup_addresses) for x in args)
        if c.derivation == Derivation.BASIC and c.lineage:
            return any(
                self._has_local_aggregate(x, rollup_addresses)
                for x in c.lineage.rendered_concept_arguments
            )
        return False

    def _check_is_not_in_group(
        self, c: BuildConcept, rollup_addresses: set[str]
    ) -> bool:
        if c.address in rollup_addresses:
            return True
        if self.filter_collapses_to_grain(c):
            return True
        if len(self.source_map.get(c.address, [])) > 0:
            return False
        if c.derivation == Derivation.ROWSET:
            assert isinstance(c.lineage, BuildRowsetItem)
            return self._check_is_not_in_group(c.lineage.content, rollup_addresses)

        # An aligned multiselect column resolves, in this arm CTE, to the
        # underlying per-arm concept and inherits its group-ness: aligning
        # an aggregate must not add it to the GROUP BY; aligning a dimension
        # keeps it a group key. Derive items are computed at the merge
        # grain, never a group key here.
        if c.derivation == Derivation.MULTISELECT:
            assert isinstance(c.lineage, BuildMultiSelectLineage)
            if c.address in c.lineage.calculated_derivations:
                return True
            try:
                return self._check_is_not_in_group(
                    c.lineage.find_source(c, self), rollup_addresses
                )
            except UnionOutputResolutionError:
                return False

        if c.derivation == Derivation.CONSTANT:
            return True
        if c.purpose == Purpose.CONSTANT and c.is_aggregate:
            return True

        if (
            c.derivation in (Derivation.BASIC, Derivation.FILTER, Derivation.GROUP_TO)
            and c.lineage
        ):
            # A GROUP_TO (`group(agg, key)`) renders as its inner aggregate
            # value, so it follows that aggregate and is never a group key.
            if (
                isinstance(c.lineage, BuildFunction)
                and c.lineage.operator == FunctionType.GROUP
            ):
                return self._check_is_not_in_group(
                    c.lineage.concept_arguments[0], rollup_addresses
                )
            if all(
                self._check_is_not_in_group(x, rollup_addresses)
                for x in c.lineage.rendered_concept_arguments
            ):
                return True
            # a basic expression mixing a group key with a locally-computed
            # aggregate (e.g. a ratio `a / sum(x)`) contains an aggregate and
            # cannot appear in GROUP BY
            return bool(self._has_local_aggregate(c, rollup_addresses))
        return c.purpose == Purpose.METRIC

    def _read_values(
        self, c: BuildConcept, rollup_addresses: set[str]
    ) -> list[BuildConcept]:
        # an aggregate value a parent computed, read bare inside an
        # expression this CTE aggregates (`sum(n) / total` beside a joined
        # grand total): constant per group, so a group key of its own
        if self.source_map.get(c.address) and c.address not in rollup_addresses:
            return [c] if c.is_aggregate else []
        if c.derivation != Derivation.BASIC or c.lineage is None:
            return []
        return [
            value
            for x in c.lineage.rendered_concept_arguments
            for value in self._read_values(x, rollup_addresses)
        ]

    @property
    def render_from_clause(self) -> bool:
        if (
            all(c.derivation == Derivation.CONSTANT for c in self.output_columns)
            and not self.parent_ctes
            and not self.group_to_grain
        ):
            return False
        # if we don't need to source any concepts from anywhere
        # render without from
        # most likely to happen from inlining constants
        if not any(v for v in self.source_map.values()) and not self._reads_kept_rows:
            return False
        base = self.source.base_datasource
        return not (isinstance(base, BuildDatasource) and base.name == CONSTANT_DATASET)

    @property
    def _reads_kept_rows(self) -> bool:
        """A sole parent that filters or limits decides how many rows this CTE
        has, even when every column renders inline (a constant rowset under a
        HAVING that keeps nothing). So does one that holds a row at most: it
        may hold none, once pushdown moved its WHERE below it or a gate it
        joins keeps nothing."""
        if len(self.parent_ctes) != 1:
            return False
        parent = self.parent_ctes[0]
        if not isinstance(parent, CTE):
            return False
        if parent.condition is not None or parent.limit is not None:
            return True
        return parent.render_from_clause and parent.at_most_one_row

    @property
    def at_most_one_row(self) -> bool:
        """Whether this CTE holds one row at most: no FROM, a group with no
        key, or a join of such CTEs (one may hold none)."""
        if self.group_to_grain and not self.group_concepts:
            return True
        if (
            self.parent_ctes
            and not self.inlined_parents
            and not any(isinstance(d, BuildDatasource) for d in self.source.datasources)
            and all(isinstance(p, CTE) and p.at_most_one_row for p in self.parent_ctes)
        ):
            return True
        return not self.render_from_clause

    @property
    def inlined_alias_map(self) -> dict[str, str]:
        """Map inlined CTE names to the raw table aliases this consumer emits."""
        used: set[str] = {p.name for p in self.parent_ctes}
        mapping: dict[str, str] = {}
        for p in sorted(self.inlined_parents, key=lambda x: x.name):
            token = p.datasource.safe_identifier
            if token in used:
                token = p.name
            used.add(token)
            mapping[p.name] = token
        return mapping

    def resolve_render_alias(self, source: str) -> str:
        """Translate a source_map token into the SQL alias to emit."""
        return self.inlined_alias_map.get(source, source)

    def source_bindings(self, include_inlined: bool = True) -> list[SourceBinding]:
        bindings = [
            SourceBinding(
                key=parent.name,
                node=parent,
                datasource=(
                    parent.datasource
                    if isinstance(parent, DatasourceCTE)
                    else parent.source
                ),
                emitted=True,
            )
            for parent in self.parent_ctes
        ]
        if include_inlined:
            bindings.extend(
                SourceBinding(
                    key=self.source_key_for(parent),
                    node=parent,
                    datasource=parent.datasource,
                    emitted=False,
                    inlined=True,
                )
                for parent in self.inlined_parents
            )
        return bindings

    def source_key_for(self, source: str | CTE | UnionCTE) -> str:
        if isinstance(source, str):
            return self.resolve_render_alias(source)
        if isinstance(source, DatasourceCTE) and self.renders_inline(source):
            return self.resolve_render_alias(source.name)
        return source.name

    def dependency_nodes(
        self,
        include_inlined: bool = False,
    ) -> list[CTE | UnionCTE]:
        # The node list of source_bindings without building the bindings: the
        # optimizer walks this per CTE per rule pass.
        nodes: list[CTE | UnionCTE] = list(self.parent_ctes)
        if include_inlined:
            nodes.extend(self.inlined_parents)
        return nodes

    def add_dependency(self, parent: CTE | UnionCTE) -> None:
        self.parent_ctes = unique(self.parent_ctes + [parent], "name")

    def add_inlined_datasource(self, parent: DatasourceCTE) -> str:
        existing = {p.name for p in self.inlined_parents}
        if parent.name not in existing:
            self.inlined_parents.append(parent)
        return self.source_key_for(parent)

    def replace_dependency(self, old: CTE, new: CTE | UnionCTE) -> None:
        # `new` may already be a parent
        self.parent_ctes = unique(
            [
                new if x.safe_identifier == old.safe_identifier else x
                for x in self.parent_ctes
            ],
            "name",
        )
        if isinstance(new, DatasourceCTE):
            self.inlined_parents = [
                new if x.safe_identifier == old.safe_identifier else x
                for x in self.inlined_parents
            ]
        else:
            self.inlined_parents = [
                x
                for x in self.inlined_parents
                if x.safe_identifier != old.safe_identifier
            ]
        old_keys = {old.safe_identifier, old.name}
        if isinstance(old, DatasourceCTE):
            old_keys.add(old.datasource.safe_identifier)
        new_key = self.source_key_for(new)
        for k, v in self.source_map.items():
            if isinstance(v, list):
                self.source_map[k] = [new_key if x in old_keys else x for x in v]
        for k, v in self.existence_source_map.items():
            if isinstance(v, list):
                self.existence_source_map[k] = [
                    new_key if x in old_keys else x for x in v
                ]
        self.semi_join_filters = unique(
            [
                replace(semi, feeder=new.name) if semi.feeder in old_keys else semi
                for semi in self.semi_join_filters
            ],
            "identity",
        )
        if self.base_alias_override == old.safe_identifier:
            self.base_alias_override = new.safe_identifier
        if self.base_name_override == old.safe_identifier:
            self.base_name_override = new.safe_identifier
        for join in self.joins:
            if not isinstance(join, Join):
                continue
            join.repoint(
                lambda node: (
                    new if node.safe_identifier == old.safe_identifier else node
                )
            )

    def inlined_parent_for_source(self, source: str) -> DatasourceCTE | None:
        for p in self.inlined_parents:
            if source in {p.name, p.datasource.safe_identifier}:
                return p
        return None

    def inlined_parent_providing(self, concept: BuildConcept) -> DatasourceCTE | None:
        """An inlined datasource exposing ``concept`` as a raw column."""
        for p in self.inlined_parents:
            if _datasource_column_for_concept(p.datasource, concept) is not None:
                return p
        return None

    def renders_inline(self, node: CTE | UnionCTE) -> bool:
        """Whether this consumer renders ``node`` as a folded raw datasource."""
        return self.inlined_parent_for_source(node.name) is not None

    def column_for(
        self, node: CTE | UnionCTE, concept: BuildConcept
    ) -> str | RawColumnExpr | BuildFunction | BuildAggregateWrapper:
        """Column this consumer should read from ``node``."""
        if isinstance(node, DatasourceCTE) and self.renders_inline(node):
            return node.consumer_column(concept)
        return concept.safe_address

    def parent_instance(self, node: CTE | UnionCTE) -> CTE | UnionCTE:
        """This CTE's own parent instance for ``node``.

        Joins keep their own node references, which are *not* the same
        objects inline moved into ``inlined_parents``. Resolve back to this
        CTE's own instance so inlined state is read from a single source of
        truth."""
        for binding in self.source_bindings(include_inlined=True):
            if binding.node is not None and binding.node.name == node.name:
                return binding.node
        return node

    def alias_of(self, node: CTE | UnionCTE) -> str:
        """Alias token this CTE references ``node``'s columns by."""
        if isinstance(node, DatasourceCTE) and self.renders_inline(node):
            return self.source_key_for(node)
        return self.source_key_for(node.name)

    def reference_of(self, node: CTE | UnionCTE, quote_character: str) -> str:
        """FROM/JOIN source text for ``node`` as seen from this CTE.

        A normal CTE is referenced by name; an inlined ``DatasourceCTE``
        renders its raw table directly under the resolved alias."""
        node = self.parent_instance(node)
        q = quote_character
        alias = f"{q}{self.alias_of(node)}{q}"
        if isinstance(node, DatasourceCTE) and self.renders_inline(node):
            return f"{safe_quote(node.datasource.safe_location, q)} as {alias}"
        return alias


@dataclass
class DatasourceCTE(CTE):
    """A CTE whose source is a single raw ``BuildDatasource``.

    As a normal parent / WITH entry it behaves like a plain ``CTE``. When the
    inline-datasource optimization folds it into a consumer, the consumer parks
    this leaf on ``inlined_parents`` and renders its raw table directly.
    """

    datasource: BuildDatasource = field(kw_only=True)

    def consumer_column(
        self, concept: BuildConcept
    ) -> str | RawColumnExpr | BuildFunction | BuildAggregateWrapper:
        alias = _datasource_column_for_concept(self.datasource, concept)
        if alias is not None:
            return alias
        # Not a raw column. A cross-namespace `merge` collapses both sides into
        # one concept whose lineage points at the *other* namespace's column
        # (e.g. `passenger.last_name <- split(passenger.name)`), which this
        # datasource can't compute. The side-appropriate derivation survives as a
        # pseudonym output of this datasource (`rich_info.last_name <-
        # split(rich_info.full_name)`); return its lineage so the caller renders
        # the local derivation instead of failing on the absent raw column.
        for output in self.output_columns:
            if (
                output.address in concept.pseudonyms
                and isinstance(output.lineage, (BuildFunction, BuildAggregateWrapper))
                and _datasource_column_for_concept(self.datasource, output) is None
            ):
                return output.lineage
        assert alias is not None, (
            f"Inlined datasource {self.datasource.name} cannot render "
            f"{concept.address}: it is not one of its columns "
            f"({[c.alias for c in self.datasource.columns]})"
        )
        return alias


@dataclass
class UnionCTE(NamedSource):
    name: str
    source: QueryDatasource
    parent_ctes: UniqueList[CTE | UnionCTE]
    internal_ctes: list[CTE | UnionCTE]
    output_columns: UniqueList[BuildConcept]
    grain: BuildGrain
    operator: str = "UNION ALL"
    order_by: BuildOrderBy | None = None
    limit: int | None = None
    hidden_concepts: set[str] = field(default_factory=set)
    partial_concepts: list[BuildConcept] = field(default_factory=list)
    rollup_concepts: list[BuildConcept] = field(default_factory=list)
    existence_source_map: dict[str, list[str]] = field(default_factory=dict)

    @property
    def output_lcl(self) -> LooseBuildConceptList:
        return LooseBuildConceptList(concepts=self.output_columns)

    def get_alias(self, concept: BuildConcept, source: str | None = None) -> str:
        for cte in self.parent_ctes:
            if concept.address in cte.output_columns:
                if source and source != cte.name:
                    continue
                return concept.safe_address
        return INVALID_ALIAS_PREFIX

    def get_concept(self, address: str) -> BuildConcept | None:
        for cte in self.internal_ctes:
            if address in cte.output_columns:
                match = [x for x in cte.output_columns if x.address == address].pop()
                return match

        match_list = [x for x in self.output_columns if x.address == address]
        if match_list:
            return match_list.pop()
        return None

    @property
    def source_map(self):
        return {x.address: [] for x in self.output_columns}

    @property
    def condition(self):
        return None

    @condition.setter
    def condition(self, value):
        raise NotImplementedError

    @property
    def condition_placement(self) -> ConditionPlacement:
        return ConditionPlacement()

    def source_bindings(self, include_branches: bool = True) -> list[SourceBinding]:
        bindings = [
            SourceBinding(
                key=parent.name,
                node=parent,
                datasource=(
                    parent.datasource
                    if isinstance(parent, DatasourceCTE)
                    else parent.source
                ),
                emitted=True,
            )
            for parent in self.parent_ctes
        ]
        if include_branches:
            bindings.extend(
                SourceBinding(
                    key=branch.name,
                    node=branch,
                    datasource=branch.source,
                    emitted=False,
                    branch=True,
                )
                for branch in self.internal_ctes
            )
        return bindings

    def dependency_nodes(
        self,
        include_branches: bool = False,
    ) -> list[CTE | UnionCTE]:
        nodes: list[CTE | UnionCTE] = list(self.parent_ctes)
        if include_branches:
            nodes.extend(self.internal_ctes)
        return nodes

    def source_key_for(self, source: str | CTE | UnionCTE) -> str:
        if isinstance(source, str):
            return source
        return source.name

    def add_dependency(self, parent: CTE | UnionCTE) -> None:
        self.parent_ctes = unique(self.parent_ctes + [parent], "name")

    def replace_dependency(self, old: CTE, new: CTE | UnionCTE) -> None:
        # `new` may already be a parent
        self.parent_ctes = unique(
            [
                new if x.safe_identifier == old.safe_identifier else x
                for x in self.parent_ctes
            ],
            "name",
        )
        new_internal: list[CTE | UnionCTE] = []
        for branch in self.internal_ctes:
            if branch.safe_identifier == old.safe_identifier:
                new_internal.append(new)
                continue
            # An arm renders inline against its own base (``FROM <arm-source>``);
            # if that source is the CTE being replaced, repoint the arm too, or
            # it dangles at a CTE that was merged away. The arm object lives
            # only here (not in the optimizer's working set), so the
            # consumer-level repoint never reaches it.
            if any(
                p.safe_identifier == old.safe_identifier for p in branch.parent_ctes
            ):
                branch.replace_dependency(old, new)
            new_internal.append(branch)
        self.internal_ctes = new_internal

    @property
    def identifier(self) -> str:
        return self.name

    @property
    def safe_identifier(self):
        return self.name

    @property
    def group_to_grain(self) -> bool:
        """A union never dedupes itself; only its consumer can decide.

        A UNION ALL whose projection drops its arms' grain keys holds duplicate
        rows against its own declared grain. Those duplicates are noise to a
        consumer joining the union as a key set, but data to a consumer
        aggregating it: `select species, sum(dbh)` over two row-grain
        partitions must keep every identically-valued row, and deduping here
        would under-count the sum.

        The union cannot tell those apart, so whoever reads it at a coarser
        grain must group. See `_grain_claim_needs_group` in
        v4_node_generators/basic.py for the projection-shaped case.
        """
        return False

    @property
    def group_concepts(self) -> list[BuildConcept]:
        # Nothing to group by: see group_to_grain, deduping is the consumer's
        # obligation, never the union's.
        return []

    def parent_instance(self, node: CTE | UnionCTE) -> CTE | UnionCTE:
        return node

    def alias_of(self, node: CTE | UnionCTE) -> str:
        return node.name

    def reference_of(self, node: CTE | UnionCTE, quote_character: str) -> str:
        return f"{quote_character}{node.name}{quote_character}"

    def __add__(self, other):
        if not isinstance(other, UnionCTE) or not other.name == self.name:
            raise SyntaxError("Cannot merge union CTEs")
        extra = [c for c in other.output_columns if c not in self.output_lcl]
        if not extra:
            return self
        self.output_columns = unique(
            self.output_columns + other.output_columns, "address"
        )
        # Merge each arm of the union so every branch projects the combined columns.
        self_by_name = {cte.name: i for i, cte in enumerate(self.internal_ctes)}
        for other_cte in other.internal_ctes:
            if other_cte.name in self_by_name:
                self.internal_ctes[self_by_name[other_cte.name]] = (
                    self.internal_ctes[self_by_name[other_cte.name]] + other_cte
                )
        return self


@dataclass
class CompiledCTE:
    name: str
    statement: str
    materialized: bool = False


CTEJoin = Join[CTE | UnionCTE]
