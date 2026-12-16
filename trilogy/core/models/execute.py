from __future__ import annotations

from collections import defaultdict
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass, field, replace
from typing import Any, Generic, TypeVar

from trilogy.constants import (
    CONFIG,
    DEFAULT_NAMESPACE,
    RECURSIVE_GATING_CONCEPT,
    MagicConstants,
    logger,
)
from trilogy.core.constants import CONSTANT_DATASET
from trilogy.core.enums import (
    ComparisonOperator,
    Derivation,
    FunctionClass,
    FunctionType,
    Granularity,
    JoinType,
    Modifier,
    Purpose,
    SetOperator,
    SourceType,
)
from trilogy.core.exceptions import (
    InvalidSyntaxException,
    UnionOutputResolutionError,
)
from trilogy.core.models.build import (
    BoolExpr,
    BuildAggregateWrapper,
    BuildCaseElse,
    BuildCaseWhen,
    BuildComparison,
    BuildConcept,
    BuildConceptArgs,
    BuildFilterItem,
    BuildFunction,
    BuildGrain,
    BuildGroupingSets,
    BuildMultiSelectLineage,
    BuildOrderBy,
    BuildParamaterizedConceptReference,
    BuildRowsetItem,
    LooseBuildConceptList,
    and_atoms,
    get_concept_row_arguments,
)
from trilogy.core.models.build_datasource import BuildDatasource
from trilogy.core.models.core import DataType
from trilogy.core.models.datasource import Address, RawColumnExpr
from trilogy.core.utility import safe_quote
from trilogy.utility import UniqueList, assume_unique, string_to_hash, unique

LOGGER_PREFIX = "[MODELS_EXECUTE]"
INVALID_ALIAS_PREFIX = "INVALID_ALIAS"


def _datasource_column_for_concept(
    datasource: BuildDatasource,
    concept: BuildConcept,
) -> str | RawColumnExpr | BuildFunction | BuildAggregateWrapper | None:
    canonical_match = None
    for column in datasource.columns:
        if (
            column.concept == concept
            or column.concept.equals_at_grain_of(concept)
            or concept.address in column.concept.pseudonyms
            or column.concept.address in concept.pseudonyms
        ):
            return column.alias
        if column.concept.canonical_address == concept.canonical_address:
            canonical_match = column.alias
    if canonical_match is None:
        # Last tier: a finer-grain aggregate this scan will roll up.
        rollup = datasource.rollup_column_for(concept)
        if rollup is not None:
            return rollup.alias
    return canonical_match


@dataclass(frozen=True)
class SourceBinding:
    key: str
    node: CTE | UnionCTE | None = None
    datasource: BuildDatasource | QueryDatasource | None = None
    emitted: bool = True
    inlined: bool = False
    branch: bool = False


@dataclass
class SemiJoinFilter:
    """A generated ``key IN (SELECT key FROM <feeder>)`` restriction on an
    aggregate CTE, mirroring an INNER join that a downstream consumer applies to
    that CTE's group key.

    Restricting the set of groups an aggregate produces can never change a
    surviving group's value, so this is sound wherever the consuming join is an
    INNER equi-join on (a subset of) the group key, unlike pushing the
    consumer's predicate itself, which is only sound at the predicate's own
    grain. Emitted as a plain uncorrelated ``IN (SELECT ...)`` rather than the
    null-safe existence render: engines plan the semi-join form better, and the
    mirrored INNER join already drops NULL keys, so null-safe identity
    semantics are not what is being expressed."""

    feeder: str
    # (probe rendered in the hosting CTE, member exposed by ``feeder``)
    keys: list[tuple[BuildConcept, BuildConcept]]
    # The feeder itself, where it is no CTE of the query: rendered in place,
    # its outputs the members in key order.
    source: CTE | None = None

    @property
    def identity(self) -> tuple[str, tuple[tuple[str, str], ...]]:
        return self.feeder, tuple(
            (probe.address, member.address) for probe, member in self.keys
        )


@dataclass(frozen=True)
class ConditionPlacement:
    """Where a CTE's condition renders: atoms over the rows it reads go to
    WHERE, atoms over values it aggregates to HAVING, atoms over window
    functions it emits to QUALIFY."""

    where: BoolExpr | None = None
    having: BoolExpr | None = None
    qualify: BoolExpr | None = None


def _spells(side: BuildConcept, spellings: set[str]) -> bool:
    return bool(({side.address} | set(side.pseudonyms)) & spellings)


def _computed_over(
    concept: BuildConcept, targets: set[str], materialized: set[str]
) -> bool:
    """`concept` is computed, through values no source column holds, off one
    of `targets`."""
    if not targets or concept.lineage is None:
        return False
    return any(
        arg.address in targets
        or (
            arg.address not in materialized
            and _computed_over(arg, targets, materialized)
        )
        for arg in concept.concept_arguments
    )


def _same_conjunction(left: object, right: object) -> bool:
    """One AND of the same atoms, however it nests: two plans of one CTE can
    group `a and b and c` differently."""
    if left == right:
        return True
    a, b = and_atoms(left), and_atoms(right)
    return len(a) == len(b) and all(x in b for x in a) and all(y in a for y in b)


def zero_filled_counts(
    outputs: Iterable[BuildConcept],
    nullable: Iterable[BuildConcept],
    rolled: Iterable[BuildConcept] | None,
    stamped: frozenset[str],
) -> frozenset[str]:
    """Every COUNT a source renders coalesced to 0: one a merge padded onto a
    region's rows (`stamped`), or one a join left NULL, which counts an empty
    group, as the granular path says. A grouping source (`rolled` given)
    computes its own counts, so only a pre-aggregated one it re-sums can be
    padded. A multiselect align vetoes all of them: a NULL count there means
    the entity is absent from that arm, not 0 facts."""
    outputs = list(outputs)
    if any(isinstance(o.lineage, BuildMultiSelectLineage) for o in outputs):
        return frozenset()
    nullable = list(nullable)
    padded = {c.address for c in nullable}
    if rolled is not None:
        padded &= {c.address for c in rolled}
    # either spelling of an address may be the COUNT: a rowset handle output
    # over one, or a count only the WHERE reads
    return stamped | {
        c.address for c in nullable + outputs if c.zero_on_empty and c.address in padded
    }


def _reads_same_sets(
    cte: CTE | UnionCTE, parent: CTE, lineage: BuildFilterItem
) -> bool:
    """A parent's WHERE guarantees a membership only against the set this CTE
    reads: one text is two sets where a WHERE reads every row and a select
    target the rows it kept (`Filters.kept_set_is_no_where_set`)."""
    return all(
        set(cte.existence_source_map.get(m.address, ()))
        == set(parent.existence_source_map.get(m.address, ()))
        for group in lineage.where.existence_arguments
        for m in group
    )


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

    if not isinstance(cte, CTE):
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
            isinstance(parent := parents.get(source), CTE)
            and _reads_same_sets(cte, parent, lineage)
            and _atom_holds(parent, atom, lineage)
            for source in sources
        )
        for r in refs
    )


def collapses_at(c: BuildConcept, grain: set[str]) -> bool:
    """A filter whose keys the grain holds but whose predicate reads outside
    it is a property of the grain, not a grouping key: the per-row ``CASE
    WHEN cond THEN content END`` fans a key out into ``{content, NULL}``, so
    a GROUP BY on it breaks the stream's dedup to the grain. A keyless
    one-value filter collapses only in a one-row group."""
    if not isinstance(c.lineage, BuildFilterItem):
        return False
    keys = c.keys or set()
    if keys:
        if not keys <= grain:
            return False
    elif grain or c.granularity != Granularity.SINGLE_ROW:
        return False
    return not {a.address for a in c.lineage.where.row_arguments} <= grain


def collapsed_filters(cte: CTE) -> frozenset[str]:
    """The filters a grouping CTE renders (an output, or an argument of one
    it computes) that collapse at its grain (`collapses_at`). An aggregate
    it evaluates (or re-sums) is one value per group, like a grain key: a
    predicate reading only those needs no collapse, and wrapped in one it
    nests the aggregate inside the MAX."""
    if not cte.group_to_grain:
        return frozenset()
    grain = set(cte.grain.components)
    grain |= {c.address for c in cte.rollup_concepts}
    grain |= {
        c.address
        for c in cte.output_columns
        if c.derivation == Derivation.AGGREGATE and not cte.source_map.get(c.address)
    }
    found: set[str] = set()
    seen: set[str] = set()
    stack = list(cte.output_columns)
    while stack:
        c = stack.pop()
        if c.address in seen:
            continue
        seen.add(c.address)
        if collapses_at(c, grain):
            found.add(c.address)
        if not cte.source_map.get(c.address) and isinstance(
            c.lineage, BuildConceptArgs
        ):
            stack.extend(c.lineage.concept_arguments)
    return frozenset(found)


@dataclass(frozen=True)
class InputRestriction:
    """A source inner-joined to an input provider (or to another restriction
    of it) on ``keys`` (the outer source's concept, this one's): only an outer
    row with a partner among the rows of ``datasource`` that pass
    ``condition`` and ``restrictions`` reaches a row the query keeps."""

    datasource: BuildDatasource
    keys: tuple[tuple[BuildConcept, BuildConcept], ...]
    condition: BoolExpr | None = None
    restrictions: tuple[InputRestriction, ...] = ()


@dataclass(frozen=True)
class InputProvider:
    """Where a source's unpinned column inputs come from (see
    ``trilogy.core.address_inputs``): the distinct values of ``columns``
    (input column, the provider's concept) over the rows of ``datasource``
    that pass ``condition`` and have a partner in each of ``restrictions``."""

    datasource: BuildDatasource
    columns: tuple[tuple[str, BuildConcept], ...]
    condition: BoolExpr | None = None
    restrictions: tuple[InputRestriction, ...] = ()


@dataclass
class CTE:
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
        right = join.name_for(self, join.right)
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
            scope.update(join.name_for(self, c) for c in join.participants())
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


NodeT = TypeVar("NodeT")
OtherNodeT = TypeVar("OtherNodeT")


def _node_name(node: object) -> str:
    if isinstance(node, (BuildDatasource, QueryDatasource, CTE, UnionCTE)):
        return node.name
    return str(node)


def _node_key(node: object) -> object:
    """Identity for the self-join check; CTE joins are never checked."""
    if isinstance(node, (BuildDatasource, QueryDatasource)):
        return node.identifier
    if isinstance(node, (CTE, UnionCTE)):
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


@dataclass
class ConceptPair(Generic[NodeT]):
    """`left`, read off `node`, equals `right` on the join's right side."""

    left: BuildConcept
    right: BuildConcept
    node: NodeT
    modifiers: list[Modifier] = field(default_factory=list)

    @property
    def is_partial(self):
        return Modifier.PARTIAL in self.modifiers

    @property
    def is_nullable(self):
        return Modifier.NULLABLE in self.modifiers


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


def pair_modifiers(
    pair: ConceptPair, join_modifiers: list[Modifier] | None = None
) -> list[Modifier]:
    """Every modifier the rendered comparison of `pair` honours: the pair's,
    each side concept's and the join's."""
    return (
        pair.modifiers
        + (pair.left.modifiers or [])
        + (pair.right.modifiers or [])
        + (join_modifiers or [])
    )


def pair_matches_nulls(
    pair: ConceptPair, join_modifiers: list[Modifier] | None = None
) -> bool:
    """`pair` renders null-safe: a NULL on one side can pair with one on the
    other."""
    return Modifier.NULLABLE in pair_modifiers(pair, join_modifiers)


PairT = TypeVar("PairT", bound=ConceptPair)


def _pair_side(pair: ConceptPair) -> str:
    return _node_name(pair.node)


def coalesced_key_groups(
    pairs: Iterable[PairT], side: Callable[[PairT], str]
) -> list[list[PairT]]:
    """Pairs by the key they equate: several left sides of one key render
    `coalesce(a.k, b.k) = c.k`, any one of which may be the padded NULL. The
    sides may spell it differently (`c.ck`, `w.wk` beside `s.sk`, members of
    one `union` relation) when each side spells it once; a side equating two
    of its columns to the key holds two keys."""
    by_right: dict[str, dict[str, list[PairT]]] = {}
    for pair in pairs:
        by_right.setdefault(pair.right.address, {}).setdefault(
            pair.left.address, []
        ).append(pair)
    groups: list[list[PairT]] = []
    for by_left in by_right.values():
        sides = [side(pair) for group in by_left.values() for pair in group]
        if len(by_left) > 1 and len(sides) == len(set(sides)):
            groups.append([pair for group in by_left.values() for pair in group])
        else:
            groups.extend(by_left.values())
    return groups


def preserved_key_pairs(
    pairs: Iterable[PairT],
    padded: set[str],
    source: Callable[[PairT], str],
    rank: Callable[[PairT], str] | None = None,
) -> list[PairT]:
    """Each coalesced key read off one side no earlier join pads, which equals
    the key on every row; with every side padded the coalesce IS the key.
    The side kept is the least by `rank`, by default its `source`."""
    out: list[PairT] = []
    for group in coalesced_key_groups(pairs, source):
        preserved = [pair for pair in group if source(pair) not in padded]
        if len(group) == 1 or not preserved:
            out.extend(group)
            continue
        out.append(min(preserved, key=rank or source))
    return out


@dataclass
class UnnestJoin:
    concepts: list[BuildConcept]
    parent: BuildFunction
    alias: str = "unnest"

    def __hash__(self):
        return self.safe_identifier.__hash__()

    def __eq__(self, other):
        if type(other) is not UnnestJoin:
            return NotImplemented
        return self.safe_identifier == other.safe_identifier

    @property
    def safe_identifier(self) -> str:
        return self.alias + "".join([str(s.address) for s in self.concepts])

    @property
    def object_to_unnest(
        self,
    ) -> BuildConcept | BuildParamaterizedConceptReference | BuildFunction:
        target = self.parent.arguments[0]
        if not isinstance(
            target,
            (BuildConcept | BuildParamaterizedConceptReference | BuildFunction),
        ):
            raise TypeError(f"Unnest join must be a concept; got {target}")
        return target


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

    def __post_init__(self):
        key = _node_key(self.right)
        if self.left is not None and key is not None and _node_key(self.left) == key:
            raise SyntaxError(
                f"Cannot join a node to itself, joining {_node_name(self.left)}"
            )
        if self.pairs or not self.concepts:
            return
        for side in (self.left, self.right):
            if not isinstance(side, (BuildDatasource, QueryDatasource)):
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

    @staticmethod
    def authoritative(consumer: CTE | UnionCTE, node: CTE | UnionCTE) -> CTE | UnionCTE:
        """The consumer's own parent instance for ``node``.

        Joins keep their own node references, which are *not* the same
        objects inline moved into ``consumer.inlined_parents``. Resolve back
        to the consumer's own instance so inlined state is read from a single
        source of truth."""
        if isinstance(consumer, CTE):
            for binding in consumer.source_bindings(include_inlined=True):
                if binding.node is not None and binding.node.name == node.name:
                    return binding.node
        return node

    @staticmethod
    def _resolve_alias(consumer: CTE | UnionCTE, node: CTE | UnionCTE) -> str:
        if (
            isinstance(consumer, CTE)
            and isinstance(node, DatasourceCTE)
            and consumer.renders_inline(node)
        ):
            return consumer.source_key_for(node)
        if isinstance(consumer, CTE):
            return consumer.source_key_for(node.name)
        return node.name

    def name_for(self, consumer: CTE | UnionCTE, node: CTE | UnionCTE) -> str:
        """Alias token a consumer references ``node``'s columns by."""
        return self._resolve_alias(consumer, node)

    def reference_for(
        self, consumer: CTE | UnionCTE, node: CTE | UnionCTE, quote_character: str
    ) -> str:
        """FROM/JOIN source text for ``node`` as seen from ``consumer``.

        A normal CTE is referenced by name; an inlined ``DatasourceCTE``
        renders its raw table directly under the resolved alias."""
        node = self.authoritative(consumer, node)
        q = quote_character
        alias = f"{q}{self._resolve_alias(consumer, node)}{q}"
        if (
            isinstance(consumer, CTE)
            and isinstance(node, DatasourceCTE)
            and consumer.renders_inline(node)
        ):
            return f"{safe_quote(node.datasource.safe_location, q)} as {alias}"
        return alias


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


@dataclass
class QueryDatasource:
    input_concepts: UniqueList[BuildConcept]
    output_concepts: UniqueList[BuildConcept]
    datasources: list[BuildDatasource | QueryDatasource]
    source_map: dict[str, set[BuildDatasource | QueryDatasource | UnnestJoin]]
    grain: BuildGrain
    joins: list[SourceJoin | UnnestJoin]
    limit: int | None = None
    condition: BoolExpr | None = None
    source_type: SourceType = field(default=SourceType.SELECT)
    # Row combinator when source_type == UNION. EXCEPT/INTERSECT are
    # non-commutative set operators: their arm order is semantic, so
    # __post_init__ must not re-sort datasources for them.
    set_operator: SetOperator = field(default=SetOperator.UNION_ALL)
    partial_concepts: list[BuildConcept] = field(default_factory=list)
    rollup_concepts: list[BuildConcept] = field(default_factory=list)
    hidden_concepts: set[str] = field(default_factory=set)
    nullable_concepts: list[BuildConcept] = field(default_factory=list)
    join_derived_concepts: list[BuildConcept] = field(default_factory=list)
    force_group: bool | None = None
    existence_source_map: dict[str, set[BuildDatasource | QueryDatasource]] = field(
        default_factory=dict
    )
    ordering: BuildOrderBy | None = None
    # Explicit FROM-clause source. Set when this QDS represents a SELECT with a
    # single canonical base (single BuildDatasource, constant placeholder, or a
    # parent QDS being lifted up). Left as None for joins/merges/unions where
    # no single source is "the base".
    base_datasource: BuildDatasource | QueryDatasource | None = None
    # COUNT outputs this merge pads on a region's rows (a side holding the
    # region's rows joined to one that was evaluated on the solid rows only):
    # a count over an empty group is 0, so they render coalesced. Not identity.
    region_zero_filled: frozenset[str] = frozenset()
    # Every COUNT this source renders coalesced to 0: the region's, and one a
    # join here leaves NULL (`zero_filled_counts`). Decided at construction;
    # the CTE and renderer read it. Not identity.
    zero_filled: frozenset[str] = frozenset()
    # COUNT outputs this source computes over a stream that repeats the
    # counted key (a pass shared with a finer sibling): rendered
    # COUNT(DISTINCT). A render choice for this stream, not the concept's, so
    # the concept is never rewritten and a consumer re-deriving it here renders
    # it the same way. Not identity.
    distinct_counts: frozenset[str] = frozenset()
    # Aggregate outputs whose input grain is this source's group grain: one
    # input row per group, repeated by a join below. Each renders as that row's
    # value (its single-row form over MAX of its arguments) instead of a dedup.
    at_grain_aggregates: frozenset[str] = frozenset()
    # Each rollup output this source re-aggregates from a parent's column
    # under another address: the finer partial of the same aggregate the
    # statement also demands (`aggregate_rollup.elect_partials`), where a
    # summary table would hold it under the aggregate's own. A sourcing choice
    # for this source; the concept keeps its lineage. Not identity.
    partial_sources: dict[str, BuildConcept] = field(
        default_factory=dict, compare=False
    )
    # The region domains under this source (`nodes.base_node.region_reads`):
    # the spans whose extension rows are rows of it. A join between a side
    # holding a region's rows and one that does not preserves the holder.
    # Stamped by `StrategyNode.resolve`; not identity.
    region_spans: frozenset[str] = frozenset()
    # A constant the CTE projects beside the outputs, NULL only where a join
    # padded this side: a consumer's padding guard reads it when the side has
    # no column NULL exactly there (`join_padding._presence_marker`). Not
    # an output, so planning never sees it; not identity.
    presence_marker: BuildConcept | None = None
    # The grouping sets this source groups by in place of its plain GROUP BY
    # (`BuildGroupingSets`). Identity: a ROLLUP of a group is more rows.
    grouping_sets: BuildGroupingSets | None = None

    def _fold_inferred_nullables(self) -> None:
        """A base datasource surfaces nullable columns via
        ``nullable_concepts``; a derived output (a CASE with no ELSE) has no
        column, so its intrinsic nullability lives only on its own modifiers,
        and a null-propagating expression over a nullable output (`k + 1`) is
        NULL wherever its input is. Fold both in here, minus what the side's
        own WHERE proves, so join planning and null-safe rendering see them
        uniformly."""
        from trilogy.core.functions import propagates_argument_nulls
        from trilogy.core.processing.condition_null_proofs import (
            condition_proves_non_null,
        )

        proven = (
            condition_proves_non_null(self.condition)
            if self.condition is not None
            else set()
        )
        known = {c.address for c in self.nullable_concepts}
        inferred = [
            c
            for c in self.output_concepts
            if c.is_nullable
            and c.address not in known
            and not proven.intersection(c.all_spellings)
        ]
        nullable: set[str] = set()
        for concept in self.nullable_concepts + inferred:
            nullable |= concept.equivalent_addresses
        inferred += [
            c
            for c in self.output_concepts
            if c.address not in known
            and propagates_argument_nulls(c)
            and any(arg.address in nullable for arg in c.concept_arguments)
            and not proven.intersection(c.all_spellings)
        ]
        if inferred:
            self.nullable_concepts = unique(
                self.nullable_concepts + inferred, "address"
            )

    def _read_from_parents(self) -> list[BuildConcept]:
        """Outputs a parent already holds: grouped here only as keys, so a
        COUNT among them is the parent's, padded where a join here missed."""
        return [
            c
            for c in self.output_concepts
            if any(
                isinstance(source, QueryDatasource)
                and any(o.address == c.address for o in source.output_concepts)
                for source in self.source_map.get(c.address, ())
            )
        ]

    def __post_init__(self) -> None:
        if self.set_operator is SetOperator.UNION_ALL:
            self.datasources = sorted(self.datasources, key=lambda ds: ds.identifier)
        unique_pairs: set[str] = set()
        for join in self.joins:
            if not isinstance(join, Join):
                continue
            pairing = join.unique_id
            if pairing in unique_pairs:
                raise SyntaxError(f"Duplicate join {join!s}")
            unique_pairs.add(pairing)
        # Own the lists: a node hands over its own on every resolve and keeps
        # growing them, which would rewrite every earlier resolution.
        self.input_concepts = assume_unique(list(self.input_concepts))
        self.output_concepts = assume_unique(list(self.output_concepts))
        self._fold_inferred_nullables()
        self.zero_filled = zero_filled_counts(
            self.output_concepts,
            self.nullable_concepts,
            (
                self.rollup_concepts + self._read_from_parents()
                if self.group_required
                else None
            ),
            self.region_zero_filled | self.zero_filled,
        )
        if CONFIG.validate_missing:
            all_concepts = self.input_concepts + self.output_concepts
            mapped_canonical = {
                c.canonical_address
                for c in all_concepts
                if c.address in self.source_map
            }
            mapped_pseudonyms: set[str] = set()
            for c in all_concepts:
                if c.address in self.source_map:
                    mapped_pseudonyms.update(c.pseudonyms)
            for concept in all_concepts:
                if concept.canonical_address in mapped_canonical:
                    continue
                if concept.address in self.hidden_concepts:
                    continue
                if concept.address in self.source_map:
                    continue
                if any(x in self.source_map for x in concept.pseudonyms):
                    continue
                if concept.address in mapped_pseudonyms:
                    continue
                raise SyntaxError(
                    f"Missing source map entry for {concept.address} with pseudonyms {concept.pseudonyms}, have map: {self.source_map}"
                )

    def __setattr__(self, name: str, value: object) -> None:
        # ``identifier`` is an expensive recursive property memoized in
        # ``_identifier_cache``, and ``null_provenance.provenance`` stamps its
        # answers in ``_provenance_cache``. Optimization passes mutate QDS
        # fields after construction (datasources/joins/condition/...), so drop
        # the caches on any field write to keep them correct.
        if name not in ("_identifier_cache", "_shape_cache", "_provenance_cache"):
            self.__dict__["_identifier_cache"] = None
            self.__dict__["_shape_cache"] = None
            self.__dict__["_provenance_cache"] = None
        object.__setattr__(self, name, value)

    def __repr__(self):
        return f"{self.identifier}@<{self.grain}>"

    @classmethod
    def from_datasource(cls, datasource: BuildDatasource) -> QueryDatasource:
        output_concepts = unique(datasource.output_concepts, "address")
        return cls(
            input_concepts=output_concepts,
            output_concepts=output_concepts,
            datasources=[datasource],
            source_map={c.address: {datasource} for c in output_concepts},
            grain=datasource.grain,
            joins=[],
            partial_concepts=datasource.partial_concepts,
            rollup_concepts=[],
            hidden_concepts={c.address for c in datasource.hidden_concepts},
            nullable_concepts=datasource.nullable_concepts,
            base_datasource=datasource,
        )

    @property
    def effective_grain(self) -> BuildGrain:
        # A NULL-padded key is absence, not a row identity: an anti-join
        # (`orders.id is null`) declares the preserved side's grain but still
        # projects the rejected key, and counting that key here re-inflates the
        # grain to the pre-join side and forces a regroup that dedups nothing.
        nullable = {concept.address for concept in self.nullable_concepts}
        key_outputs = {
            concept.address
            for concept in self.output_concepts
            if concept.purpose == Purpose.KEY
            and concept.name != RECURSIVE_GATING_CONCEPT
            and concept.address not in nullable
        }
        return self.grain + BuildGrain(components=key_outputs)

    @property
    def safe_identifier(self):
        return self.identifier.replace(".", "_")

    @property
    def full_concepts(self) -> set[str]:
        return {
            c.address
            for c in self.output_concepts
            if c.address not in {z.address for z in self.partial_concepts}
        }

    def __str__(self):
        return self.__repr__()

    def __hash__(self):
        return (self.identifier).__hash__()

    def __eq__(self, other):
        if type(other) is not QueryDatasource:
            return NotImplemented
        return self.identifier == other.identifier

    @property
    def name(self):
        return self.identifier

    @property
    def group_required(self) -> bool:
        if self.force_group is True:
            return True
        if self.force_group is False:
            return False
        if self.source_type:
            if self.source_type in [
                SourceType.FILTER,
            ]:
                return False
            elif self.source_type in [
                SourceType.GROUP,
            ]:
                return True
        return False

    def __add__(self, other) -> QueryDatasource:
        # SyntaxError on purpose so generic TypeError handlers do not catch it
        if not isinstance(other, QueryDatasource):
            raise SyntaxError("Can only merge two query datasources")  # noqa: TRY004
        if not other.grain == self.grain:
            raise SyntaxError(
                "Can only merge two query datasources with identical grain"
            )
        if not self.group_required == other.group_required:
            raise SyntaxError(
                "can only merge two datasources if the group required flag is the same"
            )
        if not self.join_derived_concepts == other.join_derived_concepts:
            raise SyntaxError(
                "can only merge two datasources if the join derived concepts are the same"
            )
        logger.debug(
            f"[Query Datasource] merging {self.name} with"
            f" {[c.address for c in self.output_concepts]} concepts and"
            f" {other.name} with {[c.address for c in other.output_concepts]} concepts"
        )

        merged_datasources: dict[str, BuildDatasource | QueryDatasource] = {}

        for ds in [*self.datasources, *other.datasources]:
            if ds.safe_identifier in merged_datasources:
                merged_datasources[ds.safe_identifier] = (
                    merged_datasources[ds.safe_identifier] + ds
                )
            else:
                merged_datasources[ds.safe_identifier] = ds

        final_source_map: defaultdict[
            str, set[BuildDatasource | QueryDatasource | UnnestJoin]
        ] = defaultdict(set)
        final_existence_source_map: defaultdict[
            str, set[BuildDatasource | QueryDatasource]
        ] = defaultdict(set)

        # add our sources
        for key in self.source_map:
            final_source_map[key] = _merged_sources(self, other, key)
        # add their sources
        for key in other.source_map:
            if key not in final_source_map:
                final_source_map[key] = other.source_map[key]
        for key in self.existence_source_map:
            final_existence_source_map[key] = self.existence_source_map[key].union(
                other.existence_source_map.get(key, set())
            )
        for key in other.existence_source_map:
            if key not in final_existence_source_map:
                final_existence_source_map[key] = other.existence_source_map[key]

        # if a ds was merged (to combine columns), we need to update the source map
        # to use the merged item
        for k, v in final_source_map.items():
            final_source_map[k] = {
                merged_datasources.get(x.safe_identifier, x) for x in list(v)
            }
        for ex_key, ex_sources in final_existence_source_map.items():
            updated_existence_sources: set[BuildDatasource | QueryDatasource] = set()
            for source in ex_sources:
                updated_existence_sources.add(
                    merged_datasources.get(source.safe_identifier, source)
                )
            final_existence_source_map[ex_key] = updated_existence_sources
        self_hidden: set[str] = self.hidden_concepts or set()
        other_hidden: set[str] = other.hidden_concepts or set()
        # hidden is the minimum overlapping set
        hidden = self_hidden.intersection(other_hidden)
        # Carry the base from LHS through the merge; the merged datasources
        # dict may have folded the original base into a wider entry (same
        # safe_identifier), so resolve through it.
        merged_base: BuildDatasource | QueryDatasource | None = None
        if self.base_datasource is not None:
            merged_base = merged_datasources.get(
                self.base_datasource.safe_identifier, self.base_datasource
            )
        qds = QueryDatasource(
            input_concepts=unique(
                self.input_concepts + other.input_concepts, "address"
            ),
            output_concepts=unique(
                self.output_concepts + other.output_concepts, "address"
            ),
            source_map=final_source_map,
            existence_source_map=final_existence_source_map,
            datasources=list(merged_datasources.values()),
            grain=self.grain,
            joins=unique(self.joins + other.joins, "unique_id"),
            condition=(
                self.condition + other.condition
                if self.condition and other.condition
                else self.condition or other.condition
            ),
            source_type=self.source_type,
            # identity: dropping it reverts EXCEPT/INTERSECT to UNION_ALL,
            # re-sorting arms and renaming the merged source (#1078)
            set_operator=self.set_operator,
            partial_concepts=_merged_partials(self, other),
            rollup_concepts=unique(
                self.rollup_concepts + other.rollup_concepts, "address"
            ),
            # Join-analysis null-extension (outer-join padding) is stamped here at
            # resolve time and cannot be re-derived from the concepts, so a merged
            # copy that dropped it would silently render null-rejecting join keys.
            nullable_concepts=unique(
                self.nullable_concepts + other.nullable_concepts, "address"
            ),
            join_derived_concepts=self.join_derived_concepts,
            force_group=self.force_group,
            hidden_concepts=hidden,
            ordering=self.ordering,
            # only same-identifier QDSs merge, so limits agree; keep it
            limit=self.limit if self.limit is not None else other.limit,
            base_datasource=merged_base,
            region_zero_filled=self.region_zero_filled | other.region_zero_filled,
            zero_filled=self.zero_filled | other.zero_filled,
            distinct_counts=self.distinct_counts | other.distinct_counts,
            at_grain_aggregates=self.at_grain_aggregates | other.at_grain_aggregates,
            partial_sources={**self.partial_sources, **other.partial_sources},
            region_spans=self.region_spans | other.region_spans,
            grouping_sets=self.grouping_sets,
        )
        logger.debug(
            f"[Query Datasource] merged with {[c.address for c in qds.output_concepts]} concepts"
        )
        logger.debug(qds.source_map)
        return qds

    @property
    def identifier(self) -> str:
        cached = self.__dict__.get("_identifier_cache")
        if cached is not None:
            return cached
        result = self._compute_identifier()
        self.__dict__["_identifier_cache"] = result
        return result

    @property
    def shape(self) -> tuple:
        """Identity plus the resolved joins, down the whole tree. Two sources
        with one shape are one relation."""
        cached = self.__dict__.get("_shape_cache")
        if cached is not None:
            return cached
        joins = tuple(
            sorted(
                f"{join.join_type.value}:{join.unique_id}"
                for join in self.joins
                if isinstance(join, Join)
            )
        )
        children = tuple(
            d.shape if isinstance(d, QueryDatasource) else d.identifier
            for d in self.datasources
        )
        result = (self.identifier, joins, children)
        self.__dict__["_shape_cache"] = result
        return result

    def _compute_identifier(self) -> str:
        if self.source_type == SourceType.UNION:
            # The arms, each addressable by its underlying base table, are what
            # make a union unique. Two unions over the same arms can be merged
            # by combining their projected columns, so the outer grain (which
            # reflects the projected column subset) is not part of the
            # identifier. UnionCTE.condition is always None at render time
            # (consumers wrap row-level filters as CASE), so the QDS-level
            # condition is also irrelevant to identity. The operator IS
            # identity: an except() over the same arms must not merge with a
            # union() (and for EXCEPT the preserved arm order distinguishes
            # a-except-b from b-except-a).
            suffix = (
                "_unioned"
                if self.set_operator is SetOperator.UNION_ALL
                else f"_{self.set_operator.name.lower()}ed"
            )
            return "_union_".join(d.identifier for d in self.datasources) + suffix
        filters = string_to_hash(str(self.condition)) if self.condition else ""
        grain = "_".join(
            [str(c).replace(".", "_") for c in sorted(self.grain.components)]
        )
        group = ""
        if self.group_required:
            keys = sorted(
                x.address for x in self.output_concepts if x.purpose != Purpose.METRIC
            )
            group = "_grouped_by_" + "_".join(keys)
        # Sort member identifiers: a join is commutative for identity, but
        # optimization passes reassign ``datasources`` post-construction (no
        # __post_init__ re-sort), so the same logical join can present its
        # members in two orders. Canonicalizing here, like the sorted
        # grain/filter suffixes, keeps A_join_B and B_join_A one identity so
        # get_datasource_cte can find the built CTE. (The UNION path above
        # keeps list order on purpose for EXCEPT arm semantics.)
        # A row LIMIT is identity: a limited source is a proper row subset of
        # the same shape unlimited, so the two must never collide and merge.
        # The ordering rides along, since under a limit it selects which rows
        # survive. Same rule as the row-limited veto in ``deduplicate_nodes``.
        limited = ""
        if self.limit is not None:
            limited = f"_limited_{self.limit}"
            if self.ordering:
                limited += f"_{string_to_hash(str(self.ordering))}"
        # An UNNEST in the FROM is identity for the mirror-image reason a limit
        # is: the unnested source is a row MULTIPLE of the same shape without
        # it, so the two must never collide and merge (``__add__`` rejects the
        # mismatch rather than silently folding an unnest into a plain scan).
        unnested = ""
        if self.join_derived_concepts:
            unnested = "_unnest_" + "_".join(
                sorted(c.address.replace(".", "_") for c in self.join_derived_concepts)
            )
        # A preserving join is identity: two merges of the same members that
        # type a join differently (one consumer's scan projects a `~` key the
        # other's does not) are different row sets, and merging their CTEs
        # keeps BOTH joins onto one alias.
        preserving = ""
        outer = sorted(
            side
            for join in self.joins
            if isinstance(join, Join)
            for side in _null_extended_sides(join)
        )
        if outer:
            preserving = f"_preserving_{string_to_hash('|'.join(outer))}"
        members = sorted(d.identifier for d in self.datasources)
        # Bracketed, or a join of a wrapped side reads as a wrapped join:
        # `A_join_B_at_g` + `_at_g` == `A_join_` + `B_at_g_at_g`.
        joined = "_join_".join(members)
        return (
            (f"({joined})" if len(members) > 1 else joined)
            + group
            + (f"_at_{grain}" if grain else "_at_abstract")
            + (f"_filtered_by_{filters}" if filters else "")
            + limited
            + unnested
            + preserving
            + (
                f"_sets_{string_to_hash(str(self.grouping_sets))}"
                if self.grouping_sets
                else ""
            )
        )

    def get_alias(self, concept: BuildConcept, source: str | None = None):
        for x in self.datasources:
            if source and x.safe_identifier != source:
                continue
            scoped = concept.with_grain(self.grain)
            try:
                # query datasources are referenced by their alias, always
                if isinstance(x, QueryDatasource):
                    return x.get_alias(scoped)
                return x.get_alias(scoped, use_raw_name=True, force_alias=False)
            except ValueError:
                continue
        existing = [c.with_grain(self.grain) for c in self.output_concepts]
        if concept in existing:
            return concept.name

        existing_str = [str(c) for c in existing]
        datasources = [ds.identifier for ds in self.datasources]
        raise ValueError(
            f"{LOGGER_PREFIX} Concept {concept!s} not found on {self.identifier};"
            f" have {existing_str} from {datasources}."
        )


class RecursiveStepCTE(CTE):
    """The recursive member of a ``RecursiveCTE``. Its join walks the cursor to
    the next row: an edge, not a shared key, so the sides never coalesce."""

    def outer_join_key_class(self, address: str) -> list[BuildConcept]:
        return []


class RecursiveCTE(CTE):

    def generate_loop_functions(
        self,
        recursive_derived: BuildConcept,
        left_recurse_concept: BuildConcept,
        right_recurse_concept: BuildConcept,
    ) -> tuple[BuildConcept, BuildConcept, BuildConcept]:

        join_gate = BuildConcept(
            name=RECURSIVE_GATING_CONCEPT,
            canonical_name=RECURSIVE_GATING_CONCEPT,
            namespace=DEFAULT_NAMESPACE,
            grain=recursive_derived.grain,
            build_is_aggregate=False,
            datatype=DataType.BOOL,
            purpose=Purpose.KEY,
            derivation=Derivation.BASIC,
            lineage=BuildFunction(
                operator=FunctionType.CASE,
                arguments=[
                    BuildCaseWhen(
                        comparison=BuildComparison(
                            left=right_recurse_concept,
                            right=MagicConstants.NULL,
                            operator=ComparisonOperator.IS,
                        ),
                        expr=True,
                    ),
                    BuildCaseElse(expr=False),
                ],
                output_data_type=DataType.BOOL,
                output_purpose=Purpose.KEY,
            ),
        )
        bottom_join_gate = BuildConcept(
            name=f"{RECURSIVE_GATING_CONCEPT}_two",
            canonical_name=f"{RECURSIVE_GATING_CONCEPT}_two",
            namespace=DEFAULT_NAMESPACE,
            grain=recursive_derived.grain,
            build_is_aggregate=False,
            datatype=DataType.BOOL,
            purpose=Purpose.KEY,
            derivation=Derivation.BASIC,
            lineage=BuildFunction(
                operator=FunctionType.CASE,
                arguments=[
                    BuildCaseWhen(
                        comparison=BuildComparison(
                            left=right_recurse_concept,
                            right=MagicConstants.NULL,
                            operator=ComparisonOperator.IS,
                        ),
                        expr=True,
                    ),
                    BuildCaseElse(expr=False),
                ],
                output_data_type=DataType.BOOL,
                output_purpose=Purpose.KEY,
            ),
        )
        bottom_derivation = BuildConcept(
            name=recursive_derived.name + "_bottom",
            canonical_name=recursive_derived.canonical_name + "_bottom",
            namespace=recursive_derived.namespace,
            grain=recursive_derived.grain,
            build_is_aggregate=False,
            datatype=recursive_derived.datatype,
            purpose=recursive_derived.purpose,
            derivation=Derivation.RECURSIVE,
            lineage=BuildFunction(
                operator=FunctionType.CASE,
                arguments=[
                    BuildCaseWhen(
                        comparison=BuildComparison(
                            left=right_recurse_concept,
                            right=MagicConstants.NULL,
                            operator=ComparisonOperator.IS,
                        ),
                        expr=recursive_derived,
                    ),
                    BuildCaseElse(expr=right_recurse_concept),
                ],
                output_data_type=recursive_derived.datatype,
                output_purpose=recursive_derived.purpose,
            ),
        )
        return bottom_derivation, join_gate, bottom_join_gate

    @property
    def internal_ctes(self) -> list[CTE]:
        filtered_output = [
            x for x in self.output_columns if x.name != RECURSIVE_GATING_CONCEPT
        ]
        recursive_derived = next(
            x for x in self.output_columns if x.derivation == Derivation.RECURSIVE
        )
        if not isinstance(recursive_derived.lineage, BuildFunction):
            raise SyntaxError(  # noqa: TRY004
                "Recursive CTEs must have a function lineage, found"
                f" {recursive_derived.lineage}"
            )
        left_recurse_concept = recursive_derived.lineage.concept_arguments[0]
        right_recurse_concept = recursive_derived.lineage.concept_arguments[1]
        parent_ctes: list[CTE | UnionCTE]
        if self.parent_ctes:
            base = self.parent_ctes[0]
            loop_input_cte = base
            parent_ctes = [base]
            parent_identifier = base.identifier
        else:
            raise SyntaxError("Recursive CTEs must have a parent CTE currently")
        bottom_derivation, join_gate, bottom_join_gate = self.generate_loop_functions(
            recursive_derived, left_recurse_concept, right_recurse_concept
        )
        base_output = [*filtered_output, join_gate]
        bottom_output = []
        for x in filtered_output:
            if x.address == recursive_derived.address:
                bottom_output.append(bottom_derivation)
            else:
                bottom_output.append(x)

        bottom_output = [*bottom_output, bottom_join_gate]
        top = CTE(
            name=self.name,
            source=self.source,
            output_columns=unique(base_output, "address"),
            source_map=self.source_map,
            grain=self.grain,
            existence_source_map=self.existence_source_map,
            parent_ctes=self.parent_ctes,
            joins=self.joins,
            condition=self.condition,
            partial_concepts=self.partial_concepts,
            rollup_concepts=self.rollup_concepts,
            hidden_concepts=self.hidden_concepts,
            nullable_concepts=self.nullable_concepts,
            join_derived_concepts=self.join_derived_concepts,
            group_to_grain=self.group_to_grain,
            order_by=self.order_by,
            limit=self.limit,
        )
        top_cte_array: list[CTE | UnionCTE] = [top]
        bottom_source_map = {
            left_recurse_concept.address: [top.identifier],
            right_recurse_concept.address: [parent_identifier],
            join_gate.address: [top.identifier],
            recursive_derived.address: [top.identifier],
        }
        bottom = RecursiveStepCTE(
            name=self.name,
            source=self.source,
            output_columns=unique(bottom_output, "address"),
            source_map=bottom_source_map,
            grain=self.grain,
            existence_source_map=self.existence_source_map,
            parent_ctes=unique(top_cte_array + parent_ctes, "name"),
            # LEFT: a next node with no row of its own ends the walk there, as a
            # null edge does, so an orphan's walk stops at its missing parent.
            joins=[
                Join(
                    right=loop_input_cte,
                    join_type=JoinType.LEFT_OUTER,
                    pairs=[
                        ConceptPair(
                            left=recursive_derived,
                            right=left_recurse_concept,
                            modifiers=[],
                            node=top,
                        )
                    ],
                )
            ],
            condition=BuildComparison(
                left=join_gate, right=True, operator=ComparisonOperator.IS_NOT
            ),
            partial_concepts=self.partial_concepts,
            rollup_concepts=self.rollup_concepts,
            hidden_concepts=self.hidden_concepts,
            nullable_concepts=self.nullable_concepts,
            join_derived_concepts=self.join_derived_concepts,
            group_to_grain=self.group_to_grain,
            order_by=self.order_by,
            limit=self.limit,
        )
        return [top, bottom]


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
class UnionCTE:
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


@dataclass
class CompiledCTE:
    name: str
    statement: str
    materialized: bool = False


SourceJoin = Join[BuildDatasource | QueryDatasource]
CTEJoin = Join[CTE | UnionCTE]
