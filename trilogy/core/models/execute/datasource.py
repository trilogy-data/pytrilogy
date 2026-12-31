"""A resolved row source (`QueryDatasource`): what a strategy node
resolves to, and a CTE is built from."""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass, field
from typing import TYPE_CHECKING

from trilogy.constants import CONFIG, RECURSIVE_GATING_CONCEPT, logger
from trilogy.core.enums import Derivation, Purpose, SetOperator, SourceType
from trilogy.core.models.build.concept import BuildConcept, BuildGrain
from trilogy.core.models.build.condition_null_proofs import (
    condition_proves_non_null,
    propagates_argument_nulls,
)
from trilogy.core.models.build.conditions import BoolExpr
from trilogy.core.models.build.datasource import BuildDatasource
from trilogy.core.models.build.lineage import BuildGroupingSets, BuildOrderBy
from trilogy.core.models.build.null_reads import null_sensitive
from trilogy.core.models.execute.filters import zero_filled_counts
from trilogy.core.models.execute.joins import Join, ResolvedSource, mirrors_full_join
from trilogy.core.models.execute.merges import (
    _merged_partials,
    _merged_sources,
    _null_extended_sides,
)
from trilogy.utility import UniqueList, assume_unique, string_to_hash, unique

if TYPE_CHECKING:
    from trilogy.core.models.execute.sources import UnnestJoin

LOGGER_PREFIX = "[MODELS_EXECUTE]"


@dataclass
class QueryDatasource(ResolvedSource):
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

    def _merged_base(
        self, merged_datasources: dict[str, BuildDatasource | QueryDatasource]
    ) -> BuildDatasource | QueryDatasource | None:
        # Carry the base from LHS through the merge; the merged datasources
        # dict may have folded the original base into a wider entry (same
        # safe_identifier), so resolve through it.
        if self.base_datasource is None:
            return None
        return merged_datasources.get(
            self.base_datasource.safe_identifier, self.base_datasource
        )

    def _merged_condition(self, other: QueryDatasource) -> BoolExpr | None:
        if self.condition and other.condition:
            return self.condition + other.condition
        return self.condition or other.condition

    def __add__(self, other) -> QueryDatasource:
        # SyntaxError on purpose so generic TypeError handlers do not catch it
        if not isinstance(other, QueryDatasource):
            raise SyntaxError("Can only merge two query datasources")  # noqa: TRY004
        _check_mergeable(self, other)
        logger.debug(
            f"[Query Datasource] merging {self.name} with"
            f" {[c.address for c in self.output_concepts]} concepts and"
            f" {other.name} with {[c.address for c in other.output_concepts]} concepts"
        )

        merged_datasources = _merged_datasources(self, other)
        final_source_map, final_existence_source_map = _merged_source_maps(
            self, other, merged_datasources
        )
        self_hidden: set[str] = self.hidden_concepts or set()
        other_hidden: set[str] = other.hidden_concepts or set()
        # hidden is the minimum overlapping set
        hidden = self_hidden.intersection(other_hidden)
        merged_base = self._merged_base(merged_datasources)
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
            joins=unique(
                [
                    *self.joins,
                    *(
                        j
                        for j in other.joins
                        if not any(mirrors_full_join(j, held) for held in self.joins)
                    ),
                ],
                "unique_id",
            ),
            condition=self._merged_condition(other),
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

    def _union_identifier(self) -> str:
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

    def _group_suffix(self) -> str:
        if not self.group_required:
            return ""
        keys = sorted(
            x.address for x in self.output_concepts if x.purpose != Purpose.METRIC
        )
        return "_grouped_by_" + "_".join(keys)

    def _limit_suffix(self) -> str:
        # A row LIMIT is identity: a limited source is a proper row subset of
        # the same shape unlimited, so the two must never collide and merge.
        # The ordering rides along, since under a limit it selects which rows
        # survive. Same rule as the row-limited veto in ``deduplicate_nodes``.
        if self.limit is None:
            return ""
        limited = f"_limited_{self.limit}"
        if self.ordering:
            limited += f"_{string_to_hash(str(self.ordering))}"
        return limited

    def _unnest_suffix(self) -> str:
        # An UNNEST in the FROM is identity for the mirror-image reason a limit
        # is: the unnested source is a row MULTIPLE of the same shape without
        # it, so the two must never collide and merge (``__add__`` rejects the
        # mismatch rather than silently folding an unnest into a plain scan).
        if not self.join_derived_concepts:
            return ""
        return "_unnest_" + "_".join(
            sorted(c.address.replace(".", "_") for c in self.join_derived_concepts)
        )

    def _preserving_suffix(self) -> str:
        # A preserving join is identity: two merges of the same members that
        # type a join differently (one consumer's scan projects a `~` key the
        # other's does not) are different row sets, and merging their CTEs
        # keeps BOTH joins onto one alias. Kept per join: `(a JOIN b) FULL c`
        # and `(a FULL c) LEFT b` extend the same sides over other rows.
        outer = sorted(
            "&".join(sorted(sides))
            for join in self.joins
            if isinstance(join, Join) and (sides := _null_extended_sides(join))
        )
        if not outer:
            return ""
        return f"_preserving_{string_to_hash('|'.join(outer))}"

    def _padded_suffix(self) -> str:
        # A default a join pads is NULL where one computed above that join is
        # the default: two columns of one address, so two relations.
        padded = {
            side
            for join in self.joins
            if isinstance(join, Join)
            for side in _null_extended_sides(join)
        }
        padding = [s for s in self.datasources if s.identifier in padded]
        carried = sorted(
            c.address
            for c in self.output_concepts
            if any(s in self.source_map.get(c.address, ()) for s in padding)
            and c.derivation is Derivation.BASIC
            and null_sensitive(c)
        )
        return f"_padding_{string_to_hash('|'.join(carried))}" if carried else ""

    def _compute_identifier(self) -> str:
        if self.source_type == SourceType.UNION:
            return self._union_identifier()
        filters = string_to_hash(str(self.condition)) if self.condition else ""
        grain = "_".join(
            [str(c).replace(".", "_") for c in sorted(self.grain.components)]
        )
        group = self._group_suffix()
        # Sort member identifiers: a join is commutative for identity, but
        # optimization passes reassign ``datasources`` post-construction (no
        # __post_init__ re-sort), so the same logical join can present its
        # members in two orders. Canonicalizing here, like the sorted
        # grain/filter suffixes, keeps A_join_B and B_join_A one identity so
        # get_datasource_cte can find the built CTE. (The UNION path keeps
        # list order on purpose for EXCEPT arm semantics.)
        limited = self._limit_suffix()
        unnested = self._unnest_suffix()
        preserving = self._preserving_suffix()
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
            + self._padded_suffix()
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


SourceJoin = Join[BuildDatasource | QueryDatasource]


def _check_mergeable(left: QueryDatasource, right: QueryDatasource) -> None:
    if not right.grain == left.grain:
        raise SyntaxError("Can only merge two query datasources with identical grain")
    if not left.group_required == right.group_required:
        raise SyntaxError(
            "can only merge two datasources if the group required flag is the same"
        )
    if not left.join_derived_concepts == right.join_derived_concepts:
        raise SyntaxError(
            "can only merge two datasources if the join derived concepts are the same"
        )


def _merged_datasources(
    left: QueryDatasource, right: QueryDatasource
) -> dict[str, BuildDatasource | QueryDatasource]:
    """Both sides' sources, one per identifier: two copies of one source
    merge to combine their columns."""
    merged_datasources: dict[str, BuildDatasource | QueryDatasource] = {}

    for ds in [*left.datasources, *right.datasources]:
        if ds.safe_identifier in merged_datasources:
            merged_datasources[ds.safe_identifier] = (
                merged_datasources[ds.safe_identifier] + ds
            )
        else:
            merged_datasources[ds.safe_identifier] = ds

    return merged_datasources


def _merged_source_maps(
    left: QueryDatasource,
    right: QueryDatasource,
    merged_datasources: dict[str, BuildDatasource | QueryDatasource],
) -> tuple[
    defaultdict[str, set[BuildDatasource | QueryDatasource | UnnestJoin]],
    defaultdict[str, set[BuildDatasource | QueryDatasource]],
]:
    """Both sides' source and existence maps, each source read through the
    merged datasources."""
    final_source_map: defaultdict[
        str, set[BuildDatasource | QueryDatasource | UnnestJoin]
    ] = defaultdict(set)
    final_existence_source_map: defaultdict[
        str, set[BuildDatasource | QueryDatasource]
    ] = defaultdict(set)

    # add our sources
    for key in left.source_map:
        final_source_map[key] = _merged_sources(left, right, key)
    # add their sources
    for key in right.source_map:
        if key not in final_source_map:
            final_source_map[key] = right.source_map[key]
    for key in left.existence_source_map:
        final_existence_source_map[key] = left.existence_source_map[key].union(
            right.existence_source_map.get(key, set())
        )
    for key in right.existence_source_map:
        if key not in final_existence_source_map:
            final_existence_source_map[key] = right.existence_source_map[key]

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
    return final_source_map, final_existence_source_map
