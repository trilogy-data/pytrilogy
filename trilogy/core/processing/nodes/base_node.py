from collections import defaultdict
from collections.abc import Mapping, Sequence
from types import MappingProxyType
from typing import TypeVar

from trilogy.core.enums import (
    Derivation,
    SetOperator,
    SourceType,
)
from trilogy.core.models.build.concept import (
    BuildConcept,
    BuildGrain,
    LooseBuildConceptList,
)
from trilogy.core.models.build.condition_null_proofs import (
    drop_proven_non_null,
    propagates_argument_nulls,
)
from trilogy.core.models.build.condition_utility import merge_conditions_and_dedup
from trilogy.core.models.build.conditions import BoolExpr
from trilogy.core.models.build.datasource import BuildDatasource
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.build.functions import (
    BuildAggregateWrapper,
    BuildNavigationWindowItem,
    BuildNumberingWindowItem,
)
from trilogy.core.models.build.lineage import BuildOrderBy
from trilogy.core.models.build.rowsets import handle_content
from trilogy.core.models.execute.datasource import QueryDatasource
from trilogy.core.models.execute.joins import Join
from trilogy.core.models.execute.sources import UnnestJoin
from trilogy.core.padding import padding_scope, pads_allowed
from trilogy.core.processing.aggregate_rollup import pending_rollups
from trilogy.utility import UniqueList, append_new, assume_unique, unique


def resolve_concept_map(
    inputs: Sequence[QueryDatasource | BuildDatasource],
    targets: list[BuildConcept],
    inherited_inputs: list[BuildConcept],
    full_joins: list[BuildConcept] | None = None,
) -> dict[str, set[BuildDatasource | QueryDatasource | UnnestJoin]]:
    """Where each concept a row reads comes from. A constant an input also
    projects is its expression on every row, so it is rendered where it is
    read: taken as that input's column it is NULL on each row an outer join
    pads the input onto."""
    concept_map = _resolve_sourced_map(inputs, targets, inherited_inputs, full_joins)
    for concept in (*targets, *(c for i in inputs for c in i.output_concepts)):
        if concept.address in concept_map and _renders_inline(concept):
            concept_map[concept.address] = set()
    return concept_map


def _renders_inline(concept: BuildConcept) -> bool:
    return concept.derivation == Derivation.CONSTANT and concept.lineage is not None


def _resolve_sourced_map(
    inputs: Sequence[QueryDatasource | BuildDatasource],
    targets: list[BuildConcept],
    inherited_inputs: list[BuildConcept],
    full_joins: list[BuildConcept] | None = None,
) -> dict[str, set[BuildDatasource | QueryDatasource | UnnestJoin]]:

    targets = targets or []
    concept_map: dict[str, set[BuildDatasource | QueryDatasource | UnnestJoin]] = (
        defaultdict(set)
    )
    full_addresses = {c.address for c in full_joins} if full_joins else set()
    inherited = {t.address for t in inherited_inputs}
    for input in inputs:
        # ``full_concepts`` is a property that rebuilds an address set each
        # call; bind it once instead of rescanning per output concept.
        full_addr = input.full_concepts
        for concept in input.output_concepts:
            # skip partials unless they are full join keys
            if (
                concept.address not in full_addr
                and concept.address not in full_addresses
            ):
                continue
            if (
                isinstance(input, QueryDatasource)
                and concept.address in input.hidden_concepts
            ):
                continue
            if concept.address in full_addresses or concept.address not in concept_map:
                concept_map[concept.address].add(input)

    # second loop, include partials
    for input in inputs:
        for concept in input.output_concepts:
            if concept.address not in inherited and not (
                concept.pseudonyms and any(s in inherited for s in concept.pseudonyms)
            ):
                continue
            if (
                isinstance(input, QueryDatasource)
                and concept.address in input.hidden_concepts
            ):
                continue
            if len(concept_map.get(concept.address, [])) == 0:
                concept_map[concept.address].add(input)
    # this adds our new derived metrics, which are not created in this CTE
    for target in targets:
        if target.address not in inherited:
            for input in inputs:
                for concept in input.output_concepts:
                    if (
                        concept.address != target.address
                        and target.address not in concept.pseudonyms
                    ):
                        continue
                    if (
                        isinstance(input, QueryDatasource)
                        and concept.address in input.hidden_concepts
                    ):
                        continue
                    concept_map[target.address].add(input)
            if concept_map.get(target.address):
                continue
            # an empty source means it is defined in this CTE
            concept_map[target.address] = set()
    return concept_map


def resolve_existence_map(
    inputs: Sequence[QueryDatasource | BuildDatasource],
    existence_concepts: list[BuildConcept],
) -> dict[str, set[BuildDatasource | QueryDatasource]]:
    existence_addresses = {c.address for c in existence_concepts}
    if not existence_addresses:
        return {}
    # A set a row parent also carries (`dx in x` beside a projected `x`) reads
    # from its own feeder: the row parent's column is the probing row's value,
    # not the set. First-wins resolution takes the feeders first. A set is a
    # relation whatever it holds, so a constant one is read off its feeder too.
    raw = _resolve_sourced_map(
        sorted(
            inputs,
            key=lambda s: not {c.address for c in s.output_concepts}
            <= existence_addresses,
        ),
        targets=[],
        inherited_inputs=existence_concepts,
    )
    return {
        address: {
            source
            for source in sources
            if isinstance(source, BuildDatasource | QueryDatasource)
        }
        for address, sources in raw.items()
        if address in existence_addresses
    }


def _row_reads_skip_set_feeders(
    source_map: dict[str, set[BuildDatasource | QueryDatasource | UnnestJoin]],
    inputs: Sequence[QueryDatasource | BuildDatasource],
    existence_concepts: list[BuildConcept],
    row_concepts: list[BuildConcept],
) -> None:
    """A set also read as a row value (`count(x ? c)` beside `y ? id in (x ?
    c)`) is computed on the row: its feeder is a subselect, not a column the
    FROM holds."""
    existence = {c.address for c in existence_concepts}
    if not existence:
        return
    feeders = {
        id(s) for s in inputs if {c.address for c in s.output_concepts} <= existence
    }
    for concept in row_concepts:
        sources = source_map.get(concept.address)
        if concept.address not in existence or not sources:
            continue
        kept = {s for s in sources if id(s) not in feeders}
        if len(kept) < len(sources):
            source_map[concept.address] = kept


def _partial_via_subset_member(
    c: BuildConcept,
    parents: list["StrategyNode"],
    subset_anchors: dict[str, set[str]],
) -> bool:
    """`c` no parent emits by its own address, read off a member declared a
    subset of it (`subset join b.id = k` emits k from b's b.id): k is only as
    complete as every parent binding that member."""
    providers = [
        (p, member)
        for member in c.pseudonyms
        if c.address in subset_anchors.get(member, ())
        for p in parents
        if member in p.output_lcl
    ]
    return bool(providers) and all(member in p.partial_lcl for p, member in providers)


def get_all_parent_partial(
    all_concepts: list[BuildConcept],
    parents: list["StrategyNode"],
    environment: BuildEnvironment,
) -> UniqueList[BuildConcept]:
    partial_addrs = [{x.address for x in p.partial_concepts} for p in parents]
    subset_anchors = environment.domain_graph.declared_subset_anchors()
    return unique(
        [
            c
            for c in all_concepts
            if (
                any(c.address in addrs for addrs in partial_addrs)
                and not _bound_complete_by_pseudonym(c, parents)
                and all(
                    c.address in p.partial_lcl
                    for p in parents
                    if c.address in p.output_lcl
                )
            )
            or (
                not any(c.address in p.output_lcl for p in parents)
                and _partial_via_subset_member(c, parents, subset_anchors)
            )
        ],
        "address",
    )


def _bound_complete_by_pseudonym(
    concept: BuildConcept, parents: list["StrategyNode"]
) -> bool:
    """A parent binds a pseudonym of `concept` complete: a `subset join`'s
    handle renders off the superset side's column."""
    return any(
        name in p.output_lcl and name not in p.partial_lcl
        for name in concept.pseudonyms
        for p in parents
    )


def _parent_partial(address: str, parents: list["StrategyNode"]) -> bool:
    emitting = [p for p in parents if address in p.output_lcl]
    return bool(emitting) and all(p.partial_rows(address) for p in emitting)


def _value_arguments(c: BuildConcept) -> list[BuildConcept]:
    # Grouping axes (`by`, `over`) only say which keys the output covers; a key
    # missing values pads at the join. The values aggregated are what a partial
    # population makes wrong.
    lineage = c.lineage
    if isinstance(lineage, BuildAggregateWrapper):
        return list(lineage.function.concept_arguments)
    if isinstance(lineage, (BuildNumberingWindowItem, BuildNavigationWindowItem)):
        return [
            arg
            for arg in lineage.concept_arguments
            if arg.address not in {o.address for o in lineage.over}
        ]
    return list(lineage.concept_arguments) if lineage else []


def _reads_partial(
    c: BuildConcept, parents: list["StrategyNode"], seen: dict[str, bool]
) -> bool:
    if c.address in seen:
        return seen[c.address]
    seen[c.address] = False
    if any(c.address in p.output_lcl for p in parents):
        result = _parent_partial(c.address, parents)
    else:
        result = any(_reads_partial(arg, parents, seen) for arg in _value_arguments(c))
    seen[c.address] = result
    return result


def get_computed_partial(
    all_concepts: list[BuildConcept], parents: list["StrategyNode"]
) -> list[BuildConcept]:
    """A concept this node computes, rather than reads from a parent, is as
    incomplete as its inputs: an aggregate or function of a partial input
    covers only the rows that input has."""
    seen: dict[str, bool] = {}
    return [
        c
        for c in all_concepts
        if c.lineage
        and not any(c.address in p.output_lcl for p in parents)
        and _reads_partial(c, parents, seen)
    ]


def get_all_parent_nullable(
    all_concepts: list[BuildConcept],
    parents: Sequence["StrategyNode | QueryDatasource | BuildDatasource"],
) -> UniqueList[BuildConcept]:
    """Accepts nodes or RESOLVED sources; only `nullable_concepts` is read.
    Prefer resolved sources where available: a node's attribute is a
    construction-time snapshot that grows at its first resolve."""
    for x in parents:
        if not x:
            raise ValueError(parents)
    nullable_addrs = [{x.address for x in p.nullable_concepts} for p in parents]
    return unique(
        [
            c
            for c in all_concepts
            if any(c.address in addrs for addrs in nullable_addrs)
            # a scalar derivation of a nullable input is itself nullable; infer
            # it at the computing node so address-based propagation carries it up
            or (
                propagates_argument_nulls(c)
                and any(
                    arg.address in addrs
                    for addrs in nullable_addrs
                    for arg in c.concept_arguments
                )
            )
        ],
        "address",
    )


def nullability_aliases(concept: BuildConcept) -> set[str]:
    """Every address a concept's nullability can arrive under: its own, its
    pseudonyms and, for a rowset handle, the body content it wraps (a handle
    is a new address over that content)."""
    aliases = concept.equivalent_addresses
    if (content := handle_content(concept)) is not None:
        aliases |= content.equivalent_addresses
    return aliases


def _visible_addresses(
    parents: Sequence["StrategyNode"],
) -> tuple[set[str], set[str]]:
    addresses: set[str] = set()
    canonical: set[str] = set()
    for parent in parents:
        for output in parent.usable_outputs:
            addresses.update(output.equivalent_addresses)
            canonical.add(output.canonical_address)
    return addresses, canonical


def _readable(concept: BuildConcept, visible: tuple[set[str], set[str]]) -> bool:
    # Two addresses with the same lineage render from the same SQL expression,
    # so a parent producing one satisfies the other.
    return concept.address in visible[0] or concept.canonical_address in visible[1]


def readable_outputs(parents: Sequence["StrategyNode"]) -> UniqueList[BuildConcept]:
    """Every parent output a child may take as input. A hidden output (a root
    scan's fallback column) qualifies only when some parent exposes it."""
    visible = _visible_addresses(parents)
    return unique(
        [o for p in parents for o in p.output_concepts if _readable(o, visible)],
        "address",
    )


def region_reads(node: "StrategyNode") -> frozenset[str]:
    """The region domains under `node`: the spans whose extension rows are
    rows of its stream. Two nodes can stand in for each other's columns only
    when they read the same regions: a derivation absent on a region is
    re-derived on the padded rows if it moves onto a stream that holds them,
    and a value the region carries is lost if it moves onto one that does not.

    A rowset boundary is a row source: what its body read is the body's, in
    the body's spelling; the regions the boundary holds are stamped on it in
    its reader's (`resolve_rowset`)."""
    out = node.region_spans
    if node.region_boundary:
        return out
    for parent in node.parents:
        # a resolved parent carries its own reads (`resolve`)
        resolved = parent.resolution_cache
        out |= resolved.region_spans if resolved else region_reads(parent)
    return out


StrategyNodeT = TypeVar("StrategyNodeT", bound="StrategyNode")


class StrategyNode:
    source_type = SourceType.ABSTRACT
    # A node that only projects or filters emits its parents' rows. Subclasses
    # that set this take their parents' grain when none was passed, rather than
    # deriving one from their own outputs; see `_default_grain`.
    inherits_parent_grain: bool = False
    # Only UnionNode carries a non-default combinator; it must be set at
    # construction so QueryDatasource.__post_init__ preserves arm order for
    # EXCEPT.
    set_operator: SetOperator = SetOperator.UNION_ALL
    # Set on the node a region domain group builds: the region's spans. It
    # contributes ROWS (the region's own members), so no sibling that renders
    # its columns can stand in for it. Copies keep it (`with_marks`).
    region_spans: frozenset[str] = frozenset()
    # `region_reads` stops here: a rowset boundary's regions are its own stamp
    region_boundary: bool = False
    # The group-graph group whose build produced this node; copies keep it.
    # Read by the plan trace only.
    origin_group: str | None = None
    # COUNT outputs an aggregate node renders DISTINCT
    # (`QueryDatasource.distinct_counts`); copies keep it.
    distinct_counts: frozenset[str] = frozenset()
    # aggregate outputs whose input grain is the group's own
    # (`QueryDatasource.at_grain_aggregates`); copies keep it.
    at_grain_aggregates: frozenset[str] = frozenset()
    # Each rollup output re-aggregated from a parent's partial under another
    # address (`QueryDatasource.partial_sources`); copies keep it.
    partial_sources: Mapping[str, BuildConcept] = MappingProxyType({})
    # Set on a node of a v4 `plan_source` result that groups datasource rows
    # (a scan deduplicated to the asked columns, a summary rollup); copies
    # keep it.
    grouped_at_source: bool = False

    def __init__(
        self,
        input_concepts: list[BuildConcept],
        output_concepts: list[BuildConcept],
        environment: BuildEnvironment,
        parents: list["StrategyNode"] | None = None,
        partial_concepts: list[BuildConcept] | None = None,
        rollup_concepts: list[BuildConcept] | None = None,
        nullable_concepts: list[BuildConcept] | None = None,
        depth: int = 0,
        conditions: BoolExpr | None = None,
        preexisting_conditions: BoolExpr | None = None,
        force_group: bool | None = None,
        grain: BuildGrain | None = None,
        hidden_concepts: set[str] | None = None,
        existence_concepts: list[BuildConcept] | None = None,
        ordering: BuildOrderBy | None = None,
    ):
        self.input_concepts: UniqueList[BuildConcept] = unique(
            input_concepts, "address"
        )
        self.output_concepts: UniqueList[BuildConcept] = unique(
            output_concepts, "address"
        )
        self.output_lcl = LooseBuildConceptList(concepts=self.output_concepts)

        self.environment = environment
        self.parents = parents or []
        self.resolution_cache: QueryDatasource | None = None
        # the padding verdict of the select this node was planned in: a body
        # resolved later, under its reader, still pads as its own select does
        self.pads = pads_allowed()

        self.nullable_concepts = nullable_concepts or get_all_parent_nullable(
            self.output_concepts, self.parents
        )
        self.ordering = ordering
        # Row limit applied at this node's output (rowset body `limit N`).
        # Attribute rather than an init param: only the rowset translation
        # wrapper sets it, and copy()/_resolve() thread it through.
        self.limit: int | None = None
        self.depth = depth
        self.conditions = conditions
        self._refine_nullable_for_conditions()
        self.grain = grain
        self.force_group = force_group
        # Set when this source's own group was deferred past a merge (so a
        # pushed WHERE could apply post-join); the merge must regroup to its
        # output grain or the deferred normalization is silently lost.
        self.group_deferred = False
        self.hidden_concepts = hidden_concepts or set()
        self.existence_concepts = existence_concepts or []
        self.preexisting_conditions = preexisting_conditions
        if self.conditions and not self.preexisting_conditions:
            self.preexisting_conditions = self.conditions
        elif (
            self.conditions
            and self.preexisting_conditions
            and self.conditions != self.preexisting_conditions
        ):
            self.preexisting_conditions = merge_conditions_and_dedup(
                self.conditions,
                self.preexisting_conditions,
            )
        self.partial_concepts: list[BuildConcept] = self.derive_partials(
            partial_concepts
        )
        self.rollup_concepts = rollup_concepts or []
        self.validate_inputs()

    def validate_inputs(self):
        if not self.parents:
            return
        visible = _visible_addresses(self.parents)
        missing = [x.address for x in self.input_concepts if not _readable(x, visible)]
        if missing:
            hidden = {h for x in self.parents for h in x.hidden_concepts}
            raise ValueError(
                f"Invalid input concepts to node! {missing} are missing non-hidden parent nodes; have {visible[0]} and hidden {hidden}"
            )

    def add_parents(self, parents: list["StrategyNode"]):
        self.parents += parents
        self.partial_concepts = self.derive_partials(None)
        return self

    def _refine_nullable_for_conditions(self) -> None:
        """Strip concepts from ``nullable_concepts`` that this node's own
        ``conditions`` null-rejects, so each node's nullability reflects its own
        rows and downstream nodes inherit that via ``get_all_parent_nullable``.

        After this refinement, absence from ``nullable_concepts`` conflates
        "never nullable" with "proven non-null by this node's own condition".
        Anything that reasons about the condition itself (e.g.
        ``StripRedundantNotNull``) must not treat absence as ground truth.
        """
        self.nullable_concepts = drop_proven_non_null(
            self.nullable_concepts, self.conditions
        )

    def derive_partials(
        self, partial_concepts: list[BuildConcept] | None = None
    ) -> list[BuildConcept]:
        for parent in self.parents:
            if not parent:
                raise SyntaxError("Unresolvable parent")

        # TODO: make this accurate
        if self.parents and partial_concepts is None:
            partials: list[BuildConcept] = get_all_parent_partial(
                self.output_concepts, self.parents, self.environment
            )
        elif partial_concepts is None:
            partials = []
        else:
            partials = partial_concepts
        if self.parents:
            partials = unique(
                partials + get_computed_partial(self.output_concepts, self.parents),
                "address",
            )
        self.partial_lcl = LooseBuildConceptList(concepts=partials)
        return partials

    def partial_rows(self, address: str) -> bool:
        """`address` is partial here because rows are missing, not because a
        `~` key column covers only some of its key's values."""
        if address not in self.partial_lcl:
            return False
        sources = [p for p in self.parents if address in p.output_lcl]
        return not sources or all(p.partial_rows(address) for p in sources)

    def add_output_concepts(
        self, concepts: list[BuildConcept], rebuild: bool = True, unhide: bool = True
    ):
        # nullability and partiality were computed at construction; keep them
        # current for post-construction outputs (a derived concept computed
        # over a nullable input is nullable wherever the input is; a column
        # every supplying parent binds partially stays partial)
        upstream_nullable = {x.address for x in self.nullable_concepts}
        for p in self.parents:
            upstream_nullable |= {x.address for x in p.nullable_concepts}
        nullable_addresses = {x.address for x in self.nullable_concepts}
        added: list[BuildConcept] = []
        for concept in concepts:
            if concept.address not in self.output_lcl.addresses and append_new(
                self.output_concepts, concept
            ):
                added.append(concept)
                if concept.address not in nullable_addresses and (
                    nullability_aliases(concept) & upstream_nullable
                    or (
                        propagates_argument_nulls(concept)
                        and any(
                            a.address in upstream_nullable
                            for a in concept.concept_arguments
                        )
                    )
                ):
                    self.nullable_concepts.append(concept)
                    nullable_addresses.add(concept.address)
            if unhide and concept.address in self.hidden_concepts:
                self.hidden_concepts.remove(concept.address)
        self.output_lcl = LooseBuildConceptList(concepts=self.output_concepts)
        if added and self.parents:
            self.partial_concepts = unique(
                self.partial_concepts
                + get_all_parent_partial(added, self.parents, self.environment)
                + get_computed_partial(added, self.parents),
                "address",
            )
            self.partial_lcl = LooseBuildConceptList(concepts=self.partial_concepts)
        if rebuild:
            self.rebuild_cache()
        return self

    def add_existence_concepts(
        self, concepts: list[BuildConcept], rebuild: bool = True
    ):
        for concept in concepts:
            if concept.address not in self.output_concepts:
                self.existence_concepts.append(concept)
        if rebuild:
            self.rebuild_cache()
        return self

    def set_output_concepts(
        self,
        concepts: UniqueList[BuildConcept],
        rebuild: bool = True,
        change_visibility: bool = True,
    ):
        if self.output_concepts == concepts:
            return self
        self.output_concepts = concepts
        if self.hidden_concepts and change_visibility:
            self.hidden_concepts = {
                x for x in self.hidden_concepts if x not in concepts
            }

        self.output_lcl = LooseBuildConceptList(concepts=self.output_concepts)

        if rebuild:
            self.rebuild_cache()
        return self

    def unhide_output_concepts(
        self, concepts: list[BuildConcept], rebuild: bool = True
    ):
        self.hidden_concepts = {x for x in self.hidden_concepts if x not in concepts}
        if rebuild:
            self.rebuild_cache()
        return self

    @property
    def usable_outputs(self) -> UniqueList[BuildConcept]:
        return assume_unique(
            [x for x in self.output_concepts if x.address not in self.hidden_concepts]
        )

    @property
    def logging_prefix(self) -> str:
        return "\t" * self.depth

    @property
    def all_concepts(self) -> UniqueList[BuildConcept]:
        return assume_unique([*self.output_concepts])

    def __repr__(self):
        concepts = self.all_concepts
        addresses = [c.address for c in concepts]
        contents = ",".join(sorted(addresses[:3]))
        if len(addresses) > 3:
            extra = len(addresses) - 3
            contents += f"...{extra} more"
        return f"{self.__class__.__name__}<{contents}>"

    def _default_grain(self, parent_sources: list[QueryDatasource]) -> BuildGrain:
        """The grain to declare when the planner passed none.

        A row-preserving node reports its parents' grain: claiming the grain of
        its own (possibly narrower) projection would read as already deduped,
        and consumers would skip the GROUP BY that makes it true.
        """
        if self.inherits_parent_grain and parent_sources and not self.force_group:
            # An existence feeder is read through a subselect: it rejects rows,
            # it never supplies them, so its grain is not part of ours.
            existence = {concept.address for concept in self.existence_concepts}
            inherited = BuildGrain()
            for source in parent_sources:
                supplied = {concept.address for concept in source.output_concepts}
                if existence and supplied <= existence:
                    continue
                inherited += source.grain
            if inherited.components:
                return inherited
        return BuildGrain.from_concepts(self.output_concepts)

    def _resolve(self) -> QueryDatasource:
        parent_sources = [p.resolve() for p in self.parents]

        grain = self.grain if self.grain else self._default_grain(parent_sources)
        source_map = resolve_concept_map(
            parent_sources,
            targets=self.output_concepts,
            inherited_inputs=self.input_concepts + self.existence_concepts,
        )
        _row_reads_skip_set_feeders(
            source_map,
            parent_sources,
            self.existence_concepts,
            self.input_concepts + self.output_concepts,
        )

        nullable = self._resolved_nullable(parent_sources)
        partials = self._resolved_partials(parent_sources)
        rollups = self._resolved_rollups(parent_sources)

        return QueryDatasource(
            input_concepts=self.input_concepts,
            output_concepts=self.output_concepts,
            datasources=[*parent_sources],
            source_type=self.source_type,
            set_operator=self.set_operator,
            source_map=source_map,
            existence_source_map=resolve_existence_map(
                parent_sources, self.existence_concepts
            ),
            joins=[],
            grain=grain,
            condition=self.conditions,
            partial_concepts=partials,
            rollup_concepts=rollups,
            nullable_concepts=nullable,
            force_group=self.force_group,
            hidden_concepts=self.hidden_concepts,
            ordering=self.ordering,
            limit=self.limit,
            base_datasource=parent_sources[0] if len(parent_sources) == 1 else None,
        )

    def _resolved_nullable(
        self, parent_sources: list[QueryDatasource]
    ) -> list[BuildConcept]:
        # Nullability is recomputed from the RESOLVED parents rather than the
        # construction-time snapshot: the parent NODE attribute only carries
        # join analysis after its first resolve, so copies built before and
        # after that resolve would otherwise plan differently. The node's own
        # condition refinement still applies on top.
        return drop_proven_non_null(
            unique(
                self.nullable_concepts
                + get_all_parent_nullable(self.output_concepts, parent_sources),
                "address",
            ),
            self.conditions,
        )

    def _resolved_partials(
        self, parent_sources: list[QueryDatasource]
    ) -> list[BuildConcept]:
        # Partiality likewise comes from the resolved parents: an output every
        # supplying parent binds partially stays partial through a projection.
        parent_partial = [
            (
                {c.address for c in p.partial_concepts},
                {c.address for c in p.output_concepts},
            )
            for p in parent_sources
        ]
        inherited_partials = [
            c
            for c in self.output_concepts
            if any(c.address in partial for partial, _ in parent_partial)
            and all(
                c.address in partial
                for partial, output in parent_partial
                if c.address in output
            )
        ]
        return unique(self.partial_concepts + inherited_partials, "address")

    def _resolved_rollups(
        self, parent_sources: list[QueryDatasource]
    ) -> list[BuildConcept]:
        # A projection over summary rows still holds them as partials, read
        # into an expression here or passed through.
        read_addresses = {c.address for c in self.output_concepts} | {
            c.address for c in self.input_concepts
        }
        return unique(
            self.rollup_concepts
            + [
                c
                for p in parent_sources
                for c in pending_rollups(p.rollup_concepts, p.grain)
                if c.address in read_addresses
            ],
            "address",
        )

    def rebuild_cache(self) -> QueryDatasource:
        self.output_lcl = LooseBuildConceptList(concepts=self.output_concepts)
        if not self.resolution_cache:
            return self.resolve()
        self.resolution_cache = None
        return self.resolve()

    def resolve(self) -> QueryDatasource:
        if self.resolution_cache:
            return self.resolution_cache
        with padding_scope(self.pads):
            qds = self._resolve()
        qds.region_spans = region_reads(self)
        self.resolution_cache = qds
        # Resolve-time nullability (outer-join null extension, ROLLUP padding) is
        # stamped on the QueryDatasource, but downstream nodes read the node
        # attribute; sync it back or joins on a null-extended column render a
        # plain `=` and silently drop rows.
        self.nullable_concepts = unique(
            self.nullable_concepts + list(qds.nullable_concepts), "address"
        )
        return qds

    def copy(self) -> "StrategyNode":
        node = self.__class__(
            input_concepts=list(self.input_concepts),
            output_concepts=list(self.output_concepts),
            environment=self.environment,
            parents=list(self.parents),
            partial_concepts=list(self.partial_concepts),
            rollup_concepts=list(self.rollup_concepts),
            nullable_concepts=list(self.nullable_concepts),
            depth=self.depth,
            conditions=self.conditions,
            preexisting_conditions=self.preexisting_conditions,
            force_group=self.force_group,
            grain=self.grain,
            hidden_concepts=set(self.hidden_concepts),
            existence_concepts=list(self.existence_concepts),
            ordering=self.ordering,
        )
        return self.with_marks(node)

    def with_marks(self, node: StrategyNodeT) -> StrategyNodeT:
        """Carry the state a copy keeps that a subclass constructor may not
        take, or that the planner set after construction."""
        node.limit = self.limit
        node.pads = self.pads
        node.grain = self.grain
        node.ordering = self.ordering
        node.hidden_concepts = set(self.hidden_concepts)
        node.nullable_concepts = list(self.nullable_concepts)
        node.rollup_concepts = list(self.rollup_concepts)
        node.region_spans = self.region_spans
        node.origin_group = self.origin_group
        node.distinct_counts = self.distinct_counts
        node.at_grain_aggregates = self.at_grain_aggregates
        node.partial_sources = self.partial_sources
        node.grouped_at_source = self.grouped_at_source
        return node


NodeJoin = Join[StrategyNode]
