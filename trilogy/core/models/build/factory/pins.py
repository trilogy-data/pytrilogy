"""A factory's state and what it reads before building a concept: the
select's pins, a concept's resolution grain, its keys and its grain."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Mapping
from dataclasses import replace as dc_replace
from datetime import date, datetime
from enum import Enum
from functools import cached_property
from typing import TYPE_CHECKING, Any, ClassVar, TypeGuard

from trilogy.constants import PRESENCE_PROBE_PREFIX
from trilogy.core.casts import cast_introduces_null
from trilogy.core.domain_graph import DomainGraph
from trilogy.core.domain_minting import assemble_full_graph
from trilogy.core.enums import (
    NULL_INTRODUCING_FUNCTIONS,
    NULL_STRICT_FUNCTIONS,
    AggregateGroupingMode,
    Derivation,
    FunctionType,
    JoinType,
    Modifier,
    Purpose,
)
from trilogy.core.grain_pin import (
    absorbs_null,
    expression_reads,
    grain_pin,
    inline_basic,
    is_null_absorbing,
    is_null_test,
    pin_keys,
    present_under,
    reads_nested_value,
    statement_graph,
)
from trilogy.core.models.author.concept import Concept, ConceptRef, Grain
from trilogy.core.models.author.conditions import WhereClause
from trilogy.core.models.author.functions import (
    AggregateGrouping,
    AggregateWrapper,
    Function,
    FunctionCallWrapper,
)
from trilogy.core.models.author.lineage import MultiSelectLineage, RowsetLineage
from trilogy.core.models.author.select_grain import raw_select_grain
from trilogy.core.models.build.concept import BuildConcept, BuildGrain
from trilogy.core.models.build.conditions import BuildParenthetical, BuildWhereClause
from trilogy.core.models.build.constants import (
    _constant_value,
    requires_concept_nesting,
)
from trilogy.core.models.build.datasource import BuildDatasource
from trilogy.core.models.build.functions import (
    BuildAggregateWrapper,
    BuildFilterItem,
    BuildFunction,
)
from trilogy.core.models.build.lineage import BuildMultiSelectLineage
from trilogy.core.models.build.rowsets import rowset_of
from trilogy.core.models.build.scope import JoinScope
from trilogy.core.models.core import DataType, ListWrapper, TupleWrapper
from trilogy.core.models.environment.environment import Environment

if TYPE_CHECKING:
    from trilogy.core.models.build.factory.factory import Factory


def _rowset_determines(
    graph: Any,
    concepts: Mapping[str, Concept],
    pseudonyms: Mapping[str, set[str]],
    determinants: set[str],
    target: str,
) -> bool:
    """The global FD closure, read within one rowset's rows at a time: it
    crosses rowsets only where a join pairs a column with its pseudonym:
    `t.tree_id` fixes `t.species`, the key `r` joins on, so `r.v0`; it fixes
    no `r.city`, though `tree_id` determines `city`."""
    known = set(determinants)
    while True:
        known |= {a for k in known for a in pseudonyms.get(k, ())}
        if target in known or graph.determines(
            _same_rowset(known, concepts, target), target
        ):
            return True
        new = {
            key
            for key in pseudonyms
            if key not in known
            and graph.determines(_same_rowset(known, concepts, key), key)
        }
        if not new:
            return False
        known |= new


def _fans_out_past(
    graph: Any,
    concepts: Mapping[str, Concept],
    pseudonyms: Mapping[str, set[str]],
    lineage: BuildAggregateWrapper,
    kept: set[str],
    address: str,
) -> bool:
    """`address` is another rowset's column than the one the aggregate reads,
    the `by` fixes no row of that rowset, and the rest of the `by` fixes the
    row of the aggregate's own: each group sharing the rest reads that one
    row, so grouped by `address` the value only repeats (`count(r.tree_id)` by
    `r.tree_id, t.w0`). Where the rest fixes no row of it, `address` splits
    its rows by their partners (`min(r.v0)` by `r.city, t.city`;
    `Rowsets.partner_column_splits_rows`)."""
    own = {rowset_of(c) for c in lineage.function.concept_arguments}
    other = rowset_of(concepts[address]) if address in concepts else None
    if other is None or len(own) != 1 or other in own or None in own:
        return False
    rest = kept - {address}
    return not all(
        _rowset_determines(graph, concepts, pseudonyms, kept, column)
        for column, concept in concepts.items()
        if rowset_of(concept) == other
    ) and all(
        _rowset_determines(graph, concepts, pseudonyms, rest, column)
        for column, concept in concepts.items()
        if rowset_of(concept) in own
    )


def _same_rowset(
    addresses: set[str], concepts: Mapping[str, Concept], target: str
) -> set[str]:
    name = rowset_of(concepts[target]) if target in concepts else None
    return {
        a
        for a in addresses
        if (rowset_of(concepts[a]) if a in concepts else None) == name
    }


MultiSelectBuildCache = dict[
    tuple[type, tuple[str, ...], tuple[tuple[str, str, JoinType], ...]],
    tuple[MultiSelectLineage, BuildMultiSelectLineage],
]


class FactoryPins:
    """A factory's state and what it reads before building a concept: the
    select's pins, a concept's resolution grain, its keys and its grain."""

    if TYPE_CHECKING:

        def build(self, base): ...

        def _build_concept(self, base: Concept) -> BuildConcept: ...

        def _build_grain_where(self, where: WhereClause) -> BuildWhereClause: ...

    def __init__(
        self,
        environment: Environment,
        local_concepts: dict[str, BuildConcept] | None = None,
        grain: Grain | None = None,
        pseudonym_map: dict[str, set[str]] | None = None,
        grain_build_cache: (
            dict[int, tuple[WhereClause, BuildWhereClause]] | None
        ) = None,
        canonical_build_cache: dict[tuple[str, frozenset], BuildConcept] | None = None,
        datasource_build_cache: dict[str, BuildDatasource] | None = None,
        scoped_joins: list[tuple[str, str, JoinType]] | None = None,
        aggregate_grain: Grain | None = None,
        select_grouping: AggregateGrouping | None = None,
        virtual_scope_salt: str | None = None,
        statement_concepts: Mapping[str, Concept] | None = None,
        join_scope: JoinScope | None = None,
        select_anchors: dict[str, frozenset[str]] | None = None,
        select_where: WhereClause | None = None,
        multi_select_build_cache: MultiSelectBuildCache | None = None,
    ):
        self.grain = grain or Grain()
        # Each output of the select this factory builds -> its row keys. A
        # NULL-absorbing expression resolves against them as a bare aggregate
        # resolves against the select grain (`grain_pin`). None outside a
        # select's projection and WHERE (a datasource's columns, a ROLLUP).
        self.select_anchors = select_anchors
        # the select's WHERE: a `complete where` it implies holds the whole
        # domain the pins are reasoned over (`statement_graph`)
        self.select_where = select_where
        self._pin_graph: tuple[DomainGraph, DomainGraph] | None = None
        self._present: set[str] | None = None
        # building a pin's own expression: it is evaluated on the select's row
        # already, so nothing inline in it is pinned again
        self._in_grain_pin = False
        self._pin_memo: dict[str, frozenset[str]] = {}
        # building an aggregate's input under its own `by` (see
        # `_build_aggregate_input`): a named absorbing read is inlined so it
        # pins to that `by`, never picking up the select's pin of its address
        self._by_scoped = False
        # Suffix for virtual concepts minted for CROSS-ROW expressions
        # (aggregates/windows/group-to). The WHERE-clause factory sets this so
        # an anonymous aggregate nested in a WHERE expression gets a DIFFERENT
        # address than the identical expression nested in a select output —
        # the two roles have different scopes (population gate vs
        # WHERE-filtered projection) and one address can only carry one value.
        # Row-invariant virtuals (scalar functions, filter items) stay
        # unsalted: sharing them is correct and desirable.
        self.virtual_scope_salt = virtual_scope_salt
        # the statement's own names, as authored: the WHERE's factory builds
        # those it reads in its own scope
        self.statement_concepts = statement_concepts or {}
        # Grain at which a bare (no explicit `by`) aggregate resolves, when it
        # differs from `self.grain`. Used by the WHERE-clause factory: WHERE runs
        # at row grain (`self.grain = Grain()`) for plain predicates, but an
        # aggregate condition must co-grain to the SELECT grain (like HAVING)
        # rather than collapsing to a global scalar. None => use `self.grain`.
        self.aggregate_grain = aggregate_grain
        # SELECT-level `by rollup/cube/grouping sets` spec of the select whose
        # projection scope this factory builds. Applied to every un-pinned
        # aggregate at materialization — the select-scoped moment — so shared
        # authoring definitions never carry (or leak) the spec.
        self.select_grouping = select_grouping
        self.environment = environment
        self._adopt_join_scope(
            JoinScope.matching(join_scope, environment, scoped_joins, pseudonym_map)
        )
        self._init_build_caches(
            local_concepts,
            grain_build_cache,
            canonical_build_cache,
            datasource_build_cache,
            multi_select_build_cache,
        )
        self.build_grain = self.build(self.grain) if self.grain else None
        # Addresses currently mid-build, in dependency order. Used to expand a
        # self-referential metric out of an abstract aggregate's resolution
        # grain (see `_abstract_resolution_grain`).
        self._building: list[str] = []
        self._stored_averages: set[tuple[str, ...]] | None = None

    def _adopt_join_scope(self, join_scope: JoinScope) -> None:
        # Build-scoped joins (query JOIN clauses plus environment MERGE
        # statements — the same relation declared at different scopes, resolved
        # identically) relate two key concepts. TWO mechanisms do this, split by
        # JOIN SEMANTICS (not by key kind — a root-keyed FULL still needs
        # coalesce):
        #
        #   * SUBSTITUTION (scoped_merge_map -> `_build_concept` swap): the
        #     source address is replaced by its canonical target everywhere
        #     (refs, grain components, datasource column bindings). Correct ONLY
        #     when the key equality holds on EVERY output row, so one logical key
        #     can render from one physical column: the FULL canonical-key
        #     registry and dependent-grain collapse.
        #
        #   * IDENTITY + pseudonym + coalesce (scoped_merge_sources +
        #     scoped_outer_identity_sources, coalesced at the merge node): the
        #     collapsed-away key keeps its OWN address and a pseudonym back to the
        #     canonical, and the merge node coalesces the distinct physical
        #     columns. Required when the correspondence MAY be ABSENT on some
        #     rows (LEFT / FULL across distinct columns), where the output key is
        #     a row-by-row `coalesce` of both columns and substitution — having
        #     destroyed one column — could not represent it.
        #
        # ROOT OUTER keys stay on the identity path end-to-end: a
        # binding-keyed OUTER source (scoped_outer_identity_sources, below)
        # keeps its own binding instead of substituting to the canonical, so
        # the FULL coalesce spans both members regardless of which side is
        # projected (pinned in tests/test_scoped_join_permutations.py).
        # scoped_partial_sources marks the LEFT-join side whose datasource
        # binding must be partial.
        # Read-only facade over the shared scope: the registries below are the
        # scope's, aliased here because every build path already spells them
        # `self.<name>`.
        self.join_scope = join_scope
        self.scoped_joins = join_scope.scoped_joins
        self.domain_graph = join_scope.domain_graph
        self.scoped_merge_map = join_scope.scoped_merge_map
        self._merge_token = join_scope.merge_token
        self.scoped_partial_sources = join_scope.scoped_partial_sources
        self.scoped_merge_sources_by_target = join_scope.scoped_merge_sources_by_target
        self.scoped_rowset_outer_sources = join_scope.scoped_rowset_outer_sources
        self.scoped_rowset_outer_targets = join_scope.scoped_rowset_outer_targets
        self.scoped_key_merge_map = join_scope.scoped_key_merge_map
        self.scoped_merge_sources = join_scope.scoped_merge_sources
        self.scoped_outer_identity_sources = join_scope.scoped_outer_identity_sources
        self.pseudonym_map = join_scope.pseudonym_map
        self._source_identity_addresses: set[str] = set()

    def _init_build_caches(
        self,
        local_concepts: dict[str, BuildConcept] | None,
        grain_build_cache: dict[int, tuple[WhereClause, BuildWhereClause]] | None,
        canonical_build_cache: dict[tuple[str, frozenset], BuildConcept] | None,
        datasource_build_cache: dict[str, BuildDatasource] | None,
        multi_select_build_cache: MultiSelectBuildCache | None,
    ) -> None:
        self.local_concepts: dict[str, BuildConcept] = (
            {} if local_concepts is None else local_concepts
        )
        # the statement's own concepts, before any side-effect build joins them
        self._statement_locals = frozenset(self.local_concepts)
        self.local_non_build_concepts: dict[str, Concept] = {}
        # Environment-materialization footprint recording (see EnvBaseline):
        # while set, every `local_concepts` lookup name is added to
        # `_env_footprint` and every write name to `_env_writes`.
        self._env_footprint: set[str] | None = None
        self._env_writes: set[str] | None = None
        # Private: its key (address, canonical name, grain) omits the build
        # context (scoped joins, anchors, scope salt), so sharing it across
        # factories hands one context's concepts to another.
        self.build_cache: dict[str, BuildConcept] = {}
        # Cross-factory cache of built grain wheres keyed on id(where_clause),
        # valued (where_clause, BuildWhereClause); see `_build_grain`. Same
        # lifecycle as the other caches — propagated to sub-factories.
        self.grain_build_cache: dict[int, tuple[WhereClause, BuildWhereClause]] = (
            {} if grain_build_cache is None else grain_build_cache
        )
        # Cache of BuildConcepts for "grain-stable" base concepts (no lineage
        # + explicit grain). Their BuildConcept is determined entirely by the
        # source Concept + env state and so is identical across every factory
        # in the call tree, regardless of the factory's grain context. Keyed
        # by (base.address, merge token): the grain normalizes through the
        # scoped merges. Lifetime is one get_query_node call — created by
        # the caller and threaded through.
        self.canonical_build_cache: dict[tuple[str, frozenset], BuildConcept] = (
            {} if canonical_build_cache is None else canonical_build_cache
        )
        # Cache of fully-built BuildDatasources. A datasource builds with its
        # own fixed grain and an empty local-concept scope, so the result is a
        # pure function of (Datasource, environment) — safe to reuse across
        # every sub-select in a resolution.
        self.datasource_build_cache: dict[str, BuildDatasource] = (
            {} if datasource_build_cache is None else datasource_build_cache
        )
        # Cross-factory cache of built multi-select lineages; see
        # `_build_multi_select_lineage`. Same lifecycle as the caches above.
        self.multi_select_build_cache: MultiSelectBuildCache = (
            {} if multi_select_build_cache is None else multi_select_build_cache
        )
        # Per-grain column-build scopes shared by the datasources this factory
        # builds (see `_datasource_local_scope`).
        self._datasource_scopes: dict[tuple, dict[str, BuildConcept]] = {}
        # One scope factory per rowset whose columns this factory builds; the
        # entry holds the rowset alive, so its id cannot be reused.
        self._rowset_factories: dict[int, tuple[RowsetLineage, Factory]] = {}

    def _stored_average_of_parts(self, base: Concept) -> Concept:
        """An `avg` some datasource stores the `sum` and `count` of, as their
        quotient, so the planner answers it from the stored parts."""
        lineage = base.lineage
        if not (
            isinstance(lineage, AggregateWrapper)
            and lineage.function.operator == FunctionType.AVG
        ):
            return base
        from trilogy.core.average_parts import (
            average_of_parts,
            is_stored_average,
            stored_average_arguments,
        )
        from trilogy.core.construction.concepts import arbitrary_to_concept

        if self._stored_averages is None:
            self._stored_averages = stored_average_arguments(self.environment)
        if not is_stored_average(lineage, self._stored_averages):
            return base
        return arbitrary_to_concept(
            average_of_parts(lineage, self.environment),
            environment=self.environment,
            namespace=base.namespace,
            name=base.name,
            metadata=base.metadata,
        )

    def _build_keys(self, keys: set[str] | None) -> set[str] | None:
        if keys is None:
            return None
        if not self.scoped_key_merge_map:
            return keys
        return {self.scoped_key_merge_map.get(key, key) for key in keys}

    # Resolved build implementations keyed by input type. singledispatchmethod
    # is too heavy for a method called hundreds of thousands of times per parse:
    # its __get__ rebuilds a wrapper (via update_wrapper) on every access, and
    # dispatch() does a weakref-cache lookup. We keep singledispatch only for
    # registration/MRO resolution and cache the result on first sight.
    _build_impl_cache: ClassVar[dict[type, Any]] = {}

    def _pin_keys(self, expr: Any, owner: str | None) -> frozenset[str]:
        if not self.select_anchors:
            return frozenset()
        return pin_keys(
            expr,
            owner,
            self.select_anchors,
            self.environment,
            self._statement_graph(),
            self._named_pin_keys,
        )

    def _statement_graph(self) -> DomainGraph:
        full = assemble_full_graph(self.environment, self.domain_graph)
        if self._pin_graph is None or self._pin_graph[0] is not full:
            self._pin_graph = (
                full,
                statement_graph(full, self.select_where, self.environment),
            )
        return self._pin_graph[1]

    def _named_pin_keys(self, address: str) -> frozenset[str]:
        known = self._pin_memo.get(address)
        if known is None:
            self._pin_memo[address] = frozenset()  # a cycle pins nothing
            concept = self.environment.concepts[address]
            known = self._pin_memo[address] = self._pin_keys(concept.lineage, address)
        return known

    def _grain_pinned(self, base: Concept) -> Concept:
        """A row expression read by a select, pinned to the select's keys like
        a bare aggregate where it absorbs NULLs or reads a value that does
        (see `grain_pin`)."""
        if (
            base.derivation != Derivation.BASIC
            or base.lineage is None
            or PRESENCE_PROBE_PREFIX in base.name
            or (
                isinstance(base.lineage, Function)
                and base.lineage.operator == FunctionType.GRAIN_PIN
            )
        ):
            return base
        if is_null_test(base.lineage) and self._holds(base.lineage.left):
            return base
        keys = self._pin_keys(base.lineage, base.address)
        if not keys:
            return base
        lineage = inline_basic(base.lineage, self.environment)
        return dc_replace(base, lineage=grain_pin(lineage, keys, self.environment))

    def _holds(self, tested: Any) -> bool:
        """The select's WHERE keeps no row lacking `tested`."""
        if self._present is None:
            self._present = present_under(self.select_where, self.environment)
        return isinstance(tested, ConceptRef) and tested.address in self._present

    def _pins_inline_tree(self, expr: Any) -> bool:
        return absorbs_null(expr) and bool(self._pin_keys(expr, None))

    def _pins_inline(self, expr: Any) -> TypeGuard[Function]:
        """An inline NULL-absorbing expression the select pins: it builds as
        its own concept, as an inline aggregate does."""
        return (
            not self._in_grain_pin
            and is_null_absorbing(expr)
            and not (is_null_test(expr) and self._holds(expr.left))
            and bool(self._pin_keys(expr, None))
        )

    def _defaults_a_member(self, expr: Any) -> TypeGuard[Function]:
        """An inline NULL-absorbing value, itself or through a value it names,
        of a key some rows name no member of (`coalesce(weight, 1)`, of a
        `?supplier_id`): it builds as its own concept, so the plan can compute
        it on the rows that do (`group_parent_members`)."""
        if not isinstance(expr, Function) or not self._unnamed_keys:
            return False
        value = inline_basic(expr, self.environment)
        return (
            absorbs_null(value)
            and not reads_nested_value(value)
            and any(
                key in self._unnamed_keys
                for address in expression_reads(value)
                if (read := self.environment.concepts.get(address)) is not None
                for key in read.keys or ()
            )
        )

    @cached_property
    def _unnamed_keys(self) -> frozenset[str]:
        """Keys a source binds nullable. One declared nullable has NULL among
        its members."""
        concepts = self.environment.concepts
        return frozenset(
            column.concept.address
            for datasource in self.environment.datasources.values()
            for column in datasource.columns
            if Modifier.NULLABLE in column.modifiers
            and column.concept.address in concepts
            and concepts[column.concept.address].purpose == Purpose.KEY
            and Modifier.NULLABLE not in concepts[column.concept.address].modifiers
        )

    def _nests(self, expr: Any) -> Any:
        """`expr` if it builds as its own concept: an aggregate, window or
        filter, or an inline NULL-absorbing expression the select pins. A
        compared row expression is read on the joined rows: only a value it
        nests is built off them (127570)."""
        nested = requires_concept_nesting(expr)
        if nested is None and reads_nested_value(expr) and self._pins_inline(expr):
            return expr
        return nested

    def _fd_minimal_lineage(self, lineage: Any) -> Any:
        """An aggregate's `by` less every member the rest functionally
        determine, so `count(id) by order.id` and the same count pinned at
        `Grain<order.id, customer.region>` are one concept: one lineage, one
        grain, and one canonical name to every canonical-keyed lookup (a
        summary table's column, above all). The planner carries a determined
        column beside the aggregate where that is the cheaper read
        (`GroupBucket.grain_riders`)."""
        if not isinstance(lineage, BuildAggregateWrapper) or len(lineage.by) < 2:
            return lineage
        # A ROLLUP/CUBE key is a subtotal level, not only a grouping key.
        if self.select_grouping is not None:
            return lineage
        # Statement joins declare SUBSET/INCOMPARABLE, never EQUAL, so the
        # closure is the same for a datasource column and a query's concept.
        graph = assemble_full_graph(self.environment, self.domain_graph)
        paired = defaultdict(set)
        for source, target, _ in self.scoped_joins:
            paired[source].add(target)
            paired[target].add(source)
        for c in lineage.by:
            paired[c.address] |= c.pseudonyms
        concepts = self.environment.concepts
        kept = {c.address for c in lineage.by}
        # a padded join key is no function of its side's columns (`r.species`
        # is NULL where `r.tree_form` is `t`'s), so it stays in the `by`
        padded = self.domain_graph.coalescing_relation_members() | (
            self.domain_graph.subset_sources() & set(paired)
        )
        for address in sorted(kept - padded):
            rest = kept - {address}
            if graph.determines(rest, address) and (
                _rowset_determines(graph, concepts, paired, rest, address)
                or _fans_out_past(graph, concepts, paired, lineage, kept, address)
            ):
                kept.discard(address)
        if len(kept) == len(lineage.by):
            return lineage
        return dc_replace(lineage, by=[c for c in lineage.by if c.address in kept])

    def _abstract_resolution_grain(self) -> Grain:
        """Factory grain for resolving an abstract aggregate, with any metric
        that is currently mid-build (an ancestor on the build stack) replaced by
        its own grain keys.

        A selected aggregate is a grain component, so the factory grain can
        contain a metric. Resolving an abstract sub-aggregate of that metric
        against the raw grain would group it by — and rebuild — the metric,
        recursing. Expanding only on-stack metrics scopes the fix to true
        self-references: a metric used purely as a grouping dimension (e.g. the
        q13 ``count(x) by y`` distribution) is never an ancestor here, so its
        resolution is unchanged.
        """
        grain = self.aggregate_grain if self.aggregate_grain is not None else self.grain
        building = set(self._building)
        if not (building & grain.components):
            return grain
        out: list[str] = []
        seen: set[str] = set()
        for component in grain.component_order:
            self._expand_building_metric(component, building, out, seen)
        return Grain(components=set(out), component_order=out)

    def _expand_building_metric(
        self, addr: str, building: set[str], out: list[str], seen: set[str]
    ) -> None:
        if addr in seen:
            return
        seen.add(addr)
        concept = self.environment.concepts.get(addr)
        if (
            addr in building
            and concept is not None
            and concept.purpose == Purpose.METRIC
            and concept.grain.components
        ):
            for component in concept.grain.component_order:
                self._expand_building_metric(component, building, out, seen)
        elif addr not in out:
            out.append(addr)

    def _apply_select_grouping_to_resolved(
        self, base: Concept, new_lineage: Any
    ) -> Any:
        """Stamp the select-level grouping spec onto a just-resolved bare
        aggregate. ``get_select_grain_and_keys`` fills an un-pinned aggregate's
        ``by`` from the resolution grain, so bare-ness is judged on the ORIGINAL
        lineage: a user-pinned ``sum(x) by a, b`` stays its own standard pass.
        Inferred-key specs (``by rollup ()``) keep the resolved grain as keys."""
        spec = self.select_grouping
        if spec is None or not isinstance(new_lineage, AggregateWrapper):
            return new_lineage
        if new_lineage.grouping != AggregateGroupingMode.STANDARD:
            return new_lineage
        original = (
            base.lineage.content
            if isinstance(base.lineage, FunctionCallWrapper)
            else base.lineage
        )
        if isinstance(original, AggregateWrapper) and original.by:
            return new_lineage
        return AggregateWrapper(
            function=new_lineage.function,
            by=list(spec.by) if spec.by else list(new_lineage.by),
            grouping=spec.mode,
            grouping_sets=[list(g) for g in spec.grouping_sets],
        )

    def _raw_select_grain(self) -> list[ConceptRef] | None:
        """`raw_select_grain`, when it differs from the select grain."""
        raw = raw_select_grain(self.grain, self.environment)
        if raw == list(self.grain.component_order):
            return None
        return [c.reference for a in raw if (c := self.environment.concepts.get(a))]

    def _null_free_set(self, member: Any) -> bool:
        """Whether a membership set holds no NULL member: values of a ROOT
        column no binding makes nullable, narrowed by filters, under functions
        NULL exactly when an argument is. A filter's padding NULL is no member
        (the set is the values where it holds), so a NULL there only marks a
        row the filter dropped. Membership matches by identity, so only over
        such a set does `x in S` reject a NULL `x`."""
        if isinstance(member, BuildParenthetical):
            return self._null_free_set(member.content)
        if isinstance(member, BuildFilterItem):
            return self._null_free_set(member.content)
        if isinstance(member, (ListWrapper, TupleWrapper)):
            return all(self._null_free_set(x) for x in member)
        if isinstance(member, (int, float, str, bool, date, datetime, Enum, DataType)):
            return True
        if isinstance(member, BuildConcept):
            if member.derivation in (
                Derivation.FILTER,
                Derivation.BASIC,
                Derivation.CONSTANT,
                Derivation.UNNEST,
            ):
                return self._null_free_set(member.lineage)
            if member.derivation != Derivation.ROOT or member.is_nullable:
                return False
            return not any(
                col.concept.address == member.address
                and Modifier.NULLABLE in col.modifiers
                for ds in self.environment.datasources.values()
                for col in ds.columns
            )
        if isinstance(member, BuildFunction):
            if member.operator == FunctionType.UNNEST:
                # an array column's elements may be NULL whatever the column
                # is; only a literal array's are known
                return all(
                    isinstance(
                        array := _constant_value(arg), (ListWrapper, TupleWrapper)
                    )
                    and self._null_free_set(array)
                    for arg in member.arguments
                )
            if member.operator == FunctionType.CAST and cast_introduces_null(
                list(member.arguments)
            ):
                return False
            return (
                member.operator == FunctionType.CONSTANT
                or member.operator in NULL_STRICT_FUNCTIONS
                and member.operator not in NULL_INTRODUCING_FUNCTIONS
            ) and all(self._null_free_set(arg) for arg in member.arguments)
        return False

    def _presence_probe_member(self, address: str, eligible: set[str]) -> str | None:
        """The join-key member a null-test operand names, or None.

        The operand is not always the member's own address: a SELECT that
        renames it (`this_year.sk as sk`) rewrites the clause onto the alias,
        which is a BASIC of its own and never a group member (TPC-DS q77).
        ALIAS is value identity, so the null test means the same thing on
        either spelling — walk the chain back to the member."""
        seen: set[str] = set()
        while address not in eligible:
            if address in seen:
                return None
            seen.add(address)
            concept = self.environment.concepts.get(address)
            lineage = concept.lineage if concept is not None else None
            if (
                not isinstance(lineage, Function)
                or lineage.operator != FunctionType.ALIAS
                or len(lineage.concept_arguments) != 1
            ):
                return None
            address = lineage.concept_arguments[0].address
        return address

    def _build_grain(self, base: Grain) -> BuildGrain:
        # Only the built where is cached across factories sharing this cache
        # (a function of the where object and environment); components depend
        # on this factory's scoped merges, so they normalize per call. The
        # entry holds the source where alive, so its id cannot be reused.
        where = base.where_clause
        built_where = None
        if where:
            cached = self.grain_build_cache.get(id(where))
            if cached is None:
                cached = self.grain_build_cache[id(where)] = (
                    where,
                    self._build_grain_where(where),
                )
            built_where = cached[1]
        return BuildGrain(
            components=self._normalize_grain_components(base.components),
            where_clause=built_where,
        )

    def _normalize_grain_components(self, components) -> set[str]:
        # Collapse any merged-away source grain key to its canonical target
        # (the build-time equivalent of a global merge rewriting the grain), so
        # dependents of a scoped-merge source group on the single canonical key.
        normalized: set[str] = set()
        env_concepts = self.environment.concepts
        for c in components:
            if c in self.scoped_merge_map:
                normalized.add(self.scoped_merge_map[c])
            elif c in env_concepts:
                normalized.add(env_concepts[c].address)
            else:
                normalized.add(c)
        return normalized

    def _datasource_local_scope(self, grain: Grain) -> dict[str, BuildConcept]:
        """The local-concept scope a datasource's columns build in. A column
        build is a function of (concept, datasource grain, environment, join
        scope) alone: no select overlay, grouping spec or scope salt reaches
        a datasource factory. So every datasource under this factory that
        declares the same grain shares one scope, exactly as the concept units
        of one materialization share the top factory's, and a derived concept
        that many same-grain sources bind (a shared dedup lineage bound by a
        published target per city) builds once instead of once per source."""
        key = (
            frozenset(grain.components),
            id(grain.where_clause) if grain.where_clause else None,
        )
        scope = self._datasource_scopes.get(key)
        if scope is None:
            scope = self._datasource_scopes[key] = {}
        return scope
