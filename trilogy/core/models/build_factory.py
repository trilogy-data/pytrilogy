"""Building an author model into its build twin (`Factory`)."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Mapping
from dataclasses import replace as dc_replace
from datetime import date, datetime
from decimal import Decimal
from enum import Enum
from functools import singledispatchmethod
from typing import Any, ClassVar, TypeGuard

from trilogy.constants import PRESENCE_PROBE_PREFIX, MagicConstants
from trilogy.core.casts import cast_introduces_null
from trilogy.core.constants import ALL_ROWS_ADDRESS
from trilogy.core.domain_graph import DomainGraph
from trilogy.core.domain_minting import assemble_full_graph
from trilogy.core.enums import (
    NULL_INTRODUCING_FUNCTIONS,
    NULL_STRICT_FUNCTIONS,
    AggregateGroupingMode,
    ComparisonOperator,
    DatasourceState,
    DatePart,
    Derivation,
    FunctionClass,
    FunctionType,
    Granularity,
    JoinType,
    Modifier,
    Ordering,
    Purpose,
)
from trilogy.core.exceptions import InvalidSyntaxException
from trilogy.core.grain_pin import (
    absorbs_null,
    by_anchors,
    grain_pin,
    inline_basic,
    is_null_absorbing,
    pin_keys,
    reads_nested_value,
    statement_graph,
)
from trilogy.core.models.author import (
    AggregateGrouping,
    AggregateWrapper,
    AlignClause,
    AlignItem,
    ArgBinding,
    Between,
    CaseElse,
    CaseSimpleWhen,
    CaseWhen,
    Comparison,
    Concept,
    ConceptRef,
    Conditional,
    DeriveClause,
    DeriveItem,
    FilterItem,
    FuncArgs,
    Function,
    FunctionCallWrapper,
    Grain,
    HavingClause,
    MultiSelectLineage,
    NavigationWindowItem,
    NumberingWindowItem,
    OrderBy,
    OrderItem,
    Parenthetical,
    RollupSelectLineage,
    RowsetItem,
    RowsetLineage,
    SelectLineage,
    SubqueryItem,
    SubselectComparison,
    SubselectItem,
    UndefinedConcept,
    UnionSelectLineage,
    WhereClause,
    WindowItem,
    raw_select_grain,
)
from trilogy.core.models.build import (
    BoolExpr,
    BuildAggregateWrapper,
    BuildAlignClause,
    BuildAlignItem,
    BuildBetween,
    BuildCaseElse,
    BuildCaseSimpleWhen,
    BuildCaseWhen,
    BuildComparison,
    BuildConcept,
    BuildConditional,
    BuildDeriveClause,
    BuildDeriveItem,
    BuildExpr,
    BuildFilterItem,
    BuildFunction,
    BuildGrain,
    BuildHavingClause,
    BuildMultiSelectLineage,
    BuildNavigationWindowItem,
    BuildNumberingWindowItem,
    BuildOrderBy,
    BuildOrderItem,
    BuildParamaterizedConceptReference,
    BuildParenthetical,
    BuildRollupSelectLineage,
    BuildRowsetItem,
    BuildRowsetLineage,
    BuildSelectLineage,
    BuildSubselectComparison,
    BuildSubselectItem,
    BuildUnionSelectLineage,
    BuildWhereClause,
    generate_concept_name,
)
from trilogy.core.models.build_constants import (
    FOLDED_SCALARS,
    _bare_constant,
    _constant_bool_comparison,
    _constant_value,
    _fold_literal_comparison,
    is_constant,
    materialize_constant,
    requires_concept_nesting,
)
from trilogy.core.models.build_datasource import BuildColumnAssignment, BuildDatasource
from trilogy.core.models.build_rowsets import rowset_of
from trilogy.core.models.build_scope import EnvBaseline, EnvUnit, JoinScope
from trilogy.core.models.core import (
    ArrayType,
    DataType,
    EnumType,
    ListWrapper,
    MapType,
    MapWrapper,
    NumericType,
    StructType,
    TraitDataType,
    TupleWrapper,
    ValidatedType,
    arg_to_datatype,
)
from trilogy.core.models.datasource import ColumnAssignment, Datasource
from trilogy.core.models.environment import Environment
from trilogy.utility import string_to_hash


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


def _is_row_array_membership(left: Any, right: Any) -> bool:
    """`x in <list concept>` tests the list on x's own row, not every list's
    members: a row-level comparison, not an existence set."""
    return (
        isinstance(right, BuildConcept)
        and isinstance(right.datatype, ArrayType)
        and not isinstance(arg_to_datatype(left), ArrayType)
    )


def _is_cross_row_instantiation(arg: Any) -> bool:
    """True when the virtual concept minted for ``arg`` computes across the
    visible row set (aggregate/window/group-to), so its value differs by scope
    and must not share an address across the WHERE/select factories. Scalar
    functions and filter items are row-invariant — shared addresses are fine."""
    if isinstance(arg, FunctionCallWrapper):
        return _is_cross_row_instantiation(arg.content)
    if isinstance(arg, (AggregateWrapper, NumberingWindowItem, NavigationWindowItem)):
        return True
    return isinstance(arg, Function) and arg.operator == FunctionType.GROUP


MultiSelectBuildCache = dict[
    tuple[type, tuple[str, ...], tuple[tuple[str, str, JoinType], ...]],
    tuple[MultiSelectLineage, BuildMultiSelectLineage],
]


class Factory:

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
        join_scope = JoinScope.matching(
            join_scope, environment, scoped_joins, pseudonym_map
        )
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
        self.build_grain = self.build(self.grain) if self.grain else None
        # Addresses currently mid-build, in dependency order. Used to expand a
        # self-referential metric out of an abstract aggregate's resolution
        # grain (see `_abstract_resolution_grain`).
        self._building: list[str] = []
        self._stored_averages: set[tuple[str, ...]] | None = None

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
        from trilogy.parsing.common import arbitrary_to_concept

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

    def instantiate_concept(
        self,
        arg: (
            AggregateWrapper
            | FunctionCallWrapper
            | WindowItem
            | FilterItem
            | Function
            | ListWrapper
            | MapWrapper
            | float
            | str
            | date
        ),
    ) -> tuple[Concept, BuildConcept]:
        from trilogy.parsing.common import arbitrary_to_concept, generate_concept_name

        name = generate_concept_name(arg)
        salted = bool(self.virtual_scope_salt) and _is_cross_row_instantiation(arg)
        if salted:
            name = f"{name}_{self.virtual_scope_salt}"
        if self._env_footprint is not None:
            self._env_footprint.add(name)
        if name in self.local_concepts and name in self.local_non_build_concepts:
            # if we already have this concept, return it
            return self.local_non_build_concepts[name], self.local_concepts[name]
        new = arbitrary_to_concept(
            arg,
            environment=self.environment,
            name=name if salted else None,
        )
        built = self._build_concept(new)
        self.local_concepts[name] = built
        if self._env_writes is not None:
            self._env_writes.add(name)
        self.local_non_build_concepts[name] = new
        return new, built

    # Resolved build implementations keyed by input type. singledispatchmethod
    # is too heavy for a method called hundreds of thousands of times per parse:
    # its __get__ rebuilds a wrapper (via update_wrapper) on every access, and
    # dispatch() does a weakref-cache lookup. We keep singledispatch only for
    # registration/MRO resolution and cache the result on first sight.
    _build_impl_cache: ClassVar[dict[type, Any]] = {}

    def build(self, base):
        impl = Factory._build_impl_cache.get(base.__class__)
        if impl is None:
            impl = Factory.__dict__["_build_dispatch"].dispatcher.dispatch(
                base.__class__
            )
            Factory._build_impl_cache[base.__class__] = impl
        return impl(self, base)

    @singledispatchmethod
    def _build_dispatch(self, base):
        raise NotImplementedError(f"Cannot build {type(base)}")

    @_build_dispatch.register
    def _(
        self,
        base: (
            # int is NOT redundant with float here: singledispatch reads this
            # union at runtime to register the int handler (bool via subclass).
            # Collapsing `int | float` to `float` is a type-checker-only
            # equivalence; it drops `int` from the registry and every
            # int/bool literal raises `Cannot build <class 'int'>`.
            int
            | str
            | float
            | Decimal
            | list
            | date
            | TupleWrapper
            | ListWrapper
            | MagicConstants
            | MapWrapper
            | DataType
            | DatePart
            | NumericType
        ),
    ) -> (
        int
        | str
        | float
        | Decimal
        | list
        | date
        | TupleWrapper
        | ListWrapper
        | MagicConstants
        | MapWrapper
        | DataType
        | DatePart
        | NumericType
    ):
        return self._build_primitive(base)

    def _build_primitive(self, base):
        if isinstance(base, MapWrapper):
            return MapWrapper(
                {k: self.build(v) for k, v in base.items()},
                key_type=base.key_type,
                value_type=base.value_type,
            )
        if isinstance(base, ListWrapper):
            return ListWrapper([self.build(v) for v in base], type=base.type)
        return base

    @_build_dispatch.register
    def _(self, base: None) -> None:
        return base

    @_build_dispatch.register
    def _(self, base: Function) -> Any:
        return self._build_function(base)

    def _build_function(self, base: Function) -> Any:
        raw_args: list[Concept | FuncArgs] = []
        for arg in base.arguments:
            if self._by_scoped and isinstance(arg, ConceptRef):
                inlined = inline_basic(arg, self.environment)
                if inlined is not arg and self._pins_inline_tree(inlined):
                    arg = inlined
            # to do proper discovery, we need to inject virtual intermediate concepts
            # we don't use requires_concept_nesting here by design; a nested
            # `group(x) by k` is a concept keyed on `k`, not a read of `x`
            if (
                isinstance(arg, (AggregateWrapper, FilterItem, WindowItem))
                or (isinstance(arg, Function) and arg.operator == FunctionType.GROUP)
                or (base.operator != FunctionType.GRAIN_PIN and self._pins_inline(arg))
            ):
                narg, _ = self.instantiate_concept(arg)
                raw_args.append(narg)
            else:
                raw_args.append(arg)
        if base.operator == FunctionType.GROUP:
            group_base = raw_args[0]
            final_args: list[Concept | ConceptRef] = []
            if (
                isinstance(group_base, ConceptRef)
                and group_base.address in self.environment.concepts
                and not isinstance(
                    self.environment.concepts[group_base.address], UndefinedConcept
                )
            ):
                group_base = self.environment.concepts[group_base.address]
            if (
                isinstance(group_base, Concept)
                and isinstance(group_base.lineage, AggregateWrapper)
                and not group_base.lineage.by
            ):
                arguments = raw_args[1:]
                for x in arguments:
                    if isinstance(x, (ConceptRef, Concept)):
                        final_args.append(x)
                    else:
                        # constants, etc, can be ignored for group
                        continue
                _, rval = self.instantiate_concept(
                    AggregateWrapper(
                        function=group_base.lineage.function,
                        by=final_args,
                    )
                )

                return BuildFunction(
                    operator=base.operator,
                    arguments=[
                        rval,
                        *[self.handle_constant(self.build(c)) for c in raw_args[1:]],
                    ],
                    output_data_type=base.output_datatype,
                    output_purpose=base.output_purpose,
                    valid_inputs=base.valid_inputs,
                    arg_count=base.arg_count,
                )

        if base.operator == FunctionType.GRAIN_PIN:
            saved, self._in_grain_pin = self._in_grain_pin, True
            try:
                pin_args = [self.handle_constant(self.build(c)) for c in raw_args]
            finally:
                self._in_grain_pin = saved
            return BuildFunction(
                operator=base.operator,
                arguments=pin_args,
                output_data_type=base.output_datatype,
                output_purpose=base.output_purpose,
                valid_inputs=base.valid_inputs,
                arg_count=base.arg_count,
            )
        farguments: list[Any] = [self.handle_constant(self.build(c)) for c in raw_args]
        if base.operator == FunctionType.CASE:
            case_args: list[Any] = []
            for arg in farguments:
                if isinstance(arg, BuildCaseWhen):
                    if arg.comparison is True:
                        return _bare_constant(arg.expr)
                    if arg.comparison is False:
                        continue
                case_args.append(arg)
            if len(case_args) == 1 and isinstance(case_args[0], BuildCaseElse):
                return _bare_constant(case_args[0].expr)
            if not case_args:
                # every WHEN folded false and there is no ELSE
                return MagicConstants.NULL
            farguments = case_args

        new = BuildFunction(
            operator=base.operator,
            arguments=farguments,
            output_data_type=base.output_datatype,
            output_purpose=base.output_purpose,
            valid_inputs=base.valid_inputs,
            arg_count=base.arg_count,
        )
        return new

    @_build_dispatch.register
    def _(self, base: ConceptRef) -> BuildConcept:
        return self._build_concept_ref(base)

    def _build_concept_ref(self, base: ConceptRef) -> BuildConcept:
        if base.address in self.local_concepts:
            full = self.local_concepts[base.address]
            if isinstance(full, BuildConcept):
                return full
        if base.address in self.environment.concepts:
            raw = self.environment.concepts[base.address]
            return self._build_concept(raw)
        if base.address in self.environment.concepts.data:
            return self._build_concept(self.environment.concepts[base.address])
        # this will error by design - TODO - more helpful message?
        return self._build_concept(self.environment.concepts[base.address])

    @_build_dispatch.register
    def _(self, base: CaseWhen) -> BuildCaseWhen:
        expr: Concept | FuncArgs = base.expr
        validation = requires_concept_nesting(expr)
        if validation:
            expr, _ = self.instantiate_concept(validation)
        return BuildCaseWhen(
            comparison=self.build(base.comparison),
            expr=self.build(expr),
        )

    @_build_dispatch.register
    def _(self, base: CaseSimpleWhen) -> BuildCaseSimpleWhen:
        expr: Concept | FuncArgs = base.expr
        validation = requires_concept_nesting(expr)
        if validation:
            expr, _ = self.instantiate_concept(validation)
        return BuildCaseSimpleWhen(
            value_expr=self.build(base.value_expr),
            expr=self.build(expr),
        )

    @_build_dispatch.register
    def _(self, base: CaseElse) -> BuildCaseElse:
        expr: Concept | FuncArgs = base.expr
        validation = requires_concept_nesting(expr)
        if validation:
            expr, _ = self.instantiate_concept(validation)
        return BuildCaseElse(expr=self.build(expr))

    @_build_dispatch.register
    def _(self, base: Concept) -> BuildConcept:
        return self._build_concept(base)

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
        keys = self._pin_keys(base.lineage, base.address)
        if not keys:
            return base
        lineage = inline_basic(base.lineage, self.environment)
        return dc_replace(base, lineage=grain_pin(lineage, keys, self.environment))

    def _pins_inline_tree(self, expr: Any) -> bool:
        return absorbs_null(expr) and bool(self._pin_keys(expr, None))

    def _pins_inline(self, expr: Any) -> TypeGuard[Function]:
        """An inline NULL-absorbing expression the select pins: it builds as
        its own concept, as an inline aggregate does."""
        return (
            not self._in_grain_pin
            and is_null_absorbing(expr)
            and bool(self._pin_keys(expr, None))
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

    def _build_aggregate_input(self, base: AggregateWrapper) -> BuildFunction:
        """An aggregate with a `by` reads its own input rowset, keyed on that
        `by`: a NULL-absorbing input pins to it, not to the outer select (a
        bare aggregate's input stays on the select's grain)."""
        if not base.by or not self.select_anchors:
            return self._build_function(base.function)  # type: ignore
        saved, scoped = self.select_anchors, self._by_scoped
        self.select_anchors = by_anchors(
            [b for b in base.by if isinstance(b, ConceptRef)],
            self.environment,
            assemble_full_graph(self.environment, self.domain_graph),
        )
        self._by_scoped = True
        try:
            return self._build_function(base.function)  # type: ignore
        finally:
            self.select_anchors, self._by_scoped = saved, scoped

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

    def _build_concept(self, base: Concept) -> BuildConcept:
        if self._env_footprint is not None:
            self._env_footprint.add(base.address)
        # Build-scoped merge collapse: build the canonical target instead of a
        # merged-away source. Every concept lookup (refs, grain components,
        # lineage args) funnels through here, so this collapses the source
        # everywhere.
        if (
            self.scoped_merge_map
            and base.address not in self._source_identity_addresses
            and base.address not in self.scoped_rowset_outer_sources
            and base.address not in self.scoped_rowset_outer_targets
        ):
            canonical = self.scoped_merge_map.get(base.address)
            if canonical is not None:
                base = self.environment.concepts[canonical]
                if self._env_footprint is not None:
                    self._env_footprint.add(base.address)
        self._building.append(base.address)
        try:
            return self.__build_concept(base)
        except RecursionError as e:
            raise RecursionError(
                f"Recursion error building concept {base.address} with grain {base.grain} and lineage {base.lineage}. This is likely due to a circular reference."
            ) from e
        finally:
            self._building.pop()

    def __build_concept(self, base: Concept) -> BuildConcept:
        # TODO: if we are using parameters, wrap it in a new model and use that in rendering
        # this doesn't work for persisted addresses.
        # we need to early exit if we have it in local concepts, because in that case,
        # it is built with appropriate grain only in that dictionary

        if base.address in self.local_concepts:
            return self.local_concepts[base.address]
        # Fast path for grain-stable concepts: a concept with no lineage and
        # an explicit grain produces a BuildConcept fully determined by the
        # source Concept + env state (the factory's own grain is irrelevant —
        # get_select_grain_and_keys would just return base.grain). Cache by
        # address so every factory in this get_query_node call reuses one
        # entry — there are typically O(thousands) of these across O(hundreds)
        # of datasource factories.
        if base.lineage is None and base.grain.components:
            canonical_key = (base.address, self._merge_token)
            cached = self.canonical_build_cache.get(canonical_key)
            if cached is not None:
                self.local_concepts[base.address] = cached
                return cached
            new_grain = self._build_grain(base.grain)
            derivation = Concept.calculate_derivation(None, base.purpose)
            granularity = Concept.calculate_granularity(derivation, base.grain, None)
            if (
                base.granularity == Granularity.SINGLE_ROW
                and base.purpose == Purpose.PROPERTY
                and self._build_keys(base.keys)
                == {
                    ALL_ROWS_ADDRESS,
                }
            ):
                granularity = Granularity.SINGLE_ROW
            if base.address in self.environment.alias_origin_lookup:
                lookup_address = self.environment.concepts[base.address].address
                base_pseudonyms = {lookup_address}
            else:
                base_pseudonyms = {
                    x
                    for x in self.pseudonym_map.get(base.address, set())
                    if x != base.address
                }
            rval = BuildConcept(
                name=base.name,
                canonical_name=base.name,
                datatype=base.datatype,
                purpose=base.purpose,
                metadata=base.metadata,
                lineage=None,
                grain=new_grain,
                namespace=base.namespace,
                keys=self._build_keys(base.keys),
                modifiers=base.modifiers,
                pseudonyms=base_pseudonyms,
                derivation=derivation,
                granularity=granularity,
                build_is_aggregate=False,
            )
            self.local_concepts[base.address] = rval
            if self._env_writes is not None:
                self._env_writes.add(base.address)
            self.canonical_build_cache[canonical_key] = rval
            return rval
        base = self._grain_pinned(self._stored_average_of_parts(base))
        resolution_grain = (
            self._abstract_resolution_grain() if base.is_aggregate else self.grain
        )
        new_lineage, final_grain, _ = base.get_select_grain_and_keys(
            resolution_grain, self.environment
        )
        stamped_lineage = self._apply_select_grouping_to_resolved(base, new_lineage)
        if stamped_lineage is not new_lineage:
            new_lineage = stamped_lineage
            # the concept's grain is the pass's key set, not the co-grained
            # resolution grain — e.g. a grouping() nested in a select dim would
            # otherwise keep that dim as its grain, a circular dependency
            final_grain = Grain(components={x.address for x in stamped_lineage.by})

        if new_lineage:
            full_lineage = self.build(new_lineage)
            build_lineage = self._fd_minimal_lineage(full_lineage)
            if build_lineage is not full_lineage:
                final_grain = Grain(components={x.address for x in build_lineage.by})
            if isinstance(build_lineage, BuildConcept):
                merge_concepts = self.scoped_merge_sources_by_target.get(base.address)
                if not merge_concepts:
                    return dc_replace(
                        build_lineage, name=base.name, namespace=base.namespace
                    )
                canonical_name = generate_concept_name(build_lineage, merge_concepts)
                return dc_replace(
                    build_lineage,
                    name=base.name,
                    namespace=base.namespace,
                    canonical_name=canonical_name,
                )
            elif isinstance(build_lineage, bool):
                build_lineage = BuildFunction(
                    operator=FunctionType.CONSTANT,
                    arguments=[build_lineage],
                    output_data_type=DataType.BOOL,
                    output_purpose=Purpose.CONSTANT,
                )
            elif isinstance(build_lineage, FOLDED_SCALARS):
                # A constant CASE folds to its winning branch's bare value,
                # rendered inline (see `_bare_constant`).
                folded_type = arg_to_datatype(build_lineage)
                folded_args: list[Any] = [build_lineage, folded_type]
                build_lineage = BuildFunction(
                    operator=FunctionType.TYPED_CONSTANT,
                    arguments=folded_args,
                    output_data_type=folded_type,
                    output_purpose=Purpose.CONSTANT,
                )

        else:
            build_lineage = None
        # A presence probe's whole point is per-SIDE identity: two probes over
        # the same key group get identical post-substitution lineages, so a
        # lineage-hash canonical name would fuse them (and canonical-space
        # planning would answer both from one side). Keep the probe's own name,
        # which embeds the probed member's hash.
        canonical_name = (
            base.name
            if PRESENCE_PROBE_PREFIX in base.name
            else (
                generate_concept_name(
                    build_lineage,
                    self.scoped_merge_sources_by_target.get(base.address),
                    output=base.address,
                )
                if build_lineage
                else base.name
            )
        )
        cache_address = (
            f"{base.namespace}.{base.address}.{canonical_name}.{final_grain!s}"
        )
        if cache_address in self.build_cache:
            return self.build_cache[cache_address]

        new_grain = self._build_grain(final_grain)

        derivation = Concept.calculate_derivation(build_lineage, base.purpose)

        granularity = Concept.calculate_granularity(
            derivation, final_grain, build_lineage
        )

        if (
            base.granularity == Granularity.SINGLE_ROW
            and base.purpose == Purpose.PROPERTY
            and base.keys
            == {
                ALL_ROWS_ADDRESS,
            }
        ):
            granularity = Granularity.SINGLE_ROW

        def calculate_is_aggregate(lineage):
            ltype = type(lineage)
            if (
                ltype is BuildFunction
                and lineage.operator in FunctionClass.AGGREGATE_FUNCTIONS.value
            ):
                return True
            return bool(
                ltype is BuildAggregateWrapper
                and lineage.function.operator in FunctionClass.AGGREGATE_FUNCTIONS.value
            )

        is_aggregate = calculate_is_aggregate(build_lineage) if build_lineage else False
        # if this is a pseudonym, we need to look up the base address
        if base.address in self.environment.alias_origin_lookup:
            lookup_address = self.environment.concepts[base.address].address
            # map only to the canonical concept, not to other merged concepts
            base_pseudonyms = {lookup_address}
        else:
            base_pseudonyms = {
                x
                for x in self.pseudonym_map.get(base.address, set())
                if x != base.address
            }

        rval = BuildConcept(
            name=base.name,
            canonical_name=canonical_name,
            datatype=base.datatype,
            purpose=base.purpose,
            metadata=base.metadata,
            lineage=build_lineage,
            grain=new_grain,
            namespace=base.namespace,
            keys=self._build_keys(base.keys),
            modifiers=base.modifiers,
            pseudonyms=base_pseudonyms,
            ## instantiated values
            derivation=derivation,
            granularity=granularity,
            build_is_aggregate=is_aggregate,
        )

        if base.address in self.local_concepts:
            return self.local_concepts[base.address]
        self.local_concepts[base.address] = rval
        if self._env_writes is not None:
            self._env_writes.add(base.address)
        # this is a global cache that can be reused across Factory instances
        self.build_cache[cache_address] = rval
        return rval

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

    @_build_dispatch.register
    def _(self, base: AggregateWrapper) -> BuildAggregateWrapper:
        # A bare aggregate in a select with a grouping spec computes in its one
        # ROLLUP/CUBE/GROUPING SETS pass, keyed in the spec's order; the pass
        # is the select's (`BuildGroupingSets`), never the aggregate's.
        spec = self.select_grouping
        keys = list(base.by) or (list(spec.by) if spec is not None else [])
        if keys:
            by = self._build_over_items(keys)
            ordered = not base.by or base.grouping != AggregateGroupingMode.STANDARD
        else:
            agg_grain = (
                self.aggregate_grain if self.aggregate_grain is not None else self.grain
            )
            by = [
                self._build_concept(self.environment.concepts[c])
                for c in agg_grain.component_order
            ]
            ordered = spec is not None
        if not ordered:
            by = sorted(by, key=lambda x: x.address)

        parent: BuildFunction = self._build_aggregate_input(base)
        return BuildAggregateWrapper(
            function=parent,
            by=by,
            grain_inherited=base.grain_inherited or not base.by,
        )

    @_build_dispatch.register
    def _(self, base: ColumnAssignment) -> BuildColumnAssignment | None:
        return self._build_column_assignment(base)

    def _build_column_assignment(
        self, base: ColumnAssignment
    ) -> BuildColumnAssignment | None:
        address = base.concept.address
        concept: Concept | None
        if address in self.environment.alias_origin_lookup:
            concept = self.environment.alias_origin_lookup[address]
        else:
            concept = self.environment.concepts.get(address)
        # Skip columns referencing undefined concepts (e.g., at max import depth)
        if concept is None:
            return None
        fetched = self._build_concept(concept).with_grain(self.build_grain)

        # A concept declared nullable (`property x type?`) implicitly makes every
        # binding to it nullable too — column-level NULLABLE is only needed to
        # mark a non-nullable concept as having nulls in a specific source.
        modifiers = set(base.modifiers)
        if Modifier.NULLABLE in concept.modifiers:
            modifiers.add(Modifier.NULLABLE)
        # A LEFT in-query join merges this source key into its target only
        # partially — mark the binding partial so it drives a LEFT-OUTER join.
        if address in self.scoped_partial_sources:
            modifiers.add(Modifier.PARTIAL)

        return BuildColumnAssignment(
            alias=(
                self._build_function(base.alias)
                if isinstance(base.alias, Function)
                else base.alias
            ),
            concept=fetched,
            modifiers=modifiers,
            optional=Modifier.NULLABLE in base.modifiers,
            # a scoped join/merge substituted this binding onto the relation's
            # canonical address — thread the authored origin forward so
            # same-address join-pair rulings can tell the sides apart.
            origin_address=(
                address
                if address in self.scoped_merge_map and fetched.address != address
                else None
            ),
        )

    @_build_dispatch.register
    def _(self, base: OrderBy) -> BuildOrderBy:
        return BuildOrderBy(items=[self._build_order_item(x) for x in base.items])

    @_build_dispatch.register
    def _(self, base: FunctionCallWrapper) -> BuildExpr:
        return self._build_function_call_wrapper(base)

    def _build_function_call_wrapper(self, base: FunctionCallWrapper) -> BuildExpr:
        # function calls are kept around purely for the parse tree
        # so discard at the build point
        validation = requires_concept_nesting(base.content)
        if validation:
            _, built = self.instantiate_concept(validation)
            return built
        return self.build(base.content)

    @_build_dispatch.register
    def _(self, base: OrderItem) -> BuildOrderItem:
        return self._build_order_item(base)

    def _build_order_item(self, base: OrderItem) -> BuildOrderItem:
        bexpr: Any
        validation = requires_concept_nesting(base.expr)
        if validation:
            bexpr, _ = self.instantiate_concept(validation)
        else:
            bexpr = base.expr
        return BuildOrderItem(
            expr=(self.build(bexpr)),
            order=base.order,
        )

    @_build_dispatch.register
    def _(self, base: WhereClause) -> BuildWhereClause:
        return self._build_where_clause(base)

    def _build_where_clause(self, base: WhereClause) -> BuildWhereClause:
        from trilogy.core.processing.condition_utility import flatten_conditions

        conditional = self.build(base.conditional)
        if isinstance(conditional, bool):
            return BuildWhereClause(conditional=_constant_bool_comparison(conditional))
        if isinstance(
            conditional,
            BoolExpr,
        ):
            conditional = flatten_conditions(conditional)
        return BuildWhereClause(conditional=conditional)

    @_build_dispatch.register
    def _(self, base: HavingClause) -> BuildHavingClause:
        conditional = self.build(base.conditional)
        if isinstance(conditional, bool):
            return BuildHavingClause(conditional=_constant_bool_comparison(conditional))
        return BuildHavingClause(conditional=conditional)

    def _build_over_items(self, over: list) -> list[BuildConcept]:
        # `over` may contain arbitrary expressions from `partition by expr, …`;
        # materialize anything that isn't already a reference into a
        # factory-local concept so we can treat partitioning columns uniformly.
        out: list[BuildConcept] = []
        for x in over:
            if isinstance(x, ConceptRef):
                out.append(self._build_concept_ref(x))
            elif isinstance(x, Concept):
                out.append(self._build_concept(x))
            else:
                _, built = self.instantiate_concept(x)
                out.append(built)
        return out

    def _window_order_by_items(self, order_by: list) -> list:
        """A bare (no ``by``) aggregate in a window's ORDER BY is at the
        select's raw grain, like any other (`SelectGrain.bare_is_select_grain`),
        so it is left bare to resolve there, unless the select grain holds a
        key computed from such a window (`top_x_by_metric`): that key is read
        as the window's own keys, or the aggregate would be grouped by itself.
        Under the select's grouping spec it computes in that single
        ROLLUP/CUBE/GROUPING SETS pass (inferred-key specs stay bare and pick
        up the resolved select grain plus the mode in ``__build_concept``).
        Always copy — the OrderItem may belong to a shared authored
        definition, and an in-place ``by`` leaks across statements."""
        spec = self.select_grouping
        if spec is not None and not spec.by:
            return list(order_by)
        raw = self._raw_select_grain() if spec is None else None
        if spec is None and raw is None:
            return list(order_by)
        out = []
        for x in order_by:
            expr = x.expr
            if (
                isinstance(expr, AggregateWrapper)
                and not expr.by
                and expr.grouping == AggregateGroupingMode.STANDARD
            ):
                pinned = (
                    AggregateWrapper(
                        function=expr.function,
                        by=list(spec.by),
                        grouping=spec.mode,
                        grouping_sets=[list(g) for g in spec.grouping_sets],
                    )
                    if spec is not None
                    else AggregateWrapper(function=expr.function, by=list(raw or []))
                )
                x = OrderItem(expr=pinned, order=x.order)
            out.append(x)
        return out

    def _raw_select_grain(self) -> list[ConceptRef] | None:
        """`raw_select_grain`, when it differs from the select grain."""
        raw = raw_select_grain(self.grain, self.environment)
        if raw == list(self.grain.component_order):
            return None
        return [c.reference for a in raw if (c := self.environment.concepts.get(a))]

    @_build_dispatch.register
    def _(self, base: NumberingWindowItem) -> BuildNumberingWindowItem:
        final_by = self._window_order_by_items(base.order_by)
        return BuildNumberingWindowItem(
            type=base.type,
            arguments=[self._build_concept_ref(x) for x in base.arguments],
            order_by=[self.build(x) for x in final_by],
            over=self._build_over_items(list(base.over)),
        )

    @_build_dispatch.register
    def _(self, base: NavigationWindowItem) -> BuildNavigationWindowItem:
        content: Concept | FuncArgs = base.content
        validation = requires_concept_nesting(base.content)
        if validation:
            content, _ = self.instantiate_concept(validation)
        final_by = self._window_order_by_items(base.order_by)
        return BuildNavigationWindowItem(
            type=base.type,
            content=self.build(content),
            order_by=[self.build(x) for x in final_by],
            over=self._build_over_items(list(base.over)),
            offset=base.offset,
        )

    @_build_dispatch.register
    def _(self, base: Conditional) -> BuildConditional:
        return BuildConditional(
            left=self.handle_constant(self.build(base.left)),
            right=self.handle_constant(self.build(base.right)),
            operator=base.operator,
        )

    @_build_dispatch.register
    def _(self, base: SubselectComparison) -> BuildComparison:
        right: Any = base.right
        # this has specialized logic - include all Functions, EXCEPT a ROW_TUPLE
        # (composite-membership row constructor): it must stay a function so its
        # components are sourced individually, not collapsed into one array concept
        if isinstance(
            base.right, (AggregateWrapper, WindowItem, FilterItem, Function)
        ) and not (
            isinstance(base.right, Function)
            and base.right.operator == FunctionType.ROW_TUPLE
        ):
            right_c, _ = self.instantiate_concept(base.right)
            right = right_c
        # an aggregate member (`count(x) by k in (1, 2)`) is a concept at its
        # own grain, as either side of a plain comparison is; built inline it
        # loses its `by` and reads the select grain
        left: Any = base.left
        if validation := self._nests(base.left):
            left, _ = self.instantiate_concept(validation)
        left_built = self.handle_constant(self.build(left))
        right_built = self.handle_constant(self.build(right))
        # When both sides of `X in Y` resolve to the same concept the comparison
        # has collapsed to a self-comparison — usually because a `merge` made the
        # two keys one concept (or a literal `X in X`). It can't filter one model
        # by another, and compiling it emits a self-referential existence
        # subselect against a CTE not in scope (an opaque DB error downstream).
        # Raise a clear error instead of silently optimizing it away.
        if (
            isinstance(left_built, BuildConcept)
            and isinstance(right_built, BuildConcept)
            and left_built.address == right_built.address
        ):
            op = base.operator.value
            merged = sorted(left_built.pseudonyms)
            if merged:
                cause = (
                    f" — {left_built.address} and {', '.join(merged)} are merged"
                    " into one concept"
                )
            else:
                cause = ""
            raise InvalidSyntaxException(
                f"`{left_built.address} {op} {right_built.address}` compares a"
                f" concept to itself{cause}, so it cannot filter one model by"
                " another. To filter by values present in a related model, compare"
                " two distinct (unmerged) concepts (reference the other model's"
                " key directly, or drop the `merge`)."
            )
        if _is_row_array_membership(left_built, right_built):
            return BuildComparison(
                left=left_built, right=right_built, operator=base.operator
            )
        return BuildSubselectComparison(
            left=left_built,
            right=right_built,
            operator=base.operator,
            null_free_members=self._null_free_set(right_built),
        )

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

    @_build_dispatch.register
    def _(self, base: Between) -> "BuildBetween | bool":
        return self._build_between(base)

    def _build_between(self, base: Between) -> BuildBetween | bool:
        def _prep(value):
            validation = requires_concept_nesting(value)
            if validation:
                vc, _ = self.instantiate_concept(validation)
                value = vc
            return self.handle_constant(self.build(value))

        left = _prep(base.left)
        low = _prep(base.low)
        high = _prep(base.high)
        if is_constant(left) and is_constant(low) and is_constant(high):
            lval = materialize_constant(left)
            loval = materialize_constant(low)
            hival = materialize_constant(high)
            return loval <= lval <= hival
        return BuildBetween(left=left, low=low, high=high)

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

    def _coalescing_presence_probe(self, ref: ConceptRef) -> Concept | None:
        """Per-side probe for a null test on a coalescing join key member.

        A `full`/`union` key group renders as the mandatory coalesce of every
        member; a `subset` join renders row-preserving with its subset SOURCE
        NULL-padded on anchor-only rows but the projected key coalesced. Either
        way `member is [not] null` would read the fused/coalesced column and
        never observe the member's own side being absent — full/union presence
        counts collapse to (0, 0, N) (TPC-DS q97), and a subset-side null test
        silently no-ops instead of expressing intersection (TPC-DS q59). The
        null test asks a per-ROW question ("did this side match?"), not a
        domain question, so rewrite its operand to a virt passthrough of the
        member, materialized on the member's own side BEFORE the merge — its
        rowset body for ROWSET members (gen_rowset), a scan pinned to its
        own datasource for ROOT members (`_datasource_renders_probe`); it rides
        through the join un-fused and is NULL exactly where the member's side
        is absent. Projecting the member is untouched: that remains the
        coalesced group axis. The superset/anchor side of a subset join is
        trusted (the declaration says every subset value matches it), so it is
        not eligible — a null test on it is a genuine no-op; a lying subset
        declaration is an author error (docs/subset_union_join_design.md)."""
        eligible = (
            self.domain_graph.coalescing_relation_members()
            | self.domain_graph.subset_sources()
        )
        address = self._presence_probe_member(ref.address, eligible)
        if address is None:
            return None
        member = self.environment.concepts.get(address)
        if member is None or member.derivation not in (
            Derivation.ROWSET,
            Derivation.ROOT,
        ):
            return None
        from trilogy.parsing.common import arbitrary_to_concept

        name = f"{PRESENCE_PROBE_PREFIX}{string_to_hash(address)}"
        if name in self.local_non_build_concepts:
            return self.local_non_build_concepts[name]
        # single-arg COALESCE: value-identity but structurally opaque — an
        # ALIAS would mint a structural ≡ edge and collapse the probe back
        # onto the member (defeating it)
        probe_fn = Function(
            operator=FunctionType.COALESCE,
            output_datatype=member.datatype,
            output_purpose=Purpose.PROPERTY,
            arguments=[member.reference],
        )
        new = arbitrary_to_concept(probe_fn, environment=self.environment, name=name)
        built = self._build_concept(new)
        # key by ADDRESS: local_concepts propagates through the statement's
        # build products (materialize_for_select, sub-select rebuilds), and
        # every consumer resolves by address — a bare-name key strands the
        # probe when a fresh factory rebuilds a lineage embedding its ref
        # (gcat multiselect env-cleanup shape)
        self.local_concepts[new.address] = built
        self.local_non_build_concepts[name] = new
        return new

    @_build_dispatch.register
    def _(self, base: Comparison) -> BuildComparison | bool:
        if base.operator in (ComparisonOperator.IS, ComparisonOperator.IS_NOT):
            probe: Concept | None = None
            if base.right == MagicConstants.NULL and isinstance(base.left, ConceptRef):
                probe = self._coalescing_presence_probe(base.left)
                if probe is not None:
                    base = dc_replace(base, left=probe.reference)
            elif base.left == MagicConstants.NULL and isinstance(
                base.right, ConceptRef
            ):
                probe = self._coalescing_presence_probe(base.right)
                if probe is not None:
                    base = dc_replace(base, right=probe.reference)
        left = base.left
        validation = self._nests(base.left)
        if validation:
            left_c, _ = self.instantiate_concept(validation)
            left = left_c  # type: ignore
        right = base.right
        validation = self._nests(base.right)
        if validation:
            right_c, _ = self.instantiate_concept(validation)
            right = right_c  # type: ignore
        left = self.handle_constant(self.build(left))
        right = self.handle_constant(self.build(right))
        if is_constant(left) and is_constant(right):
            lval = materialize_constant(left)
            rval = materialize_constant(right)
            folded = _fold_literal_comparison(lval, base.operator, rval)
            if folded is not None:
                return folded
        return BuildComparison(
            left=left,
            right=right,
            operator=base.operator,
        )

    @_build_dispatch.register
    def _(self, base: AlignItem) -> BuildAlignItem:
        return self._build_align_item(base)

    def _build_align_item(self, base: AlignItem) -> BuildAlignItem:
        return BuildAlignItem(
            alias=base.alias,
            concepts=[self._build_concept_ref(x) for x in base.concepts],
            namespace=base.namespace,
            hidden=base.hidden,
        )

    @_build_dispatch.register
    def _(self, base: AlignClause) -> BuildAlignClause:
        return BuildAlignClause(items=[self._build_align_item(x) for x in base.items])

    @_build_dispatch.register
    def _(self, base: DeriveItem) -> BuildDeriveItem:
        expr: Concept | FuncArgs = base.expr
        validation = requires_concept_nesting(expr)
        if validation:
            expr, _ = self.instantiate_concept(validation)
        return BuildDeriveItem(
            expr=self.build(expr),
            name=base.name,
            namespace=base.namespace,
        )

    @_build_dispatch.register
    def _(self, base: DeriveClause) -> BuildDeriveClause:
        return BuildDeriveClause(items=[self.build(x) for x in base.items])

    @_build_dispatch.register
    def _(self, base: RowsetItem) -> BuildRowsetItem:
        entry = self._rowset_factories.get(id(base.rowset))
        if entry is None:
            entry = self._rowset_factories[id(base.rowset)] = (
                base.rowset,
                self._rowset_factory(base.rowset),
            )
        factory = entry[1]
        return BuildRowsetItem(
            content=factory._build_concept_ref(base.content),
            rowset=factory._build_rowset_lineage(base.rowset),
        )

    def _rowset_factory(self, rowset: RowsetLineage) -> Factory:
        return Factory(
            environment=self.environment,
            local_concepts={},
            grain=rowset.select.grain,
            pseudonym_map=self.pseudonym_map,
            grain_build_cache=self.grain_build_cache,
            canonical_build_cache=self.canonical_build_cache,
            multi_select_build_cache=self.multi_select_build_cache,
        )

    @_build_dispatch.register
    def _(self, base: SubqueryItem) -> BuildConcept | BuildFunction:
        # A scalar subquery IS its single rowset output; drop the authoring
        # `select` payload and build the bare concept (grain-less → cross-join).
        # A multi-output subquery (tuple `in` RHS) lowers to a ROW_TUPLE over all
        # outputs — the same build shape as authored `(a, b) in (rs.a, rs.b)` —
        # so composite membership sources every column against one existence CTE.
        if base.is_row:
            from trilogy.parsing.common import row_tuple_function

            return self.build(row_tuple_function(list(base.contents)))
        return self.build(base.content)

    @_build_dispatch.register
    def _(self, base: SubselectItem) -> BuildSubselectItem:
        return BuildSubselectItem(
            content=self.build(base.content),
            where=self.build(base.where) if base.where else None,
            order_by=[self.build(x) for x in base.order_by],
            limit=base.limit,
            outer_arguments=[self.build(x) for x in base.outer_arguments],
        )

    @_build_dispatch.register
    def _(self, base: RowsetLineage) -> BuildRowsetLineage:
        return self._build_rowset_lineage(base)

    def _build_rowset_lineage(self, base: RowsetLineage) -> BuildRowsetLineage:
        out = BuildRowsetLineage(
            name=base.name,
            derived_concepts=[x.address for x in base.derived_concepts],
            select=base.select,
            scalar=base.scalar,
        )
        return out

    @_build_dispatch.register
    def _(self, base: Grain) -> BuildGrain:
        return self._build_grain(base)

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

    def _build_grain_where(self, where: WhereClause) -> BuildWhereClause:
        return Factory(
            environment=self.environment,
            pseudonym_map=self.pseudonym_map,
            grain_build_cache=self.grain_build_cache,
            canonical_build_cache=self.canonical_build_cache,
            multi_select_build_cache=self.multi_select_build_cache,
        )._build_where_clause(where)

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

    @_build_dispatch.register
    def _(self, base: TupleWrapper) -> TupleWrapper:
        return TupleWrapper(val=[self.build(x) for x in base.val], type=base.type)

    @_build_dispatch.register
    def _(self, base: ListWrapper) -> ListWrapper:
        return ListWrapper([self.build(x) for x in base], type=base.type)

    @_build_dispatch.register
    def _(self, base: FilterItem) -> BuildFilterItem:
        if isinstance(
            base.content, (Function, AggregateWrapper, WindowItem, FilterItem)
        ):
            _, built = self.instantiate_concept(base.content)
        else:
            built = self.build(base.content)
        return BuildFilterItem(
            content=built, where=self._build_filter_where(base.where, built)
        )

    def _build_filter_where(
        self, where: WhereClause, content: BuildExpr
    ) -> BuildWhereClause:
        """Build a filter's `? <condition>` so a bare (no `by`) aggregate in it
        co-grains to the FILTERED CONTENT — the rows being filtered — rather than
        inheriting the outer consuming grain. Mirrors how a SELECT's WHERE
        co-grains its aggregates to the select grain (HAVING semantics): the
        content is the filter's implicit `SELECT`, so the aggregate groups by it.

        Without this, `auto f <- p ? (count(x) > 4)` consumed in another model
        groups the count by the consumer's key (e.g. a foreign `catalog.item.id`
        for a `store`-derived count), producing a disconnected/unresolvable query;
        consumed at its own grain it groups by `f` itself, recursing."""
        # A non-concept content (e.g. a literal) has no grain to co-grain to.
        if not isinstance(content, BuildConcept):
            return self.build(where)
        # Group by the content's OWN grain — i.e. the grain of `SELECT <content>`.
        # For a scalar that is the content itself (`{content.address}`): `select sp`
        # / `select name` dedupe to the value. NOT `content.grain`, which is the
        # finer definitional/FD grain a property or derived scalar descends to
        # (`sp`/`name` -> `s_item`) and would over-partition the count. An
        # already-grouped content (aggregate/window) is the exception: there the
        # declared grain IS its grouping identity, so keep it.
        if content.derivation in (Derivation.AGGREGATE, Derivation.WINDOW):
            content_grain = Grain(components=set(content.grain.components))
        else:
            content_grain = Grain(components={content.address})
        if self.aggregate_grain == content_grain:
            return self.build(where)
        saved = self.aggregate_grain
        self.aggregate_grain = content_grain
        try:
            return self.build(where)
        finally:
            self.aggregate_grain = saved

    @_build_dispatch.register
    def _(self, base: Parenthetical) -> BuildParenthetical:
        validate = requires_concept_nesting(base.content)
        if validate:
            content, _ = self.instantiate_concept(validate)
            return BuildParenthetical(content=self.build(content))
        else:
            return BuildParenthetical(content=self.build(base.content))

    @_build_dispatch.register
    def _(self, base: SelectLineage) -> BuildSelectLineage:
        return self._build_select_lineage(base)

    def _build_select_lineage(self, base: SelectLineage) -> BuildSelectLineage:
        from trilogy.core.grain_pin import select_anchors
        from trilogy.core.having_normalization import normalize_select_having
        from trilogy.core.where_scope_normalization import (
            WHERE_SCOPE_SALT,
            normalize_select_where_scope,
        )

        # Resolve non-output HAVING references (hidden aggregate promotion,
        # finer-dim grain-key semijoin) before building. Runs here — not at
        # parse — so the authored statement and environment stay untouched;
        # minted concepts ride the returned copy's local_concepts.
        base = normalize_select_having(base, self.environment)
        # Split dual-scope WHERE references (a cross-row select output also
        # used as a row gate) into a minted WHERE-scope twin.
        base = normalize_select_where_scope(base, self.environment)
        anchors = select_anchors(
            base,
            self.environment,
            statement_graph(
                assemble_full_graph(self.environment, self.domain_graph),
                base.where_clause,
                self.environment,
            ),
        )

        materialized: dict[str, BuildConcept] = {}
        factory = type(self)(
            grain=base.grain,
            environment=self.environment,
            local_concepts=materialized,
            pseudonym_map=self.pseudonym_map,
            grain_build_cache=self.grain_build_cache,
            canonical_build_cache=self.canonical_build_cache,
            multi_select_build_cache=self.multi_select_build_cache,
            scoped_joins=self.scoped_joins,
            join_scope=self.join_scope,
            select_grouping=base.grouping,
            select_anchors=anchors,
            select_where=base.where_clause,
        )
        # WHERE-scope twins (normalize_select_where_scope) are the local
        # concepts referenced by the WHERE but absent from the environment.
        # They build ONLY in the where factory (whose salt scope-splits their
        # nested cross-row virtuals); building them here too would put a
        # second, select-scoped variant of the same address into play.
        where_scope_twins: set[str] = set()
        if base.where_clause:
            where_refs = {r.address for r in base.where_clause.row_arguments} | {
                r.address
                for group in base.where_clause.existence_arguments
                for r in group
            }
            where_scope_twins = {
                k
                for k in base.local_concepts
                if k in where_refs and k not in self.environment.concepts
            }
        for k, v in base.local_concepts.items():
            if k in where_scope_twins:
                continue
            materialized[k] = factory.build(v)
        where_factory = type(self)(
            grain=Grain(),
            # Bare aggregates in WHERE co-grain to the SELECT grain (like HAVING)
            # instead of resolving to a global scalar; plain row predicates still
            # build at row grain (`grain=Grain()`).
            aggregate_grain=base.grain,
            environment=self.environment,
            local_concepts={},
            pseudonym_map=self.pseudonym_map,
            grain_build_cache=self.grain_build_cache,
            canonical_build_cache=self.canonical_build_cache,
            multi_select_build_cache=self.multi_select_build_cache,
            scoped_joins=self.scoped_joins,
            join_scope=self.join_scope,
            # cross-row virtuals in the WHERE are population-scope gates and
            # must not share addresses with select-scope twins
            virtual_scope_salt=WHERE_SCOPE_SALT,
            select_anchors=anchors,
            select_where=base.where_clause,
        )
        # Build the WHERE-scope twins here so their refs resolve — in this
        # factory, like their inline equivalents, so bare aggregates co-grain
        # identically and nested cross-row virtuals get salted addresses.
        for k in where_scope_twins:
            where_factory.local_concepts[k] = where_factory.build(
                base.local_concepts[k]
            )
        where_clause = (
            where_factory.build(base.where_clause) if base.where_clause else None
        )
        # `then where` stages build AFTER the combined clause with the SAME
        # factory: the shared caches make every stage expression resolve to the
        # exact BuildConcept address it has in the combined clause, which the
        # staged discovery pass depends on to map atoms and hosts.
        staged_where_clauses = (
            [where_factory.build(wc) for wc in base.where_clauses]
            if len(base.where_clauses) > 1
            else []
        )
        # if the where clause derives new concepts
        # we need to ensure these are accessible from the general factory
        # post resolution
        for bk, bv in where_factory.local_concepts.items():
            # but do not override any local cahced grains
            if bk in materialized:
                continue
            materialized[bk] = bv
        final: list[BuildConcept] = []
        for original in base.selection:
            new = original
            # we don't know the grain of an aggregate at assignment time
            # so rebuild at this point in the tree
            # TODO: simplify
            if new.address in materialized:
                built = materialized[new.address]
            else:
                # Sometimes cached values here don't have the latest info
                # but we can't just use environment, as it might not have the right grain.
                built = factory.build(new)
                materialized[new.address] = built
            final.append(built)
        return BuildSelectLineage(
            selection=final,
            hidden_components=base.hidden_components,
            order_by=(factory.build(base.order_by) if base.order_by else None),
            limit=base.limit,
            meta=base.meta,
            local_concepts=materialized,
            grain=self.build(base.grain),
            having_clause=(
                factory.build(base.having_clause) if base.having_clause else None
            ),
            # this uses a different grain factory
            where_clause=where_clause,
            where_clauses=staged_where_clauses,
            authored_where_clause=base.where_clause,
        )

    @_build_dispatch.register
    def _(self, base: MultiSelectLineage) -> BuildMultiSelectLineage:
        return self._build_multi_select_lineage(base)

    @_build_dispatch.register
    def _(self, base: UnionSelectLineage) -> BuildMultiSelectLineage:
        return self._build_multi_select_lineage(
            base,
            build_cls=(
                BuildRollupSelectLineage
                if isinstance(base, RollupSelectLineage)
                else BuildUnionSelectLineage
            ),
            derivation=Derivation.TVF_UNION,
            outputs_only=True,
            extra_lineage_kwargs={"operator": base.operator},
        )

    def _build_multi_select_lineage(
        self,
        base: MultiSelectLineage,
        build_cls: type[BuildMultiSelectLineage] = BuildMultiSelectLineage,
        derivation: Derivation = Derivation.MULTISELECT,
        outputs_only: bool = False,
        extra_lineage_kwargs: dict[str, Any] | None = None,
    ) -> BuildMultiSelectLineage:
        """Every output of a multi-select carries its own copy of the whole
        statement as its lineage, so each output rebuilt every arm, and a
        nested union once per output per enclosing output. Past its grain,
        built here for the names it reads and writes in this factory, the
        build is a function of the statement, the environment and the join
        set alone: one serves every factory sharing the cache."""
        final_grain = self.build(base.grain)
        key = (
            base.__class__,
            tuple(sorted(base.derived_concepts)),
            tuple(self.scoped_joins),
        )
        held = self.multi_select_build_cache.get(key)
        if (
            held is not None
            and held[1].grain == final_grain
            and (held[0] is base or held[0] == base)
        ):
            return held[1]
        lineage = self._build_multi_select_lineage_once(
            base, final_grain, build_cls, derivation, outputs_only, extra_lineage_kwargs
        )
        self.multi_select_build_cache[key] = (base, lineage)
        return lineage

    def _build_multi_select_lineage_once(
        self,
        base: MultiSelectLineage,
        final_grain: BuildGrain,
        build_cls: type[BuildMultiSelectLineage],
        derivation: Derivation,
        outputs_only: bool,
        extra_lineage_kwargs: dict[str, Any] | None,
    ) -> BuildMultiSelectLineage:
        local_build_cache: dict[str, BuildConcept] = {}

        parents: list[BuildSelectLineage] = [self.build(x) for x in base.selects]
        base_local = parents[0].local_concepts

        for select in parents[1:]:
            for k, v in select.local_concepts.items():
                base_local[k] = v

        derived_base = []
        for k in base.derived_concepts:
            if k in local_build_cache:
                x = local_build_cache[k]
            else:
                base_concept = self.environment.concepts[k]
                x = BuildConcept(
                    name=base_concept.name,
                    canonical_name=base_concept.name,
                    datatype=base_concept.datatype,
                    purpose=base_concept.purpose,
                    build_is_aggregate=False,
                    derivation=derivation,
                    lineage=None,
                    grain=final_grain,
                    keys=self._build_keys(base_concept.keys),
                    namespace=base_concept.namespace,
                )
                local_build_cache[k] = x
            derived_base.append(x)
        all_input: list[BuildConcept] = []
        for parent in parents:
            all_input += parent.output_components
        all_output: list[BuildConcept] = derived_base + all_input
        # Inner-select hidden_components prune the output here. The align
        # identity stays in for the join resolver and is dropped at render
        # time via `hidden_components`.
        align_hidden: set[str] = {
            item.aligned_concept for item in base.align.items if item.hidden
        }
        select_hidden = base.hidden_components - align_hidden
        if outputs_only:
            # A union TVF exposes only its bound output columns; the arms'
            # internal (per-arm mangled) columns must not surface.
            final: list[BuildConcept] = list(derived_base)
        else:
            final = [x for x in all_output if x.address not in select_hidden]
        # Only global environment MERGEs (not the enclosing scope's query-level
        # JOIN clauses) apply when building the align/derive/order/having and
        # where clauses: a parent scope's JOIN is local to that select, but a
        # MERGE canonicalizes a key everywhere — including the arm selects, so
        # the align identities must collapse the same way for find_source.
        env_scoped_joins = [
            j for j in self.scoped_joins if j in self.environment.merges
        ]
        if build_cls is BuildRollupSelectLineage:
            # the arm's columns as its own pass built them: only that factory
            # carries the grouping spec its aggregates and flags resolve under
            for built in all_input:
                local_build_cache.setdefault(built.address, built)
        factory = type(self)(
            grain=base.grain,
            environment=self.environment,
            local_concepts=local_build_cache,
            pseudonym_map=self.pseudonym_map,
            grain_build_cache=self.grain_build_cache,
            canonical_build_cache=self.canonical_build_cache,
            multi_select_build_cache=self.multi_select_build_cache,
            scoped_joins=env_scoped_joins,
        )
        where_factory = type(self)(
            environment=self.environment,
            pseudonym_map=self.pseudonym_map,
            grain_build_cache=self.grain_build_cache,
            canonical_build_cache=self.canonical_build_cache,
            multi_select_build_cache=self.multi_select_build_cache,
            scoped_joins=env_scoped_joins,
        )
        lineage = build_cls(
            # we don't build selects here; they'll be built automatically in query discovery
            selects=base.selects,
            grain=final_grain,
            align=factory.build(base.align),
            derive=factory.build(base.derive) if base.derive else None,
            # self.align.with_select_context(
            #     local_build_cache, self.grain, environment
            # ),
            namespace=base.namespace,
            hidden_components=base.hidden_components,
            order_by=factory.build(base.order_by) if base.order_by else None,
            limit=base.limit,
            where_clause=(
                where_factory.build(base.where_clause) if base.where_clause else None
            ),
            having_clause=(
                factory.build(base.having_clause) if base.having_clause else None
            ),
            local_concepts=base_local,
            build_output_components=final,
            build_concept_arguments=all_input,
            **(extra_lineage_kwargs or {}),
        )
        for k in base.derived_concepts:
            local_build_cache[k].lineage = lineage
        return lineage

    @_build_dispatch.register
    def _(self, base: Environment):
        return self._build_environment(base)

    def _build_environment(self, base: Environment):
        new = self._env_shell(base)
        for section, key, author_ref, canonical_addr in self._env_units(base):
            self._env_run_unit(new, base, section, key, author_ref, canonical_addr)
        return self._env_finish(new)

    def _env_shell(self, base: Environment):
        from trilogy.core.models.build_environment import BuildEnvironment

        return BuildEnvironment(
            namespace=base.namespace,
            cte_name_map=base.cte_name_map,
            scoped_partial_derived=(
                (self.scoped_merge_sources & self.scoped_partial_sources)
                - self.scoped_outer_identity_sources
            ),
            domain_graph=assemble_full_graph(base, self.domain_graph),
        )

    def _env_units(self, base: Environment):
        """The top-level steps of an environment materialization, in build
        order. One definition serves the plain build, the recorded (baseline)
        build and the delta replay, so the three cannot drift."""
        for k, v in base.concepts.all_items():
            yield "concept", k, v, None
        for k, d in base.datasources.items():
            if d.status != DatasourceState.PUBLISHED:
                continue
            yield "datasource", k, d, None
        for k, a in base.alias_origin_lookup.items():
            yield "alias", k, a, None
        # Build-scoped joins collapse each source to its canonical target in
        # new.concepts. Populate alias_origin_lookup for joined sources so
        # references / output aliases to a merged-away source still resolve. The
        # entry is the source built as ITSELF (its own identity), pointed at the
        # canonical target as a pseudonym. Legacy direct merge_concept calls may
        # have rewritten concepts[source] = target, so prefer the original
        # source from alias_origin_lookup when present.
        for source_addr, canonical_addr in self.scoped_merge_map.items():
            src = base.alias_origin_lookup.get(source_addr) or base.concepts.data.get(
                source_addr
            )
            if src is None:
                continue
            yield "merge", source_addr, src, canonical_addr

    def _env_run_unit(self, new, base, section, key, author_ref, canonical_addr):
        if section == "concept":
            v_build = self._build_concept(author_ref)
            new.concepts[key] = v_build
            new.canonical_concepts[v_build.canonical_address] = v_build
        elif section == "datasource":
            new.datasources[key] = self._build_datasource(author_ref)
        elif section == "alias":
            a_build = self._build_concept(author_ref)
            new.alias_origin_lookup[key] = a_build
            new.canonical_concepts[a_build.canonical_address] = a_build
        else:
            if self._env_footprint is not None:
                self._env_footprint.add(key)
            # Build the collapsed-away source as its OWN identity (its lineage +
            # address), not the collapsed target, so the joined key stays
            # sourceable from the collapsed side. The main build loop already
            # cached source_addr -> the collapsed target in local_concepts and
            # __build_concept would early-exit on it; evict it across this build
            # and restore the collapse mapping after.
            if key in self.scoped_merge_sources:
                collapsed = self.local_concepts.pop(key, None)
                previous_identity_addresses = self._source_identity_addresses
                self._source_identity_addresses = (
                    previous_identity_addresses | self.scoped_merge_sources
                )
                try:
                    alias_build = self.__build_concept(author_ref)
                finally:
                    self._source_identity_addresses = previous_identity_addresses
                if collapsed is not None:
                    self.local_concepts[key] = collapsed
            else:
                alias_build = self.__build_concept(author_ref)
            if canonical_addr not in alias_build.pseudonyms:
                alias_build = dc_replace(
                    alias_build,
                    pseudonyms={canonical_addr, *alias_build.pseudonyms},
                )
            new.alias_origin_lookup[key] = alias_build
            new.canonical_concepts[alias_build.canonical_address] = alias_build

    def _env_finish(self, new):
        # add in anything that was built as a side-effect
        for bk, bv in self.local_concepts.items():
            if bk not in new.concepts:
                new.concepts[bk] = bv
                # a model's spelling of one expression never displaces the
                # statement's (a WHERE-scoped twin beside `auto x <- max(v)`)
                held = new.canonical_concepts.get(bv.canonical_address)
                if held is None or held.address not in self._statement_locals:
                    new.canonical_concepts[bv.canonical_address] = bv
        new.gen_concept_list_caches()
        return new

    def build_environment_recorded(self, base: Environment) -> EnvBaseline:
        """`_build_environment` with per-unit footprints captured: the baseline
        for `build_environment_delta`. Built with NO select overlay, so every
        unit's result is context-free for this (environment, scoped-join set)."""
        new = self._env_shell(base)
        units: list[EnvUnit] = []
        for section, key, author_ref, canonical_addr in self._env_units(base):
            units.append(
                self._env_run_recorded_unit(
                    new, base, section, key, author_ref, canonical_addr
                )
            )
        return EnvBaseline(
            environment=self._env_finish(new),
            end_locals=self.local_concepts,
            units=units,
            unit_keys={(u.section, u.key) for u in units},
            concept_count=len(base.concepts.data),
        )

    def _env_run_recorded_unit(
        self, new, base, section, key, author_ref, canonical_addr
    ) -> EnvUnit:
        footprint: set[str] = set()
        writes: set[str] = set()
        self._env_footprint = footprint
        self._env_writes = writes
        try:
            self._env_run_unit(new, base, section, key, author_ref, canonical_addr)
        finally:
            self._env_footprint = None
            self._env_writes = None
        return EnvUnit(
            section=section,
            key=key,
            author_ref=author_ref,
            canonical_addr=canonical_addr,
            footprint=frozenset(footprint),
            written=tuple(writes),
        )

    def _env_copy_unit(self, new, held, unit: EnvUnit) -> None:
        if unit.section == "concept":
            v_build = held.concepts[unit.key]
            new.concepts[unit.key] = v_build
            new.canonical_concepts[v_build.canonical_address] = v_build
        elif unit.section == "datasource":
            new.datasources[unit.key] = held.datasources[unit.key]
        else:  # alias / merge both land in alias_origin_lookup
            a_build = held.alias_origin_lookup[unit.key]
            new.alias_origin_lookup[unit.key] = a_build
            new.canonical_concepts[a_build.canonical_address] = a_build

    def build_environment_rebased(
        self, base: Environment, donor: EnvBaseline, dirty: set[str]
    ) -> EnvBaseline:
        """`build_environment_recorded` for `base`, a duplicate of the
        environment `donor` was recorded over: a unit whose author object is
        still the duplicate of the donor's, and reads none of the `dirty`
        names, takes the donor's result; every other unit is built here. This
        factory's `local_concepts` must be `rebase_locals(donor, dirty)`.

        Sound where `dirty` holds every name whose build can differ: the
        concepts rebound or removed since duplication plus everything the
        author model reads them through (`reference_index.dependents`). A
        unit outside that set is built from equal author objects reading
        equal author objects, and reads nothing else of the model that a
        concept added later would not also leave alone."""
        new = self._env_shell(base)
        new.class_baseline = donor.environment
        held = {(u.section, u.key): u for u in donor.units}
        units: list[EnvUnit] = []
        for section, key, author_ref, canonical_addr in self._env_units(base):
            found = held.get((section, key))
            if found is not None and key not in dirty:
                self._env_copy_unit(new, donor.environment, found)
                units.append(dc_replace(found, author_ref=author_ref))
            else:
                units.append(
                    self._env_run_recorded_unit(
                        new, base, section, key, author_ref, canonical_addr
                    )
                )
        return EnvBaseline(
            environment=self._env_finish(new),
            end_locals=self.local_concepts,
            units=units,
            unit_keys={(u.section, u.key) for u in units},
            concept_count=len(base.concepts.data),
        )

    def build_environment_extend(self, base: Environment, baseline: EnvBaseline):
        """Append to `baseline` the units `base` gained since it was recorded
        (a `select ... as alias` registers a concept; a bundle stamped on
        structure_version survives that). This factory's `local_concepts` must
        BE `baseline.end_locals`. Sound by the delta argument: a unit reads
        only end-state names, and every name already recorded resolves to the
        value the baseline built for it, so an appended unit builds exactly as
        it would have at the end of a full recording."""
        new = baseline.environment
        appended = False
        for section, key, author_ref, canonical_addr in self._env_units(base):
            if (section, key) in baseline.unit_keys:
                continue
            baseline.units.append(
                self._env_run_recorded_unit(
                    new, base, section, key, author_ref, canonical_addr
                )
            )
            baseline.unit_keys.add((section, key))
            appended = True
        if appended:
            # a rowset or filter the new units define adds subset edges
            new.domain_graph = assemble_full_graph(base, self.domain_graph)
            self._env_finish(new)
        baseline.concept_count = len(base.concepts.data)
        return baseline

    def build_environment_delta(self, base: Environment, baseline: EnvBaseline):
        """Materialize this factory's overlay (its `local_concepts`) as
        baseline + delta: replay only the units whose footprint touches a name
        the overlay actually CHANGES relative to the baseline's builds, copy
        the rest. Change propagates: a replayed unit's writes are re-diffed so
        a downstream unit reading them replays too.

        Sound because a unit's result can differ between two materializations
        of one (environment, scoped-join set) only through a `local_concepts`
        lookup — the footprint records exactly those — and because an
        end-state read is deterministic: any name a unit would have built on
        demand resolves to the same value the baseline recorded for it."""
        from trilogy.core.models.build_environment import BuildEnvironment

        overlay = dict(self.local_concepts)
        end = baseline.end_locals
        # Changed = IDENTITY mismatch, never `==`: BuildConcept equality is
        # deliberately weak (name/type/purpose/namespace/grain — it ignores
        # lineage and canonical_name), so two builds of one address can compare
        # equal while carrying different lineage hashes. Identity is exact
        # here: the shared build caches return the baseline's own object
        # whenever the build context truly matches, so a distinct object means
        # a (possibly) different build and the unit replays.
        changed: set[str] = set()
        for name, value in overlay.items():
            if end.get(name) is not value:
                changed.add(name)
        # Working locals: overlay first (its insertion order is what a full
        # build would start from), then the baseline's builds for everything
        # the overlay does not shadow.
        for name, value in end.items():
            self.local_concepts.setdefault(name, value)
        b_env = baseline.environment
        new = BuildEnvironment(
            namespace=b_env.namespace,
            cte_name_map=b_env.cte_name_map,
            scoped_partial_derived=b_env.scoped_partial_derived,
            domain_graph=b_env.domain_graph,
            class_baseline=b_env,
        )
        for unit in baseline.units:
            if changed and not unit.footprint.isdisjoint(changed):
                writes: set[str] = set()
                self._env_writes = writes
                try:
                    self._env_run_unit(
                        new,
                        base,
                        unit.section,
                        unit.key,
                        unit.author_ref,
                        unit.canonical_addr,
                    )
                finally:
                    self._env_writes = None
                for name in writes:
                    if end.get(name) is not self.local_concepts.get(name):
                        changed.add(name)
            else:
                self._env_copy_unit(new, b_env, unit)
        return self._env_finish(new)

    @_build_dispatch.register
    def _(
        self,
        base: (
            TraitDataType
            | EnumType
            | ValidatedType
            | ArrayType
            | StructType
            | MapType
            | ArgBinding
            | Ordering
        ),
    ):
        return base

    @_build_dispatch.register
    def _(self, base: Datasource):
        return self._build_datasource(base)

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

    def _build_datasource(self, base: Datasource):
        from trilogy.constants import CONFIG

        use_cache = CONFIG.generation.datasource_build_cache
        ds_key = f"{base.namespace}.{base.name}"
        if use_cache:
            cached_ds = self.datasource_build_cache.get(ds_key)
            if cached_ds is not None:
                return cached_ds
        local_cache = self._datasource_local_scope(base.grain)
        factory = type(self)(
            grain=base.grain,
            environment=self.environment,
            local_concepts=local_cache,
            pseudonym_map=self.pseudonym_map,
            grain_build_cache=(
                self.grain_build_cache
                if CONFIG.generation.datasource_build_cache
                else None
            ),
            canonical_build_cache=self.canonical_build_cache,
            multi_select_build_cache=self.multi_select_build_cache,
            # collapse merged-away source keys (and mark partial bindings) when
            # building this datasource's columns/grain.
            scoped_joins=self.scoped_joins,
            join_scope=self.join_scope,
        )
        # Filter out columns with undefined concepts (e.g., at max import depth)
        columns = [
            col
            for c in base.columns
            if (col := factory._build_column_assignment(c)) is not None
        ]
        rval = BuildDatasource(
            name=base.name,
            columns=columns,
            address=base.address,
            grain=factory._build_grain(base.grain),
            namespace=base.namespace,
            metadata=base.metadata,
            where=(factory.build(base.where) if base.where else None),
            non_partial_for=(
                factory.build(base.non_partial_for) if base.non_partial_for else None
            ),
            column_level_partial_addresses=set(base.column_level_partial_addresses),
            subset_merge_addresses={
                c.concept.address
                for c in columns
                if c.origin_concept_address in factory.scoped_partial_sources
            },
        )
        if use_cache:
            self.datasource_build_cache[ds_key] = rval
        return rval

    def handle_constant(self, base):
        if (
            isinstance(base, BuildConcept)
            and isinstance(base.lineage, BuildFunction)
            and base.lineage.operator == FunctionType.CONSTANT
        ):
            if base.lineage.arguments[0] is bool:
                return base.lineage.arguments[0]
            return BuildParamaterizedConceptReference(concept=base)
        elif isinstance(base, ConceptRef):
            return self.handle_constant(self.build(base))
        return base
