"""Building an author model into its build twin (`Factory`)."""

from __future__ import annotations

from dataclasses import replace as dc_replace
from datetime import date
from decimal import Decimal
from functools import singledispatchmethod
from typing import Any

from trilogy.constants import PRESENCE_PROBE_PREFIX, MagicConstants
from trilogy.core.constants import ALL_ROWS_ADDRESS
from trilogy.core.enums import (
    AggregateGroupingMode,
    ComparisonOperator,
    DatePart,
    Derivation,
    FunctionClass,
    FunctionType,
    Granularity,
    Ordering,
    Purpose,
)
from trilogy.core.exceptions import InvalidSyntaxException
from trilogy.core.models.author.concept import Concept, ConceptRef, Grain
from trilogy.core.models.author.conditions import (
    Between,
    Comparison,
    Conditional,
    HavingClause,
    Parenthetical,
    SubselectComparison,
    WhereClause,
)
from trilogy.core.models.author.expressions import ArgBinding, FuncArgs
from trilogy.core.models.author.functions import (
    AggregateWrapper,
    CaseElse,
    CaseSimpleWhen,
    CaseWhen,
    FilterItem,
    Function,
    FunctionCallWrapper,
    NavigationWindowItem,
    NumberingWindowItem,
    OrderItem,
    WindowItem,
)
from trilogy.core.models.author.lineage import (
    AlignClause,
    AlignItem,
    DeriveClause,
    DeriveItem,
    MultiSelectLineage,
    OrderBy,
    RollupSelectLineage,
    RowsetItem,
    RowsetLineage,
    SelectLineage,
    SubqueryItem,
    SubselectItem,
    UnionSelectLineage,
)
from trilogy.core.models.author.membership import row_tuple_function
from trilogy.core.models.author.select_grain import select_grain_and_keys
from trilogy.core.models.build.concept import BuildConcept, BuildGrain
from trilogy.core.models.build.conditions import (
    BuildBetween,
    BuildComparison,
    BuildConditional,
    BuildHavingClause,
    BuildParenthetical,
    BuildSubselectComparison,
    BuildWhereClause,
)
from trilogy.core.models.build.constants import (
    FOLDED_SCALARS,
    _constant_bool_comparison,
    _fold_literal_comparison,
    is_constant,
    materialize_constant,
    requires_concept_nesting,
)
from trilogy.core.models.build.datasource import BuildColumnAssignment
from trilogy.core.models.build.factory.environment import FactoryEnvironment
from trilogy.core.models.build.factory.member_rows import (
    member_key,
    members_only,
    shows_value_of,
    unnamed_keys,
)
from trilogy.core.models.build.functions import (
    BuildAggregateWrapper,
    BuildCaseElse,
    BuildCaseSimpleWhen,
    BuildCaseWhen,
    BuildExpr,
    BuildFilterItem,
    BuildFunction,
    BuildNavigationWindowItem,
    BuildNumberingWindowItem,
    BuildOrderItem,
)
from trilogy.core.models.build.lineage import (
    BuildAlignClause,
    BuildAlignItem,
    BuildDeriveClause,
    BuildDeriveItem,
    BuildMultiSelectLineage,
    BuildOrderBy,
    BuildRollupSelectLineage,
    BuildRowsetItem,
    BuildRowsetLineage,
    BuildSelectLineage,
    BuildSubselectItem,
    BuildUnionSelectLineage,
)
from trilogy.core.models.build.naming import generate_concept_name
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
from trilogy.core.models.datasource.columns import ColumnAssignment
from trilogy.core.models.datasource.datasource import Datasource
from trilogy.core.models.derivation import (
    calculate_derivation,
    calculate_granularity,
)
from trilogy.core.models.environment.environment import Environment


def _is_row_array_membership(left: Any, right: Any) -> bool:
    """`x in <list concept>` tests the list on x's own row, not every list's
    members: a row-level comparison, not an existence set."""
    return (
        isinstance(right, BuildConcept)
        and isinstance(right.datatype, ArrayType)
        and not isinstance(arg_to_datatype(left), ArrayType)
    )


class Factory(FactoryEnvironment):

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

    @_build_dispatch.register
    def _(self, base: None) -> None:
        return base

    @_build_dispatch.register
    def _(self, base: Function) -> Any:
        return self._build_function(base)

    @_build_dispatch.register
    def _(self, base: ConceptRef) -> Any:
        return self._build_named(base)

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
        if base.lineage is None and base.grain.components:
            return self._grain_stable_concept(base)
        base = self._grain_pinned(self._stored_average_of_parts(base))
        new_lineage, final_grain = self._resolved_lineage(base)
        build_lineage: Any = None
        if new_lineage:
            full_lineage = self.build(new_lineage)
            build_lineage = self._fd_minimal_lineage(full_lineage)
            if build_lineage is not full_lineage:
                final_grain = Grain(components={x.address for x in build_lineage.by})
            if isinstance(build_lineage, BuildConcept):
                return self._renamed_concept(base, build_lineage)
            build_lineage = _constant_lineage(build_lineage)
        canonical_name = self._canonical_name(base, build_lineage)
        cache_address = (
            f"{base.namespace}.{base.address}.{canonical_name}.{final_grain!s}"
        )
        if cache_address in self.build_cache:
            return self.build_cache[cache_address]

        new_grain = self._build_grain(final_grain)

        derivation = calculate_derivation(build_lineage, base.purpose)

        granularity = calculate_granularity(derivation, final_grain, build_lineage)

        if (
            base.granularity == Granularity.SINGLE_ROW
            and base.purpose == Purpose.PROPERTY
            and base.keys
            == {
                ALL_ROWS_ADDRESS,
            }
        ):
            granularity = Granularity.SINGLE_ROW

        is_aggregate = _is_aggregate_lineage(build_lineage) if build_lineage else False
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
            pseudonyms=self._base_pseudonyms(base),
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

    def _grain_stable_concept(self, base: Concept) -> BuildConcept:
        """Fast path for grain-stable concepts: a concept with no lineage and
        an explicit grain produces a BuildConcept fully determined by the
        source Concept + env state (the factory's own grain is irrelevant —
        get_select_grain_and_keys would just return base.grain). Cache by
        address so every factory in this get_query_node call reuses one
        entry — there are typically O(thousands) of these across O(hundreds)
        of datasource factories."""
        canonical_key = (base.address, self._merge_token)
        cached = self.canonical_build_cache.get(canonical_key)
        if cached is not None:
            self.local_concepts[base.address] = cached
            return cached
        new_grain = self._build_grain(base.grain)
        derivation = calculate_derivation(None, base.purpose)
        granularity = calculate_granularity(derivation, base.grain, None)
        if (
            base.granularity == Granularity.SINGLE_ROW
            and base.purpose == Purpose.PROPERTY
            and self._build_keys(base.keys)
            == {
                ALL_ROWS_ADDRESS,
            }
        ):
            granularity = Granularity.SINGLE_ROW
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
            pseudonyms=self._base_pseudonyms(base),
            derivation=derivation,
            granularity=granularity,
            build_is_aggregate=False,
        )
        self.local_concepts[base.address] = rval
        if self._env_writes is not None:
            self._env_writes.add(base.address)
        self.canonical_build_cache[canonical_key] = rval
        return rval

    def _base_pseudonyms(self, base: Concept) -> set[str]:
        """A pseudonym maps only to its canonical concept, not to other merged
        concepts; any other concept takes its merged pseudonyms."""
        if base.address in self.environment.alias_origin_lookup:
            return {self.environment.concepts[base.address].address}
        return {
            x for x in self.pseudonym_map.get(base.address, set()) if x != base.address
        }

    def _resolved_lineage(self, base: Concept) -> tuple[Any, Grain]:
        """The concept's lineage resolved at the factory's grain (an aggregate's
        abstract resolution grain), and the grain it lands at."""
        resolution_grain = (
            self._abstract_resolution_grain() if base.is_aggregate else self.grain
        )
        new_lineage, final_grain, _ = select_grain_and_keys(
            base, resolution_grain, self.environment
        )
        stamped_lineage = self._apply_select_grouping_to_resolved(base, new_lineage)
        if stamped_lineage is not new_lineage:
            new_lineage = stamped_lineage
            # the concept's grain is the pass's key set, not the co-grained
            # resolution grain — e.g. a grouping() nested in a select dim would
            # otherwise keep that dim as its grain, a circular dependency
            final_grain = Grain(components={x.address for x in stamped_lineage.by})
        return new_lineage, final_grain

    def _renamed_concept(
        self, base: Concept, build_lineage: BuildConcept
    ) -> BuildConcept:
        """A concept whose lineage builds to another concept: that concept,
        under this one's name."""
        merge_concepts = self.scoped_merge_sources_by_target.get(base.address)
        if not merge_concepts:
            return dc_replace(build_lineage, name=base.name, namespace=base.namespace)
        canonical_name = generate_concept_name(build_lineage, merge_concepts)
        return dc_replace(
            build_lineage,
            name=base.name,
            namespace=base.namespace,
            canonical_name=canonical_name,
        )

    def _canonical_name(self, base: Concept, build_lineage: Any) -> str:
        """A presence probe's whole point is per-SIDE identity: two probes over
        the same key group get identical post-substitution lineages, so a
        lineage-hash canonical name would fuse them (and canonical-space
        planning would answer both from one side). Keep the probe's own name,
        which embeds the probed member's hash."""
        if PRESENCE_PROBE_PREFIX in base.name or not build_lineage:
            return base.name
        return generate_concept_name(
            build_lineage,
            self.scoped_merge_sources_by_target.get(base.address),
            output=base.address,
        )

    def _names(self, key: str) -> bool:
        concept = self.environment.concepts.get(key)
        return concept is not None and concept.address == key

    def _shows_a_value_of(self, base: AggregateWrapper, key: str) -> bool:
        """The select shows, beside an aggregate at its grain, a value `key`
        fixes: the aggregate reads what is shown."""
        by = {b.address for b in base.by if isinstance(b, ConceptRef)}
        if by and by != set(self.grain.components):
            return False
        return any(shows_value_of(a, key, self.environment) for a in self.select_shown)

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
        key = member_key(parent, by, unnamed_keys(self.environment))
        # a key reached under another name is left as written
        named = key is not None and self._names(key)
        if key is not None and named and not self._shows_a_value_of(base, key):
            parent = self._build_aggregate_input(members_only(base, key))
        return BuildAggregateWrapper(
            function=parent,
            by=by,
            grain_inherited=base.grain_inherited or not base.by,
        )

    @_build_dispatch.register
    def _(self, base: ColumnAssignment) -> BuildColumnAssignment | None:
        return self._build_column_assignment(base)

    @_build_dispatch.register
    def _(self, base: OrderBy) -> BuildOrderBy:
        return BuildOrderBy(items=[self._build_order_item(x) for x in base.items])

    @_build_dispatch.register
    def _(self, base: FunctionCallWrapper) -> BuildExpr:
        return self._build_function_call_wrapper(base)

    @_build_dispatch.register
    def _(self, base: OrderItem) -> BuildOrderItem:
        return self._build_order_item(base)

    @_build_dispatch.register
    def _(self, base: WhereClause) -> BuildWhereClause:
        return self._build_where_clause(base)

    @_build_dispatch.register
    def _(self, base: HavingClause) -> BuildHavingClause:
        conditional = self.build(base.conditional)
        if isinstance(conditional, bool):
            return BuildHavingClause(conditional=_constant_bool_comparison(conditional))
        return BuildHavingClause(conditional=conditional)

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
            left=self._condition_side(base.left),
            right=self._condition_side(base.right),
            operator=base.operator,
        )

    def _condition_side(self, side: Any) -> Any:
        """One side of AND/OR, a literal truth as a comparison: a condition
        split to that side alone still is one."""
        built = self.handle_constant(self.build(side))
        return _constant_bool_comparison(built) if isinstance(built, bool) else built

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

    @_build_dispatch.register
    def _(self, base: Between) -> "BuildBetween | bool":
        return self._build_between(base)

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

    @_build_dispatch.register
    def _(self, base: Grain) -> BuildGrain:
        return self._build_grain(base)

    def _build_grain_where(self, where: WhereClause) -> BuildWhereClause:
        return Factory(
            environment=self.environment,
            pseudonym_map=self.pseudonym_map,
            grain_build_cache=self.grain_build_cache,
            canonical_build_cache=self.canonical_build_cache,
            multi_select_build_cache=self.multi_select_build_cache,
        )._build_where_clause(where)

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

    @_build_dispatch.register
    def _(self, base: Environment):
        return self._build_environment(base)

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


def _constant_lineage(build_lineage: Any) -> Any:
    """A lineage that built to a bare value, as the constant function that
    renders it: a boolean, or a constant CASE folded to its winning branch's
    value (rendered inline, see `_bare_constant`)."""
    if isinstance(build_lineage, bool):
        return BuildFunction(
            operator=FunctionType.CONSTANT,
            arguments=[build_lineage],
            output_data_type=DataType.BOOL,
            output_purpose=Purpose.CONSTANT,
        )
    if isinstance(build_lineage, FOLDED_SCALARS):
        folded_type = arg_to_datatype(build_lineage)
        folded_args: list[Any] = [build_lineage, folded_type]
        return BuildFunction(
            operator=FunctionType.TYPED_CONSTANT,
            arguments=folded_args,
            output_data_type=folded_type,
            output_purpose=Purpose.CONSTANT,
        )
    return build_lineage


def _is_aggregate_lineage(lineage: Any) -> bool:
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
