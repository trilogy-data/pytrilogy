"""Building an expression: a primitive, a function and its arguments,
windows, conditions, presence probes and constants."""

from __future__ import annotations

from datetime import date
from typing import Any

from trilogy.constants import PRESENCE_PROBE_PREFIX, MagicConstants
from trilogy.core.cross_row import collect_cross_row_parts
from trilogy.core.domain_minting import assemble_full_graph
from trilogy.core.enums import (
    AggregateGroupingMode,
    Derivation,
    FunctionClass,
    FunctionType,
    Modifier,
    Purpose,
)
from trilogy.core.grain_pin import by_anchors, inline_basic
from trilogy.core.having_normalization.aggregates import _child_exprs
from trilogy.core.models.author.concept import (
    Concept,
    ConceptRef,
    Grain,
    UndefinedConcept,
)
from trilogy.core.models.author.conditions import Between, WhereClause
from trilogy.core.models.author.expressions import FuncArgs
from trilogy.core.models.author.functions import (
    AggregateWrapper,
    FilterItem,
    Function,
    FunctionCallWrapper,
    OrderItem,
    WindowItem,
)
from trilogy.core.models.author.lineage import AlignItem, RowsetLineage
from trilogy.core.models.author.naming import generate_concept_name
from trilogy.core.models.build.concept import (
    BuildConcept,
    BuildParamaterizedConceptReference,
)
from trilogy.core.models.build.condition_utility import flatten_conditions
from trilogy.core.models.build.conditions import (
    BoolExpr,
    BuildBetween,
    BuildWhereClause,
)
from trilogy.core.models.build.constants import (
    _bare_constant,
    _constant_bool_comparison,
    is_constant,
    materialize_constant,
    requires_concept_nesting,
)
from trilogy.core.models.build.datasource import BuildColumnAssignment
from trilogy.core.models.build.factory.pins import FactoryPins
from trilogy.core.models.build.functions import (
    BuildCaseElse,
    BuildCaseWhen,
    BuildExpr,
    BuildFunction,
    BuildOrderItem,
)
from trilogy.core.models.build.lineage import BuildAlignItem, BuildRowsetLineage
from trilogy.core.models.core import ListWrapper, MapWrapper
from trilogy.core.models.datasource.columns import ColumnAssignment
from trilogy.utility import string_to_hash


class FactoryExpressions(FactoryPins):
    """Building an expression: a primitive, a function and its arguments,
    windows, conditions, presence probes and constants."""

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
        from trilogy.core.construction.concepts import arbitrary_to_concept

        name = generate_concept_name(arg)
        salted = bool(self.virtual_scope_salt) and self._reads_across_rows(arg)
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

    def _build_function(self, base: Function) -> Any:
        raw_args = self._raw_function_args(base)
        if base.operator == FunctionType.GROUP:
            grouped = self._group_of_aggregate(base, raw_args)
            if grouped is not None:
                return grouped
        if base.operator == FunctionType.GRAIN_PIN:
            saved, self._in_grain_pin = self._in_grain_pin, True
            try:
                pin_args = [self.handle_constant(self.build(c)) for c in raw_args]
            finally:
                self._in_grain_pin = saved
            return _built_function(base, pin_args)
        farguments: list[Any] = [self.handle_constant(self.build(c)) for c in raw_args]
        if base.operator == FunctionType.CASE:
            folded, farguments = _folded_case(farguments)
            if folded:
                return farguments
        return _built_function(base, farguments)

    def _raw_function_args(self, base: Function) -> list[Concept | FuncArgs]:
        """The function's arguments, a nested cross-row expression (or one a
        select pin reads) instantiated as a virtual intermediate concept."""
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
                or (
                    base.operator in FunctionClass.AGGREGATE_FUNCTIONS.value
                    and self._defaults_a_member(arg)
                )
            ):
                narg, _ = self.instantiate_concept(arg)
                raw_args.append(narg)
            else:
                raw_args.append(arg)
        return raw_args

    def _group_of_aggregate(
        self, base: Function, raw_args: list[Concept | FuncArgs]
    ) -> BuildFunction | None:
        """`group(agg) by k` over an aggregate with no `by` of its own: the
        aggregate re-keyed by the group's concept arguments (constants and the
        like are ignored)."""
        group_base = raw_args[0]
        if (
            isinstance(group_base, ConceptRef)
            and group_base.address in self.environment.concepts
            and not isinstance(
                self.environment.concepts[group_base.address], UndefinedConcept
            )
        ):
            group_base = self.environment.concepts[group_base.address]
        if not (
            isinstance(group_base, Concept)
            and isinstance(group_base.lineage, AggregateWrapper)
            and not group_base.lineage.by
        ):
            return None
        final_args: list[Concept | ConceptRef] = [
            x for x in raw_args[1:] if isinstance(x, (ConceptRef, Concept))
        ]
        _, rval = self.instantiate_concept(
            AggregateWrapper(function=group_base.lineage.function, by=final_args)
        )
        return _built_function(
            base,
            [rval, *[self.handle_constant(self.build(c)) for c in raw_args[1:]]],
        )

    def _reads_across_rows(self, expr: Any) -> bool:
        return bool(
            collect_cross_row_parts(
                expr, self.statement_concepts, self.environment, set()
            )
        )

    def _reads_rows(self, expr: Any) -> bool:
        """Whether `expr` ranks rows or reads one's own column: it is a value of
        that row, and absent where there is none."""
        if isinstance(expr, WindowItem):
            return True
        if isinstance(expr, (AggregateWrapper, MagicConstants)):
            return False
        if isinstance(expr, ConceptRef):
            found = self.statement_concepts.get(
                expr.address
            ) or self.environment.concepts.get(expr.address)
            if not isinstance(found, Concept):
                return False
            return found.lineage is None or self._reads_rows(found.lineage)
        return any(self._reads_rows(child) for child in _child_exprs(expr))

    def _where_scoped(self, base: ConceptRef) -> Any:
        """What `base` names, where its value depends on the rows it reads: the
        WHERE tests the one over every row, the select shows the one over the
        rows the WHERE kept."""
        if not self.virtual_scope_salt:
            return None
        concept = self.statement_concepts.get(
            base.address
        ) or self.environment.concepts.get(base.address)
        if (
            isinstance(concept, Concept)
            and self._reads_across_rows(concept.lineage)
            and not self._spells_a_key(concept)
        ):
            return concept.lineage
        return None

    def _spells_a_key(self, concept: Concept) -> bool:
        """`concept` is merged with a column that is stored, not computed: another
        name for it, whatever rows are read."""
        return any(
            isinstance(mate := self.environment.concepts.get(address), Concept)
            and mate.lineage is None
            for address in self.pseudonym_map.get(concept.address, ())
        )

    def _only_stored(self, base: ConceptRef) -> bool:
        """A source holds `base` and none binds a column it is computed from:
        the stored value is the only one there is to test."""
        bound = {
            column.concept.address
            for source in self.environment.datasources.values()
            for column in source.columns
        }
        if base.address not in bound:
            return False
        pending = [base.address]
        seen: set[str] = set()
        while pending:
            address = pending.pop()
            if address in seen or (address in bound and address != base.address):
                continue
            seen.add(address)
            found = self.statement_concepts.get(
                address
            ) or self.environment.concepts.get(address)
            if not isinstance(found, Concept):
                continue
            if found.lineage is not None:
                pending += [a.address for a in found.lineage.concept_arguments]
            elif bound.isdisjoint(self.pseudonym_map.get(address, ())):
                return True
        return False

    def _build_named(self, base: ConceptRef) -> Any:
        """A name read in an expression. One the WHERE scopes builds as the
        expression it names, so both spellings plan alike."""
        named = self._where_scoped(base)
        if (
            named is None
            or requires_concept_nesting(named)
            or self._reads_rows(named)
            or self._only_stored(base)
        ):
            return self._build_concept_ref(base)
        return self.build(named)

    def _build_unscoped(self, base: ConceptRef) -> BuildConcept:
        """`base` as the select builds it, what it is computed from included:
        a source is matched on the whole of it."""
        salt, self.virtual_scope_salt = self.virtual_scope_salt, None
        try:
            return self._build_concept_ref(base)
        finally:
            self.virtual_scope_salt = salt

    def _build_concept_ref(self, base: ConceptRef) -> BuildConcept:
        named = self._where_scoped(base)
        if named is not None and self._only_stored(base):
            return self._build_unscoped(base)
        if named is not None:
            return self.instantiate_concept(named)[1]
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

    def _build_function_call_wrapper(self, base: FunctionCallWrapper) -> BuildExpr:
        # function calls are kept around purely for the parse tree
        # so discard at the build point
        validation = requires_concept_nesting(base.content)
        if validation:
            _, built = self.instantiate_concept(validation)
            return built
        return self.build(base.content)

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

    def _build_where_clause(self, base: WhereClause) -> BuildWhereClause:

        conditional = self.build(base.conditional)
        if isinstance(conditional, bool):
            return BuildWhereClause(conditional=_constant_bool_comparison(conditional))
        if isinstance(
            conditional,
            BoolExpr,
        ):
            conditional = flatten_conditions(conditional)
        return BuildWhereClause(conditional=conditional)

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
        from trilogy.core.construction.concepts import arbitrary_to_concept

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

    def _build_align_item(self, base: AlignItem) -> BuildAlignItem:
        return BuildAlignItem(
            alias=base.alias,
            concepts=[self._build_concept_ref(x) for x in base.concepts],
            namespace=base.namespace,
            hidden=base.hidden,
        )

    def _build_rowset_lineage(self, base: RowsetLineage) -> BuildRowsetLineage:
        out = BuildRowsetLineage(
            name=base.name,
            derived_concepts=[x.address for x in base.derived_concepts],
            select=base.select,
            scalar=base.scalar,
        )
        return out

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


def _built_function(base: Function, arguments: list[Any]) -> BuildFunction:
    return BuildFunction(
        operator=base.operator,
        arguments=arguments,
        output_data_type=base.output_datatype,
        output_purpose=base.output_purpose,
        valid_inputs=base.valid_inputs,
        arg_count=base.arg_count,
    )


def _folded_case(arguments: list[Any]) -> tuple[bool, Any]:
    """A CASE's arms with every WHEN that folded false dropped, or `(True,
    value)` where it folds to a constant: the first WHEN that folded true, a
    lone ELSE, or NULL when every WHEN folded false and there is no ELSE."""
    case_args: list[Any] = []
    for arg in arguments:
        if isinstance(arg, BuildCaseWhen):
            if arg.comparison is True:
                return True, _bare_constant(arg.expr)
            if arg.comparison is False:
                continue
        case_args.append(arg)
    if len(case_args) == 1 and isinstance(case_args[0], BuildCaseElse):
        return True, _bare_constant(case_args[0].expr)
    if not case_args:
        return True, MagicConstants.NULL
    return False, case_args
