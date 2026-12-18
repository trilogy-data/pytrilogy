"""Derived-value scope diagnostics.

Implements the factual scope report of docs/SPEC_query_derived_value_scopes.md:
for every aggregate and window computation a query uses — including
computations reached through rowset membership, expression subqueries, and
named rowset references — describe the effective input population (filters
applied before the value is computed), grouping or partitioning, input grain
for nested computations, and filters applied to rows carrying the
already-computed value.

Each record carries a typed ``role``:

- ``selected_output`` — computed over the rows the statement WHERE admits;
- ``where_gate`` — computed to gate row admission in the WHERE (sees the
  population its own scope defines, NOT the peer WHERE conditions);
- ``upstream`` — computed inside a rowset/subquery this statement consumes.

Extraction runs on the post-normalization ``BuildSelectLineage`` (after HAVING
normalization and WHERE dual-scope splitting), so it reports the planner's
interpretation, not authored syntax. It is observational only: it must never
raise into query processing (callers wrap it) and executes no queries.
"""

from __future__ import annotations

from dataclasses import dataclass

from trilogy.constants import VIRTUAL_CONCEPT_PREFIX
from trilogy.core.constants import ALL_ROWS_ADDRESS, rowset_alias_prefix
from trilogy.core.enums import BooleanOperator, Derivation, FunctionClass, FunctionType
from trilogy.core.models.author.concept import Concept, ConceptArgs, ConceptRef
from trilogy.core.models.author.conditions import Conditional
from trilogy.core.models.author.functions import (
    AggregateWrapper,
    Function,
    NavigationWindowItem,
    NumberingWindowItem,
)
from trilogy.core.models.author.lineage import (
    MultiSelectLineage,
    RowsetItem,
    SelectLineage,
    SubqueryItem,
)
from trilogy.core.models.build.concept import BuildConcept, BuildConceptArgs
from trilogy.core.models.build.conditions import BuildConditional
from trilogy.core.models.build.functions import (
    BuildAggregateWrapper,
    BuildFilterItem,
    BuildFunction,
    BuildNavigationWindowItem,
    BuildNumberingWindowItem,
)
from trilogy.core.models.build.lineage import (
    BuildMultiSelectLineage,
    BuildRowsetItem,
    BuildRowsetLineage,
    BuildSelectLineage,
    BuildSubselectItem,
)
from trilogy.core.models.environment.environment import Environment
from trilogy.core.scope_diagnostics.render import _render_scoped_join, render_scope_expr
from trilogy.core.scope_diagnostics.scopes import (
    DerivedValueScope,
    Role,
    ScopeOrder,
    _short,
)
from trilogy.core.statements.author import SelectJoin
from trilogy.core.where_scope_normalization import WHERE_SCOPE_SALT

_WSCOPE_SUFFIX = f"_{WHERE_SCOPE_SALT}"


_CROSS_ROW_DERIVATIONS = frozenset(
    {Derivation.AGGREGATE, Derivation.WINDOW, Derivation.GROUP_TO}
)


def _conjuncts(expr: object) -> list:
    """Split a condition tree on top-level ANDs into reportable leaf conditions."""
    if (
        isinstance(expr, (BuildConditional, Conditional))
        and expr.operator == BooleanOperator.AND
    ):
        return _conjuncts(expr.left) + _conjuncts(expr.right)
    return [expr]


def _dedup(items: list[str]) -> list[str]:
    seen: set[str] = set()
    out: list[str] = []
    for item in items:
        if item not in seen:
            seen.add(item)
            out.append(item)
    return out


def _conjunct_concepts(conjunct: object) -> list[BuildConcept]:
    if isinstance(conjunct, BuildConcept):
        return [conjunct]
    if isinstance(conjunct, BuildConceptArgs):
        return list(conjunct.concept_arguments)
    return []


def _filter_addresses(conjuncts: list) -> frozenset[str]:
    """Salt-stripped addresses a set of conditions constrains. Dual-scope
    normalization gives a WHERE-side twin its own salted address, so stripping
    is what lets a WHERE and a HAVING atom on the same concept compare equal."""
    return frozenset(
        c.address.replace(_WSCOPE_SUFFIX, "")
        for conjunct in conjuncts
        for c in _conjunct_concepts(conjunct)
    )


def _references_cross_row(conjunct: object) -> bool:
    """True when the condition compares a value computed across the statement's
    own rows (aggregate/window/group-to, possibly expression-wrapped). Rowset
    handles are precomputed upstream populations and do not count."""
    stack = _conjunct_concepts(conjunct)
    seen: set[str] = set()
    while stack:
        concept = stack.pop()
        if concept.address in seen:
            continue
        seen.add(concept.address)
        if concept.derivation in _CROSS_ROW_DERIVATIONS:
            return True
        if concept.derivation == Derivation.ROWSET:
            continue
        if isinstance(concept.lineage, BuildConceptArgs):
            stack.extend(concept.lineage.concept_arguments)
    return False


def _authored_where_conjuncts(
    statement: BuildSelectLineage | BuildMultiSelectLineage, where_conjuncts: list
) -> list:
    # Scoped-join key canonicalization rewrites WHERE endpoints to their
    # group representative in the build lineage; report the AUTHORED filter
    # so a restriction never reads as a different business predicate. The
    # build conjuncts still drive cross-row classification (they carry
    # derivation) and pair 1:1 with the authored ones — normalization
    # rewrites endpoints, it never splits or reorders the AND tree.
    authored_where = (
        statement.authored_where_clause
        if isinstance(statement, BuildSelectLineage)
        else None
    )
    authored_conjuncts = (
        _conjuncts(authored_where.conditional) if authored_where else where_conjuncts
    )
    if len(authored_conjuncts) != len(where_conjuncts):
        authored_conjuncts = where_conjuncts  # can't align — show normalized
    return authored_conjuncts


@dataclass(frozen=True)
class _WhereSplit:
    row_filters: list[str]
    normalized_input: tuple[str, ...] | None
    admission_filters: list[str]
    row_filter_conjuncts: list


def _split_where_conjuncts(
    authored_conjuncts: list, where_conjuncts: list
) -> _WhereSplit:
    # A WHERE conjunct comparing a cross-row computed value admits rows by
    # that value; it is not a plain source restriction of its peers.
    row_filters: list[str] = []
    normalized_row_filters: list[str] = []
    admission_filters: list[str] = []
    row_filter_conjuncts: list = []
    for authored_c, build_c in zip(authored_conjuncts, where_conjuncts):
        if _references_cross_row(build_c):
            admission_filters.append(render_scope_expr(authored_c))
        else:
            row_filters.append(render_scope_expr(authored_c))
            normalized_row_filters.append(render_scope_expr(build_c))
            row_filter_conjuncts.append(build_c)
    normalized_input = (
        tuple(normalized_row_filters) if normalized_row_filters != row_filters else None
    )
    return _WhereSplit(
        row_filters, normalized_input, admission_filters, row_filter_conjuncts
    )


@dataclass(frozen=True)
class _Ctx:
    """Population context for the value being visited: filters restricting rows
    before it computes, computed-value admission gates on those rows, filters
    applied to rows carrying its result, and its computation role."""

    input_row_filters: tuple[str, ...]
    output_row_filters: tuple[str, ...]
    role: Role = "selected_output"
    admitted_by: tuple[str, ...] = ()
    # Normalized (planner) spelling of the input row filters, set only when it
    # diverges from the authored `input_row_filters`; None means no divergence.
    normalized_input_row_filters: tuple[str, ...] | None = None
    # Scoped-join declarations governing this computation's population.
    scoped_joins: tuple[str, ...] = ()
    # Salt-stripped addresses the above filters constrain, for warnings that
    # need to compare a WHERE atom against a HAVING atom concept-wise.
    input_row_filter_concepts: frozenset[str] = frozenset()
    output_row_filter_concepts: frozenset[str] = frozenset()


class _Extractor:
    def __init__(
        self,
        environment: Environment | None = None,
        scoped_joins: list[SelectJoin] | None = None,
    ) -> None:
        self.environment = environment
        self.scoped_joins = scoped_joins or []
        self.records: dict[str, DerivedValueScope] = {}
        self.record_names: set[str] = set()
        self.visited: set[str] = set()
        self.expanded_rowsets: set[str] = set()
        self.author_visited: set[str] = set()

    def _resolve_author(self, address: str, select: SelectLineage) -> Concept | None:
        found = select.local_concepts.get(address)
        if found is None and self.environment is not None:
            found = self.environment.concepts.get(address)
        return found

    def extract(
        self, statement: BuildSelectLineage | BuildMultiSelectLineage
    ) -> list[DerivedValueScope]:
        where = statement.where_clause
        having = statement.having_clause
        where_conjuncts = _conjuncts(where.conditional) if where else []
        split = _split_where_conjuncts(
            _authored_where_conjuncts(statement, where_conjuncts), where_conjuncts
        )
        scoped_join_strs = tuple(_render_scoped_join(j) for j in self.scoped_joins)
        having_conjuncts = _conjuncts(having.conditional) if having else []
        having_strs = [render_scope_expr(c) for c in having_conjuncts]
        output_addresses = {c.address for c in statement.output_components}
        self._visit_where_gates(where_conjuncts, output_addresses)
        # Select scope: outputs, HAVING, ORDER BY all compute over WHERE-admitted
        # rows; HAVING then restricts the rows carrying their results.
        select_ctx = _Ctx(
            input_row_filters=tuple(split.row_filters),
            output_row_filters=tuple(having_strs),
            role="selected_output",
            admitted_by=tuple(split.admission_filters),
            normalized_input_row_filters=split.normalized_input,
            scoped_joins=scoped_join_strs,
            input_row_filter_concepts=_filter_addresses(split.row_filter_conjuncts),
            output_row_filter_concepts=_filter_addresses(having_conjuncts),
        )
        for concept in statement.output_components:
            self.visit(concept, select_ctx)
        if having:
            for concept in having.concept_arguments:
                self.visit(concept, select_ctx)
        if statement.order_by:
            for item in statement.order_by.items:
                for concept in item.concept_arguments:
                    self.visit(concept, select_ctx)
        return self._finish()

    def _visit_where_gates(
        self, where_conjuncts: list, output_addresses: set[str]
    ) -> None:
        # WHERE-gate pass first: cross-row values referenced by the WHERE gate
        # rows using the population their own scope defines (dual-scope
        # normalization has already split them onto twin addresses where the
        # scopes diverge). A value that is ALSO a statement output shares one
        # planned computation — leave it to the select pass, where the
        # admission condition surfaces under `admitted_by`.
        for conjunct in where_conjuncts:
            ctx = _Ctx(
                input_row_filters=(),
                output_row_filters=(render_scope_expr(conjunct),),
                role="where_gate",
            )
            for concept in _conjunct_concepts(conjunct):
                if concept.address in output_addresses:
                    continue
                self.visit(concept, ctx)

    def visit(
        self, concept: BuildConcept, ctx: _Ctx, display: str | None = None
    ) -> None:
        if concept.address in self.visited:
            return
        self.visited.add(concept.address)
        lineage = concept.lineage
        if lineage is None:
            return
        if isinstance(lineage, BuildAggregateWrapper):
            self._record_aggregate(concept, lineage.function, lineage, ctx, display)
        elif isinstance(lineage, BuildFunction):
            if lineage.operator in FunctionClass.AGGREGATE_FUNCTIONS.value:
                self._record_aggregate(concept, lineage, None, ctx, display)
            else:
                for arg in lineage.concept_arguments:
                    self.visit(arg, ctx)
        elif isinstance(lineage, (BuildNumberingWindowItem, BuildNavigationWindowItem)):
            self._record_window(concept, lineage, ctx, display)
        elif isinstance(lineage, BuildFilterItem):
            # A row-scalar `x ? cond`: not itself reportable, but either side
            # may reference cross-row values. A filter directly feeding an
            # aggregate/window is handled at that computation's site instead.
            for arg in lineage.concept_arguments:
                self.visit(arg, ctx)
        elif isinstance(lineage, BuildRowsetItem):
            self._visit_rowset(concept, lineage, ctx)
        elif isinstance(lineage, BuildSubselectItem):
            # walk INTO the subselect (content/where/order), not just the
            # outer correlation arguments, so its computations get reported
            for arg in lineage.inner_concept_arguments + lineage.outer_arguments:
                self.visit(arg, ctx)
        # BuildMultiSelectLineage handles (union arms) are not walked in v1.

    def _normalized_filters(self, ctx: _Ctx, addition_filters: list[str]) -> list[str]:
        """The record's input filters in planner (normalized) spelling — the
        divergent authored base plus the shared collected additions. Empty when
        the base did not diverge (the authored form already tells the story)."""
        if ctx.normalized_input_row_filters is None:
            return []
        return _dedup(list(ctx.normalized_input_row_filters) + addition_filters)

    def _add_record(self, key: str, scope: DerivedValueScope) -> None:
        # A rowset body expansion and a direct output reference can describe
        # the same computation; first record under a display name wins.
        if scope.name in self.record_names:
            return
        self.records[key] = scope
        self.record_names.add(scope.name)

    def _record_aggregate(
        self,
        concept: BuildConcept,
        function: BuildFunction,
        wrapper: BuildAggregateWrapper | None,
        ctx: _Ctx,
        display: str | None = None,
    ) -> None:
        addition_filters: list[str] = []
        input_values: list[str] = []
        input_grain: list[str] = []
        self._collect_inputs(
            function.concept_arguments, input_values, input_grain, addition_filters
        )
        input_row_filters = list(ctx.input_row_filters) + addition_filters
        # For count/count-distinct the counted identity is load-bearing: report
        # the argument's OWN grain so it can be compared with the row identity
        # the question asks for. This is not the input relation's row grain
        # (discovery decides that), hence the distinct field.
        argument_grain: list[str] = []
        if function.operator in (FunctionType.COUNT, FunctionType.COUNT_DISTINCT):
            for arg in function.concept_arguments:
                sources = (
                    arg.lineage.content_concept_arguments
                    if isinstance(arg.lineage, BuildFilterItem)
                    else [arg]
                )
                for src in sources:
                    if src.grain:
                        argument_grain.extend(
                            _short(c) for c in sorted(src.grain.components)
                        )
        self._add_record(
            concept.address,
            DerivedValueScope(
                name=display or _short(concept.address),
                kind="aggregate",
                expression=render_scope_expr(function),
                role=ctx.role,
                input_row_filters=_dedup(input_row_filters),
                normalized_input_row_filters=self._normalized_filters(
                    ctx, addition_filters
                ),
                scoped_joins=list(ctx.scoped_joins),
                admitted_by=_dedup(list(ctx.admitted_by)),
                input_grain=_dedup(input_grain),
                argument_grain=_dedup(argument_grain),
                group_by=self._group_of(concept, wrapper),
                output_row_filters=_dedup(list(ctx.output_row_filters)),
                input_values=_dedup(input_values),
                grain_inherited=wrapper.grain_inherited if wrapper else False,
            ),
        )
        for arg in function.concept_arguments:
            self.visit(arg, ctx)
        if wrapper:
            for arg in wrapper.by:
                self.visit(arg, ctx)

    def _record_window(
        self,
        concept: BuildConcept,
        window: BuildNumberingWindowItem | BuildNavigationWindowItem,
        ctx: _Ctx,
        display: str | None = None,
    ) -> None:
        if isinstance(window, BuildNavigationWindowItem):
            content_concepts = [
                a for a in [window.content] if isinstance(a, BuildConcept)
            ]
        else:
            content_concepts = list(window.arguments)
        addition_filters: list[str] = []
        input_values: list[str] = []
        input_grain: list[str] = []
        self._collect_inputs(
            content_concepts, input_values, input_grain, addition_filters
        )
        input_row_filters = list(ctx.input_row_filters) + addition_filters
        self._add_record(
            concept.address,
            DerivedValueScope(
                name=display or _short(concept.address),
                kind="window",
                expression=render_scope_expr(window),
                role=ctx.role,
                input_row_filters=_dedup(input_row_filters),
                normalized_input_row_filters=self._normalized_filters(
                    ctx, addition_filters
                ),
                scoped_joins=list(ctx.scoped_joins),
                admitted_by=_dedup(list(ctx.admitted_by)),
                input_grain=_dedup(input_grain),
                partition_by=[_short(c.address) for c in window.over],
                order_by=[
                    ScopeOrder(
                        expression=render_scope_expr(item.expr),
                        direction=item.order.value,
                    )
                    for item in window.order_by
                ],
                output_row_filters=_dedup(list(ctx.output_row_filters)),
                input_values=_dedup(input_values),
                where_concepts=ctx.input_row_filter_concepts,
                having_concepts=ctx.output_row_filter_concepts,
                order_by_concepts=_filter_addresses(
                    [item.expr for item in window.order_by]
                ),
            ),
        )
        for arg in content_concepts + list(window.over):
            self.visit(arg, ctx)
        for item in window.order_by:
            for arg in item.concept_arguments:
                self.visit(arg, ctx)

    def _collect_inputs(
        self,
        args: list[BuildConcept],
        input_values: list[str],
        input_grain: list[str],
        input_row_filters: list[str],
    ) -> None:
        """Classify a computation's direct concept arguments: filtered-argument
        conditions and consumed rowset populations become input row filters; consumed
        derived values contribute their names and grain."""
        for arg in args:
            lineage = arg.lineage
            if isinstance(lineage, BuildFilterItem):
                input_row_filters.extend(
                    render_scope_expr(c) for c in _conjuncts(lineage.where.conditional)
                )
                self._collect_inputs(
                    lineage.content_concept_arguments,
                    input_values,
                    input_grain,
                    input_row_filters,
                )
            elif arg.derivation == Derivation.AGGREGATE:
                input_values.append(_short(arg.address))
                wrapper = (
                    lineage if isinstance(lineage, BuildAggregateWrapper) else None
                )
                input_grain.extend(g for g in self._group_of(arg, wrapper) if g != "*")
            elif arg.derivation == Derivation.WINDOW:
                input_values.append(_short(arg.address))
                if arg.grain:
                    input_grain.extend(_short(c) for c in sorted(arg.grain.components))
            elif arg.derivation == Derivation.ROWSET and isinstance(
                lineage, BuildRowsetItem
            ):
                if lineage.content.derivation in (
                    Derivation.AGGREGATE,
                    Derivation.WINDOW,
                    Derivation.ROWSET,
                ):
                    input_values.append(_short(arg.address))
                input_row_filters.extend(self._rowset_filters(lineage.rowset))
                input_grain.extend(
                    _short(c) for c in self._rowset_grain(lineage.rowset)
                )

    def _visit_rowset(
        self, handle: BuildConcept, item: BuildRowsetItem, ctx: _Ctx
    ) -> None:
        """A rowset output computes against the rowset's own population: its
        select's WHERE (not the outer statement's) restricts its inputs, and its
        HAVING restricts rows carrying its results. The inner value is displayed
        under the outer handle's name (`rowset.alias`) rather than its internal
        mangled name. The rowset body is then expanded so gating computations
        (HAVING/WHERE eligibility aggregates) are reported even when the outer
        statement only consumes a plain key from the rowset."""
        select = item.rowset.select
        input_row_filters = tuple(self._rowset_filters(item.rowset))
        having = select.having_clause
        output_row_filters = (
            tuple(render_scope_expr(c) for c in _conjuncts(having.conditional))
            if having
            else ()
        )
        self.visit(
            item.content,
            _Ctx(input_row_filters, output_row_filters, role="upstream"),
            display=_short(handle.address),
        )
        self._expand_rowset(item.rowset.name, select)

    def _expand_rowset(
        self, name: str, select: SelectLineage | MultiSelectLineage
    ) -> None:
        """Report cross-row computations the rowset's own HAVING/WHERE depend
        on. These gate which rows the outer statement ever sees, so omitting
        them lets a consumer claim scopes validated logic the report never
        showed (q95 eligibility aggregates, q14 tuple qualification). Walks the
        AUTHOR select — the rowset's build lineage is not materialized on the
        outer statement — which is faithful for filters/grain and cheap."""
        if name in self.expanded_rowsets:
            return
        self.expanded_rowsets.add(name)
        if not isinstance(select, SelectLineage):
            return  # union/multiselect arm expansion is deferred
        where = select.where_clause
        having = select.having_clause
        input_row_filters = (
            tuple(render_scope_expr(c) for c in _conjuncts(where.conditional))
            if where
            else ()
        )
        having_strs = (
            tuple(render_scope_expr(c) for c in _conjuncts(having.conditional))
            if having
            else ()
        )
        addresses: list[str] = []
        if having:
            addresses.extend(ref.address for ref in having.concept_arguments)
        if where:
            addresses.extend(ref.address for ref in where.concept_arguments)
        for address in addresses:
            concept = self._resolve_author(address, select)
            if concept is not None:
                self._visit_author(
                    concept, name, select, input_row_filters, having_strs
                )

    def _visit_author(
        self,
        concept: Concept,
        rowset_name: str,
        select: SelectLineage,
        input_row_filters: tuple[str, ...],
        output_row_filters: tuple[str, ...],
    ) -> None:
        key = f"{rowset_name}::{concept.address}"
        if key in self.author_visited:
            return
        self.author_visited.add(key)
        if concept.address.split(".", 1)[0].startswith("_subquery"):
            self._visit_subquery_copy(
                concept, rowset_name, select, input_row_filters, output_row_filters
            )
            return
        lineage = concept.lineage
        if lineage is None:
            return
        # Boundary crossings: a member of ANOTHER statement computes in that
        # statement's context, never this consumer's.
        if isinstance(lineage, RowsetItem):
            self._visit_author_rowset_member(lineage)
            return
        if isinstance(lineage, SubqueryItem):
            child = self._resolve_author(lineage.content.address, select)
            if child is not None:
                self._visit_author(
                    child, rowset_name, select, input_row_filters, output_row_filters
                )
            return
        record = self._author_record(
            concept, lineage, rowset_name, select, input_row_filters, output_row_filters
        )
        if record is not None:
            self._add_record(key, record)
        # follow references so expression-wrapped computations are reached
        if isinstance(lineage, ConceptArgs):
            for ref in lineage.concept_arguments:
                child = self._resolve_author(ref.address, select)
                if child is not None:
                    self._visit_author(
                        child,
                        rowset_name,
                        select,
                        input_row_filters,
                        output_row_filters,
                    )

    def _visit_subquery_copy(
        self,
        concept: Concept,
        rowset_name: str,
        select: SelectLineage,
        input_row_filters: tuple[str, ...],
        output_row_filters: tuple[str, ...],
    ) -> None:
        """An anonymous `(select …)` subquery namespace holds an INLINED copy of
        whatever it references — recording that copy here would stamp it with
        this consumer's name, filters, and grain. Redirect to the true owner
        (usually a named rowset output); if none resolves, report nothing
        rather than something wrong."""
        if self.environment is None:
            return
        stripped = concept.address.split(".", 1)[1]
        owner = self.environment.concepts.get(stripped)
        if owner is not None and owner.lineage is not None:
            self._visit_author(
                owner, rowset_name, select, input_row_filters, output_row_filters
            )

    def _author_record(
        self,
        concept: Concept,
        lineage: object,
        rowset_name: str,
        select: SelectLineage,
        input_row_filters: tuple[str, ...],
        output_row_filters: tuple[str, ...],
    ) -> DerivedValueScope | None:
        """The record of an aggregate or window an author statement computes,
        named as `rowset.alias`: rowset bodies rewrite member names to
        `_{rowset}_{alias}`, and the bookkeeping prefix is stripped."""
        mangle = rowset_alias_prefix(rowset_name)

        def clean(text: str) -> str:
            return text.replace(mangle, "")

        display = f"{rowset_name}.{clean(concept.name)}"
        input_strs = [clean(f) for f in input_row_filters]
        output_strs = [clean(f) for f in output_row_filters]
        if isinstance(lineage, AggregateWrapper):
            return DerivedValueScope(
                name=display,
                kind="aggregate",
                expression=clean(render_scope_expr(lineage.function)),
                role="upstream",
                input_row_filters=input_strs,
                group_by=[
                    clean(g) for g in self._author_group(list(lineage.by), select)
                ],
                output_row_filters=output_strs,
            )
        if (
            isinstance(lineage, Function)
            and lineage.operator in FunctionClass.AGGREGATE_FUNCTIONS.value
        ):
            return DerivedValueScope(
                name=display,
                kind="aggregate",
                expression=clean(render_scope_expr(lineage)),
                role="upstream",
                input_row_filters=input_strs,
                group_by=[clean(g) for g in self._author_group([], select)],
                output_row_filters=output_strs,
            )
        if isinstance(lineage, (NumberingWindowItem, NavigationWindowItem)):
            return DerivedValueScope(
                name=display,
                kind="window",
                expression=clean(render_scope_expr(lineage)),
                role="upstream",
                input_row_filters=input_strs,
                partition_by=[clean(render_scope_expr(o)) for o in lineage.over],
                output_row_filters=output_strs,
            )
        return None

    def _visit_author_rowset_member(self, item: RowsetItem) -> None:
        """Cross a rowset boundary during author traversal: the referenced
        member computes against ITS rowset's population (name, WHERE, HAVING,
        grain) — never the consuming statement's."""
        rowset = item.rowset
        select = rowset.select
        self._expand_rowset(rowset.name, select)
        if not isinstance(select, SelectLineage):
            return
        where = select.where_clause
        having = select.having_clause
        input_row_filters = (
            tuple(render_scope_expr(c) for c in _conjuncts(where.conditional))
            if where
            else ()
        )
        output_row_filters = (
            tuple(render_scope_expr(c) for c in _conjuncts(having.conditional))
            if having
            else ()
        )
        member = self._resolve_author(item.content.address, select)
        if member is not None:
            self._visit_author(
                member, rowset.name, select, input_row_filters, output_row_filters
            )

    def _author_group(self, by: list, select: SelectLineage) -> list[str]:
        keys = [
            render_scope_expr(b)
            for b in by
            if not (
                isinstance(b, (ConceptRef, Concept)) and b.address == ALL_ROWS_ADDRESS
            )
        ]
        if by:
            return keys or ["*"]
        components = sorted(select.grain.components)
        grain_keys = [_short(c) for c in components if c != ALL_ROWS_ADDRESS]
        return grain_keys or ["*"]

    def _rowset_filters(self, rowset: BuildRowsetLineage) -> list[str]:
        where = rowset.select.where_clause
        if not where:
            return []
        return [render_scope_expr(c) for c in _conjuncts(where.conditional)]

    def _rowset_grain(self, rowset: BuildRowsetLineage) -> list[str]:
        select: SelectLineage | MultiSelectLineage = rowset.select
        return sorted(select.grain.components)

    def _group_of(
        self, concept: BuildConcept, wrapper: BuildAggregateWrapper | None
    ) -> list[str]:
        if wrapper is not None:
            by_keys = [
                _short(c.address) for c in wrapper.by if c.address != ALL_ROWS_ADDRESS
            ]
            return by_keys or ["*"]
        components = sorted(concept.grain.components) if concept.grain else []
        grain_keys = [_short(c) for c in components if c != ALL_ROWS_ADDRESS]
        return grain_keys or ["*"]

    def _finish(self) -> list[DerivedValueScope]:
        """Name cleanup and role annotation. WHERE dual-scope twins pair by
        computation shape so both entries carry the authored alias; roles are
        then made explicit in the display name — the role is never encoded
        only in the name (the typed field is authoritative)."""
        scopes = list(self.records.values())
        # Anonymous virtuals (inline WHERE/HAVING/ORDER BY computations) have
        # no stable authored name — display the expression instead of the
        # minted internal name.
        for scope in scopes:
            if scope.name.startswith(VIRTUAL_CONCEPT_PREFIX):
                scope.name = scope.expression

        def _signature(scope: DerivedValueScope) -> tuple:
            return (
                scope.kind,
                scope.expression.replace(_WSCOPE_SUFFIX, ""),
                tuple(g.replace(_WSCOPE_SUFFIX, "") for g in scope.group_by),
                tuple(scope.partition_by),
            )

        paired: set[int] = set()
        for gate in [s for s in scopes if s.role == "where_gate"]:
            matches = [
                other
                for other in scopes
                if other.role == "selected_output"
                and _signature(other) == _signature(gate)
            ]
            if len(matches) == 1:
                gate.name = matches[0].name
                paired.add(id(matches[0]))
        for scope in scopes:
            if scope.role == "where_gate":
                scope.name = f"{scope.name} — used by WHERE comparison"
            elif id(scope) in paired:
                scope.name = f"{scope.name} — selected output after row admission"
        return scopes


def extract_derived_value_scopes(
    statement: BuildSelectLineage | BuildMultiSelectLineage,
    environment: Environment | None = None,
    scoped_joins: list[SelectJoin] | None = None,
) -> list[DerivedValueScope]:
    """Walk a built select's reachable concepts — including rowset membership
    and subquery dependencies — and report every unique aggregate/window
    computation's effective scope. Cycle-safe; deduplicates by planned
    computation identity. ``environment`` enables resolving cross-rowset
    references (a rowset whose body consumes another rowset). ``scoped_joins``
    are the statement's authored query-scoped joins, reported so a WHERE
    endpoint the planner rewrote to a join representative reads as a join
    equivalence rather than a changed filter."""
    return _Extractor(environment, scoped_joins).extract(statement)
