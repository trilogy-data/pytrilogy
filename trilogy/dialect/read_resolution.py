"""What a CTE's render reads, resolved without rendering it: the tree of
parent columns each clause and concept reads (`ReadResolver`).

The resolver makes the renderer's decisions (a sourced read or a lineage
expansion, the pseudonym twin, the existence source, the join key) and none
of its SQL, so the optimizer can ask what a CTE consumes at the cost of the
decisions alone."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date, datetime
from typing import Any

from trilogy.constants import PRESENCE_MARKER_PREFIX, MagicConstants
from trilogy.core.enums import (
    AggregateGroupingMode,
    FunctionClass,
    FunctionType,
    GroupMode,
    UnnestMode,
)
from trilogy.core.models.build.concept import (
    BuildConcept,
    BuildParamaterizedConceptReference,
)
from trilogy.core.models.build.conditions import (
    BuildBetween,
    BuildComparison,
    BuildConditional,
    BuildParenthetical,
    BuildSubselectComparison,
)
from trilogy.core.models.build.datasource import BuildDatasource
from trilogy.core.models.build.functions import (
    BuildAggregateWrapper,
    BuildCaseElse,
    BuildCaseSimpleWhen,
    BuildCaseWhen,
    BuildFilterItem,
    BuildFunction,
    BuildNavigationWindowItem,
    BuildNumberingWindowItem,
)
from trilogy.core.models.build.lineage import (
    BuildMultiSelectLineage,
    BuildRowsetItem,
    BuildSubselectItem,
)
from trilogy.core.models.core import (
    ArrayType,
    ListWrapper,
    MapWrapper,
    TupleWrapper,
)
from trilogy.core.models.datasource.columns import RawColumnExpr
from trilogy.core.models.execute.cte import CTE, UnionCTE
from trilogy.core.models.execute.cte_grouping import filter_case_elided
from trilogy.core.models.execute.cte_reads import INVALID_ALIAS_PREFIX
from trilogy.core.models.execute.joins import GuardTerm, Join
from trilogy.core.models.execute.pairs import ConceptPair, coalesced_key_groups
from trilogy.core.models.execute.recursive_cte import RecursiveCTE
from trilogy.core.models.execute.sources import (
    SemiJoinFilter,
    UnnestJoin,
    _datasource_column_for_concept,
)
from trilogy.dialect.base_concepts import (
    _own_aggregate_definition,
    _planned_rollup,
    _reads_unfiltered_partial,
)
from trilogy.dialect.base_ctes import _having_aliases
from trilogy.dialect.base_expressions import (
    MEMBERSHIP_OPERATORS,
    ExpressionRenderer,
    _constant_column,
    _unwrap_parenthetical,
    _visible_output,
)
from trilogy.dialect.base_membership import (
    _composite_set_concepts,
    _existence_alias,
    _is_build_row_tuple,
    _parameterized_list_value,
    common_existence_source,
)
from trilogy.dialect.common import _cte_side, _renders_in_from

Aliases = set[str] | None
_MISSING = "<missing>"
_LITERALS = (int, float, str, bool, date, datetime)
_SELECTS_AN_ALIAS = (
    UnnestMode.CROSS_APPLY,
    UnnestMode.SNOWFLAKE,
    UnnestMode.CROSS_JOIN_UNNEST,
    UnnestMode.PRESTO,
)


class Unresolvable(ValueError):
    """A read the render would refuse: a strict reference with no source."""


@dataclass
class ReadNode:
    """What one concept, clause or CTE reads: its own parent columns, as
    (source, address), and the nodes it is rendered from."""

    concept: BuildConcept | None = None
    reads: list[tuple[str, str]] = field(default_factory=list)
    children: list[ReadNode] = field(default_factory=list)
    strict: bool = False

    def read(self, source: str, address: str) -> None:
        self.reads.append((source, address))

    def used_map(self) -> dict[str, set[str]]:
        used: dict[str, set[str]] = {}
        seen: set[int] = set()
        pending = [self]
        while pending:
            node = pending.pop()
            if id(node) in seen:
                continue
            seen.add(id(node))
            for source, address in node.reads:
                used.setdefault(source, set()).add(address)
            pending.extend(node.children)
        return used


def _null_literal(value: Any) -> bool:
    return value is None or value is MagicConstants.NULL


def canonical_render_siblings(
    c: BuildConcept, cte: CTE | UnionCTE
) -> list[BuildConcept]:
    """Concepts in this CTE sharing ``c``'s canonical lineage but bound under
    a different address. A concept materialized-as-root (lineage stripped
    because its canonical lineage is precomputed) has no source_map entry of
    its own when the plan binds a canonical sibling instead, e.g. an inline
    ``year(d)`` selected alongside a named concept with the same lineage.
    The sibling produces the same SQL expression, so rendering through it
    satisfies ``c``. A canonically-equivalent concept under the *same*
    address but carrying lineage (the un-stripped duplicate) also qualifies."""
    siblings: list[BuildConcept] = []
    for source in (cte.output_columns, cte.source.output_concepts):
        for other in source:
            if other is c or any(other is s for s in siblings):
                continue
            if other.canonical_address != c.canonical_address:
                continue
            if other.lineage is None and not cte.source_map.get(other.address, []):
                continue
            siblings.append(other)
    return siblings


class ReadResolver:
    """Resolves reads the way `dialect` renders them. One resolver holds one
    resolution per concept per CTE, sound while those CTEs do not change."""

    def __init__(self, dialect: ExpressionRenderer) -> None:
        self.dialect = dialect
        # by identity, as the renderer's own memo: two concepts of one
        # address may differ in lineage. The key's objects are held so an id
        # cannot be recycled under the memo.
        self._concepts: dict[
            tuple[int, int, bool],
            tuple[BuildConcept, CTE | UnionCTE, ReadNode | Unresolvable],
        ] = {}
        self._overrides: frozenset[str] = frozenset()

    def cte(self, cte: CTE | UnionCTE) -> ReadNode:
        node = ReadNode()
        if isinstance(cte, UnionCTE):
            node.children.extend(self.cte(child) for child in cte.internal_ctes)
            self._order_by(node, cte)
        elif isinstance(cte, RecursiveCTE):
            node.children.extend(self.cte(child) for child in cte.internal_ctes)
        else:
            with cte.frozen_scope():
                self._select_cte(node, cte)
        return node

    def _select_cte(self, node: ReadNode, cte: CTE) -> None:
        selected = self._select(node, cte)
        self._source(node, cte)
        placement = cte.condition_placement
        if placement.where is not None:
            self.expr(node, placement.where, cte)
        for semi in cte.semi_join_filters:
            self._semi_join(node, cte, semi)
        if placement.qualify is not None:
            self.expr(node, placement.qualify, cte)
        if placement.having is not None:
            aliases = (
                _having_aliases(cte, dict.fromkeys(selected, ""))
                if self.dialect.SUPPORTS_ALIAS_IN_HAVING
                else None
            )
            self.expr(node, placement.having, cte, aliases=aliases)
        self._group_by(node, cte, selected)
        if cte.render_from_clause:
            for join in cte.joins:
                self._join(node, cte, join)
        self._order_by(node, cte)

    def _select(self, node: ReadNode, cte: CTE) -> set[str]:
        """The select list's reads; returns the addresses it projects."""
        aliased: set[str] = set()
        if self.dialect.UNNEST_MODE in _SELECTS_AN_ALIAS:
            aliased = {c.address for c in cte.join_derived_concepts}
        selected: set[str] = set()
        for column in cte.output_columns:
            if column.address in cte.hidden_concepts:
                continue
            selected.add(column.address)
            if column.address not in aliased:
                node.children.append(self.concept(column, cte))
        return selected

    def _source(self, node: ReadNode, cte: CTE) -> None:
        if cte.render_from_clause or not cte.joins or not cte.join_derived_concepts:
            return
        if self.dialect.UNNEST_MODE is not UnnestMode.DIRECT:
            self.expr(node, cte.join_derived_concepts[0], cte)

    def _semi_join(self, node: ReadNode, cte: CTE, semi: SemiJoinFilter) -> None:
        for probe, _ in semi.keys:
            self.expr(node, probe, cte)
        if semi.source is not None:
            node.children.append(self.cte(semi.source))
            return
        for _, member in semi.keys:
            node.read(semi.feeder, member.address)

    def _group_by(self, node: ReadNode, cte: CTE, selected: set[str]) -> None:
        if not cte.group_to_grain:
            return
        spec = cte.grouping_sets
        by_position = self.dialect.GROUP_MODE is not GroupMode.AUTO
        sets = spec is not None and bool(spec.by or spec.sets)
        if by_position or sets:
            # the position of a grouped expression is looked up by its render
            node.children.extend(
                self.concept(c, cte)
                for c in cte.output_columns
                if c.address in selected
            )
        if spec is None or not sets:
            node.children.extend(self.concept(c, cte) for c in cte.group_concepts)
            return
        grouped: list[BuildConcept] = list(spec.by)
        if spec.mode is AggregateGroupingMode.GROUPING_SETS:
            grouped = [c for grouping_set in spec.sets for c in grouping_set]
        for concept in grouped:
            if not (by_position and concept.address in selected):
                node.children.append(self.concept(concept, cte))

    def _order_by(self, node: ReadNode, cte: CTE | UnionCTE) -> None:
        for item in cte.order_by.items if cte.order_by else []:
            ordered = item.expr
            if not isinstance(ordered, BuildConcept):
                self.expr(node, ordered, cte, strict=True)
                continue
            if _constant_column(ordered, cte):
                continue
            visible = (
                _visible_output(ordered, cte)
                if self.dialect.ALIAS_ORDER_REFERENCING_ALLOWED
                else None
            )
            if visible is None:
                self.expr(node, ordered, cte, strict=True)
            elif cte.source_map.get(visible.address) or cte.source_map.get(
                ordered.address
            ):
                self.expr(node, ordered, cte)

    def _join(self, node: ReadNode, cte: CTE, join: Join | UnnestJoin) -> None:
        if isinstance(join, UnnestJoin):
            if self.dialect.UNNEST_MODE is not UnnestMode.DIRECT:
                self.expr(node, join.object_to_unnest, cte)
            return
        for pairs in coalesced_key_groups(join.pairs or [], _cte_side):
            self._join_column(node, cte, join.right, pairs[0].right)
            for pair in pairs:
                self._left_key(node, cte, join, pair)
        for clause in join.guard:
            for term in clause:
                self._guard_term(node, cte, term)
        if join.condition:
            self.expr(node, join.condition, cte)

    def _left_key(
        self, node: ReadNode, cte: CTE, join: Join, pair: ConceptPair
    ) -> None:
        local = join.left_local
        if local is None:
            parent = cte.parent_instance(pair.node)
            if not _renders_in_from(cte, join, parent):
                raise Unresolvable(
                    f"Join key {pair.left.address} of {cte.name} is out of scope"
                )
            self._join_column(node, cte, pair.node, pair.left)
            return
        sources = cte.source_map.get(pair.left.address)
        if isinstance(local, BuildDatasource) and sources and len(sources) > 1:
            column = _datasource_column_for_concept(local, pair.left)
            if isinstance(column, str):
                node.read(local.safe_identifier, pair.left.address)
                return
        self.expr(node, pair.left, cte)

    def _join_column(
        self, node: ReadNode, cte: CTE, side: CTE | UnionCTE, concept: BuildConcept
    ) -> None:
        parent = cte.parent_instance(side)
        column = cte.column_for(parent, concept)
        if isinstance(column, str):
            node.read(cte.alias_of(parent), concept.address)
        elif isinstance(column, (BuildFunction, BuildAggregateWrapper)):
            self.expr(node, column, parent)

    def _guard_term(self, node: ReadNode, cte: CTE, term: GuardTerm) -> None:
        parent = cte.parent_instance(term.node)
        column = cte.column_for(parent, term.concept)
        if PRESENCE_MARKER_PREFIX in term.concept.address and not isinstance(
            column, str
        ):
            raise Unresolvable(
                f"Presence marker {term.concept.address} lost its column"
            )
        self._join_column(node, cte, term.node, term.concept)

    def expr(
        self,
        node: ReadNode,
        e: Any,
        cte: CTE | UnionCTE | None,
        strict: bool = False,
        aliases: Aliases = None,
    ) -> None:
        """Add to `node` what rendering `e` in `cte` reads."""
        if isinstance(e, BuildSubselectComparison) or (
            isinstance(e, BuildComparison) and e.operator in MEMBERSHIP_OPERATORS
        ):
            self._membership(node, e, cte, strict, aliases)
        elif isinstance(e, (BuildComparison, BuildConditional)):
            self.expr(node, e.left, cte, strict, aliases)
            self.expr(node, e.right, cte, strict, aliases)
        elif isinstance(e, BuildBetween):
            for part in (e.left, e.low, e.high):
                self.expr(node, part, cte, strict, aliases)
        elif isinstance(e, (BuildNumberingWindowItem, BuildNavigationWindowItem)):
            for over in e.over:
                self.expr(node, over, cte, strict, aliases)
            self._window(node, e, cte, strict, aliases)
        elif isinstance(e, BuildParenthetical):
            if isinstance(e.content, list):
                for part in e.content:
                    self.expr(node, part, cte, strict, aliases)
            else:
                self.expr(node, e.content, cte, strict, aliases)
        elif isinstance(e, BuildCaseWhen):
            self.expr(node, e.comparison, cte, strict, aliases)
            self.expr(node, e.expr, cte, strict, aliases)
        elif isinstance(e, BuildCaseSimpleWhen):
            self.expr(node, e.value_expr, cte, strict, aliases)
            self.expr(node, e.expr, cte, strict, aliases)
        elif isinstance(e, BuildCaseElse):
            self.expr(node, e.expr, cte, strict, aliases)
        elif isinstance(e, BuildFunction):
            self._function(node, e, cte, strict, aliases)
        elif isinstance(e, BuildAggregateWrapper):
            self.expr(node, e.function, cte, strict)
        elif isinstance(e, BuildFilterItem):
            self.expr(node, e.where.conditional, cte, strict, aliases)
            self.expr(node, e.content, cte, strict, aliases)
        elif isinstance(e, BuildConcept):
            self._reference(node, e, cte, strict, aliases)
        elif isinstance(e, BuildParamaterizedConceptReference):
            if not self.dialect._renders_as_parameter(e) and e.concept.lineage:
                self.expr(node, e.concept.lineage, cte)
        elif isinstance(e, (TupleWrapper, ListWrapper)):
            for part in e:
                self.expr(node, part, cte, strict)
        elif isinstance(e, MapWrapper):
            for key, value in e.items():
                self.expr(node, key, cte, strict)
                self.expr(node, value, cte, strict)
        elif isinstance(e, list):
            for part in e:
                self.expr(node, part, cte)

    def _function(
        self,
        node: ReadNode,
        e: BuildFunction,
        cte: CTE | UnionCTE | None,
        strict: bool,
        aliases: Aliases,
    ) -> None:
        if e.operator in FunctionClass.AGGREGATE_FUNCTIONS.value:
            aliases = None
        for argument in e.arguments:
            self.expr(node, argument, cte, strict, aliases)

    def _window(
        self,
        node: ReadNode,
        e: BuildNumberingWindowItem | BuildNavigationWindowItem,
        cte: CTE | UnionCTE | None,
        strict: bool,
        aliases: Aliases,
    ) -> None:
        for item in e.order_by:
            self.expr(node, item.expr, cte, strict, aliases)
        if isinstance(e, BuildNavigationWindowItem):
            self.expr(node, e.content, cte, strict, aliases)

    def _reference(
        self,
        node: ReadNode,
        e: BuildConcept,
        cte: CTE | UnionCTE | None,
        strict: bool,
        aliases: Aliases,
    ) -> None:
        if e.address in self._overrides:
            return
        if self.dialect._constant_binds_as_parameter(e) and not (
            cte and cte.source_map.get(e.address)
        ):
            return
        if aliases is not None and e.address in aliases:
            return
        if cte:
            node.children.append(self.concept(e, cte, strict))

    def concept(
        self, c: BuildConcept, cte: CTE | UnionCTE, strict: bool = False
    ) -> ReadNode:
        """What rendering `c` in `cte` reads. Raises `Unresolvable` where a
        strict render would refuse."""
        if self._overrides:
            return self._candidates(c, cte, strict)
        key = (id(c), id(cte), strict)
        hit = self._concepts.get(key)
        if hit is None:
            try:
                hit = (c, cte, self._candidates(c, cte, strict))
            except Unresolvable as unresolvable:
                hit = (c, cte, unresolvable)
            self._concepts[key] = hit
        if isinstance(hit[2], Unresolvable):
            raise hit[2]
        return hit[2]

    def _candidates(
        self, c: BuildConcept, cte: CTE | UnionCTE, strict: bool
    ) -> ReadNode:
        """`c` itself, else the first of its twins this CTE can render: a
        pseudonym it carries, or a sibling of its canonical lineage."""
        candidates: list[BuildConcept] = []
        if c.pseudonyms:
            candidates += [y for y in [cte.get_concept(x) for x in c.pseudonyms] if y]
            for candidate in list(candidates):
                candidates += [
                    y
                    for y in [cte.get_concept(x) for x in candidate.pseudonyms]
                    if y and y.address != c.address and y not in candidates
                ]
        if c.lineage is None and not cte.source_map.get(c.address, []):
            candidates += canonical_render_siblings(c, cte)
        for candidate in [c, *candidates] if candidates else []:
            try:
                return self._resolve(candidate, cte, strict=True)
            except Unresolvable:
                continue
        return self._resolve(c, cte, strict)

    def choice(
        self,
        c: BuildConcept,
        cte: CTE | UnionCTE,
        strict: bool,
        overrides: frozenset[str] = frozenset(),
    ) -> tuple[BuildConcept, bool]:
        """The concept `c` renders as in `cte`, itself or the twin chosen,
        and whether that render is strict. `overrides` are the addresses a
        membership being rendered reads off its existence source."""
        prior = self._overrides
        self._overrides = overrides
        try:
            node = self.concept(c, cte, strict)
        except Unresolvable:
            return c, strict
        finally:
            self._overrides = prior
        assert node.concept is not None
        return node.concept, node.strict

    def _resolve(self, c: BuildConcept, cte: CTE | UnionCTE, strict: bool) -> ReadNode:
        node = ReadNode(concept=c, strict=strict)
        planned = _planned_rollup(cte, c)
        if planned is not None:
            self._planned_rollup(node, planned, cte, strict)
        elif self._ungrouped_rollup(node, c, cte, strict):
            pass
        elif c.lineage and not cte.source_map.get(c.address, []):
            self._lineage(node, c, c.lineage, cte, strict)
        elif not self._column(node, cte, c, strict) and (
            strict and not isinstance(cte, UnionCTE)
        ):
            raise Unresolvable(f"Missing source reference to {c.address}")
        return node

    def _planned_rollup(
        self, node: ReadNode, c: BuildConcept, cte: CTE | UnionCTE, strict: bool
    ) -> None:
        partial = cte.partial_sources.get(c.address) if isinstance(cte, CTE) else None
        self._column(node, cte, partial or c, strict)
        filtered = c.filtered_rollup
        if filtered is not None and _reads_unfiltered_partial(cte, c):
            self.expr(node, filtered[1].conditional, cte, strict)

    def _ungrouped_rollup(
        self, node: ReadNode, c: BuildConcept, cte: CTE | UnionCTE, strict: bool
    ) -> bool:
        if not isinstance(cte, CTE) or cte.group_to_grain:
            return False
        partial = cte.partial_sources.get(c.address)
        if partial is None:
            return False
        parents = {p.name: p for p in cte.parent_ctes}
        sources = cte.source_map.get(c.address, [])
        if not sources or any(
            (p := parents.get(s)) is None or p.get_concept(c.address) is not None
            for s in sources
        ):
            return False
        return self._column(node, cte, partial, strict)

    def _column(
        self, node: ReadNode, cte: CTE | UnionCTE, c: BuildConcept, strict: bool
    ) -> bool:
        """`c` read off this CTE's sources; False when it has none."""
        if isinstance(cte, CTE):
            reads = cte.column_reads(c)
        else:
            reads = [(c, s) for s in cte.source_map.get(c.address, [])]
        if not reads:
            inlined = cte.inlined_parent_providing(c) if isinstance(cte, CTE) else None
            if inlined is None:
                return False
            node.read(inlined.name, c.address)
            self._alias(node, cte, inlined.consumer_column(c), strict)
            return True
        for member, source in reads:
            node.read(source, member.address)
            self._alias(node, cte, cte.get_alias(member, source), strict)
        return True

    def _alias(
        self, node: ReadNode, cte: CTE | UnionCTE, alias: Any, strict: bool
    ) -> None:
        if isinstance(alias, RawColumnExpr):
            return
        if isinstance(alias, BuildFunction):
            self.expr(node, alias, cte, strict)
        elif (
            strict and isinstance(alias, str) and alias.startswith(INVALID_ALIAS_PREFIX)
        ):
            raise Unresolvable(alias)

    def _lineage(
        self,
        node: ReadNode,
        c: BuildConcept,
        lineage: Any,
        cte: CTE | UnionCTE,
        strict: bool,
    ) -> None:
        if isinstance(lineage, (BuildNumberingWindowItem, BuildNavigationWindowItem)):
            node.children.extend(self.concept(x, cte, strict) for x in lineage.over)
            self._window(node, lineage, cte, strict, None)
        elif isinstance(lineage, BuildFilterItem):
            if not filter_case_elided(cte, lineage):
                self.expr(node, lineage.where.conditional, cte)
            self.expr(node, lineage.content, cte, strict)
        elif isinstance(lineage, BuildRowsetItem):
            node.children.append(self.concept(lineage.content, cte, strict))
        elif isinstance(lineage, BuildSubselectItem):
            self._subselect(node, lineage, cte, strict)
        elif isinstance(lineage, BuildMultiSelectLineage):
            self._multiselect(node, c, lineage, cte, strict)
        elif isinstance(lineage, BuildSubselectComparison):
            self.expr(node, lineage, cte, strict)
        elif isinstance(lineage, BuildComparison):
            # a named comparison renders both sides in place, a membership
            # operator included
            self.expr(node, lineage.left, cte, strict)
            self.expr(node, lineage.right, cte, strict)
        elif isinstance(lineage, (BuildConditional, BuildBetween)):
            self.expr(node, lineage, cte, strict)
        elif isinstance(lineage, BuildAggregateWrapper):
            own = _own_aggregate_definition(cte, c).lineage
            assert isinstance(own, BuildAggregateWrapper)
            for argument in own.function.arguments:
                self.expr(node, argument, cte)
        elif isinstance(lineage, BuildFunction):
            if lineage.operator == FunctionType.UNION:
                self._union_arm(node, lineage, cte)
            elif not self.dialect._constant_binds_as_parameter(c):
                self._function(node, lineage, cte, strict, None)

    def _union_arm(
        self, node: ReadNode, lineage: BuildFunction, cte: CTE | UnionCTE
    ) -> None:
        for argument in lineage.arguments:
            if isinstance(argument, BuildConcept) and (
                argument.address in cte.output_columns
            ):
                self.expr(node, argument, cte)
                return

    def _multiselect(
        self,
        node: ReadNode,
        c: BuildConcept,
        lineage: BuildMultiSelectLineage,
        cte: CTE | UnionCTE,
        strict: bool,
    ) -> None:
        if c.address in lineage.calculated_derivations:
            assert lineage.derive is not None
            derived = next(x for x in lineage.derive.items if x.address == c.address)
            self.expr(node, derived.expr, cte, strict)
            return
        try:
            source = lineage.find_source(c, cte)
        except ValueError as missing:
            raise Unresolvable(str(missing)) from missing
        node.children.append(self.concept(source, cte, strict))

    def _subselect(
        self,
        node: ReadNode,
        lineage: BuildSubselectItem,
        cte: CTE | UnionCTE,
        strict: bool,
    ) -> None:
        sources = cte.source_map.get(lineage.content.address, [])
        if not sources:
            return
        node.read(sources[0], lineage.content.address)
        if lineage.where and not isinstance(lineage.where.conditional, BuildConcept):
            self.expr(node, lineage.where.conditional, cte, strict)
        for item in lineage.order_by or []:
            self.expr(node, item.expr, cte, strict)

    def _membership(
        self,
        node: ReadNode,
        e: BuildComparison,
        cte: CTE | UnionCTE | None,
        strict: bool,
        aliases: Aliases,
    ) -> None:
        right: Any = _unwrap_parenthetical(e.right)
        if (
            isinstance(e.left, BuildFunction)
            and _is_build_row_tuple(e.left)
            and _is_build_row_tuple(right)
        ):
            self._composite_membership(node, e.left, right, cte, strict, aliases)
        elif isinstance(right, BuildConcept):
            self._concept_membership(node, e, right, cte, strict, aliases)
        elif isinstance(right, BuildParamaterizedConceptReference):
            literal = _parameterized_list_value(right)
            if literal is not None and not self.dialect._renders_as_parameter(right):
                self._value_list(node, e.left, literal, cte, strict, aliases)
            else:
                self.expr(node, e.left, cte, strict, aliases)
                self.expr(node, right, cte, strict)
        elif isinstance(right, (ListWrapper, TupleWrapper)):
            self._value_list(node, e.left, right, cte, strict, aliases)
        else:
            self.expr(node, e.left, cte, strict, aliases)
            if isinstance(right, BuildFunction) and self._expression_membership(
                node, right, cte, strict
            ):
                return
            self.expr(node, right, cte, strict)

    def _value_list(
        self,
        node: ReadNode,
        left: Any,
        right: Any,
        cte: CTE | UnionCTE | None,
        strict: bool,
        aliases: Aliases,
    ) -> None:
        self.expr(node, left, cte, strict, aliases)
        elements = list(right.val) if isinstance(right, TupleWrapper) else list(right)
        if all(isinstance(x, _LITERALS) or _null_literal(x) for x in elements):
            return
        for element in elements:
            self.expr(node, element, cte, strict, aliases)

    def _concept_membership(
        self,
        node: ReadNode,
        e: BuildComparison,
        right: BuildConcept,
        cte: CTE | UnionCTE | None,
        strict: bool,
        aliases: Aliases,
    ) -> None:
        row_scoped = isinstance(right.datatype, ArrayType) and not isinstance(
            e, BuildSubselectComparison
        )
        if row_scoped:
            self.expr(node, e.left, cte, strict, aliases)
            self.expr(node, right, cte, strict, aliases)
            return
        self._existence(node, right, cte, strict)
        self.expr(node, e.left, cte, strict, aliases)

    def _expression_membership(
        self,
        node: ReadNode,
        right: BuildFunction,
        cte: CTE | UnionCTE | None,
        strict: bool,
    ) -> bool:
        """An expression over existence-sourced columns, read as one
        existence subselect; False when it is not one."""
        concepts = list(right.concept_arguments)
        if not concepts or cte is None:
            return False
        if any(c.address not in cte.existence_source_map for c in concepts):
            return False
        from_clauses: set[str] = set()
        for concept in concepts:
            from_clause = self._existence(node, concept, cte, strict)
            if " as " in from_clause:
                return False
            from_clauses.add(from_clause)
        if len(from_clauses) != 1:
            return False
        self.expr(node, right, cte, strict)
        return True

    def _composite_membership(
        self,
        node: ReadNode,
        left: BuildFunction,
        right: BuildFunction,
        cte: CTE | UnionCTE | None,
        strict: bool,
        aliases: Aliases,
    ) -> None:
        for argument in left.arguments:
            self.expr(node, argument, cte, strict, aliases)
        resolved = _composite_set_concepts(right)
        preferred = common_existence_source(resolved, cte)
        from_clauses: set[str] = set()
        for operand in right.arguments:
            if isinstance(operand, BuildConcept):
                from_clauses.add(self._existence(node, operand, cte, strict, preferred))
                continue
            inner = (
                list(operand.concept_arguments)
                if isinstance(operand, BuildFunction)
                else []
            )
            from_clauses |= {
                self._existence(node, concept, cte, strict, preferred)
                for concept in inner
            }
            prior = self._overrides
            self._overrides = prior | {concept.address for concept in inner}
            try:
                self.expr(node, operand, cte, strict, aliases)
            finally:
                self._overrides = prior
        if len(from_clauses) != 1 or _MISSING in from_clauses:
            raise Unresolvable("a tuple membership's set must come from one source")
        if " as " in next(iter(from_clauses)) and any(
            not isinstance(operand, BuildConcept) for operand in right.arguments
        ):
            raise Unresolvable("a tuple membership expression over an inlined source")

    def _existence(
        self,
        node: ReadNode,
        rc: BuildConcept,
        cte: CTE | UnionCTE | None,
        strict: bool,
        preferred: str | None = None,
    ) -> str:
        """Read `rc` off its existence source; returns the subselect's FROM,
        which tells one source from another."""
        assert cte is not None, "Subselects must be rendered with a CTE in context"
        if rc.address in cte.existence_source_map:
            lookup = cte.existence_source_map[rc.address]
        else:
            lookup = cte.source_map.get(rc.address, [])
        target = preferred or (lookup[0] if lookup else None)
        if target is None:
            return _MISSING
        inlined = (
            cte.inlined_parent_for_source(target) if isinstance(cte, CTE) else None
        )
        if inlined is None:
            node.read(target, rc.address)
            alias = _existence_alias(target, cte)
            return target if alias == target else f"{target} as {alias}"
        assert isinstance(cte, CTE)
        target = cte.source_key_for(target)
        node.read(target, rc.address)
        column = inlined.consumer_column(rc)
        if not isinstance(column, (str, RawColumnExpr)):
            self.expr(node, column, cte, strict)
        alias = _existence_alias(target, cte)
        return f"{inlined.datasource.safe_location} as {alias}"
