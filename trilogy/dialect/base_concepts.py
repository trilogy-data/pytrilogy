"""Rendering a concept in a CTE: read from a source, or computed from its
lineage (`ConceptRenderer`)."""

from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any

from trilogy.constants import logger
from trilogy.core.constants import ALL_ROWS_ADDRESS
from trilogy.core.enums import FunctionType
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.conditions import BuildComparison
from trilogy.core.models.build.datasource import BuildDatasource
from trilogy.core.models.build.functions import (
    BuildAggregateWrapper,
    BuildFilterItem,
    BuildFunction,
    BuildWindowItem,
)
from trilogy.core.models.build.lineage import (
    BuildMultiSelectLineage,
    BuildRowsetItem,
    BuildSubselectItem,
)
from trilogy.core.models.build.rollups import rollup_reaggregate
from trilogy.core.models.core import (
    CONCRETE_TYPES,
    DataType,
    NumericType,
    TraitDataType,
)
from trilogy.core.models.datasource.columns import RawColumnExpr
from trilogy.core.models.execute.cte import CTE, UnionCTE
from trilogy.core.models.execute.cte_grouping import filter_case_elided
from trilogy.core.models.execute.cte_reads import INVALID_ALIAS_PREFIX
from trilogy.core.utility import safe_quote
from trilogy.dialect.base_expressions import (
    AGGREGATE_ITEMS,
    BETWEEN_ITEMS,
    CONDITIONAL_ITEMS,
    FILTER_ITEMS,
    FUNCTION_ITEMS,
    SUBSELECT_COMPARISON_ITEMS,
    WINDOW_ITEMS,
    ExpressionRenderer,
    _aggregates_a_constant,
    _needs_arithmetic_parentheses,
)
from trilogy.dialect.base_settings import LOGGER_PREFIX


def _aggregate_collapse_safe(cte: "CTE | UnionCTE", agg: BuildAggregateWrapper) -> bool:
    """The non-grouping grain-match collapse (`agg(x)` -> single-row formula)
    is unsafe in exactly one shape: an abstract (`by *`) aggregate rendered
    into a CTE carrying real grain components. A global aggregate belongs in a
    single-row CTE; a keyed CTE means the plan re-grained it (e.g. a join key
    injected into its group node), and the collapse would silently turn the
    global value into each row's own. Keyed aggregates stay collapsible: a
    by-grain listing properties functionally determined by the CTE's keys
    reduces to the CTE grain, and authored scoped-join keys legitimately
    extend a keyed aggregate's partition."""
    agg_by_abstract = all(p.address == ALL_ROWS_ADDRESS for p in agg.by)
    return not agg_by_abstract or cte.grain.abstract


def _aggregate_over_collapsed_filter(
    cte: "CTE | UnionCTE", agg: BuildAggregateWrapper
) -> bool:
    """True when this grouping CTE renders one of the aggregate's arguments with
    the filter-collapse MAX wrap (render_concept_sql). The wrap already reduces
    the group to the single grain-determined value the filter denotes, so
    composing the real aggregate around it would nest aggregates. The aggregate
    of that one value is its single-row collapse formula instead: the same
    grain-match reduction used when a CTE is already at the aggregate's grain,
    applied here because the collapse has consumed the group."""
    if not isinstance(cte, CTE):
        return False
    return any(cte.filter_collapses_to_grain(x) for x in agg.function.concept_arguments)


def _aggregate_over_rollup(cte: "CTE | UnionCTE", agg: BuildAggregateWrapper) -> bool:
    """True when an argument is a partial this CTE re-aggregates to a grain
    within its own (`sum(max(h) by city)` grouped by city): the re-aggregate
    is the argument's one value per group, so the outer aggregate is that
    value's single-row formula, not an aggregate nested around it."""
    rolled = {r.address: r for r in cte.rollup_concepts}
    grain = set(cte.grain.components)
    return any(
        (r := rolled.get(x.address)) is not None
        and r.grain is not None
        and set(r.grain.components) <= grain
        for x in agg.function.concept_arguments
    )


def _own_aggregate_definition(cte: "CTE | UnionCTE", c: BuildConcept) -> BuildConcept:
    """The CTE's own column for an aggregate it computes. Its lineage may be a
    rewritten copy (a first-row read, a region-named argument, a moved filter);
    a consumer folded beside it re-derives the aggregate from that, never from
    the lineage it holds, so one SELECT renders the aggregate one way."""
    if not isinstance(cte, CTE):
        return c
    for column in cte.output_columns:
        if column.address == c.address and isinstance(
            column.lineage, BuildAggregateWrapper
        ):
            return column
    return c


def _aggregate_operator(
    cte: "CTE | UnionCTE", c: BuildConcept, zero_tested: frozenset[str] = frozenset()
) -> FunctionType:
    """A COUNT this CTE computes over a stream repeating its counted key
    renders DISTINCT (`QueryDatasource.distinct_counts`), unless it is only
    tested against zero, which repeats cannot change."""
    assert isinstance(c.lineage, BuildAggregateWrapper)
    operator = c.lineage.function.operator
    if (
        operator == FunctionType.COUNT
        and isinstance(cte, CTE)
        and c.address in cte.distinct_counts
        and c.address not in zero_tested
    ):
        return FunctionType.COUNT_DISTINCT
    return operator


SUBSELECT_ITEMS = (BuildSubselectItem,)


BASE_INVALID = "INVALID_REFERENCE_BUG"


def INVALID_REFERENCE_STRING(x: Any, callsite: str = ""):
    # Always embed the reason `x` (the unsourceable concept/why) so it survives
    # into the rendered SQL; the final strict-mode guard extracts it to raise an
    # actionable error instead of a generic "this should never occur".
    if not callsite:
        return f"{BASE_INVALID}<{x}>"
    return f"{BASE_INVALID}_{callsite}<{x}>"


def extract_invalid_reference_reasons(sql: str) -> list[str]:
    """Pull the embedded reasons out of any INVALID_REFERENCE_BUG sentinels in
    rendered SQL (order-preserving, de-duplicated). Each sentinel is
    ``INVALID_REFERENCE_BUG[_callsite]<reason>``; an unadorned bare sentinel
    contributes no reason."""
    import re

    return list(dict.fromkeys(re.findall(rf"{BASE_INVALID}\w*<([^>]*)>", sql)))


UNION_CASTABLE_TYPES = {
    DataType.INTEGER,
    DataType.BIGINT,
    DataType.FLOAT,
    DataType.DOUBLE,
    DataType.NUMERIC,
}


def union_arm_cast_target(
    arm_type: CONCRETE_TYPES, output_type: CONCRETE_TYPES
) -> DataType | NumericType | None:
    """A union arm bound to a narrower physical type than the union's derived
    output (e.g. a float placeholder beside a numeric measure) lets the engine
    downgrade the whole column; return the type the arm must be cast to."""
    arm = arm_type.type if isinstance(arm_type, TraitDataType) else arm_type
    out = output_type.type if isinstance(output_type, TraitDataType) else output_type
    if arm == out or not isinstance(out, (DataType, NumericType)):
        return None
    if (isinstance(arm, NumericType) or arm in UNION_CASTABLE_TYPES) and (
        isinstance(out, NumericType) or out in UNION_CASTABLE_TYPES
    ):
        return out
    return None


def _planned_rollup(cte: CTE | UnionCTE, c: BuildConcept) -> BuildConcept | None:
    """The copy of `c` this CTE planned the rollup of, when it rolls one up."""
    if not cte.group_to_grain:
        return None
    return next((r for r in cte.rollup_concepts if r.address == c.address), None)


def _reads_unfiltered_partial(cte: CTE | UnionCTE, concept: BuildConcept) -> bool:
    """`cte` re-aggregates the stored `agg(x)` that `concept`, an `agg(x ? c)`,
    was matched to, so its filter is applied here. A table storing
    `agg(x ? c)` itself holds filtered values, and so does a CTE below that
    re-aggregated them already."""
    sources = set(cte.source_map.get(concept.address, []))
    for datasource in cte.source.datasources:
        if isinstance(datasource, BuildDatasource) and (
            {datasource.name, datasource.safe_identifier} & sources
        ):
            return (
                datasource.aggregate_column_for(concept) is None
                and datasource.filtered_column_for(concept) is not None
            )
    parent = next((p for p in cte.parent_ctes if p.name in sources), None)
    return (
        parent is not None
        and not (
            isinstance(parent, CTE)
            and parent.group_to_grain
            and concept.address in {r.address for r in parent.rollup_concepts}
        )
        and _reads_unfiltered_partial(parent, concept)
    )


class ConceptRenderer(ExpressionRenderer):
    """Rendering a concept in a CTE: read from a source, or computed from
    its lineage."""

    def _canonical_render_siblings(
        self, c: BuildConcept, cte: CTE | UnionCTE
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

    def safe_get_cte_value(
        self, cte: CTE | UnionCTE, c: BuildConcept, raise_invalid: bool = False
    ) -> str | None:
        if isinstance(cte, CTE):
            reads = cte.column_reads(c)
        else:
            reads = [(c, s) for s in cte.source_map.get(c.address, [])]
        if not reads:
            # No explicit source, but an inlined datasource may still expose this
            # concept as a raw column (not in its pruned projection).
            if isinstance(cte, CTE):
                inlined = cte.inlined_parent_providing(c)
                if inlined is not None:
                    self.used_map[inlined.name].add(c.address)
                    return self._format_cte_column(
                        cte, inlined.name, inlined.consumer_column(c), raise_invalid
                    )
            return None
        renders = set()
        for member, source in reads:
            self.used_map[source].add(member.address)
            renders.add(
                self._format_cte_column(
                    cte, source, cte.get_alias(member, source), raise_invalid
                )
            )
        if len(renders) == 1:
            return renders.pop()
        return self.FUNCTION_MAP[FunctionType.COALESCE](
            sorted(renders, key=self.stable_key), []
        )

    def _ungrouped_rollup_read(
        self, c: BuildConcept, cte: CTE | UnionCTE, raise_invalid: bool
    ) -> str | None:
        """A rollup whose group was skipped (its parent already sits at the
        target grain, one partial per group) is its partial's value; a parent
        holding the rollup itself is read as usual."""
        if not isinstance(cte, CTE) or cte.group_to_grain:
            return None
        partial = cte.partial_sources.get(c.address)
        if partial is None:
            return None
        parents = {p.name: p for p in cte.parent_ctes}
        sources = cte.source_map.get(c.address, [])
        if not sources or any(
            (p := parents.get(s)) is None or p.get_concept(c.address) is not None
            for s in sources
        ):
            return None
        return self.safe_get_cte_value(cte, partial, raise_invalid)

    def _format_cte_column(
        self, cte: CTE | UnionCTE, source: str, rendered: Any, raise_invalid: bool
    ) -> str:
        if isinstance(rendered, RawColumnExpr):
            return rendered.text
        if isinstance(rendered, FUNCTION_ITEMS):
            return self.render_expr(rendered, cte=cte, raise_invalid=raise_invalid)
        if isinstance(rendered, str) and rendered.startswith(INVALID_ALIAS_PREFIX):
            if raise_invalid:
                raise ValueError(rendered)
            # The strict-mode guard extracts `<reason>`; the message's own
            # angle brackets (`Grain<...>`) would cut it short.
            reason = rendered.removeprefix(INVALID_ALIAS_PREFIX).lstrip(": ")
            return INVALID_REFERENCE_STRING(reason.replace("<", "(").replace(">", ")"))
        # Translate the source_map token to the actual SQL alias: identity for
        # a normal CTE, the raw-table alias for an inlined DatasourceCTE.
        alias = cte.source_key_for(source) if isinstance(cte, CTE) else source
        return f"{self.QUOTE_CHARACTER}{alias}{self.QUOTE_CHARACTER}.{safe_quote(rendered, self.QUOTE_CHARACTER)}"

    @contextmanager
    def one_render_per_concept(self) -> Iterator[None]:
        """Render each concept once per CTE inside the block. A derivation
        shared by several columns is inlined in each, and re-rendering it per
        use is exponential in the depth of the lineage. Sound while the CTEs
        rendered do not change, as under one `render_cte`."""
        prior = self._concept_renders
        self._concept_renders = {}
        try:
            yield
        finally:
            self._concept_renders = prior

    def render_concept_sql(
        self,
        c: BuildConcept,
        cte: CTE | UnionCTE,
        alias: bool = True,
        raise_invalid: bool = False,
    ) -> str:
        renders = self._concept_renders
        if renders is None or self._existence_ref_overrides:
            return self._render_concept_candidates(c, cte, alias, raise_invalid)
        # by identity: two concepts of one address may differ in lineage
        key = (id(c), id(cte), alias, raise_invalid, self._zero_tested_counts)
        hit = renders.get(key)
        if hit is None:
            hit = (
                c,
                cte,
                self._render_concept_candidates(c, cte, alias, raise_invalid),
            )
            renders[key] = hit
        return hit[2]

    def _render_concept_candidates(
        self,
        c: BuildConcept,
        cte: CTE | UnionCTE,
        alias: bool,
        raise_invalid: bool,
    ) -> str:
        result = None
        if not isinstance(c, BuildConcept):
            raise SyntaxError(  # noqa: TRY004
                f"Expected BuildConcept, got {type(c)} {c}"
            )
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
            candidates += self._canonical_render_siblings(c, cte)
        if candidates:
            logger.debug(
                f"{LOGGER_PREFIX} [{c.address}] render candidates are {[x.address for x in candidates]}"
            )
            for candidate in [c] + candidates:
                try:
                    logger.debug(
                        f"{LOGGER_PREFIX} [{c.address}] Attempting rendering w/ candidate {candidate.address}"
                    )
                    result = self._render_concept_sql(
                        candidate,
                        cte,
                        raise_invalid=True,
                    )
                    if result:
                        break
                except ValueError:
                    continue
        if not result:
            result = self._render_concept_sql(
                c,
                cte,
                raise_invalid=raise_invalid,
            )
        if (
            result is not None
            and BASE_INVALID not in result
            and isinstance(cte, CTE)
            and cte.filter_collapses_to_grain(c)
        ):
            # excluded from GROUP BY (check_is_not_in_group): collapse the
            # per-row CASE fan-out ({content, NULL}) to its one keyed value
            result = self.FUNCTION_MAP[FunctionType.MAX]([result], [])
        if alias:
            return f"{result} as {self.QUOTE_CHARACTER}{c.safe_address}{self.QUOTE_CHARACTER}"
        return result

    def _render_concept_sql(
        self,
        c: BuildConcept,
        cte: CTE | UnionCTE,
        raise_invalid: bool = False,
    ) -> str:
        logger.debug(
            f"{LOGGER_PREFIX} [{c.address}] Starting rendering loop on cte: {cte.name}"
        )
        planned = _planned_rollup(cte, c)
        if planned is not None:
            return self._render_planned_rollup(planned, cte, raise_invalid)
        unrolled = self._ungrouped_rollup_read(c, cte, raise_invalid)
        if unrolled is not None:
            return unrolled

        # not sourced directly -> render from lineage. A pseudonym twin that IS
        # sourced is not consulted here: render_concept_sql probes it as a
        # fallback candidate when this render raises ValueError.
        if c.lineage and cte.source_map.get(c.address, []) == []:
            logger.debug(
                f"{LOGGER_PREFIX} [{c.address}] rendering concept with lineage that is not already existing"
            )
            rval = self._render_from_lineage(c, c.lineage, cte, raise_invalid)
        else:
            rval = self._render_sourced_concept(c, cte, raise_invalid)
        # A COUNT padded onto a region's rows by this merge (`cte.zero_filled`)
        # counts an empty group: 0. Otherwise, a pre-aggregated COUNT sourced
        # from a sparse materialization leaks NULL through a LEFT/FULL JOIN
        # when a dim row has no matching fact row, while the granular
        # `count(...)` path returns 0 there. Coalesce to keep the two paths
        # result-equivalent. SUM is left alone: SUM over an empty group is NULL
        # in both paths. The second case applies where no region domain
        # stamps the padding.
        if isinstance(cte, CTE) and cte.zero_fills_count(c):
            rval = self.FUNCTION_MAP[FunctionType.COALESCE]([rval, "0"], [])
        return rval

    def _render_planned_rollup(
        self, c: BuildConcept, cte: CTE | UnionCTE, raise_invalid: bool
    ) -> str:
        """Re-aggregate the copy of `c` this CTE planned the rollup of."""
        partial = cte.partial_sources.get(c.address) if isinstance(cte, CTE) else None
        rolled = self.safe_get_cte_value(cte, partial or c, raise_invalid)
        if not rolled:
            rolled = INVALID_REFERENCE_STRING(
                f"Missing rollup source reference to {c.address}"
            )
        filtered = c.filtered_rollup
        if filtered is not None and _reads_unfiltered_partial(cte, c):
            # `agg(x ? c)` from a stored `agg(x)`: each partial counts where
            # `c` holds on its row (`Cover.filtered_sum_exact`)
            condition = self.render_expr(
                filtered[1].conditional, cte, raise_invalid=raise_invalid
            )
            rolled = f"CASE WHEN {condition} THEN {rolled} ELSE NULL END"
            summed = self.FUNCTION_MAP[rollup_reaggregate(c)]([rolled], [])
            if filtered[0][0] == FunctionType.COUNT:
                return self.FUNCTION_MAP[FunctionType.COALESCE]([summed, "0"], [])
            return summed
        summed = self.FUNCTION_MAP[rollup_reaggregate(c)]([rolled], [])
        # a pre-aggregated COUNT rolled up through a join that padded it
        # (a sparse summary table beside its dimension): the group of one
        # padded row counts nothing, 0, as the granular path says
        if isinstance(cte, CTE) and cte.zero_fills_count(c):
            return self.FUNCTION_MAP[FunctionType.COALESCE]([summed, "0"], [])
        return summed

    def _render_from_lineage(
        self,
        c: BuildConcept,
        lineage: (
            BuildFunction
            | BuildWindowItem
            | BuildFilterItem
            | BuildAggregateWrapper
            | BuildRowsetItem
            | BuildSubselectItem
            | BuildMultiSelectLineage
        ),
        cte: CTE | UnionCTE,
        raise_invalid: bool,
    ) -> str:
        """`c` rendered from its lineage, in a CTE that does not source it."""
        if isinstance(lineage, WINDOW_ITEMS):
            over = [
                self.render_concept_sql(
                    x, cte, alias=False, raise_invalid=raise_invalid
                )
                for x in lineage.over
            ]
            return self._render_window(lineage, over, cte, raise_invalid, None)
        elif isinstance(lineage, FILTER_ITEMS):
            if filter_case_elided(cte, lineage):
                return self.render_expr(
                    lineage.content, cte=cte, raise_invalid=raise_invalid
                )
            return f"CASE WHEN {self.render_expr(lineage.where.conditional, cte=cte)} THEN {self.render_expr(lineage.content, cte=cte, raise_invalid=raise_invalid)} ELSE NULL END"
        elif isinstance(lineage, BuildRowsetItem):
            return self.render_concept_sql(
                lineage.content, cte=cte, alias=False, raise_invalid=raise_invalid
            )
        elif isinstance(lineage, SUBSELECT_ITEMS):
            return self._render_subselect(c, cte, raise_invalid=raise_invalid)
        elif isinstance(lineage, BuildMultiSelectLineage):
            return self._render_multiselect_column(c, lineage, cte, raise_invalid)
        elif isinstance(lineage, SUBSELECT_COMPARISON_ITEMS):
            # A named/projected membership (`auto flag <- a in b`) renders
            # via render_expr so its RHS becomes an existence subquery
            # rather than a bare (unjoinable) column reference. Parenthesize
            # for the same precedence reason as BuildComparison below.
            return (
                f"({self.render_expr(lineage, cte=cte, raise_invalid=raise_invalid)})"
            )
        elif isinstance(lineage, BuildComparison):
            # Route through render_comparison so dialect operator overrides
            # apply (e.g. SQLite has no native ILIKE). Parenthesize: an
            # inlined boolean comparison may itself become the operand of
            # another comparison (e.g. `flag = true` over `flag <- x > 5`),
            # and `x > 5 = true` is a SQL precedence error.
            return f"({self.render_comparison(lineage.left, lineage.right, lineage.operator, cte=cte, raise_invalid=raise_invalid)})"
        elif isinstance(lineage, (*CONDITIONAL_ITEMS, *BETWEEN_ITEMS)):
            # A named boolean predicate (`auto x <- a and b`, `... between ...`)
            # renders as its full expression; parenthesize for the same
            # precedence reason as BuildComparison above.
            return (
                f"({self.render_expr(lineage, cte=cte, raise_invalid=raise_invalid)})"
            )
        elif isinstance(lineage, AGGREGATE_ITEMS):
            return self._render_aggregate_column(_own_aggregate_definition(cte, c), cte)
        elif (
            isinstance(lineage, FUNCTION_ITEMS)
            and lineage.operator == FunctionType.UNION
        ):
            return self._render_union_arm(c, lineage, cte)
        elif self._constant_binds_as_parameter(c):
            return f":{c.safe_address}"
        return self._render_function(lineage, cte, raise_invalid, None)

    def _render_multiselect_column(
        self,
        c: BuildConcept,
        lineage: BuildMultiSelectLineage,
        cte: CTE | UnionCTE,
        raise_invalid: bool,
    ) -> str:
        if c.address in lineage.calculated_derivations:
            assert lineage.derive is not None
            derived = next(x for x in lineage.derive.items if x.address == c.address)
            return self.render_expr(derived.expr, cte=cte, raise_invalid=raise_invalid)
        return self.render_concept_sql(
            lineage.find_source(c, cte),
            cte=cte,
            alias=False,
            raise_invalid=raise_invalid,
        )

    def _render_aggregate_column(self, c: BuildConcept, cte: CTE | UnionCTE) -> str:
        """An aggregate this CTE computes, from its own definition `c`."""
        assert isinstance(c.lineage, BuildAggregateWrapper)
        args = [self.render_expr(v, cte) for v in c.lineage.function.arguments]
        # collapsed, the argument stands bare in its reader's expression
        bare = [
            f"({arg})" if _needs_arithmetic_parentheses(v) else arg
            for arg, v in zip(args, c.lineage.function.arguments)
        ]
        operator = _aggregate_operator(cte, c, self._zero_tested_counts)
        if not cte.group_to_grain:
            if _aggregate_collapse_safe(cte, c.lineage):
                # at (or beyond) the aggregate's grain: agg(x) == x (the
                # single-row collapse formula per operator).
                return self.FUNCTION_GRAIN_MATCH_MAP[operator](bare, [])
            # A global (`by *`) aggregate in a keyed, non-grouping CTE:
            # the collapse would silently turn it into each row's own
            # value. Fail loudly instead.
            return INVALID_REFERENCE_STRING(
                f"global (by *) aggregate {c.address} rendered in CTE "
                f"{cte.name} at keyed grain {cte.grain}",
                "AGG_GRAIN_MISMATCH",
            )
        if (
            _aggregate_over_collapsed_filter(cte, c.lineage)
            or _aggregate_over_rollup(cte, c.lineage)
            or _aggregates_a_constant(c.lineage.function)
        ):
            return self.FUNCTION_GRAIN_MATCH_MAP[operator](bare, [])
        if isinstance(cte, CTE) and c.address in cte.at_grain_aggregates and args:
            # one input row per group: that row's value
            values = [self.FUNCTION_MAP[FunctionType.MAX]([a], []) for a in args]
            return self.FUNCTION_GRAIN_MATCH_MAP[operator](values, [])
        return self.FUNCTION_MAP[operator](args, [])

    def _render_union_arm(
        self, c: BuildConcept, lineage: BuildFunction, cte: CTE | UnionCTE
    ) -> str:
        local_matched = [
            x
            for x in lineage.arguments
            if isinstance(x, BuildConcept) and x.address in cte.output_columns
        ]
        # no arm is local here (e.g. ordering by the union output):
        # reference the union column by name
        if not local_matched:
            return c.safe_address
        arm = local_matched[0]
        rval = self.render_expr(arm, cte)
        # coerce the arm to the union's derived type so the engine
        # cannot downgrade the column to the narrowest arm (e.g. a
        # float placeholder beside a numeric measure)
        cast_target = union_arm_cast_target(arm.datatype, c.datatype)
        if cast_target is None:
            return rval
        return self.FUNCTION_MAP[FunctionType.CAST](
            [rval, self.render_expr(cast_target, cte=cte)],
            [arm.datatype, cast_target],
        )

    def _render_sourced_concept(
        self, c: BuildConcept, cte: CTE | UnionCTE, raise_invalid: bool
    ) -> str:
        logger.debug(
            f"{LOGGER_PREFIX} [{c.address}] Rendering basic lookup from {cte.source_map.get(c.address,None)}"
        )
        rval = self.safe_get_cte_value(cte, c, raise_invalid)
        if rval:
            return rval
        # a UnionCTE has no per-source map; reference the column by name
        if isinstance(cte, UnionCTE):
            return c.safe_address
        if raise_invalid:
            raise ValueError(
                f"Invalid reference string found in query: {rval}, this should never occur. Please report this issue."
            )
        return INVALID_REFERENCE_STRING(f"Missing source reference to {c.address}")

    def _render_subselect(
        self,
        c: BuildConcept,
        cte: CTE | UnionCTE,
        raise_invalid: bool = False,
    ) -> str:
        lineage: BuildSubselectItem = c.lineage  # type: ignore
        q = self.QUOTE_CHARACTER
        content_sources = cte.source_map.get(lineage.content.address, [])
        if not content_sources:
            return INVALID_REFERENCE_STRING(
                f"Missing subselect source for {lineage.content.address}"
            )
        source_cte = content_sources[0]
        # Track that the content concept is used from its source CTE
        self.used_map[source_cte].add(lineage.content.address)
        inner_alias = f"_sq_{c.safe_address[:20]}"
        content_col = f"{inner_alias}.{q}{lineage.content.safe_address}{q}"

        def _to_inner(rendered: str) -> str:
            """Replace inner CTE references with inner alias (leave outer as-is)."""
            result = rendered.replace(f"{source_cte}.", f"{inner_alias}.")
            if q:
                result = result.replace(f"{q}{source_cte}{q}.", f"{inner_alias}.")
            return result

        # Concepts referenced by the subselect (content, where, order_by)
        inner_addrs = {a.address for a in lineage.concept_arguments}

        # Build inner WHERE parts
        where_parts: list[str] = []

        # Correlation: concepts that are in both the subselect's arguments
        # AND the CTE output columns (the outer context), excluding the
        # content concept and the subselect concept itself.
        # Skip entirely for cross-datasource subselects (outer_arguments present)
        # - correlation is handled by explicit outer refs in ORDER BY/WHERE.
        if not lineage.outer_arguments:
            for col in cte.output_columns:
                if col.address == c.address:
                    continue
                if col.address == lineage.content.address:
                    continue
                if col.address not in inner_addrs:
                    continue
                if source_cte not in cte.source_map.get(col.address, []):
                    continue
                outer_ref = f"{source_cte}.{q}{col.safe_address}{q}"
                inner_ref = f"{inner_alias}.{q}{col.safe_address}{q}"
                where_parts.append(f"{inner_ref} = {outer_ref}")

        # User-specified WHERE filter
        if lineage.where:
            cond = lineage.where.conditional
            # Bare concept ref in WHERE = correlation key (e.g. "where category"),
            # not a boolean filter: skip rendering it as a WHERE clause.
            if not isinstance(cond, BuildConcept):
                rendered = self.render_expr(cond, cte=cte, raise_invalid=raise_invalid)
                where_parts.append(_to_inner(rendered))

        # ORDER BY
        order_parts: list[str] = []
        if lineage.order_by:
            for oi in lineage.order_by:
                rendered = self.render_expr(
                    oi.expr, cte=cte, raise_invalid=raise_invalid
                )
                order_parts.append(self.render_ordering(_to_inner(rendered), oi.order))

        # Build inner subquery (handles ORDER BY + LIMIT)
        inner_select = f"SELECT {content_col} FROM {source_cte} AS {inner_alias}"
        if where_parts:
            inner_select += f" WHERE {' AND '.join(where_parts)}"
        if order_parts:
            inner_select += f" ORDER BY {', '.join(order_parts)}"
        if lineage.limit is not None:
            inner_select += f" LIMIT {lineage.limit}"

        # Wrap with array aggregation
        return f"(SELECT array_agg(_sr.{q}{lineage.content.safe_address}{q}) FROM ({inner_select}) _sr)"
