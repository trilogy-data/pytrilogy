"""Rendering a CTE: its source, joins, columns, WHERE and HAVING, and the
CTE list of a query (`CTERenderer`)."""

import re
from collections.abc import Sequence
from dataclasses import replace
from typing import TYPE_CHECKING, Any

from trilogy.constants import CONFIG, logger
from trilogy.core.address_inputs import (
    bind_address,
    bound_calls,
    cte_datasource,
    provider_cte,
)
from trilogy.core.constants import ROW_MARK, UNNEST_NAME
from trilogy.core.enums import AddressType, Derivation, JoinType, UnnestMode
from trilogy.core.exceptions import InvalidSyntaxException
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.condition_atoms import decompose_condition
from trilogy.core.models.build.condition_utility import combine_condition_atoms
from trilogy.core.models.build.conditions import BoolExpr
from trilogy.core.models.build.datasource import BuildDatasource
from trilogy.core.models.build.functions import BuildAggregateWrapper
from trilogy.core.models.build.rowsets import body_column
from trilogy.core.models.datasource.address import Address
from trilogy.core.models.execute.cte import CTE, CompiledCTE, UnionCTE
from trilogy.core.models.execute.joins import Join
from trilogy.core.models.execute.recursive_cte import RecursiveCTE
from trilogy.core.models.execute.sources import SemiJoinFilter, UnnestJoin
from trilogy.core.padding import (
    one_row_side,
    past_total,
    scalar_side,
    tested_sources,
    totals_by_all,
)
from trilogy.core.processing.utility import sort_select_output_processed
from trilogy.core.statements.execute import ProcessedQuery
from trilogy.core.utility import safe_quote
from trilogy.dialect.base_group_by import GroupByRenderer
from trilogy.dialect.base_settings import LOGGER_PREFIX
from trilogy.dialect.common import render_join as render_join_clause
from trilogy.dialect.common import render_unnest
from trilogy.dialect.read_decisions import select_columns
from trilogy.utility import assume_unique, safe_open

if TYPE_CHECKING:
    from trilogy.io.contract import SourceRequest


def _aggregates_rows(cte: Any) -> bool:
    """A CTE computing an aggregate over the rows it reads, including a
    summary column it re-sums to a coarser grain."""
    if not (isinstance(cte, CTE) and cte.group_to_grain and cte.render_from_clause):
        return False
    rolled = {c.address for c in cte.rollup_concepts}
    return any(
        (
            body_column(c).derivation == Derivation.AGGREGATE
            and (c.address in rolled or not cte.source_map.get(c.address))
        )
        # a value over a partial this CTE re-sums (`count(id) - max(h)`)
        or any(a.address in rolled for a in c.concept_arguments)
        for c in cte.output_columns
    )


def _drops_empty_groups(cte: CTE, group_by: list[str] | None) -> bool:
    """A group formed from no rows (a grand total, or the `()` set of a
    rollup/cube) of a keyed select is no row, not one NULL (or 0) row: its keys
    render as constants or drop from the GROUP BY."""
    spec = cte.grouping_sets
    return _aggregates_rows(cte) and (
        not group_by or (spec is not None and spec.has_empty_set)
    )


def _keeps_its_total(cte: CTE) -> bool:
    """The CTE is a total whose guard keeps its row over no rows, with no
    HAVING that could drop that row (a WHERE runs before the aggregate)."""
    if (
        cte.condition_placement.having is not None
        or not cte.keeps_empty_total
        or cte.group_concepts
        or cte.grouping_sets is not None
    ):
        return False
    return (
        _aggregates_rows(cte)
        or (cte.total_over_kept and _computes_an_aggregate(cte))
        or _joins_kept_totals(cte)
    )


def _computes_an_aggregate(cte: CTE) -> bool:
    return any(
        isinstance(c.lineage, BuildAggregateWrapper)
        and not cte.source_map.get(c.address)
        for c in cte.output_columns
        if c.address not in cte.hidden_concepts
    )


def _joins_kept_totals(cte: CTE) -> bool:
    """Totals that each keep their one row, joined on nothing: one row."""
    return (
        cte.condition is None
        and bool(cte.parent_ctes)
        and all(isinstance(p, CTE) and _keeps_its_total(p) for p in cte.parent_ctes)
        and all(
            isinstance(j, Join)
            and not j.pairs
            and not j.concepts
            and j.condition is None
            for j in cte.joins
        )
    )


def _align_union_arms(cte: UnionCTE) -> None:
    position = {c.address: i for i, c in enumerate(cte.output_columns)}
    for child in cte.internal_ctes:
        child.output_columns = assume_unique(
            sorted(
                child.output_columns,
                key=lambda c: position.get(c.address, len(position)),
            )
        )


def _having_aliases(cte: "CTE | UnionCTE", select_columns: dict[str, str]) -> set[str]:
    """Outputs a HAVING may reference by their SELECT alias. The dialect binds a
    FROM column of the same name first, so `having c > 3` beside a table column
    `c` filters on that column. A table, file or query may hold columns the
    model never declares, so only a scope of CTEs, whose columns are their
    outputs, is known to leave the alias free."""
    if not isinstance(cte, CTE) or cte.inlined_parents:
        return set()
    if any(isinstance(ds, BuildDatasource) for ds in cte.source.datasources):
        return set()
    taken = {
        c.safe_address for parent in cte.parent_ctes for c in parent.output_columns
    }
    return {
        c.address
        for c in cte.output_columns
        if c.address in select_columns
        and not cte.source_map.get(c.address)
        and c.safe_address not in taken
    }


class CTERenderer(GroupByRenderer):
    """Rendering a CTE (its source, joins, columns, WHERE and HAVING) and a
    query's CTE list."""

    def render_source(
        self, address: Address, request: "SourceRequest | None" = None
    ) -> str:
        """``request`` is the contract pushdown for a script source (see
        ``trilogy.dialect.source_pushdown``); dialects that cannot use it ignore
        it, which is always safe because the caller keeps its own WHERE."""
        if address.bound_columns:
            # No CTE to pin the inputs from: report the first one.
            return self.render_address(address)
        if address.is_table_function:
            return self._table_function_call(address)
        if address.type == AddressType.QUERY:
            return f"({address.location})"
        if address.is_file:
            if address.type == AddressType.SQL:
                with safe_open(address.location) as f:
                    return f"({f.read()})"
            return f"'{address.location}'"
        return self.safe_quote(address.location)

    def source_pushdown(
        self, cte: CTE | UnionCTE, address: Address
    ) -> "SourceRequest | None":
        """Predicates this CTE's WHERE lets a script source apply for itself.

        Only script sources can act on a request, and only a CTE reading one
        raw datasource can attribute its predicates to that datasource's own
        columns. The rendered WHERE is unchanged either way, so returning None
        only costs the optimization.
        """
        if not address.type.is_program or not isinstance(cte, CTE):
            return None
        from trilogy.dialect.python_source import speaks_request
        from trilogy.dialect.source_pushdown import request_for_cte

        datasource = cte_datasource(cte)
        if datasource is None:
            return None
        return request_for_cte(
            cte, datasource, speaks_request(address.location), set(address.inputs)
        )

    def render_address(
        self, address: Address, cte: CTE | UnionCTE | None = None
    ) -> str:
        """One read of an address, each column input filled from ``cte``'s
        condition and projected back as its column; an input a joined source
        supplies calls it once per value (see ``trilogy.core.address_inputs``)."""
        read = cte if isinstance(cte, CTE) else None
        if read is None or not isinstance(address.arguments, list):
            return self._render_call(bind_address(address, None), cte)
        if read.input_provider and self.calls_laterally(address):
            return self._lateral_call(bind_address(address, read), read)
        calls = bound_calls(address, read)
        if not calls:
            return self._no_rows(read)
        if len(calls) == 1:
            return self._render_call(calls[0], cte)
        union = " UNION ALL ".join(
            f"SELECT * FROM {self._render_call(call, cte)}" for call in calls
        )
        return f"({union})"

    def calls_laterally(self, address: Address) -> bool:
        return address.is_table_function and self.LATERAL_TABLE_FUNCTIONS

    def _render_call(self, bound: Address, cte: CTE | UnionCTE | None) -> str:
        if bound.is_table_function:
            source = self._table_function_call(bound)
        elif cte is None:
            source = self.render_source(bound)
        else:
            source = self.render_source(bound, self.source_pushdown(cte, bound))
        if not bound.inputs:
            return source
        projected = ", ".join(
            f"{self.render_expr(value, cte)} AS {self.quote(column)}"
            for column, value in bound.inputs.items()
        )
        return f"(SELECT *, {projected} FROM {source})"

    def _lateral_call(self, bound: Address, cte: CTE) -> str:
        """One call per distinct input value the provider holds, in the query
        itself: ``(distinct inputs), LATERAL fn(inputs.col, ...)``."""
        provider = cte.input_provider
        assert provider is not None
        inputs, call = self.quote("__inputs"), self.quote("__call")
        supplied = {
            column: f"{inputs}.{self.quote(concept.safe_address)}"
            for column, concept in provider.columns
        }
        args: list[str] = []
        for arg in bound.arguments or []:
            value = (
                supplied[str(arg.value)] if arg.bound else self.render_expr(arg.value)
            )
            args.append(f"{arg.name} := {value}" if arg.name else value)
        distinct = self.render_cte(provider_cte(provider, f"{cte.name}_inputs"))
        projected = [
            *(f"{ref} AS {self.quote(column)}" for column, ref in supplied.items()),
            *(
                f"{self.render_expr(value)} AS {self.quote(column)}"
                for column, value in bound.inputs.items()
            ),
        ]
        function = f"{self.safe_quote(bound.location)}({', '.join(args)})"
        return (
            f"(SELECT {', '.join(projected)}, {call}.* FROM ({distinct.statement})"
            f" AS {inputs}, LATERAL {function} AS {call})"
        )

    def _no_rows(self, cte: CTE) -> str:
        """The read when the provider holds no input value: no call, no rows."""
        datasource = cte_datasource(cte)
        assert datasource is not None
        columns = ", ".join(
            f"NULL AS {self.quote(c.alias)}"
            for c in datasource.columns
            if isinstance(c.alias, str)
        )
        return f"(SELECT {columns} WHERE 1 = 0)"

    def _table_function_call(self, address: Address) -> str:
        args: list[str] = []
        for arg in address.arguments or []:
            value = self.render_expr(arg.value)
            args.append(f"{arg.name} := {value}" if arg.name else value)
        return f"{self.safe_quote(address.location)}({', '.join(args)})"

    def render_semi_join_filter(self, cte: CTE, semi: SemiJoinFilter) -> str:
        """A generated semi-join restriction as ``probe IN (SELECT member FROM
        feeder)``. The probe renders in ``cte``'s scope; the member is a plain
        column of the feeder CTE, which is referenced by name, or rendered in
        place when the filter carries it (``semi.source``)."""
        q = self.QUOTE_CHARACTER
        probes = [self.render_expr(probe, cte) for probe, _ in semi.keys]
        members = [f"{q}{member.safe_address}{q}" for _, member in semi.keys]
        left = probes[0] if len(probes) == 1 else f"({', '.join(probes)})"
        if semi.source is not None:
            inline = self.render_cte(semi.source, auto_sort=False).statement
            return f"{left} in ({inline})"
        self.used_map[semi.feeder].update(member.address for _, member in semi.keys)
        return f"{left} in (select {', '.join(members)} from {q}{semi.feeder}{q})"

    def render_join(self, join: Join | UnnestJoin, cte: CTE) -> str | None:
        return render_join_clause(
            join,
            self.QUOTE_CHARACTER,
            self.render_expr,
            cte,
            use_map=self.used_map,
            unnest_mode=self.UNNEST_MODE,
            null_wrapper=self.NULL_WRAPPER,
            sort_key=self.stable_key,
        )

    def _name_ctes(self, ctes: Sequence[CTE | UnionCTE]) -> None:
        self._cte_plans = {cte.name: cte.source.identifier for cte in ctes}
        names = sorted(self._cte_plans, key=len, reverse=True)
        self._cte_names = (
            re.compile(r"\b(" + "|".join(map(re.escape, names)) + r")\b")
            if names
            else None
        )

    def render_cte(self, cte: CTE | UnionCTE, auto_sort: bool = True) -> CompiledCTE:
        if isinstance(cte, UnionCTE):
            return self._render_union_cte(cte, auto_sort)
        elif isinstance(cte, RecursiveCTE):
            base_statement = "\nUNION ALL\n".join(
                [self.render_cte(child, False).statement for child in cte.internal_ctes]
            )
            return CompiledCTE(name=cte.name, statement=base_statement)
        with self.one_render_per_concept(), cte.frozen_scope():
            return self._render_select_cte(cte, auto_sort)

    def _render_select_cte(self, cte: CTE, auto_sort: bool) -> CompiledCTE:
        select_columns = self._cte_select_columns(cte)
        render_columns = self._cte_render_columns(cte, select_columns, auto_sort)
        lookups = {v: i for i, v in enumerate(render_columns)}
        select_concept_index = {k: lookups[v] + 1 for k, v in select_columns.items()}
        source = self._cte_source(cte)
        final_joins = (cte.joins or []) if cte.render_from_clause else []
        placement = cte.condition_placement
        held, completed = _split_completed(cte, placement.where)
        final_joins, where = _where_beside_total(cte, final_joins, held)
        if completed is not None:
            rest = decompose_condition(where) if where is not None else []
            where = combine_condition_atoms([*rest, completed])
        if placement.qualify is not None and not self.SUPPORTS_QUALIFY:
            raise InvalidSyntaxException(
                "Window functions are not allowed in a `having` clause for this "
                "dialect. Project the window as a column "
                "(`--rank() over (...) as r`) and filter on it instead."
            )
        rendered_where = self._cte_where(cte, where)
        qualify = placement.qualify
        rendered_qualify = self.render_expr(qualify, cte) if qualify else None
        rendered_having = self._cte_having(cte, placement.having, select_columns)
        group_by = self.render_cte_group_by(cte, select_concept_index)
        if _drops_empty_groups(cte, group_by) or (
            cte.total_of_constants and not group_by and cte.render_from_clause
        ):
            # a keyless select's own total is one row over no rows too
            guard = "count(*) >= 0" if cte.keeps_empty_total else "count(*) > 0"
            rendered_having = " and ".join(
                ([f"({rendered_having})"] if rendered_having else []) + [guard]
            )
        logger.debug(f"{LOGGER_PREFIX} {len(final_joins)} joins for cte {cte.name}")
        return CompiledCTE(
            name=cte.name,
            statement=self.render_sql_template(
                select_columns=render_columns,
                base=f"{source}" if source else None,
                limit=cte.limit,
                comment=cte.comment if CONFIG.show_comments else None,
                # some joins may not need to be rendered
                joins=[
                    j
                    for j in [self.render_join(join, cte) for join in final_joins]
                    if j
                ],
                where=rendered_where,
                having=rendered_having,
                qualify=rendered_qualify,
                order_by=self.render_order_by(cte),
                group_by=group_by,
            ),
        )

    def _render_union_cte(self, cte: UnionCTE, auto_sort: bool) -> CompiledCTE:
        operator = self.SET_OPERATOR_MAP.get(cte.operator, cte.operator)
        # A set operation pairs columns by position: as the final select,
        # every arm projects in the union's (output) order.
        if not auto_sort:
            _align_union_arms(cte)
        base_statement = f"\n{operator}\n".join(
            [
                self.render_cte(child, auto_sort=False).statement
                for child in cte.internal_ctes
            ]
        )
        if ordering := self.render_order_by(cte):
            base_statement += "\nORDER BY " + ",".join(ordering)
        return CompiledCTE(name=cte.name, statement=base_statement)

    def _cte_select_columns(self, cte: CTE) -> dict[str, str]:
        rendered, aliased = select_columns(cte, self.UNNEST_MODE)
        columns = {c.address: self.render_concept_sql(c, cte) for c in rendered}
        # for a cross apply, derivation happens in the join
        # so we only use the alias to select
        derived_prefix = (
            ""
            if self.UNNEST_MODE in (UnnestMode.CROSS_APPLY, UnnestMode.SNOWFLAKE)
            else f"{UNNEST_NAME} as "
        )
        columns.update(
            {
                c.address: f"{derived_prefix}{self.QUOTE_CHARACTER}{c.safe_address}{self.QUOTE_CHARACTER}"
                for c in aliased
            }
        )
        return columns

    def _row_mark(self, cte: CTE) -> str:
        mark = safe_quote(ROW_MARK, self.QUOTE_CHARACTER)
        marks = [] if cte.marks_result else cte.row_marks
        read = [f"{safe_quote(n, self.QUOTE_CHARACTER)}.{mark}" for n in marks]
        value = f"coalesce({', '.join(read)})" if len(read) > 1 else (read or ["1"])[0]
        if read and cte.group_to_grain:
            value = f"max({value})"
        return f"{value} as {mark}"

    def _cte_render_columns(
        self, cte: CTE, select_columns: dict[str, str], auto_sort: bool
    ) -> list[str]:
        if auto_sort:
            render_columns = sorted(select_columns.values(), key=self.stable_key)
        else:
            render_columns = list(select_columns.values())
        if cte.marks_rows:
            render_columns.append(self._row_mark(cte))
        # a sourceless constant grouping node (e.g. `count(1) by *`) has no
        # output columns; emit a placeholder so the CTE is valid SQL.
        return render_columns or ["1 as __constant"]

    def _cte_source(self, cte: CTE) -> str | None:
        if not cte.render_from_clause:
            return self._unnest_source(cte) if cte.joins else None
        # Inlined-datasource base is rendered via the consistent
        # source_address / base_*_override path (set by inline), the same
        # path a non-inlined leaf datasource uses for its own FROM.
        addr = cte.source_address
        if isinstance(addr, Address):
            source = self.render_address(addr, cte)
        elif cte.quote_address:
            source = safe_quote(addr, self.QUOTE_CHARACTER)
        else:
            source = addr
        if cte.base_name != cte.base_alias:
            source = f"{source} as {self.QUOTE_CHARACTER}{cte.base_alias}{self.QUOTE_CHARACTER}"
        if cte.marks_base:
            mark = safe_quote(ROW_MARK, self.QUOTE_CHARACTER)
            alias = safe_quote(cte.base_alias, self.QUOTE_CHARACTER)
            source = f"(SELECT *, 1 as {mark} FROM {source}) as {alias}"
        if cte.pad_rows:
            pad = safe_quote("_pad", self.QUOTE_CHARACTER)
            source = f"(SELECT 1 as {pad}) as {pad} LEFT OUTER JOIN {source} on 1=1"
        return source

    def _unnest_source(self, cte: CTE) -> str | None:
        """The FROM of a CTE with joins but no FROM clause: its unnest."""
        if not cte.join_derived_concepts:
            raise SyntaxError("CTE has joins but no from clause")
        derived = cte.join_derived_concepts[0]
        q = self.QUOTE_CHARACTER
        if self.UNNEST_MODE in (UnnestMode.CROSS_APPLY, UnnestMode.SNOWFLAKE):
            return (
                f"{render_unnest(self.UNNEST_MODE, q, derived, self.render_expr, cte)}"
            )
        elif self.UNNEST_MODE == UnnestMode.CROSS_JOIN_UNNEST:
            return f"{self.render_expr(derived, cte)} as {q}{UNNEST_NAME}{q}"
        elif self.UNNEST_MODE == UnnestMode.PRESTO:
            return f"{self.render_expr(derived, cte)} as t({q}{UNNEST_NAME}{q})"
        # direct - eg DUCK DB - can be directly selected inline
        elif self.UNNEST_MODE == UnnestMode.DIRECT:
            return None
        raise SyntaxError("CTE has joins but no from clause")

    def _cte_where(self, cte: CTE, where: BoolExpr | None) -> str | None:
        rendered_where = self.render_expr(where, cte) if where else None
        # Generated semi-join restrictions always belong in WHERE: they probe
        # group keys, which are available before aggregation.
        if not cte.semi_join_filters:
            return rendered_where
        rendered_semi = [
            self.render_semi_join_filter(cte, semi) for semi in cte.semi_join_filters
        ]
        return " and ".join(
            ([rendered_where] if rendered_where else []) + rendered_semi
        )

    def _cte_having(
        self, cte: CTE, having: BoolExpr | None, select_columns: dict[str, str]
    ) -> str | None:
        if having is None or not self.SUPPORTS_ALIAS_IN_HAVING:
            return self.render_expr(having, cte) if having else None
        # reference the SELECT alias rather than re-inlining the aggregate.
        # Only valid at the top of the HAVING tree: dialects resolve
        # aliases against the projection only at the outermost comparison
        # operands, not inside nested functions/aggregates/case/etc. A
        # column passed through from a parent keeps its qualified source:
        # its bare alias is also that parent's column name, and ambiguous
        # beside a second parent holding it. A source column of the alias's
        # name binds before the alias, so it is used only where every
        # column in scope is known (`_having_aliases`).
        return self.render_expr(
            having,
            cte,
            materialized_addresses=_having_aliases(cte, select_columns),
        )

    def generate_ctes(
        self,
        query: ProcessedQuery,
    ) -> list[CompiledCTE]:
        self._name_ctes(query.ctes)
        compiled = [
            c
            for cte in _read_ctes(query.ctes)[:-1]
            for c in (
                self._pad_total(cte, cte.name)
                if isinstance(cte, CTE) and _needs_pad(cte)
                else [self.render_cte(self._expose_inline_unnests(cte))]
            )
        ]
        # last CTE needs to respect the user output order
        final = sort_select_output_processed(query.ctes[-1], query)
        if self._hidden_inline_unnests(final):
            assert isinstance(final, CTE)
            return compiled + self._project_over_hidden_unnest(final)
        if isinstance(final, CTE) and _needs_pad(final):
            return compiled + self._pad_total(final)
        return compiled + [self.render_cte(final, auto_sort=False)]

    def _hidden_inline_unnests(self, cte: CTE | UnionCTE) -> set[str]:
        """Unnests a DIRECT-mode dialect renders in the SELECT list itself: one
        left off the projection would also drop the rows it expands into."""
        if self.UNNEST_MODE != UnnestMode.DIRECT or not isinstance(cte, CTE):
            return set()
        return {c.address for c in cte.join_derived_concepts} & cte.hidden_concepts

    def _expose_inline_unnests(self, cte: CTE | UnionCTE) -> CTE | UnionCTE:
        hidden = self._hidden_inline_unnests(cte)
        if not hidden:
            return cte
        assert isinstance(cte, CTE)
        return replace(cte, hidden_concepts=cte.hidden_concepts - hidden)

    def _pad_total(self, cte: CTE, reads_as: str = "") -> list[CompiledCTE]:
        """Select the CTE's rows off one row: where it has none, that row holds
        its aggregates over no rows (a count 0). A CTE other CTEs read keeps
        its name for them (`reads_as`)."""
        q = self.QUOTE_CHARACTER
        if reads_as:
            cte = replace(cte, name=f"{cte.name}_kept")
        name = f'"{cte.name}"' if self.QUOTE_CTE_NAMES else cte.name
        pad = safe_quote("_pad", q)
        shown = {
            c.address: c
            for c in cte.output_columns
            if c.address not in cte.hidden_concepts
        }
        columns = []
        for address, c in shown.items():
            column = f"{name}.{q}{c.safe_address}{q}"
            if address in cte.padded_row:
                mark = f"{name}.{safe_quote(ROW_MARK, q)}"
                padded = self._render_on_padded_row(cte, cte.padded_row[address])
                value = f"CASE WHEN {mark} is null THEN {padded} ELSE {column} END"
            else:
                value = f"coalesce({column}, 0)" if c.zero_on_empty else column
            columns.append(f"{value} as {q}{c.safe_address}{q}")
        order_by = [
            self.render_ordering(
                f"{name}.{q}{shown[i.expr.address].safe_address}{q}", i.order
            )
            for i in (cte.order_by.items if cte.order_by else [])
            if isinstance(i.expr, BuildConcept) and i.expr.address in shown
        ]
        outer = self.render_sql_template(
            select_columns=columns,
            base=f"(SELECT 1 as {pad}) as {pad}",
            joins=[
                f"LEFT OUTER JOIN {side} on 1=1"
                for side in [name, *self._scalar_names(cte)]
            ],
            order_by=order_by or None,
            limit=None,
        )
        marked = cte
        if cte.padded_row:
            marked = replace(cte, marks_rows=True, marks_result=True)
        return [
            self.render_cte(marked, auto_sort=False),
            CompiledCTE(name=reads_as, statement=outer),
        ]

    def _scalar_names(self, cte: CTE) -> list[str]:
        return [safe_quote(s.name, self.QUOTE_CHARACTER) for s in cte.padded_scalars]

    def _render_on_padded_row(self, cte: CTE, value: Any) -> str:
        """`value` over the one-row CTEs joined beside the padded row."""
        scalars: list[CTE | UnionCTE] = [
            s for s in cte.padded_scalars if isinstance(s, CTE)
        ]
        beside = replace(
            cte,
            parent_ctes=assume_unique(scalars),
            source_map={
                c.address: [s.name]
                for s in scalars
                for c in s.output_columns
                if c.address not in s.hidden_concepts
            },
            padded_values={},
        )
        return self.render_expr(value, beside)

    def _project_over_hidden_unnest(self, cte: CTE) -> list[CompiledCTE]:
        """Render the final CTE with its hidden unnest projected, then select
        the visible columns from it, ordering and limiting by alias."""
        q = self.QUOTE_CHARACTER
        outputs = {c.address: c for c in cte.output_columns}
        items = cte.order_by.items if cte.order_by else []
        keys = [
            (outputs[i.expr.address], i.order)
            for i in items
            if isinstance(i.expr, BuildConcept) and i.expr.address in outputs
        ]
        by_alias = len(keys) == len(items)
        inner = replace(
            cte,
            hidden_concepts=cte.hidden_concepts
            - self._hidden_inline_unnests(cte)
            - ({c.address for c, _ in keys} if by_alias else set()),
            order_by=None if by_alias else cte.order_by,
            limit=None if by_alias else cte.limit,
        )
        name = f'"{cte.name}"' if self.QUOTE_CTE_NAMES else cte.name
        outer = self.render_sql_template(
            select_columns=[
                f"{q}{c.safe_address}{q}"
                for c in cte.output_columns
                if c.address not in cte.hidden_concepts
            ],
            base=name,
            order_by=(
                [self.render_ordering(f"{q}{c.safe_address}{q}", o) for c, o in keys]
                if by_alias and keys
                else None
            ),
            limit=cte.limit if by_alias else None,
        )
        return [
            self.render_cte(inner, auto_sort=False),
            CompiledCTE(name="", statement=outer),
        ]


def _read_ctes(ctes: list[CTE | UnionCTE]) -> list[CTE | UnionCTE]:
    """`ctes` less a stored scalar added for a padded row that is not needed."""
    joins = [c for c in ctes if isinstance(c, CTE)]
    unused = {s.name for c in joins if not _needs_pad(c) for s in c.padded_scalars}
    read = {s.name for c in joins if _needs_pad(c) for s in c.padded_scalars}
    read |= {p.name for c in ctes for p in c.parent_ctes} | {ctes[-1].name}
    return [c for c in ctes if c.name not in unused or c.name in read]


def _needs_pad(cte: CTE) -> bool:
    """The CTE is to be one row at least, and its own joins may keep none."""
    return cte.pad_total and not _keeps_a_row(cte)


def _pads_total(join: Join | UnnestJoin) -> bool:
    return (
        isinstance(join, Join)
        and join.join_type == JoinType.FULL
        and not join.pairs
        and not join.concepts
        and not join.guard
        and join.condition is None
        and isinstance(join.right, CTE)
        and _one_total_row(join.right)
    )


def _one_total_row(cte: CTE) -> bool:
    """Totals alone, each `by *`: one row over any rows, none included."""
    return (
        totals_by_all(cte)
        and cte.condition_placement.having is None
        and cte.limit is None
    )


def _split_completed(
    cte: CTE, where: BoolExpr | None
) -> tuple[BoolExpr | None, BoolExpr | None]:
    """The WHERE less its HAVING atoms, and those: a HAVING filters the
    completed rows, a padded total's own included."""
    if where is None or not cte.completed_atoms:
        return where, None
    atoms = decompose_condition(where)
    return (
        combine_condition_atoms([a for a in atoms if a not in cte.completed_atoms]),
        combine_condition_atoms([a for a in atoms if a in cte.completed_atoms]),
    )


def _never_empty(source: object) -> bool:
    return isinstance(source, CTE) and (
        source.pad_total or _keeps_a_row(source) or _reads_a_scalar(source)
    )


def _reads_a_scalar(cte: CTE) -> bool:
    """A stored scalar's one row, with no filter on it."""
    return (
        cte.condition is None
        and scalar_side(Join(right=cte, join_type=JoinType.INNER))
        and all(map(_never_empty, cte.parent_ctes))
    )


def _keeps_a_row(cte: CTE) -> bool:
    """The CTE is one row at least, whatever its WHERE keeps: it is a total,
    or its joins keep the row of one (`A RIGHT JOIN t on w`)."""
    if _keeps_its_total(cte):
        return True
    if (
        cte.condition_placement.having is not None
        or cte.completed_atoms
        or cte.semi_join_filters
        or not cte.parent_ctes
    ):
        return False
    joins, where = _where_beside_total(cte, cte.joins, cte.condition_placement.where)
    if where is not None:
        return False
    kept = _never_empty(
        next((p for p in cte.parent_ctes if p.name == cte.base_name), None)
    )
    for join in joins:
        if not isinstance(join, Join):
            return False
        right = _never_empty(join.right)
        if join.join_type == JoinType.FULL:
            kept = kept or right
        elif join.join_type == JoinType.RIGHT_OUTER:
            kept = right
        elif join.join_type != JoinType.LEFT_OUTER:
            tested = join.pairs or join.concepts or join.guard or join.condition
            kept = kept and right and not tested
    return kept


def _joined_to(join: Join, joins: list[Join | UnnestJoin]) -> bool:
    """Another join reads `join`'s right side as its left."""
    return any(
        other.left is join.right or any(p.node is join.right for p in other.pairs)
        for other in joins
        if other is not join and isinstance(other, Join)
    )


def _where_beside_total(
    cte: CTE, joins: list[Join | UnnestJoin], where: BoolExpr | None
) -> tuple[list[Join | UnnestJoin], BoolExpr | None]:
    """A WHERE, or a join, filters the rows beside a padded total, never the
    total's own row (`Population.padded_survives_beside_total`): `A FULL JOIN
    t on 1=1 WHERE w` loses t's row once w passes none of A's. With t one row,
    `A RIGHT JOIN t on w` is A's rows w passes beside t, or t's row alone; t
    joins last, so A's other joins filter A alone. Another total joins after t,
    which has to have its row: a constant's side may not."""
    if cte.semi_join_filters or cte.where_filters_total:
        return joins, where
    pads = [j for j in joins if isinstance(j, Join) and _pads_total(j)]
    for join in sorted(pads, key=lambda j: not _never_empty(j.right)):
        name = join.right.name
        if _joined_to(join, joins):
            continue
        tested = tested_sources(cte, joins, where)
        after = [
            j
            for j in joins[joins.index(join) + 1 :]
            if past_total(j) and isinstance(j, Join) and j.right.name not in tested
        ]
        totals = [
            j
            for j in joins
            if isinstance(j, Join)
            and j is not join
            and _never_empty(join.right)
            and j.join_type in (JoinType.FULL, JoinType.RIGHT_OUTER)
            and one_row_side(j) is not None
            and j.right.name not in tested
            and not _joined_to(j, joins)
        ]
        rest = [j for j in joins if j is not join and j not in after + totals]
        after += [
            replace(j, join_type=JoinType.LEFT_OUTER) for j in totals if j not in after
        ]
        if where is None or any(
            name in cte.source_map.get(a, [])
            for c in where.concept_arguments
            for a in (c.address, body_column(c).address)
        ):
            return rest + [join] + after, where
        moved = replace(join, join_type=JoinType.RIGHT_OUTER, condition=where)
        return rest + [moved] + after, None
    return joins, where
