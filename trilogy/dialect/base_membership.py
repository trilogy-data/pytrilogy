"""Rendering a membership test: a value list, an array, an existence
source or a composite key (`MembershipRenderer`)."""

from typing import Any

from trilogy.core.enums import ComparisonOperator, FunctionType, Modifier
from trilogy.core.exceptions import UnsupportedDialectFeature
from trilogy.core.models.build.concept import (
    BuildConcept,
    BuildParamaterizedConceptReference,
)
from trilogy.core.models.build.conditions import (
    BuildComparison,
    BuildSubselectComparison,
)
from trilogy.core.models.build.functions import BuildFunction
from trilogy.core.models.core import (
    CONCRETE_TYPES,
    ArrayType,
    ListWrapper,
    TupleWrapper,
    arg_to_datatype,
)
from trilogy.core.models.datasource.columns import RawColumnExpr
from trilogy.core.models.execute.cte import CTE, UnionCTE
from trilogy.dialect.base_concepts import (
    BASE_INVALID,
    INVALID_REFERENCE_STRING,
    ConceptRenderer,
)
from trilogy.dialect.read_decisions import (
    MembershipForm,
    existence_expression_concepts,
    existence_source,
    membership_form,
    null_literal,
    one_existence_from,
    parameterized_list_value,
    value_list,
)


def _composite_set_concepts(right: BuildFunction) -> list[BuildConcept]:
    """The concepts a composite membership's set side reads, in order."""
    resolved: list[BuildConcept] = []
    for rc in right.arguments:
        if isinstance(rc, BuildConcept):
            resolved.append(rc)
        elif isinstance(rc, BuildFunction):
            resolved.extend(rc.concept_arguments)
    return resolved


def _composite_from_clause(
    from_clauses: set[str], right: BuildFunction, resolved: list[BuildConcept]
) -> str:
    """The one existence source every set component resolved to."""
    if len(from_clauses) != 1 or any(BASE_INVALID in f for f in from_clauses):
        # name logical concepts, never source names: the raw from_clauses
        # hold physical aliases and INVALID_REFERENCE_BUG placeholders
        addresses = sorted({rc.address for rc in resolved})
        raise ValueError(
            "the right side of a tuple membership `(a, b) in (m.a, m.b)` "
            f"must come from ONE model or rowset, but {addresses} did not "
            "resolve to a single source in this scope. Stage the pair "
            "through a rowset anchored on its fact first - e.g. `with "
            "pairs as select m.a as a, m.b as b, count(m.key) as _anchor;`"
            " then `(x, y) in (pairs.a, pairs.b)`."
        )
    from_clause = next(iter(from_clauses))
    if " as " in from_clause and any(
        not isinstance(rc, BuildConcept) for rc in right.arguments
    ):
        # expression operands render logical column refs, which can't be
        # redirected onto an inlined raw-table parent's physical columns
        raise ValueError(
            "composite membership expression operands are not supported "
            "against an inlined datasource; materialize the source as a CTE"
        )
    return from_clause


def _composite_exists_prefix(operator: ComparisonOperator) -> str:
    if operator == ComparisonOperator.IN:
        return ""
    elif operator == ComparisonOperator.NOT_IN:
        return "not "
    raise ValueError(f"composite membership only supports IN/NOT IN, got {operator}")


def common_existence_source(
    concepts: list[BuildConcept], cte: CTE | UnionCTE | None
) -> str | None:
    """A single source name able to supply EVERY component of a composite
    membership tuple. Each component resolves independently, so a shared row
    parent can shadow the tuple's common feeder for a subset of components,
    for example when one component's key also serves as a coalesced join
    axis, but composite membership must render against ONE subselect
    source. Prefer a name common to every component's candidate list; else
    a parent CTE carrying all components. None when no common source
    exists (caller raises)."""
    candidate_lists: list[list[str]] = []
    for rc in concepts:
        lookup_cte = cte
        if not lookup_cte:
            return None
        candidates = list(
            lookup_cte.existence_source_map.get(rc.address)
            or lookup_cte.source_map.get(rc.address)
            or []
        )
        if not candidates:
            return None
        candidate_lists.append(candidates)
    if not candidate_lists:
        return None
    common = [
        name
        for name in candidate_lists[0]
        if all(name in others for others in candidate_lists[1:])
    ]
    if common:
        return common[0]
    if isinstance(cte, CTE):
        addresses = {rc.address for rc in concepts}
        for parent in cte.parent_ctes:
            if addresses <= {o.address for o in parent.output_columns}:
                return parent.name
    return None


class MembershipRenderer(ConceptRenderer):
    """Rendering a membership test: a value list, an array, an existence
    source or a composite key."""

    def render_array_member_source(
        self, array_sql: str, from_clause: str | None, member_type: CONCRETE_TYPES
    ) -> tuple[str, str]:
        """``(from_clause, member_column)`` exposing one row per element of
        ``array_sql``. ``from_clause`` is where that expression is read from, or
        None when the array stands alone (a literal or a bound parameter).

        ``member_type`` is what the probe presents, for dialects whose unnest
        yields an untyped column that has to be cast back before it will
        compare. Ignored where the element arrives already typed.

        Default is the set-returning-function form (DuckDB, Postgres,
        ClickHouse); dialects whose unnest is a table operator override."""
        if not self.SUPPORTS_ARRAYS:
            raise UnsupportedDialectFeature(
                f"{type(self).__name__} has no array type, so membership against "
                "an array-valued expression cannot be rendered for it."
            )
        unnest = self.FUNCTION_MAP[FunctionType.UNNEST]([array_sql], [])
        select = f"select {unnest} as {self.ARRAY_MEMBER_COLUMN}"
        if from_clause:
            select = f"{select} from {from_clause}"
        return (
            f"({select}) as {self.ARRAY_MEMBER_SOURCE_ALIAS}",
            self.ARRAY_MEMBER_COLUMN,
        )

    def render_array_membership(
        self,
        left_sql: str,
        array_sql: str,
        operator: ComparisonOperator,
        member_type: CONCRETE_TYPES,
        from_clause: str | None = None,
    ) -> str:
        """Membership against an array-valued RHS. Unnesting to one row per
        element keeps the identity semantics every other membership form has."""
        source, member = self.render_array_member_source(
            array_sql, from_clause, member_type
        )
        return self._render_membership_exists(left_sql, member, source, operator)

    def _resolve_existence_column(
        self,
        rc: BuildConcept,
        cte: CTE | UnionCTE | None,
        raise_invalid: bool,
        preferred: str | None = None,
    ) -> tuple[str, str]:
        """Resolve a right-hand membership concept to (from_clause, column_ref)
        against its existence source, mirroring the single-column path (including
        inlined-parent physical columns). ``preferred`` pins the source (a
        composite tuple's common source, validated by the caller)."""
        assert cte, "Subselects must be rendered with a CTE in context"
        source = existence_source(rc, cte, preferred)
        if source.target is None:
            reason = "CTE for" if source.mapped else "reference to"
            target = INVALID_REFERENCE_STRING(f"Missing source {reason} {rc.address}")
            self.used_map[target].add(rc.address)
            return target, f"{target}.{self._quote(rc.safe_address)}"
        self.used_map[source.target].add(rc.address)
        from_clause = source.from_clause
        assert from_clause is not None
        if source.inlined is None:
            return from_clause, f"{source.alias}.{self._quote(rc.safe_address)}"
        phys = source.inlined.consumer_column(rc)
        if isinstance(phys, str):
            return from_clause, f"{source.alias}.{self._quote(phys)}"
        if isinstance(phys, RawColumnExpr):
            return from_clause, phys.text
        return from_clause, self.render_expr(phys, cte=cte, raise_invalid=raise_invalid)

    def _quote(self, name: str) -> str:
        return f"{self.QUOTE_CHARACTER}{name}{self.QUOTE_CHARACTER}"

    def render_composite_membership(
        self,
        left: BuildFunction,
        right: BuildFunction,
        operator: ComparisonOperator,
        cte: CTE | UnionCTE | None = None,
        raise_invalid: bool = False,
        materialized_addresses: set[str] | None = None,
    ) -> str:
        """Render row-wise membership `(a, b) in (set.a, set.b)` as a null-safe
        existence subquery: `exists (select 1 from cte where x is not distinct
        from a and y is not distinct from b)` (`not exists` for NOT IN).

        Composite membership is row *identity* matching, a NULL component
        matches a NULL component, for authored tuples and the engine-generated
        HAVING grain-key semijoin alike. SQL row-`IN` is NULL-unsafe (`(1,
        NULL) IN (select 1, NULL)` is NULL, never TRUE), so the IN form would
        silently drop every NULL-keyed group. A model that needs SQL parity
        filters NULL components out of the set explicitly. All right
        components share one existence CTE."""
        left_sql = [
            self.render_expr(a, cte, raise_invalid, materialized_addresses)
            for a in left.arguments
        ]
        resolved_concepts = _composite_set_concepts(right)
        preferred = common_existence_source(resolved_concepts, cte)
        from_clauses: set[str] = set()
        cols: list[str] = []
        for rc in right.arguments:
            sources, col = self._resolve_composite_operand(
                rc, cte, raise_invalid, preferred, materialized_addresses
            )
            from_clauses |= sources
            cols.append(col)
        from_clause = _composite_from_clause(from_clauses, right, resolved_concepts)
        if len(cols) != len(left_sql):
            raise ValueError(
                f"composite membership arity mismatch: {len(left_sql)} row "
                f"components vs {len(cols)} set components"
            )
        prefix = _composite_exists_prefix(operator)
        pairs = " and ".join(
            self.NULL_WRAPPER(col, lval, [Modifier.NULLABLE])
            for col, lval in zip(cols, left_sql)
        )
        return f"{prefix}exists (select 1 from {from_clause} where {pairs})"

    def _resolve_composite_operand(
        self,
        rc: Any,
        cte: CTE | UnionCTE | None,
        raise_invalid: bool,
        preferred: str | None,
        materialized_addresses: set[str] | None,
    ) -> tuple[set[str], str]:
        """One set component as (its existence FROM clauses, its column)."""
        if isinstance(rc, BuildConcept):
            from_clause, col_ref = self._resolve_existence_column(
                rc, cte, raise_invalid, preferred=preferred
            )
            return {from_clause}, col_ref
        # expression operand (cast/concat over sourced columns): resolve
        # each referenced concept to pin the existence FROM, then render
        # the expression with its column refs substituted by those
        # resolutions (the host CTE's own source map can't see them)
        concepts = list(rc.concept_arguments) if isinstance(rc, BuildFunction) else []
        from_clauses: set[str] = set()
        overrides: dict[str, str] = {}
        for inner in concepts:
            from_clause, col_ref = self._resolve_existence_column(
                inner, cte, raise_invalid, preferred=preferred
            )
            from_clauses.add(from_clause)
            overrides[inner.address] = col_ref
        prior = self._existence_ref_overrides
        self._existence_ref_overrides = {**prior, **overrides}
        try:
            col = self.render_expr(rc, cte, raise_invalid, materialized_addresses)
        finally:
            self._existence_ref_overrides = prior
        return from_clauses, col

    def _render_membership_exists(
        self,
        left_sql: str,
        member_sql: str,
        from_clause: str,
        operator: ComparisonOperator,
        null_free: bool = False,
    ) -> str:
        """Scalar membership as a null-safe existence subquery: `exists (select
        1 from f where member is not distinct from probe)` (`not exists` for
        NOT IN). Membership is row *identity* matching and total (TRUE/FALSE,
        never NULL): a NULL probe matches a NULL member, and NOT IN is the
        exact complement of IN."""
        if operator == ComparisonOperator.IN:
            prefix = ""
        elif operator == ComparisonOperator.NOT_IN:
            prefix = "not "
        else:
            raise ValueError(f"membership only supports IN/NOT IN, got {operator}")
        # over a set with no NULL member identity is plain equality, and a
        # filter's padding NULL in the feeder must not match a NULL probe
        pred = (
            f"{member_sql} = {left_sql}"
            if null_free
            else self.NULL_WRAPPER(member_sql, left_sql, [Modifier.NULLABLE])
        )
        return f"{prefix}exists (select 1 from {from_clause} where {pred})"

    def _render_value_list_membership(
        self,
        left: Any,
        right: "ListWrapper[Any] | TupleWrapper[Any]",
        operator: ComparisonOperator,
        cte: CTE | UnionCTE | None,
        raise_invalid: bool,
        materialized_addresses: set[str] | None,
    ) -> str:
        """Value-list membership (`x in (1, 2, null)`) with identity semantics,
        total (TRUE/FALSE, never NULL): a NULL probe matches iff the list
        contains a NULL literal, and NOT IN is the exact complement. Pure
        literal lists keep the flat `IN (…)` form (guarded for the NULL probe);
        lists with expression elements expand to element-wise null-safe
        equality."""
        if operator == ComparisonOperator.IN:
            is_in = True
        elif operator == ComparisonOperator.NOT_IN:
            is_in = False
        else:
            raise ValueError(f"membership only supports IN/NOT IN, got {operator}")
        left_sql = self.render_expr(
            left,
            cte=cte,
            raise_invalid=raise_invalid,
            materialized_addresses=materialized_addresses,
        )

        elements, literal = value_list(right)
        if literal:
            non_null = [
                self.render_expr(x, cte=cte) for x in elements if not null_literal(x)
            ]
            has_null = len(non_null) != len(elements)
            if not non_null:
                return f"{left_sql} is null" if is_in else f"{left_sql} is not null"
            flat = f"({','.join(non_null)})"
            if is_in:
                if has_null:
                    return f"({left_sql} is null or {left_sql} in {flat})"
                return f"({left_sql} is not null and {left_sql} in {flat})"
            if has_null:
                return f"({left_sql} is not null and {left_sql} not in {flat})"
            return f"({left_sql} is null or {left_sql} not in {flat})"
        # expression elements: element-wise null-safe equality
        pieces = " or ".join(
            self.NULL_WRAPPER(
                self.render_expr(
                    x,
                    cte=cte,
                    raise_invalid=raise_invalid,
                    materialized_addresses=materialized_addresses,
                ),
                left_sql,
                [Modifier.NULLABLE],
            )
            for x in elements
        )
        return f"({pieces})" if is_in else f"not ({pieces})"

    def _render_expression_membership_exists(
        self,
        left_sql: str,
        right: BuildFunction,
        operator: ComparisonOperator,
        cte: CTE | UnionCTE | None,
        raise_invalid: bool,
    ) -> str | None:
        """Render an expression-typed membership RHS (`... in (rs.col::string)`,
        a concat of rowset columns, etc.) as a null-safe existence subquery. The
        single-BuildConcept path does this for a bare RHS; an expression RHS
        otherwise emits its inner column refs against a CTE that's never in a
        FROM (Binder: table not found). Returns None when this isn't an
        existence membership, so the caller falls back to the default inline
        rendering."""
        concepts = existence_expression_concepts(right, cte)
        if not concepts:
            return None
        from_clauses: set[str] = set()
        for rc in concepts:
            from_clause, _ = self._resolve_existence_column(rc, cte, raise_invalid)
            if one_existence_from({from_clause}) is None:
                return None
            from_clauses.add(from_clause)
        one_from = one_existence_from(from_clauses)
        if one_from is None:
            return None
        inner = self.render_expr(right, cte=cte, raise_invalid=raise_invalid)
        return self._render_membership_exists(left_sql, inner, one_from, operator)

    def _render_membership(
        self,
        e: BuildComparison,
        cte: CTE | UnionCTE | None,
        raise_invalid: bool,
        aliases: set[str] | None,
    ) -> str:
        form, right = membership_form(e, self._renders_as_parameter)
        if form is MembershipForm.COMPOSITE:
            assert isinstance(e.left, BuildFunction)
            return self.render_composite_membership(
                e.left,
                right,
                e.operator,
                cte=cte,
                raise_invalid=raise_invalid,
                materialized_addresses=aliases,
            )
        if form is MembershipForm.ROW_ARRAY:
            # comparing a scalar to an array directly is rejected by the DB;
            # unnest so the identity predicate compares one scalar an element
            return self.render_array_membership(
                self.render_expr(e.left, cte, raise_invalid, aliases),
                self.render_expr(right, cte, raise_invalid, aliases),
                e.operator,
                arg_to_datatype(e.left),
            )
        if form is MembershipForm.EXISTENCE:
            return self._render_concept_membership(
                e, right, cte, raise_invalid, aliases
            )
        if form is MembershipForm.PARAMETER:
            return self._render_parameter_membership(
                e, right, cte, raise_invalid, aliases
            )
        if form is MembershipForm.VALUE_LIST:
            return self._render_value_list_membership(
                e.left,
                right,
                e.operator,
                cte=cte,
                raise_invalid=raise_invalid,
                materialized_addresses=aliases,
            )
        # An expression RHS over existence-sourced rowset columns
        # (`x::string in (rs.col::string)`, or a concat of several rs cols).
        # The bare-BuildConcept path above wraps the referenced CTE in an
        # existence subquery; an expression RHS must do the same, else its
        # inner column refs dangle (Binder: table not found).
        if isinstance(right, BuildFunction):
            exists_sql = self._render_expression_membership_exists(
                self.render_expr(e.left, cte, raise_invalid, aliases),
                right,
                e.operator,
                cte=cte,
                raise_invalid=raise_invalid,
            )
            if exists_sql is not None:
                return exists_sql
        return f"{self.render_expr(e.left, cte, raise_invalid, aliases)} {e.operator.value} ({self.render_expr(right, cte, raise_invalid)})"

    def _render_concept_membership(
        self,
        e: BuildComparison,
        right: BuildConcept,
        cte: CTE | UnionCTE | None,
        raise_invalid: bool,
        aliases: set[str] | None,
    ) -> str:
        rhs_is_array = isinstance(right.datatype, ArrayType)
        from_clause, col_ref = self._resolve_existence_column(right, cte, raise_invalid)
        left_sql = self.render_expr(e.left, cte, raise_invalid, aliases)
        if rhs_is_array:
            return self.render_array_membership(
                left_sql,
                col_ref,
                e.operator,
                arg_to_datatype(e.left),
                from_clause=from_clause,
            )
        return self._render_membership_exists(
            left_sql,
            col_ref,
            from_clause,
            e.operator,
            null_free=isinstance(e, BuildSubselectComparison) and e.null_free_members,
        )

    def _render_parameter_membership(
        self,
        e: BuildComparison,
        right: BuildParamaterizedConceptReference,
        cte: CTE | UnionCTE | None,
        raise_invalid: bool,
        aliases: set[str] | None,
    ) -> str:
        literal = parameterized_list_value(right)
        left_sql = self.render_expr(e.left, cte, raise_invalid, aliases)
        right_sql = self.render_expr(right, cte, raise_invalid)
        if literal is not None:
            return self.render_array_membership(
                left_sql, right_sql, e.operator, arg_to_datatype(e.left)
            )
        return f"{left_sql} {e.operator.value} {right_sql}"
