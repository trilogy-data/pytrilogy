import math
import re
from collections import defaultdict
from contextlib import contextmanager
from dataclasses import dataclass, replace
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

from jinja2 import Template

from trilogy.constants import (
    DEFAULT_NAMESPACE,
    UNION_ARM_KEY,
    VIRTUAL_CONCEPT_PREFIX,
    MagicConstants,
)
from trilogy.core.constants import (
    GRAIN_NULL_SENTINEL,
    GRAIN_SEPARATOR,
    INTERNAL_NAMESPACE,
    ROLLUP_NAMESPACE_PREFIX,
    SUBQUERY_NAMESPACE_PREFIX,
    WORKING_PATH_CONCEPT,
    rowset_alias_prefix,
)
from trilogy.core.enums import (
    BooleanOperator,
    ConceptSource,
    CreateMode,
    DatasourceState,
    DatePart,
    FunctionType,
    JoinType,
    Modifier,
    Ordering,
    PersistMode,
    Purpose,
    QueryComparison,
    SetOperator,
    ShowCategory,
    ValidationScope,
)
from trilogy.core.models.author.concept import Concept, ConceptRef, Grain
from trilogy.core.models.author.conditions import (
    BareCondition,
    Between,
    Comparison,
    Conditional,
    NegatedCondition,
    NegatedConditional,
    Parenthetical,
    SubselectComparison,
    WhereClause,
)
from trilogy.core.models.author.functions import (
    AggregateGrouping,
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
)
from trilogy.core.models.author.lineage import (
    AlignClause,
    AlignItem,
    Comment,
    DeriveClause,
    DeriveItem,
    MultiSelectLineage,
    OrderBy,
    RowsetItem,
    SubqueryItem,
    SubselectItem,
)
from trilogy.core.models.core import (
    ArrayType,
    DataType,
    EnumType,
    ListWrapper,
    MapType,
    MapWrapper,
    NumericType,
    StructComponent,
    StructType,
    TraitDataType,
    TupleWrapper,
    ValidatedType,
)
from trilogy.core.models.datasource.address import Address, AddressArgument, Query
from trilogy.core.models.datasource.columns import ColumnAssignment, RawColumnExpr
from trilogy.core.models.datasource.datasource import Datasource
from trilogy.core.models.datasource.template import DatasourceTemplate
from trilogy.core.models.environment.environment import Environment
from trilogy.core.models.environment.imports import Import
from trilogy.core.statements.author import (
    ArgBinding,
    CallStatement,
    ChartLayer,
    ChartLayerBinding,
    ChartPlacement,
    ChartStatement,
    ConceptDeclarationStatement,
    ConceptDerivationStatement,
    ConceptTransform,
    CopyStatement,
    CreateStatement,
    FunctionDeclaration,
    ImportStatement,
    KeyMergeStatement,
    MergeStatementV2,
    MockStatement,
    MultiSelectStatement,
    NaturalSelectStatement,
    ParameterDeclaration,
    PersistStatement,
    PropertiesDeclarationStatement,
    PublishStatement,
    RawSQLStatement,
    RollupSelectStatement,
    RowsetDerivationStatement,
    SelectItem,
    SelectStatement,
    ShowStatement,
    TVFOutputItem,
    TypeDeclaration,
    UnionSelectStatement,
    ValidateNaturalStatement,
    ValidateStatement,
)
from trilogy.parsing.pretty import Break, DocPart
from trilogy.parsing.pretty import render as pretty_render
from trilogy.utility import singledispatchmethod

QUERY_TEMPLATE = Template(
    """{% for where in wheres %}{{ 'where' if loop.first else 'then where' }}
{{ where }}
{% endfor %}{% for join in joins %}{{ join }}
{% endfor %}select{%- for select in select_columns %}
{{ select }},{% endfor %}{% if having %}
having
{{ having }}
{% endif %}{%- if order_by %}
order by{% for order in order_by %}
{{ order }}{% if not loop.last %},{% endif %}{% endfor %}{% endif %}{%- if limit is not none %}
limit {{ limit }}{% endif %}
;"""
)

SPREAD_TEMPLATE = Template("""select *{{ call }}{% for where in wheres %}
{{ 'where' if loop.first else 'then where' }}
{{ where }}{% endfor %}{% if having %}
having
{{ having }}{% endif %}{%- if order_by %}
order by{% for order in order_by %}
{{ order }}{% if not loop.last %},{% endif %}{% endfor %}{% endif %}{%- if limit is not none %}
limit {{ limit }}{% endif %}
;""")


@dataclass
class IndentationContext:
    """Tracks indentation state during rendering"""

    depth: int = 0
    indent_string: str = "    "  # 4 spaces by default

    @property
    def current_indent(self) -> str:
        return self.indent_string * self.depth

    def increase_depth(self, extra_levels: int = 1) -> "IndentationContext":
        return IndentationContext(
            depth=self.depth + extra_levels, indent_string=self.indent_string
        )


def safe_address(address: str) -> str:
    if "." not in address:
        address = f"{DEFAULT_NAMESPACE}.{address}"
    return address


# The grammar's bare ``IDENTIFIER`` token; anything else (spaces, leading
# digit, ``-``/``*``/``:``) must ride as a backtick-quoted ``QUOTED_IDENTIFIER``.
_BARE_IDENTIFIER = re.compile(r"[a-zA-Z_][a-zA-Z0-9_]*(\.[a-zA-Z0-9_]+)*")


def quote_column_alias(alias: str) -> str:
    """Backtick-quote a datasource column alias unless it's a bare identifier."""
    if _BARE_IDENTIFIER.fullmatch(alias):
        return alias
    return f"`{alias}`"


# The grammar's ``FILE_PATH`` token (see trilogy.lark); a target outside it — a
# shell script, a compiled binary — only parses back as a string literal.
_FILE_PATH = re.compile(r"[^`]+\.(py|csv|json|parquet|tsv|sql)", re.IGNORECASE)


def render_script_target(target: str) -> str:
    if _FILE_PATH.fullmatch(target):
        return f"`{target}`"
    return f"'{target}'"


DEFAULT_MAX_LINE_LENGTH = 100

# FunctionType.value isn't always a keyword the parser accepts; map those to
# their canonical parseable spelling so rendered output round-trips.
_FUNCTION_NAME_OVERRIDES = {
    FunctionType.DATE_TRUNCATE: "date_trunc",
}

_CREATE_MODE_KEYWORDS = {
    CreateMode.CREATE: "",
    CreateMode.CREATE_IF_NOT_EXISTS: "if not exists ",
    CreateMode.CREATE_OR_REPLACE: "or replace ",
}

_INFIX_OPERATORS = {
    FunctionType.ADD,
    FunctionType.SUBTRACT,
    FunctionType.MULTIPLY,
    FunctionType.DIVIDE,
    FunctionType.MOD,
    FunctionType.POWER,
    FunctionType.CONCAT_STRICT,
}

_INFIX_SYMBOLS = {
    FunctionType.ADD: "+",
    FunctionType.SUBTRACT: "-",
    FunctionType.CONCAT_STRICT: "||",
    FunctionType.MULTIPLY: "*",
    FunctionType.DIVIDE: "/",
    FunctionType.MOD: "%",
    FunctionType.POWER: "**",
}

_INFIX_PRECEDENCE = {
    FunctionType.ADD: 1,
    FunctionType.SUBTRACT: 1,
    FunctionType.CONCAT_STRICT: 1,
    FunctionType.MULTIPLY: 2,
    FunctionType.DIVIDE: 2,
    FunctionType.MOD: 2,
    FunctionType.POWER: 3,
}

_ASSOCIATIVE_OPERATORS = {
    FunctionType.ADD,
    FunctionType.MULTIPLY,
    FunctionType.CONCAT_STRICT,
}


def _needs_infix_parens(parent: FunctionType, operand: Any, position: int) -> bool:
    """Whether `operand`, at `position` of an infix `parent`, would read back
    as a different tree without parentheses."""
    if isinstance(operand, (int, float)) and not isinstance(operand, bool):
        # `-2 ** 2` is `-(2 ** 2)`
        return operand < 0 and parent == FunctionType.POWER and position == 0
    if not isinstance(operand, Function) or operand.operator not in _INFIX_PRECEDENCE:
        return False
    outer = _INFIX_PRECEDENCE[parent]
    inner = _INFIX_PRECEDENCE[operand.operator]
    if inner != outer:
        return inner < outer
    if parent == FunctionType.POWER:
        # right-associative: only a left operand needs grouping
        return position == 0
    return position > 0 and not (
        operand.operator == parent and parent in _ASSOCIATIVE_OPERATORS
    )


# the grammar's `ATTR_NAME`; any other field name needs `getattr`
_ATTR_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_]*", re.ASCII)

# take no `::`, `[]` or `.` tail bare: it would bind to their last operand
_UNTAILED_OPERATORS = _INFIX_OPERATORS | {
    FunctionType.CAST,
    FunctionType.GROUP,
    FunctionType.IS_NULL,
}


def _written_filter(
    parts: DatasourceTemplate, name: str, clause: WhereClause
) -> WhereClause:
    return parts.written_filters.get((name, str(clause)), clause)


def _needs_postfix_parens(operand: Any) -> bool:
    if isinstance(operand, Function):
        return operand.operator in _UNTAILED_OPERATORS and not operand.implicit
    if isinstance(operand, AggregateWrapper):
        return bool(operand.by)
    if isinstance(operand, (int, float, Decimal)):
        return operand < 0
    return isinstance(
        operand,
        (
            Comparison,
            Conditional,
            Between,
            NegatedCondition,
            NegatedConditional,
            FilterItem,
            NumberingWindowItem,
            NavigationWindowItem,
        ),
    )


# rendered as something other than a call: not an atom on the left of `?`
_NON_ATOM_OPERATORS = _INFIX_OPERATORS | {
    FunctionType.CAST,
    FunctionType.INDEX_ACCESS,
    FunctionType.MAP_ACCESS,
    FunctionType.ATTR_ACCESS,
    FunctionType.GROUP,
    FunctionType.CONSTANT,
    FunctionType.ALIAS,
    FunctionType.CASE,
    FunctionType.SIMPLE_CASE,
    FunctionType.IS_NULL,
}

_SET_OP_SURFACE_NAMES = {
    SetOperator.UNION_ALL: "union",
    SetOperator.EXCEPT: "except",
    SetOperator.INTERSECT: "intersect",
}


def _lexes_whole(value: str, quote: str) -> bool:
    """Whether ``quote + value + quote`` lexes back to ``value``: a string
    literal keeps each backslash pair verbatim, so only a bare quote or a
    trailing lone backslash ends it early."""
    i = 0
    while i < len(value):
        if value[i] == "\\":
            i += 2
        elif value[i] == quote:
            return False
        else:
            i += 1
    return i == len(value)


def _grain_member(part: Any) -> Any:
    """The key in one `coalesce(cast(key as string), sentinel)` of a grain."""
    if (
        isinstance(part, Function)
        and part.operator == FunctionType.COALESCE
        and part.arguments[1] == GRAIN_NULL_SENTINEL
        and isinstance(part.arguments[0], Function)
        and part.arguments[0].operator == FunctionType.CAST
    ):
        return part.arguments[0].arguments[0]
    return None


def _bare_operand(condition: BareCondition) -> Any:
    """The value a bare `where x` tests, without its implicit `bool()`."""
    operand: Any = condition.left
    if isinstance(operand, Function) and operand.operator == FunctionType.BOOL:
        return operand.arguments[0]
    return operand


def grain_keys(hashed: Function) -> list[Any] | None:
    """The keys of a `grain(a, b)` call, read back from the hash it desugars
    to (`trilogy.parsing.v2.rules.function_rules.grain_hash`)."""
    joined = hashed.arguments[0]
    if not (
        isinstance(joined, Function)
        and joined.operator == FunctionType.CONCAT_WS
        and joined.arguments[0] == GRAIN_SEPARATOR
    ):
        return None
    keys = [_grain_member(part) for part in joined.arguments[1:]]
    return keys if keys and all(k is not None for k in keys) else None


def trailing_comment(description: str) -> str:
    """A description as the `#` comment that follows a statement; a comment
    reads back without trailing whitespace, so it is written without it."""
    return " #" + "\n#".join(line.rstrip() for line in description.split("\n"))


def string_literal(value: str) -> str:
    """The string literal that parses back to exactly ``value``."""
    for quote in ("'", '"'):
        if _lexes_whole(value, quote):
            return f"{quote}{value}{quote}"
    if "'''" not in value and not value.endswith("'"):
        return f"'''{value}'''"
    raise ValueError(f"{value!r} has no exact string literal")


def float_literal(value: float) -> str:
    """Positional notation: the grammar has no exponent form."""
    if not math.isfinite(value):
        return f"'{value}'::float"
    text = repr(value)
    if "e" in text:
        text = format(Decimal(text), "f")
    return text if "." in text else f"{text}.0"


def decimal_literal(value: Decimal) -> str:
    """A string cast, the one exact spelling: a bare ``1.05`` is a double."""
    if not value.is_finite():
        raise ValueError(f"{value!r} has no exact numeric literal")
    _, digits, exponent = value.as_tuple()
    assert isinstance(exponent, int)
    scale = max(-exponent, 0)
    precision = max(len(digits) + max(exponent, 0), scale, 1)
    return f"'{format(value, 'f')}'::numeric({precision},{scale})"


def _storage_literal(value: bool | float | str) -> str:
    if isinstance(value, bool):
        return str(value).lower()
    if isinstance(value, str):
        return string_literal(value)
    if isinstance(value, float):
        return float_literal(value)
    return repr(value)


def _purpose_keyword(purpose: Purpose) -> str:
    """Grammar keyword for a Purpose — ``unique property`` not ``unique_property``."""
    if purpose == Purpose.UNIQUE_PROPERTY:
        return "unique property"
    return purpose.value


@dataclass
class _ConceptGroups:
    constants: list[Concept]
    keys: list[Concept]
    properties: dict[frozenset[str], list[Concept]]
    metrics: list[Concept]


def _declared_here(concept: Concept, arg: Environment) -> bool:
    """Whether an environment's render declares `concept` itself."""
    if INTERNAL_NAMESPACE in concept.address:
        return False
    # Internal scaffolding (the working-path const and any other
    # ``_env_*`` concept) is not user-facing source — skip it so it
    # doesn't materialize as a spurious concept on reparse.
    if concept.name == WORKING_PATH_CONCEPT or concept.name.startswith("_env_"):
        return False
    # An import is represented by its import line, not by its contents;
    # re-declaring an imported concept is a duplicate declaration on
    # reparse. Namespace is not the test — a bare `import x;` merges
    # into the default namespace, and a nested role
    # (`billing_customer.current_address`) never appears in `imports`.
    if concept.address in arg.imported.concepts:
        return False
    # Rowset members belong to their `rowset x <- select ...;` statement,
    # which render_environment does not emit. Declaring one standalone
    # reintroduces it as a plain concept that shadows what it selects.
    if concept.namespace.split(".", 1)[0] in arg.concepts.rowset_namespaces:
        return False
    # Same for a multiselect align output: it exists only as part of the
    # `... merge ... align ...` statement, and `merge(a, b)` is a
    # readable summary of that alignment rather than parseable source.
    if isinstance(concept.lineage, MultiSelectLineage):
        return False
    return not (
        concept.metadata
        and concept.metadata.concept_source == ConceptSource.AUTO_DERIVED
    )


def _concept_groups(arg: Environment) -> _ConceptGroups:
    groups = _ConceptGroups([], [], defaultdict(list), [])
    # `all_items` rather than `values` because a `--hidden` declaration is
    # still a declaration: datasources bind hidden columns, so dropping it
    # from the render leaves those bindings dangling.
    seen: set[str] = set()
    for key, concept in arg.concepts.all_items():
        if key != concept.address or concept.address in seen:
            continue
        seen.add(concept.address)
        if not _declared_here(concept, arg):
            continue
        if not concept.lineage and concept.purpose == Purpose.CONSTANT:
            groups.constants.append(concept)
        elif not concept.lineage and concept.purpose == Purpose.KEY:
            groups.keys.append(concept)
        elif not concept.lineage and concept.purpose == Purpose.PROPERTY:
            if concept.keys:
                groups.properties[frozenset(concept.keys)].append(concept)
            else:
                groups.keys.append(concept)
        else:
            groups.metrics.append(concept)
    return groups


def _property_blocks_by_anchor(
    groups: _ConceptGroups,
) -> dict[int, list[tuple[frozenset[str], list[Concept]]]]:
    """Each property block under the last locally-declared key it names (-1
    when every key came from an import: safe before any local declaration)."""
    key_order = {c.address: i for i, c in enumerate(groups.keys)}
    after_key: dict[int, list[tuple[frozenset[str], list[Concept]]]] = defaultdict(list)
    for group_keys, group_props in groups.properties.items():
        anchor = max((key_order[k] for k in group_keys if k in key_order), default=-1)
        after_key[anchor].append((group_keys, group_props))
    return after_key


class Renderer:

    def __init__(
        self,
        environment: Environment | None = None,
        indent_string: str = "    ",
        max_line_length: int = DEFAULT_MAX_LINE_LENGTH,
    ):
        self.environment = environment
        self.indent_context = IndentationContext(indent_string=indent_string)
        self.max_line_length = max_line_length
        # Stack of rowset-name unmangling prefixes; concept names within a
        # rowset SELECT carry an ``_{rowset}_`` prefix that must be stripped
        # so reparsing doesn't double-prefix.
        self._rowset_prefix_stack: list[str] = []

    @contextmanager
    def _rowset_scope(self, rowset_name: str):
        prefix = rowset_alias_prefix(rowset_name)
        self._rowset_prefix_stack.append(prefix)
        try:
            yield
        finally:
            self._rowset_prefix_stack.pop()

    def _unmangle_rowset_name(self, name: str) -> str:
        for prefix in reversed(self._rowset_prefix_stack):
            if name.startswith(prefix):
                return name[len(prefix) :]
        return name

    @staticmethod
    def _is_injected_grouping_flag(item: SelectItem) -> bool:
        """A hidden `grouping(key)` the parser adds to a grouped arm; it is
        re-added on reparse."""
        content = item.content
        return (
            Modifier.HIDDEN in item.modifiers
            and isinstance(content, ConceptTransform)
            and isinstance(content.function, AggregateWrapper)
            and content.function.function.operator == FunctionType.GROUPING
            and content.output.name.startswith(VIRTUAL_CONCEPT_PREFIX)
        )

    @staticmethod
    def _is_hidden_subquery_output(item: SelectItem) -> bool:
        """A hidden select column auto-promoted from an inline subquery in the
        WHERE/HAVING. It re-derives from the inline `(select …)` on reparse, so
        rendering the bare synthetic ref would break the round-trip — skip it."""
        if Modifier.HIDDEN not in item.modifiers or not isinstance(
            item.content, ConceptRef
        ):
            return False
        address = item.content.address
        return any(
            part.startswith(SUBQUERY_NAMESPACE_PREFIX) for part in address.split(".")
        )

    @contextmanager
    def indented(self, levels: int = 1):
        """Context manager for temporarily increasing indentation"""
        old_context = self.indent_context
        self.indent_context = self.indent_context.increase_depth(levels)
        try:
            yield
        finally:
            self.indent_context = old_context

    def _available_width(self, extra_prefix: str = "") -> int:
        return (
            self.max_line_length
            - len(self.indent_context.current_indent)
            - len(extra_prefix)
        )

    def _pretty(self, parts: list[DocPart], *, extra_prefix: str = "") -> str:
        """Render a Doc with the current indent column as the starting col."""
        col = len(self.indent_context.current_indent) + len(extra_prefix)
        return pretty_render(
            parts,
            width=self.max_line_length,
            col=col,
            indent_unit=self.indent_context.indent_string,
        )

    def _render_call(
        self,
        name: str,
        args: list[str],
        *,
        priority: int = 5,
        extra_prefix: str = "",
    ) -> str:
        """Render ``name(arg1, arg2, ...)`` with one-per-line wrap as a fallback.

        All inter-arg breaks (and the prefix/suffix breaks) share ``priority``
        so they activate together when the flat form doesn't fit.

        Pre-rendered args are inserted verbatim. If an arg is itself
        multi-line, its internal indentation must already match this call's
        wrapped position — render those args inside ``self.indented()`` so
        their interior columns line up with the call's ``indent=1`` break.
        """
        if not args:
            return f"{name}()"
        parts: list[DocPart] = [f"{name}(", Break(priority, indent=1, flat="")]
        for i, a in enumerate(args):
            parts.append(a)
            if i < len(args) - 1:
                parts.append(",")
                parts.append(Break(priority, indent=1, flat=" "))
        parts.append(Break(priority, indent=0, flat=""))
        parts.append(")")
        return self._pretty(parts, extra_prefix=extra_prefix)

    def _render_window_tail(self, head: str, over, order_by) -> str:
        """Append ``over (partition by ... order by ...)`` to a window call.

        Breaks (in priority order): the ``over`` boundary (10), the
        partition/order boundary (9), inter-column commas (7).
        """
        if not over and not order_by:
            return head
        over_strs = [self.to_string(c) for c in over]
        order_strs = [self.to_string(c) for c in order_by]
        clause_parts: list[DocPart] = ["("]
        if over_strs:
            clause_parts.append("partition by ")
            for i, s in enumerate(over_strs):
                clause_parts.append(s)
                if i < len(over_strs) - 1:
                    clause_parts.append(",")
                    clause_parts.append(Break(priority=7, indent=2, flat=" "))
        if order_strs:
            if over_strs:
                clause_parts.append(Break(priority=9, indent=1, flat=" "))
            clause_parts.append("order by ")
            for i, s in enumerate(order_strs):
                clause_parts.append(s)
                if i < len(order_strs) - 1:
                    clause_parts.append(",")
                    clause_parts.append(Break(priority=7, indent=2, flat=" "))
        clause_parts.append(")")
        parts: list[DocPart] = [head, Break(priority=10, indent=1, flat=" "), "over "]
        parts.extend(clause_parts)
        return self._pretty(parts)

    def _flatten_boolean(self, cond: "Conditional") -> tuple[list[Any], str]:
        op = cond.operator.value
        parts: list[Any] = []

        def walk(c):
            if isinstance(c, NegatedConditional):
                parts.append(c)
            elif isinstance(c, Conditional) and c.operator.value == op:
                walk(c.left)
                walk(c.right)
            elif isinstance(c, Conditional) and c.operator == BooleanOperator.OR:
                # An `or` under an `and` needs its parentheses back; only a
                # rewritten condition (De Morgan) holds one without them.
                parts.append(Parenthetical(content=c))
            else:
                parts.append(c)

        walk(cond)
        return parts, op

    def _render_boolean(self, cond, extra_prefix: str = "") -> str:
        """Render a boolean tree with optional line breaking.

        Lines in the returned string carry NO base indent — the caller is
        expected to prefix it via ``indent_lines`` (or place it at column 0).
        Continuation lines and paren-interior lines carry ``extra_prefix``
        and further inner indent so they align under the same base column.
        """
        # Strip outer parens; the WhereClause path strips already, but nested
        # callers may pass a Parenthetical here.
        while isinstance(cond, Parenthetical):
            cond = cond.content

        if not isinstance(cond, Conditional) or isinstance(cond, NegatedConditional):
            return self._render_expression(cond, extra_prefix)

        parts, op = self._flatten_boolean(cond)
        # Try single-line first
        rendered_singles = [self.to_string(p) for p in parts]
        single = f" {op} ".join(rendered_singles)
        if "\n" not in single and len(single) <= self._available_width(extra_prefix):
            return single

        rendered: list[str] = []
        for p in parts:
            rendered.append(self._render_expression(p, extra_prefix))

        lines = [rendered[0]]
        for r in rendered[1:]:
            lines.append(f"{op} {r}")
        return ("\n" + extra_prefix).join(lines)

    def _render_expression(self, expr, extra_prefix: str = "") -> str:
        """Render an expression, breaking inside parens if needed."""
        if isinstance(expr, Parenthetical):
            inner_prefix = extra_prefix + self.indent_context.indent_string
            content = expr.content
            if isinstance(content, (Conditional, Parenthetical)):
                inner = self._render_boolean(content, inner_prefix)
            else:
                inner = self.to_string(content)
            single = f"({inner})"
            if "\n" not in inner and len(single) <= self._available_width(extra_prefix):
                return single
            return f"(\n{inner_prefix}{inner}\n{extra_prefix})"
        return self.to_string(expr)

    def indent_lines(self, text: str, extra_levels: int = 0) -> str:
        """Apply current indentation to all lines in text"""
        if not text:
            return text

        indent = self.indent_context.indent_string * (
            self.indent_context.depth + extra_levels
        )
        lines = text.split("\n")
        indented_lines = []

        for line in lines:
            if line.strip():  # Only indent non-empty lines
                indented_lines.append(indent + line)
            else:
                indented_lines.append(line)  # Keep empty lines as-is

        return "\n".join(indented_lines)

    # Statement types that pack tightly when adjacent to the same type.
    # Anything else (or a type switch) gets a blank line between statements.
    _TIGHT_TYPES: tuple = (
        ImportStatement,
        ConceptDeclarationStatement,
        ConceptDerivationStatement,
        PropertiesDeclarationStatement,
        TypeDeclaration,
        MergeStatementV2,
        KeyMergeStatement,
        FunctionDeclaration,
    )

    def _statement_separator(self, prev, curr) -> str:
        if prev is None:
            return ""
        # A comment binds tightly to the statement that follows it.
        if isinstance(prev, Comment):
            return "\n"
        # A comment introducing a new section gets a blank line before it.
        if isinstance(curr, Comment):
            return "\n\n"
        # Same tight type: pack with a single newline.
        if (
            isinstance(prev, self._TIGHT_TYPES)
            and isinstance(curr, self._TIGHT_TYPES)
            and type(prev) is type(curr)
        ):
            return "\n"
        return "\n\n"

    def render_statement_string(self, list_of_statements: list[Any]) -> str:
        out: list[str] = []
        prev = None
        for stmt in list_of_statements:
            sep = self._statement_separator(prev, stmt)
            if sep:
                out.append(sep)
            out.append(self.to_string(stmt))
            prev = stmt
        return "".join(out)

    @singledispatchmethod
    def to_string(self, arg):
        raise NotImplementedError(f"Cannot render type {type(arg)}")

    @to_string.register
    def _(self, arg: Environment):
        rendered_concepts = self._render_declared_concepts(_concept_groups(arg))
        rendered_datasources = [
            # extra padding between datasources
            self.to_string(datasource) + "\n"
            for datasource in arg.datasources.values()
            if datasource.identifier not in arg.imported.datasources
        ]
        rendered_imports = [
            self.to_string(s) for imports in arg.imports.values() for s in imports
        ]
        components = [
            x
            for x in (
                rendered_imports,
                self._render_local_types(arg),
                self._render_local_functions(arg),
                rendered_concepts,
                [
                    self._render_merge_join(source, target, join_type)
                    for source, target, join_type in arg.merges
                    if (source, target, join_type) not in arg.imported.merges
                ],
                rendered_datasources,
            )
            if x
        ]
        return "\n\n".join("\n".join(x) for x in components)

    def _render_local_types(self, arg: Environment) -> list[str]:
        return [
            self.to_string(TypeDeclaration(type=custom_type))
            for name, custom_type in arg.data_types.items()
            if name not in arg.imported.data_types
        ]

    def _render_local_functions(self, arg: Environment) -> list[str]:
        return [
            self.to_string(
                FunctionDeclaration(
                    name=factory.name,
                    args=factory.function_arguments,
                    expr=factory.function,
                )
            )
            for name, factory in arg.functions.items()
            if name not in arg.imported.functions
        ]

    def _render_declared_concepts(self, groups: "_ConceptGroups") -> list[str]:
        rendered = [
            self.to_string(ConceptDeclarationStatement(concept=c))
            for c in groups.constants
        ]
        after_key = _property_blocks_by_anchor(groups)
        for index in range(-1, len(groups.keys)):
            if index >= 0:
                rendered.append(
                    self.to_string(
                        ConceptDeclarationStatement(concept=groups.keys[index])
                    )
                )
            for group_keys, group_props in after_key.get(index, []):
                rendered.extend(self._render_property_group(group_keys, group_props))
        rendered += [
            self.to_string(ConceptDeclarationStatement(concept=c))
            for c in groups.metrics
        ]
        return rendered

    def _render_property_group(
        self, group_keys: frozenset[str], group_props: list[Concept]
    ) -> list[str]:
        # `properties <k>.(...)` spells its keys as identifiers, so the
        # grand-total wildcard key (`property <*>.x`) has no block form.
        blockable = len(group_props) > 1 and not any(
            k.startswith(f"{INTERNAL_NAMESPACE}.") for k in group_keys
        )
        if blockable:
            return [
                self.to_string(PropertiesDeclarationStatement(concepts=group_props))
            ]
        return [
            self.to_string(ConceptDeclarationStatement(concept=c)) for c in group_props
        ]

    def _render_merge_join(self, source: str, target: str, join_type: JoinType) -> str:
        """Re-spell one entry of ``Environment.merges`` as a merge statement.

        ``merge_to_join`` flattens the wildcard forms and swaps the endpoints for
        a partial merge, so the pair is un-swapped here rather than rendered in
        storage order. One statement per pair: the ``a.* into b.*`` shorthand
        cannot be recovered from the expanded list, and the pairs are what the
        planner reads.
        """
        left = self.to_string(ConceptRef(address=source))
        right = self.to_string(ConceptRef(address=target))
        if join_type == JoinType.LEFT_OUTER:
            return f"merge {right} into ~{left};"
        if join_type == JoinType.FULL:
            return f"merge union {left} = {right};"
        return f"merge {left} into {right};"

    @to_string.register
    def _(self, arg: TypeDeclaration):
        return f"type {arg.type.name} {self.to_string(arg.type.type)};"

    @to_string.register
    def _(self, arg: ArgBinding):
        if arg.default:
            return f"{arg.name}={self.to_string(arg.default)}"
        return f"{arg.name}"

    @to_string.register
    def _(self, arg: FunctionDeclaration):
        args = ", ".join([self.to_string(x) for x in arg.args])
        output = f"def {arg.name}({args}) -> {self.to_string(arg.expr)};"
        if arg.meta and arg.meta.description:
            output += trailing_comment(arg.meta.description)
        return output

    @to_string.register
    def _(self, arg: Datasource):
        # A composed datasource renders what it declared plus `extends`; the
        # composed fields would flatten the declaration.
        parts = arg.authored or arg.as_template()
        modifiers = []
        if arg.is_root:
            modifiers.append("root")
        if arg.is_partial:
            modifiers.append("partial")
        base = self._render_datasource_body(
            arg.identifier, arg.extends, parts, modifiers, parts.address
        )
        # UNPOPULATED is auto-derived by the parser from file non-existence,
        # not a token in the grammar — only emit states the parser accepts.
        if arg.status == DatasourceState.UNPUBLISHED:
            base += f"\nstate {arg.status.value.lower()}"
        return base + ";"

    @to_string.register
    def _(self, arg: DatasourceTemplate):
        modifiers = ["template"] + (["partial"] if arg.is_partial else [])
        return (
            self._render_datasource_body(
                arg.identifier, arg.extends, arg, modifiers, arg.address
            )
            + ";"
        )

    def _render_datasource_body(
        self,
        identifier: str,
        extends: list[str],
        parts: "DatasourceTemplate",
        modifiers: list[str],
        address: "Address | None",
    ) -> str:
        # When the datasource itself is `partial`, the parser stamps PARTIAL on
        # every column. Only render `~` on columns that were partial at the
        # source level — the rest inherit it implicitly from the keyword.
        explicit_partial = (
            parts.column_level_partial_addresses if parts.is_partial else None
        )
        with self.indented():
            assignments = ",\n".join(
                self.indent_lines(self._render_column_assignment(c, explicit_partial))
                for c in parts.columns
            )
            # Trailing comma matches Trilogy convention and lets diffs stay
            # one-line-per-binding when columns are added or removed.
            if assignments:
                assignments += ","

        if parts.non_partial_for:
            complete = _written_filter(parts, "complete where", parts.non_partial_for)
            non_partial = f"\ncomplete where {self.to_string(complete)}"
        else:
            non_partial = ""
        entry = " ".join(modifiers + ["datasource"])
        heading = f"{entry} {identifier}"
        if extends:
            heading += f" extends {', '.join(extends)}"
        grain = (
            self.to_string(parts.grain)
            if parts.grain and parts.grain.components
            else ""
        )
        columns = f"(\n{assignments}\n)" if assignments else "()"
        base = f"{heading} {columns}\n{grain}{non_partial}"
        if address is not None:
            base += f"\n{self.to_string(address)}"
        if parts.where:
            where_text = self.to_string(_written_filter(parts, "where", parts.where))
            if "\n" in where_text:
                first, rest = where_text.split("\n", 1)
                rest = "\n".join(
                    f"    {line}" if line else line for line in rest.split("\n")
                )
                where_text = f"{first}\n{rest}"
            base += f"\nwhere {where_text}"

        # clauses in the grammar's order
        if parts.incremental_by:
            base += f"\nincremental by {', '.join(self.to_string(x) for x in parts.incremental_by)}"
        if parts.freshness_by:
            base += f"\nfreshness by {', '.join(self.to_string(x) for x in parts.freshness_by)}"
        if parts.freshness_probe:
            probe = parts.written_paths.get(
                parts.freshness_probe, parts.freshness_probe
            )
            base += f"\nfreshness by `{probe}`"
        if parts.allowed_lag:
            base += f"\nwithin {parts.allowed_lag.render()}"
        if parts.refresh_script:
            script = parts.written_paths.get(parts.refresh_script, parts.refresh_script)
            base += f"\nrefresh `{script}`"
        if parts.partition_by:
            base += f"\npartition by {', '.join(self.to_string(x) for x in parts.partition_by)}"
        if parts.order_by:
            items = ", ".join(self.to_string(i) for i in parts.order_by.items)
            base += f"\norder by {items}"
        if parts.storage:
            options = ", ".join(
                f"{k} = {_storage_literal(v)}" for k, v in parts.storage.items()
            )
            base += f"\nstorage ({options})"
        for check in parts.assertions:
            base += f"\nassert {self.to_string(check.condition)}"
        return base

    @to_string.register
    def _(self, arg: "Grain"):
        final = []
        for comp in arg.components:
            if comp.startswith(DEFAULT_NAMESPACE):
                final.append(comp.split(".", 1)[1])
            else:
                final.append(comp)
        final = sorted(final)
        components = ", ".join(final)
        return f"grain ({components})"

    @to_string.register
    def _(self, arg: "Query"):
        return f"""query {arg.text}"""

    @to_string.register
    def _(self, arg: RowsetDerivationStatement):
        body = arg.select
        with self._rowset_scope(arg.name):
            if isinstance(body, SelectStatement) and body.grouping is not None:
                select_str = self._render_grouping_call(body)
            else:
                select_str = self.to_string(body)
        return f"with {arg.name} as {select_str}"

    @to_string.register
    def _(self, arg: "CaseWhen"):
        return (
            f"""when {self.to_string(arg.comparison)} then {self.to_string(arg.expr)}"""
        )

    @to_string.register
    def _(self, arg: "CaseSimpleWhen"):
        return f""" when {self.to_string(arg.value_expr)} then {self.to_string(arg.expr)}"""

    @to_string.register
    def _(self, arg: "CaseElse"):
        return f"""else {self.to_string(arg.expr)}"""

    @to_string.register
    def _(self, arg: "FunctionCallWrapper"):
        args = [self.to_string(c) for c in arg.args]
        arg_string = ", ".join(args)
        return f"""@{arg.name}({arg_string})"""

    @to_string.register
    def _(self, arg: "Parenthetical"):
        return f"""({self.to_string(arg.content)})"""

    @to_string.register
    def _(self, arg: DataType):
        return arg.value

    @to_string.register
    def _(self, arg: "NumericType"):
        return f"""numeric({arg.precision},{arg.scale})"""

    @to_string.register
    def _(self, arg: EnumType):
        members = ", ".join(self.to_string(v) for v in arg.values)
        return f"enum<{self.to_string(arg.type)}>[{members}]"

    @to_string.register
    def _(self, arg: TraitDataType):
        traits = "::".join([x for x in arg.traits])
        base = arg.data_type
        if isinstance(base, ValidatedType) and self.environment:
            # a validator carried from a declared trait type is restored on
            # re-parse, so render the authored bare base — keeps ingest output
            # and fmt round-trips byte-stable
            for trait in arg.traits:
                declared = self.environment.data_types.get(trait)
                if (
                    declared is not None
                    and isinstance(declared.type, ValidatedType)
                    and declared.type.ranges == base.ranges
                    and declared.type.pattern == base.pattern
                ):
                    base = base.type
                    break
        return f"{self.to_string(base)}::{traits}"

    @to_string.register
    def _(self, arg: ValidatedType):
        base = self.to_string(arg.type)
        if arg.pattern is not None:
            return f"{base}['{arg.pattern}']"
        return f"{base}[{', '.join(str(r) for r in arg.ranges)}]"

    @to_string.register
    def _(self, arg: ListWrapper):
        return self._render_list_items([self.to_string(x) for x in arg])

    @to_string.register
    def _(self, arg: TupleWrapper):
        return "(" + ", ".join([self.to_string(x) for x in arg]) + ")"

    @to_string.register
    def _(self, arg: MapWrapper):
        def process_key_value(key, value):
            return f"{self.to_string(key)}: {self.to_string(value)}"

        return (
            "{"
            + ", ".join([process_key_value(key, value) for key, value in arg.items()])
            + "}"
        )

    @to_string.register
    def _(self, arg: DatePart):
        return arg.value

    @to_string.register
    def _(self, arg: AddressArgument):
        if arg.reference is not None:
            value = arg.reference
        elif arg.bound or isinstance(arg.value, bool):
            value = Address.argument_token(arg.value)
        else:
            value = self.to_string(arg.value)
        return f"{arg.name} := {value}" if arg.name else value

    @to_string.register
    def _(self, arg: "Address"):
        if arg.is_query:
            if arg.location.startswith("("):
                return f"query '''{arg.location[1:-1]}'''"
            return f"query '''{arg.location}'''"
        elif arg.is_file:
            # an environment rewrite moves the location off what was written
            if arg.written is not None and arg.env_label is None:
                return arg.written
            if arg.additional_locations:
                paths = ", ".join(
                    f"`{p}`" for p in (arg.location, *arg.additional_locations)
                )
                return f"file [{paths}]"
            if arg.write_location:
                clause = f"file `{arg.location}`:`{arg.write_location}`"
            else:
                fragment = f"#{arg.source_name}" if arg.source_name else ""
                clause = f"file `{arg.location}{fragment}`"
            if arg.arguments is not None:
                values = ", ".join(self.to_string(a) for a in arg.arguments)
                clause = f"{clause}({values})"
            return clause
        # Anything not a bare IDENTIFIER (hyphens, ``-``/``*``/``:``, spaces)
        # only parses back as a backtick-quoted QUOTED_ADDRESS.
        if arg.written is not None and arg.env_label is None:
            clause = f"address {arg.written}"
        elif arg.quoted or not _BARE_IDENTIFIER.fullmatch(arg.location):
            clause = f"address `{arg.location}`"
        else:
            clause = f"address {arg.location}"
        if arg.arguments is not None:
            clause += f"({', '.join(self.to_string(a) for a in arg.arguments)})"
        return clause

    @to_string.register
    def _(self, arg: "RawSQLStatement"):
        return f"raw_sql('''{arg.text}''');"

    @to_string.register
    def _(self, arg: "MagicConstants"):
        if arg == MagicConstants.NULL:
            return "null"
        return arg.value

    def _render_column_assignment(
        self,
        arg: "ColumnAssignment",
        explicit_partial: set[str] | None = None,
    ) -> str:
        """Render a ColumnAssignment, optionally filtering implicit PARTIAL.

        When called from a Datasource render, ``explicit_partial`` carries
        the set of column concept addresses that were ``~``-marked at parse
        time; columns that got PARTIAL stamped on by a ``partial datasource``
        keyword fall outside that set and should not re-emit ``~``.
        """
        mods: list[Modifier] = list(arg.modifiers)
        if (
            explicit_partial is not None
            and Modifier.PARTIAL in mods
            and arg.concept.address not in explicit_partial
        ):
            mods = [m for m in mods if m != Modifier.PARTIAL]
        if mods:
            modifiers = "".join(self.to_string(m) for m in sorted(mods))
        else:
            modifiers = ""

        concept_str = self.to_string(arg.concept)
        if isinstance(arg.alias, str):
            alias_str = quote_column_alias(arg.alias)
        else:
            alias_str = self.to_string(arg.alias)

        # the shorthand binds the column named for the concept's safe address
        if not modifiers and arg.alias == arg.concept.safe_address:
            return concept_str
        return f"{alias_str}: {modifiers}{concept_str}"

    @to_string.register
    def _(self, arg: "ColumnAssignment"):
        return self._render_column_assignment(arg)

    @to_string.register
    def _(self, arg: "RawColumnExpr"):
        return f"raw('''{arg.text}''')"

    def property_key_prefix(self, concept: Concept) -> str:
        """The ``<a, b>.`` / ``key.`` grain prefix a (unique-)property
        declaration renders before its own name, or ``""`` when none applies.
        The prefix is only emitted when the implied namespace on reparse matches
        the concept's own namespace — single-key form takes its namespace from
        the key's parent, multi-key form from the environment default. Exposed
        so callers that strip the prefix (e.g. the explore command) strip
        exactly what was rendered rather than re-deriving the key ordering and
        bracket form here."""
        if (
            concept.purpose not in (Purpose.PROPERTY, Purpose.UNIQUE_PROPERTY)
            or not concept.keys
        ):
            return ""
        env_default_ns = (
            self.environment.namespace
            if self.environment and self.environment.namespace
            else DEFAULT_NAMESPACE
        )
        concept_ns = concept.namespace or DEFAULT_NAMESPACE
        key_namespaces = {safe_address(addr).rsplit(".", 1)[0] for addr in concept.keys}
        sorted_keys = sorted(
            self.to_string(ConceptRef(address=safe_address(x))) for x in concept.keys
        )
        if len(concept.keys) == 1:
            only_key_ns = next(iter(key_namespaces))
            # a dotted name would read back as the key's own property path
            if only_key_ns == concept_ns and "." not in concept.name:
                # IDENTIFIER form `key.name`: parser sets ns = key's ns.
                return f"{sorted_keys[0]}."
            if concept_ns == env_default_ns:
                # prop_ident form `<key>.name`: parser sets ns = env default.
                # Required when the key lives in an imported namespace but the
                # property belongs to the local file.
                return f"<{sorted_keys[0]}>."
            return ""
        # Multi-key form has no IDENTIFIER spelling; parser always sets
        # ns = env default for `<...>.name`.
        if concept_ns == env_default_ns:
            return f"<{', '.join(sorted_keys)}>."
        return ""

    def _declared_derivation(
        self, arg: "ConceptDeclarationStatement", target: str
    ) -> tuple[str, str] | None:
        """The keyword and name a derivation was written with; None where
        the concept no longer matches them."""
        declared, concept = arg.declared_purpose, arg.concept
        if declared is None:
            return None
        # `auto` and `const` are accepted over any derivation
        if declared not in (concept.purpose, Purpose.AUTO, Purpose.CONSTANT):
            return None
        kw = "const" if declared == Purpose.CONSTANT else _purpose_keyword(declared)
        if arg.declared_name is not None:
            return kw, arg.declared_name
        if declared in (Purpose.PROPERTY, Purpose.UNIQUE_PROPERTY):
            prefix = self.property_key_prefix(concept)
            return (kw, f"{prefix}{concept.name}") if prefix else None
        return kw, target

    def _render_parameter(self, arg: ParameterDeclaration) -> str:
        nullable = "?" if arg.nullable else ""
        default = f" default {self.to_string(arg.default)}" if arg.has_default else ""
        return (
            f"parameter {arg.name} {self.to_string(arg.datatype)}{nullable}{default};"
        )

    @to_string.register
    def _(self, arg: "ConceptDeclarationStatement"):
        concept = arg.concept
        if concept.metadata and concept.metadata.description:
            base_description = concept.metadata.description
        else:
            base_description = None
        if arg.parameter is not None:
            output = self._render_parameter(arg.parameter)
            if base_description:
                output += trailing_comment(base_description)
            return output
        if concept.namespace and concept.namespace != DEFAULT_NAMESPACE:
            namespace = f"{concept.namespace}."
        else:
            namespace = ""
        # Grammar accepts ``unique property``, not ``unique_property``.
        purpose_kw = _purpose_keyword(concept.purpose)
        key_prefix = self.property_key_prefix(concept)
        concept_ns = concept.namespace or DEFAULT_NAMESPACE
        # For derived concepts whose namespace is an import alias rather
        # than a real concept (e.g. ``import unified_sales as sales``),
        # emitting ``sales.X`` would make the parser treat ``sales`` as a
        # parent concept. Drop the prefix and let re-inference place the
        # concept back in the right namespace via its lineage.
        ns_for_emit = namespace
        if (
            ns_for_emit
            and concept.lineage
            and not key_prefix
            and self.environment
            and concept_ns in self.environment.imports
        ):
            ns_for_emit = ""
        if not concept.lineage:
            # The grammar accepts a trailing ``?`` nullable marker on typed
            # key/property declarations; drop it and the concept silently
            # becomes non-nullable on reparse.
            nullable = "?" if Modifier.NULLABLE in concept.modifiers else ""
            if key_prefix:
                output = f"{purpose_kw} {key_prefix}{concept.name} {self.to_string(concept.datatype)}{nullable};"
            else:
                output = f"{purpose_kw} {namespace}{concept.name} {self.to_string(concept.datatype)}{nullable};"
        else:
            # Any lineage-bearing concept renders as `auto`; the parser
            # re-infers purpose and keys. `property`/`metric` keywords
            # are reserved for typed declarations (no lineage) and
            # inside `properties { ... } ( ... );` blocks. Use `const`
            # when the parser classified the derivation as fully static
            # — round-trips, and reads clearer for literal/constant defs.
            kw = "const" if concept.purpose == Purpose.CONSTANT else "auto"
            target = f"{ns_for_emit}{concept.name}"
            declared = self._declared_derivation(arg, target)
            if declared is not None:
                kw, target = declared
            if isinstance(concept.lineage, MultiSelectLineage):
                lineage_str = self._multiselect_output_expr(concept, concept.lineage)
            else:
                lineage_str = self.to_string(concept.lineage)
            output = f"{kw} {target} <- {lineage_str};"
        if concept.metadata and concept.metadata.hidden:
            output = f"--{output}"
        if base_description:
            output += trailing_comment(base_description)
        if isinstance(concept.lineage, RowsetItem):
            output += self._rowset_filter_comment(concept.lineage)
        return output

    @to_string.register
    def _(self, arg: PropertiesDeclarationStatement):
        concepts = arg.concepts
        keys_set = concepts[0].keys or set()
        if len(keys_set) == 1:
            key_str = self.to_string(
                ConceptRef(address=safe_address(next(iter(keys_set))))
            )
        else:
            # Parser takes the property block's namespace from the first
            # listed key's namespace. Put a key matching the concepts'
            # actual namespace first so reparse lands in the same place;
            # break ties alphabetically for stable diffs.
            target_ns = concepts[0].namespace
            keys = list(keys_set)
            keys.sort(
                key=lambda x: (
                    safe_address(x).rsplit(".", 1)[0] != target_ns,
                    safe_address(x),
                )
            )
            key_str = (
                "<"
                + ", ".join(
                    self.to_string(ConceptRef(address=safe_address(x))) for x in keys
                )
                + ">"
            )
        namespace = concepts[0].namespace
        namespace_prefix = (
            f"{namespace}." if namespace and namespace != DEFAULT_NAMESPACE else ""
        )
        with self.indented():
            prop_lines = []
            for c in concepts:
                nullable = "?" if Modifier.NULLABLE in c.modifiers else ""
                hide = "--" if c.metadata and c.metadata.hidden else ""
                line = (
                    f"{hide}{namespace_prefix}{c.name} "
                    f"{self.to_string(c.datatype)}{nullable},"
                )
                # Descriptions ride as a trailing comment — the grammar captures
                # PARSE_COMMENT inside inline_property_list, so this round-trips.
                if c.metadata and c.metadata.description:
                    desc = " ".join(c.metadata.description.splitlines())
                    line += f" #{desc}"
                prop_lines.append(self.indent_lines(line))
        return "properties {} (\n{}\n);".format(key_str, "\n".join(prop_lines))

    @to_string.register
    def _(self, arg: ArrayType):
        return f"list<{self.to_string(arg.type)}>"

    @to_string.register
    def _(self, arg: MapType):
        return f"map<{self.to_string(arg.key_type)}, {self.to_string(arg.value_type)}>"

    @to_string.register
    def _(self, arg: StructType):
        return f"struct<{', '.join(self.to_string(f) for f in arg.fields)}>"

    @to_string.register
    def _(self, arg: StructComponent):
        nullable = "?" if Modifier.NULLABLE in arg.modifiers else ""
        about = (
            f" metadata(description={self.to_string(arg.description)})"
            if arg.description is not None
            else ""
        )
        return f"{arg.name}: {self.to_string(arg.type)}{nullable}{about}"

    @to_string.register
    def _(self, arg: DataType):
        return arg.value

    @to_string.register
    def _(self, arg: date):
        return f"'{arg.isoformat()}'::date"

    @to_string.register
    def _(self, arg: datetime):
        return f"'{arg.isoformat()}'::datetime"

    @to_string.register
    def _(self, arg: ConceptDerivationStatement):
        return self.to_string(
            ConceptDeclarationStatement(
                concept=arg.concept,
                declared_purpose=arg.declared_purpose,
                declared_name=arg.declared_name,
            )
        )

    @to_string.register
    def _(self, arg: PersistStatement):
        if arg.persist_mode == PersistMode.APPEND:
            keyword = "append"
        else:
            keyword = "overwrite"
        if arg.partition_by:
            partition_by = (
                f"by {', '.join(self.to_string(x) for x in arg.partition_by)}"
            )
            return f"{keyword} {arg.identifier} into {arg.address.location} {partition_by} from {self.to_string(arg.select)}"
        return f"{keyword} {arg.identifier} into {arg.address.location} from {self.to_string(arg.select)}"

    @to_string.register
    def _(self, arg: SelectItem):
        prefixes = []
        if Modifier.HIDDEN in arg.modifiers:
            prefixes.append("--")
        if Modifier.PARTIAL in arg.modifiers:
            prefixes.append("~")
        final = "".join(prefixes)
        return f"{final}{self.to_string(arg.content)}"

    @to_string.register
    def _(self, arg: ShowStatement):
        content = arg.content
        if isinstance(content, ShowCategory):
            return f"show {content.value};"
        body = self.to_string(content)
        body = body.removesuffix(";")
        return f"show {body};"

    @to_string.register
    def _(self, arg: ValidateStatement):
        if arg.scope == ValidationScope.ALL:
            return "validate all;"
        targets = f" {','.join(arg.targets)}" if arg.targets else ""
        return f"validate {arg.scope.value}{targets};"

    @to_string.register
    def _(self, arg: CreateStatement):
        mode = _CREATE_MODE_KEYWORDS[arg.create_mode]
        data = " with data" if arg.populate else ""
        return f"create {mode}{arg.scope.value} {','.join(arg.targets)}{data};"

    @to_string.register
    def _(self, arg: PublishStatement):
        return f"{arg.action.value} {arg.scope.value} {','.join(arg.targets)};"

    @to_string.register
    def _(self, arg: MockStatement):
        targets = f" {', '.join(arg.targets)}" if arg.targets else ""
        config = f" with (scale_factor={arg.scale_factor})" if arg.scale_factor else ""
        return f"mock {arg.scope.value}{targets}{config};"

    @to_string.register
    def _(self, arg: NaturalSelectStatement):
        return f"select natural {self.to_string(arg.question)};"

    @to_string.register
    def _(self, arg: ValidateNaturalStatement):
        name = f" {arg.name}" if arg.name else ""
        natural = self.to_string(arg.query).removesuffix(";")
        body = self.to_string(arg.expected).removesuffix(";").strip()
        options: list[str] = []
        if arg.repetitions != 1:
            options.append(f"repetitions = {arg.repetitions}")
        if arg.target != 1.0:
            options.append(f"target = {arg.target}")
        if arg.comparison is not QueryComparison.TOLERANT:
            options.append(f"comparison = {arg.comparison.value}")
        if arg.tags:
            tags = ", ".join(self.to_string(t) for t in arg.tags)
            options.append(f"tags = [{tags}]")
        if arg.timeout is not None:
            options.append(f"timeout = {arg.timeout}")
        config = f" with ({', '.join(options)})" if options else ""
        return f"validate{name} {natural}\nmatches (\n{body}\n){config};"

    @to_string.register
    def _(self, arg: SelectStatement):
        if arg.grouping is not None:
            return "select *" + self._render_grouping_call(arg)
        if arg.lifted_from is not None:
            if arg.spread:
                return self._render_lifted_spread(arg.lifted_from)
            return self._render_grouping_call(arg.lifted_from)
        with self.indented():
            select_columns = [
                self.indent_lines(self.to_string(c))
                for c in arg.selection
                if not self._is_hidden_subquery_output(c)
                and not self._is_injected_grouping_flag(c)
            ]
            # Stage by stage: a flat where is the one-stage chain `[where_clause]`,
            # so this renders it unchanged and a `then where` chain round-trips.
            where_stages = [
                self.indent_lines(self.to_string(wc)) for wc in arg.where_clauses
            ]
            having_clause = None
            if arg.having_clause:
                having_clause = self.indent_lines(self.to_string(arg.having_clause))
            order_by = None
            if arg.order_by:
                # a call's handle reads back under the name its column shows as
                labels = list(arg.labels.items())
                order_by = [
                    self.indent_lines(
                        self.to_string(c.with_reference_replacement(labels))
                    )
                    for c in arg.order_by.items
                ]
        join_keyword = {
            JoinType.LEFT_OUTER: "left",
            JoinType.FULL: "full",
            JoinType.SUBSET: "subset",
            JoinType.UNION: "union",
            JoinType.EQUAL: "equal",
        }
        joins = []
        for j in arg.join_clauses:
            authored = j.authored or j.join_type
            # A SUBSET declaration is stored superset-anchored (source = the
            # superset); render back in authored `subset join <subset> = <superset>`
            # order.
            left, right = (
                (j.target_address, j.source_address)
                if authored is JoinType.SUBSET
                else (j.source_address, j.target_address)
            )
            joins.append(f"{join_keyword[authored]} join {left} = {right}")

        source = ""
        if arg.source is not None:
            with self._rowset_scope(arg.source.name):
                call = self.to_string(arg.source.select).removesuffix(";")
            if arg.spread:
                return SPREAD_TEMPLATE.render(
                    call=call,
                    wheres=where_stages,
                    having=having_clause,
                    order_by=order_by,
                    limit=arg.limit,
                )
            source = f"from {call}\n"
        return source + QUERY_TEMPLATE.render(
            select_columns=select_columns,
            wheres=where_stages,
            having=having_clause,
            order_by=order_by,
            joins=joins,
            limit=arg.limit,
        )

    @to_string.register
    def _(self, arg: MultiSelectLineage):
        # A merge output's lineage is the whole multiselect, which has no
        # `auto x <- ...` assignment form; render a compact, descriptive
        # summary (the arms' outputs + align/derive/where) for explore rather
        # than the full multi-line statement.
        arms = " | ".join(
            ", ".join(self.to_string(c) for c in s.selection) for s in arg.selects
        )
        parts = [f"merge({arms})"]
        if arg.where_clause:
            parts.append(f"where {self.to_string(arg.where_clause)}")
        if arg.align and arg.align.items:
            parts.append(
                "align " + " and ".join(self.to_string(i) for i in arg.align.items)
            )
        if arg.derive:
            parts.append(
                "derive " + ", ".join(self.to_string(i) for i in arg.derive.items)
            )
        if arg.having_clause:
            parts.append(f"having {self.to_string(arg.having_clause)}")
        return " ".join(parts)

    @to_string.register
    def _(self, arg: MultiSelectStatement):
        # Each select gets its own indentation
        select_parts = []
        for select in arg.selects:
            select_parts.append(
                self.to_string(select)[:-2]
            )  # Remove the trailing ";\n"

        base = "\nmerge\n".join(select_parts)
        base += self.to_string(arg.align)
        if arg.derive:
            base += self.to_string(arg.derive)
        if arg.having_clause:
            base += f"\nhaving\n{self.to_string(arg.having_clause)}"
        if arg.order_by:
            base += f"\norder by\n{self.to_string(arg.order_by)}"
        if arg.limit:
            base += f"\nlimit {arg.limit}"
        base += "\n;"
        return base

    @to_string.register
    def _(self, arg: UnionSelectStatement):
        # The set-op call form; a UNION ALL's arm key is re-added on parse.
        surface = _SET_OP_SURFACE_NAMES[arg.operator]
        arms = []
        for select, scope in zip(arg.selects, arg.arm_scopes):
            arm_key = f"{scope}{UNION_ARM_KEY}"
            select = replace(
                select,
                selection=[
                    s
                    for s in select.selection
                    if not (
                        isinstance(s.content, ConceptRef) and s.content.name == arm_key
                    )
                ],
            )
            with self._rowset_scope(scope):
                body = self.to_string(select).strip().removesuffix(";").rstrip()
            with self.indented():
                body = self.indent_lines(body.removesuffix(","), extra_levels=1)
                arms.append(
                    f"{self.indent_lines('(')}\n{body}\n{self.indent_lines(')')}"
                )
        outputs = ", ".join(self.to_string(o) for o in arg.outputs)
        return f"{surface}(\n" + ",\n".join(arms) + f"\n) -> ({outputs});"

    @to_string.register
    def _(self, arg: RollupSelectStatement):
        return self._render_grouping_call(arg.selects[0])

    def _render_lifted_spread(self, arm: SelectStatement) -> str:
        """`select *rollup(...)` with the arm's post-aggregate clauses after
        the call, the form a spread reads them from."""
        call = self._render_grouping_call(
            replace(arm, having_clause=None, order_by=None, limit=None)
        ).removesuffix(";")
        with self.indented():
            having = (
                self.indent_lines(self.to_string(arm.having_clause))
                if arm.having_clause
                else None
            )
            order_by = (
                [self.indent_lines(self.to_string(c)) for c in arm.order_by.items]
                if arm.order_by
                else None
            )
        return SPREAD_TEMPLATE.render(
            call=call, wheres=[], having=having, order_by=order_by, limit=arm.limit
        )

    def _render_grouping_call(self, arm: SelectStatement) -> str:
        """`rollup|cube|grouping_sets((arm), keys) [-> (names)];`"""
        spec = arm.grouping
        assert spec is not None
        body = self.to_string(replace(arm, grouping=None, signature=[]))
        body = body.strip().removesuffix(";").rstrip().removesuffix(",")
        with self.indented():
            body = self.indent_lines(body, extra_levels=1)
            parts = [f"{self.indent_lines('(')}\n{body}\n{self.indent_lines(')')}"]
            parts += [self.indent_lines(key) for key in self._grouping_keys(spec)]
        outputs = ", ".join(self.to_string(o) for o in arm.signature)
        signature = f" -> ({outputs})" if outputs else ""
        return f"{spec.mode.value}(\n" + ",\n".join(parts) + f"\n){signature};"

    def _grouping_keys(self, grouping: AggregateGrouping) -> list[str]:
        if grouping.mode.value == "grouping_sets":
            return [
                f"({', '.join(self.to_string(x) for x in gs)})"
                for gs in grouping.grouping_sets
            ]
        return [self.to_string(x) for x in grouping.by]

    @to_string.register
    def _(self, arg: TVFOutputItem):
        parts = [("--" if arg.hidden else "") + arg.name]
        if arg.datatype is not None:
            if arg.purpose is not None:
                parts.append(arg.purpose.value)
            parts.append(self.to_string(arg.datatype) + ("?" if arg.nullable else ""))
        if arg.metadata is not None and arg.metadata.description:
            parts.append(
                f"metadata(description={self.to_string(arg.metadata.description)})"
            )
        return " ".join(parts)

    @to_string.register
    def _(self, arg: DeriveClause):
        with self.indented():
            items = [self.indent_lines(self.to_string(i)) for i in arg.items]
        return "\nderive\n" + ",\n".join(items)

    @to_string.register
    def _(self, arg: DeriveItem):
        return f"{self.to_string(arg.expr)} as {self._unmangle_rowset_name(arg.name)}"

    @to_string.register
    def _(self, arg: CopyStatement):
        options = ""
        if arg.options:
            rendered = ", ".join(
                f"{k}={self.to_string(v)}" for k, v in arg.options.items()
            )
            options = f" ({rendered})"
        return (
            f"copy into {arg.target_type.value} '{arg.target}'{options} "
            f"from {self.to_string(arg.select)}"
        )

    @to_string.register
    def _(self, arg: ChartLayerBinding):
        base = f"{arg.role} <- {self.to_string(arg.expr)}"
        if arg.alias:
            base += f" as {arg.alias}"
        if arg.title is not None:
            base += f" title {self.to_string(arg.title)}"
        return base

    @to_string.register
    def _(self, arg: ChartLayer):
        with self.indented():
            bindings = [self.indent_lines(self.to_string(b)) for b in arg.bindings]
        out = f"layer {arg.layer_type.value} (\n" + ",\n".join(bindings) + "\n)"
        select = arg.select
        if select is None:
            return out
        if arg.explicit_select:
            return out + f" from {self.to_string(select).removesuffix(';').rstrip()}"
        # An implicit select is regenerated from the bindings on reparse; only
        # its layer-level `order by` / `limit` were authored.
        if select.order_by:
            out += f"\norder by\n{self.to_string(select.order_by)}"
        if select.limit is not None:
            out += f"\nlimit {select.limit}"
        return out

    @to_string.register
    def _(self, arg: ChartPlacement):
        label = f" as {arg.label}" if arg.label else ""
        return f"place {arg.kind.value} at {self.to_string(arg.value)}{label}"

    @to_string.register
    def _(self, arg: ChartStatement):
        components: list[str] = [self.to_string(layer) for layer in arg.layers]
        components += [self.to_string(place) for place in arg.placements]
        if arg.scale_x:
            components.append(f"set scale_x: {arg.scale_x}")
        if arg.scale_y:
            components.append(f"set scale_y: {arg.scale_y}")
        if arg.hide_legend:
            components.append("set hide_legend")
        if arg.show_title:
            components.append("set show_title")
        with self.indented():
            body = "\n".join(self.indent_lines(c) for c in components)
        return f"chart\n{body}\n;"

    @to_string.register
    def _(self, arg: CallStatement):
        target = render_script_target(arg.target)
        if arg.select is not None:
            return f"call {target} from {self.to_string(arg.select)}"
        return f"call {target};"

    @to_string.register
    def _(self, arg: AlignClause):
        # Grammar separates items with `and`, not commas.
        joined = "\nand ".join(self.to_string(c) for c in arg.items)
        with self.indented():
            joined = self.indent_lines(joined)
        return "\nalign\n" + joined

    @to_string.register
    def _(self, arg: AlignItem):
        prefix = "--" if arg.hidden else ""
        concepts = ", ".join(self.to_string(c) for c in arg.concepts)
        return f"{prefix}{arg.alias}: {concepts}"

    @to_string.register
    def _(self, arg: OrderBy):
        with self.indented():
            order_items = [self.indent_lines(self.to_string(c)) for c in arg.items]
        return ",\n".join(order_items)

    @to_string.register
    def _(self, arg: Ordering):
        return arg.value

    @to_string.register
    def _(self, arg: "WhereClause"):
        # `_render_boolean` already unwraps a redundant outer Parenthetical
        # structurally. A remaining leading `(` / trailing `)` belongs to the
        # expression itself — a row-tuple `(a, b) in ...` or `(a+b) = (c+d)` —
        # so string-stripping them would corrupt the render.
        return self._render_boolean(arg.conditional)

    @to_string.register
    def _(self, arg: "Conditional"):
        return self._render_boolean(arg)

    @to_string.register
    def _(self, arg: "SubselectComparison"):
        return f"{self.to_string(arg.left)} {arg.operator.value} {self.to_string(arg.right)}"

    def _render_negation(self, operand) -> str:
        if isinstance(operand, BareCondition):
            operand = _bare_operand(operand)
        if isinstance(operand, (ConceptRef, Parenthetical)) or (
            isinstance(operand, Function)
            and operand.operator == FunctionType.PARENTHETICAL
        ):
            return f"not {self.to_string(operand)}"
        return f"not ({self.to_string(operand)})"

    @to_string.register
    def _(self, arg: NegatedCondition):
        return self._render_negation(arg.operand)

    @to_string.register
    def _(self, arg: NegatedConditional):
        if arg.written is None:
            return self._render_boolean(
                Conditional(left=arg.left, right=arg.right, operator=arg.operator)
            )
        return self._render_negation(arg.written)

    @to_string.register
    def _(self, arg: BareCondition):
        return self.to_string(_bare_operand(arg))

    @to_string.register
    def _(self, arg: "Comparison"):
        return f"{self.to_string(arg.left)} {arg.operator.value} {self.to_string(arg.right)}"

    @to_string.register
    def _(self, arg: "Between"):
        return f"{self.to_string(arg.left)} between {self.to_string(arg.low)} and {self.to_string(arg.high)}"

    @to_string.register
    def _(self, arg: "Comment"):
        lines = "\n#".join(arg.text.split("\n"))
        return f"{lines}"

    @to_string.register
    def _(self, arg: "NumberingWindowItem"):
        with self.indented():
            args = [self.to_string(a) for a in arg.arguments]
        head = self._render_call(arg.type.value, args)
        return self._render_window_tail(head, arg.over, arg.order_by)

    @to_string.register
    def _(self, arg: "NavigationWindowItem"):
        with self.indented():
            call_args = [self.to_string(arg.content)]
            if arg.offset is not None:
                call_args.append(str(arg.offset))
        head = self._render_call(arg.type.value, call_args)
        return self._render_window_tail(head, arg.over, arg.order_by)

    @staticmethod
    def _is_filter_atom(content) -> bool:
        if isinstance(content, (ConceptRef, Concept, int, float, Decimal)):
            return True
        return (
            isinstance(content, Function)
            and content.operator not in _NON_ATOM_OPERATORS
            and content.lambda_name is None
        )

    @to_string.register
    def _(self, arg: "FilterItem"):
        content = self.to_string(arg.content)
        # An atom can sit naked on the LHS of ``?``; anything else must be
        # parenthesized so the grammar's ``_filter_alt`` rule binds it.
        if not self._is_filter_atom(arg.content) and not (
            content.startswith("(") and content.endswith(")")
        ):
            content = f"({content})"
        where = self.to_string(arg.where)
        return self._pretty(
            [content, Break(priority=8, indent=1, flat=" "), f"? {where}"]
        )

    @to_string.register
    def _(self, arg: "SubqueryItem"):
        # Reproduce the inline `(select …)` form from the authoring payload; the
        # synthetic rowset the hydrator minted is never surfaced as a statement.
        # Render inside the rowset scope so the body's mangled `_<name>_alias`
        # unmangles back to the user's alias, and drop the statement terminator.
        with self._rowset_scope(arg.name):
            inner = self.to_string(arg.select)
        inner = inner.strip().rstrip(";").strip()
        return f"({inner})"

    @to_string.register
    def _(self, arg: "SubselectItem"):
        # ``subselect(<content>[ where ...][ order by ...][ limit n])`` — same
        # clause order the grammar accepts so the render round-trips.
        parts = [self.to_string(arg.content)]
        if arg.where is not None:
            parts.append(f"where {self.to_string(arg.where)}")
        if arg.order_by:
            items = ", ".join(self.to_string(o) for o in arg.order_by)
            parts.append(f"order by {items}")
        if arg.limit is not None:
            parts.append(f"limit {arg.limit}")
        return f"subselect({' '.join(parts)})"

    @to_string.register
    def _(self, arg: "RowsetItem"):
        # Render the underlying derivation of the rowset's output concept (the
        # ``<- expr`` an agent cares about), unmangling rowset-local names. The
        # rowset's WHERE context is surfaced separately by the declaration
        # renderer (see ``_rowset_filter_comment``). Fall back to the
        # ``<rowset>.<field>`` reference when the expression is opaque.
        with self._rowset_scope(arg.rowset.name):
            field = self.to_string(arg.content)
            if self.environment:
                target = self.environment.concepts.get(arg.content.address)
                if target is not None and target.lineage is not None:
                    return self.to_string(target.lineage)
        return f"{arg.rowset.name}.{field}"

    def _multiselect_output_expr(
        self, concept: "Concept", ms: "MultiSelectLineage"
    ) -> str:
        """Concept-specific render for a merge output: its derive expression or
        just the aligned arm columns it merges — not the whole multiselect
        (which is identical, and huge, for every output of the merge)."""
        if ms.derive:
            for derive_item in ms.derive.items:
                if derive_item.derived_concept == concept.address:
                    return self.to_string(derive_item.expr)
        for align_item in ms.align.items:
            if align_item.aligned_concept == concept.address:
                cols = ", ".join(self.to_string(c) for c in align_item.concepts)
                return f"merge({cols})"
        return self.to_string(ms)

    def _rowset_filter_comment(self, item: "RowsetItem") -> str:
        """A trailing ``# from rowset <name> where ...`` note surfacing the
        rowset's filter context, which the bare expression render drops."""
        name = item.rowset.name
        where = item.rowset.select.where_clause
        if where is None:
            return f"\n# from rowset {name}"
        with self._rowset_scope(name):
            cond = self.to_string(where)
        if "\n" not in cond:
            return f"\n# from rowset {name} where {cond}"
        body = "\n".join(f"#   {ln}" for ln in cond.split("\n"))
        return f"\n# from rowset {name} where\n{body}"

    @to_string.register
    def _(self, arg: "ConceptRef"):
        if arg.address == "__preql_internal.all_rows":
            return "*"
        if arg.name.startswith(VIRTUAL_CONCEPT_PREFIX) and self.environment:
            return self.to_string(self.environment.concepts[arg.address])

        head, _, tail = arg.address.partition(".")
        # a local name may itself be dotted (`create_time.year`)
        if head == DEFAULT_NAMESPACE and tail:
            return self._unmangle_rowset_name(tail)
        ns, base = arg.address.rsplit(".", 1)
        base = self._unmangle_rowset_name(base)
        # an inline `from rollup(...) -> (name)` output is read by its bare name
        if ns == DEFAULT_NAMESPACE or ns.startswith(ROLLUP_NAMESPACE_PREFIX):
            return base
        return f"{ns}.{base}"

    @to_string.register
    def _(self, arg: "ImportStatement"):
        if arg.is_self:
            return f"self import as {arg.alias};"
        return self._render_import(arg)

    @to_string.register
    def _(self, arg: "Import"):
        return self._render_import(arg)

    def _render_import(self, arg: "ImportStatement | Import") -> str:
        source = "." * arg.leading_dots + self._render_import_path(arg.path, arg.alias)
        if arg.alias and arg.alias != DEFAULT_NAMESPACE:
            source += f" as {arg.alias}"
        if arg.concepts:
            return f"from {source} import {', '.join(arg.concepts)};"
        return f"import {source};"

    def _render_import_path(self, raw_path: Any, alias: str) -> str:
        # ``add_import`` records the alias as a Python-assembled import's path,
        # so the normal dotting below round-trips. Defensive backstop: a
        # hand-built ``Import`` carrying an absolute *directory* (no module
        # suffix) is not a resolvable module path and would leak a host path —
        # fall back to the alias, which resolves against an alias-keyed resolver.
        as_path = Path(raw_path)
        if as_path.is_absolute() and not as_path.suffix:
            return alias or DEFAULT_NAMESPACE
        path = str(raw_path).replace("\\", ".").replace("/", ".")
        if path.endswith(".preql"):
            path = path.rsplit(".", 1)[0]
        path = path.removeprefix(".")
        return path

    @to_string.register
    def _(self, arg: "Concept"):
        if arg.name.startswith(VIRTUAL_CONCEPT_PREFIX):
            return self.to_string(arg.lineage)
        name = self._unmangle_rowset_name(arg.name)
        if arg.namespace == DEFAULT_NAMESPACE:
            return name
        return f"{arg.namespace}.{name}"

    @to_string.register
    def _(self, arg: "ConceptTransform"):
        function = arg.function
        # a selected predicate is held parenthesized (`unwrap_transformation`);
        # a select item reads the bare condition
        if isinstance(function, Parenthetical) and isinstance(
            function.content, (Comparison, Conditional, Between)
        ):
            body = self._render_boolean(function.content)
        else:
            body = self.to_string(function)
        item = f"{body} as {self._unmangle_rowset_name(arg.output.name)}"
        metadata = arg.output.metadata
        if metadata and metadata.description:
            item += f" metadata (description={string_literal(metadata.description)})"
        return item

    def _postfix_operand(self, operand) -> str:
        """An operand of `::` or `[]`, which bind tighter than any infix."""
        rendered = self.to_string(operand)
        return f"({rendered})" if _needs_postfix_parens(operand) else rendered

    @to_string.register
    def _(self, arg: "Function"):
        if arg.defaulted:
            written = arg.arguments[: len(arg.arguments) - arg.defaulted]
            return self.to_string(replace(arg, arguments=written, defaulted=0))
        args = [self.to_string(c) for c in arg.arguments]

        symbol = _INFIX_SYMBOLS.get(arg.operator)
        if symbol is not None:
            return f" {symbol} ".join(
                (
                    f"({rendered})"
                    if _needs_infix_parens(arg.operator, raw, i)
                    else rendered
                )
                for i, (raw, rendered) in enumerate(zip(arg.arguments, args))
            )
        if arg.operator == FunctionType.IS_NULL:
            # only `not x` of a non-boolean makes one
            return self._render_negation(arg.arguments[0])
        if arg.operator == FunctionType.PARENTHETICAL:
            return f"({args[0]})"
        if arg.operator == FunctionType.ROW_TUPLE:
            # Composite-membership row constructor: render as the `(a, b)` tuple
            # the grammar accepts, not the internal `row_tuple(...)` function name.
            return f"({', '.join(args)})"
        if arg.operator == FunctionType.ARRAY:
            return f"[{', '.join(args)}]"
        if arg.operator == FunctionType.GROUP:
            arg_string = ", ".join(args[1:])
            if len(args) == 1:
                return f"group({args[0]})"
            if args[1:] == [args[0]]:
                return f"distinct({args[0]})"
            return f"group({args[0]}) by {arg_string}"
        if arg.operator == FunctionType.COUNT_DISTINCT and len(args) == 1:
            return f"count(distinct({args[0]}))"

        if arg.operator == FunctionType.CONSTANT:
            return f"{', '.join(args)}"
        if arg.lambda_name is not None:
            # the bindings and applied body stand in for the written `@name`
            lambda_args = [args[0], f"@{arg.lambda_name}"]
            if arg.operator == FunctionType.ARRAY_REDUCE:
                lambda_args.append(args[-1])
            return self._render_call(arg.operator.value, lambda_args)
        if arg.operator == FunctionType.CAST and arg.implicit:
            return self.to_string(arg.arguments[0])
        if arg.operator == FunctionType.CAST:
            return f"{self._postfix_operand(arg.arguments[0])}::{self.to_string(arg.arguments[1])}"
        if arg.operator in (FunctionType.INDEX_ACCESS, FunctionType.MAP_ACCESS):
            return f"{self._postfix_operand(arg.arguments[0])}[{self.to_string(arg.arguments[1])}]"
        if arg.operator == FunctionType.ATTR_ACCESS:
            return self._render_attr_access(arg)
        if arg.operator == FunctionType.SIMPLE_CASE:
            return self._render_simple_case(arg)
        if arg.operator == FunctionType.CASE:
            return self._render_case(arg)
        if arg.operator == FunctionType.STRUCT:
            return self._render_struct(arg)
        if arg.operator == FunctionType.ALIAS:
            return f"{self.to_string(arg.arguments[0])}"
        if arg.operator == FunctionType.HASH and (keys := grain_keys(arg)):
            return self._render_call("grain", [self.to_string(k) for k in keys])
        if arg.operator == FunctionType.HASH:
            # The algorithm is a bare HASH_TYPE keyword (md5/sha1/...), not a
            # string literal — quoting it breaks reparse.
            with self.indented():
                head = self.to_string(arg.arguments[0])
            algo = arg.arguments[1]
            algo_str = algo if isinstance(algo, str) else self.to_string(algo)
            return self._render_call("hash", [head, algo_str])
        # Re-render args at +1 indent so multi-line atoms (e.g. wrapped
        # array literals) line up under the call's wrapped open-paren.
        with self.indented():
            indented_args = [self.to_string(c) for c in arg.arguments]
        # A few FunctionType values don't match a parseable keyword; the
        # enum's ``date_truncate`` isn't the canonical ``date_trunc`` spelling.
        name = _FUNCTION_NAME_OVERRIDES.get(arg.operator, arg.operator.value)
        return self._render_call(name, indented_args)

    def _render_attr_access(self, arg: "Function") -> str:
        base, name = arg.arguments
        owner = self._postfix_operand(base)
        # after a bare name, `st.a` is the concept `st.a`, not the field
        if (
            isinstance(name, str)
            and _ATTR_NAME.fullmatch(name)
            and not _BARE_IDENTIFIER.fullmatch(owner)
        ):
            return f"{owner}.{name}"
        with self.indented():
            args = [self.to_string(base), self.to_string(name)]
        return self._render_call("getattr", args)

    def _render_simple_case(self, arg: "Function") -> str:
        switch_expr = self.to_string(arg.arguments[0])
        with self.indented():
            when_strs: list[str] = []
            for case_arg in arg.arguments[1:]:
                if isinstance(case_arg, CaseSimpleWhen):
                    # Extract the right side of the comparison (the value)
                    val = self.to_string(case_arg.value_expr)
                    result = self.to_string(case_arg.expr)
                    when_strs.append(self.indent_lines(f"when {val} then {result}"))
                elif isinstance(case_arg, CaseElse):
                    when_strs.append(self.indent_lines(self.to_string(case_arg)))
        inputs = "\n".join(when_strs)
        return f"case {switch_expr}\n{inputs}\n{self.indent_context.current_indent}end"

    def _render_case(self, arg: "Function") -> str:
        with self.indented():
            indented_args = [
                self.indent_lines(self.to_string(a)) for a in arg.arguments
            ]
        inputs = "\n".join(indented_args)
        return f"case\n{inputs}\n{self.indent_context.current_indent}end"

    def _render_struct(self, arg: "Function") -> str:
        # zip arguments to pairs
        input_pairs = zip(arg.arguments[0::2], arg.arguments[1::2])
        with self.indented():
            pair_strings = []
            for k, v in input_pairs:
                pair_line = f"{self.to_string(k)}-> {v}"
                pair_strings.append(self.indent_lines(pair_line))
        inputs = ",\n".join(pair_strings)
        return f"struct(\n{inputs}\n{self.indent_context.current_indent})"

    @to_string.register
    def _(self, arg: "OrderItem"):
        return f"{self.to_string(arg.expr)} {arg.order.value}"

    @to_string.register
    def _(self, arg: AggregateWrapper):
        func_str = self.to_string(arg.function)
        # Multi-level grouping (rollup/cube/grouping-sets) belongs to the whole
        # select — the planner stamps it onto un-grouped aggregates, so a
        # non-standard wrapper renders as the bare aggregate (the select renders as a
        # `rollup(...)` call). Only an explicit `by <grain>` override renders here.
        if arg.grouping.value != "standard" or not arg.by:
            return func_str
        by = ", ".join([self.to_string(x) for x in arg.by])
        # The ``by`` boundary is the most natural break; give it higher
        # priority than function-internal arg breaks (which use 5).
        return self._pretty(
            [func_str, Break(priority=10, indent=1, flat=" "), f"by {by}"]
        )

    @to_string.register
    def _(self, arg: MergeStatementV2):
        if len(arg.sources) == 1:
            source = self.to_string(arg.sources[0])
            target = self.to_string(arg.targets[arg.sources[0].address])
        else:
            source = f"{arg.source_wildcard}.*"
            target = f"{arg.target_wildcard}.*"
        if arg.relation is not None:
            return f"merge {arg.relation.value} {source} = {target};"
        modifiers = "".join(self.to_string(modifier) for modifier in arg.modifiers)
        return f"merge {source} into {modifiers}{target};"

    @to_string.register
    def _(self, arg: KeyMergeStatement):
        keys = ", ".join(sorted(arg.keys))
        return f"merge property <{keys}> from {arg.target.address};"

    @to_string.register
    def _(self, arg: Modifier):
        if arg == Modifier.PARTIAL:
            return "~"
        elif arg == Modifier.HIDDEN:
            return "--"
        elif arg == Modifier.NULLABLE:
            return "?"
        return arg.value

    @to_string.register
    def _(self, arg: int):
        return f"{arg}"

    @to_string.register
    def _(self, arg: str):
        return string_literal(arg)

    @to_string.register
    def _(self, arg: float):
        return float_literal(arg)

    @to_string.register
    def _(self, arg: Decimal):
        return decimal_literal(arg)

    @to_string.register
    def _(self, arg: bool):
        return f"{arg}"

    def _render_list_items(self, items: list[str]) -> str:
        if not items:
            return "[]"
        # Wrap onto multiple lines when the flat form overflows; otherwise
        # render inline. Priority matches _render_call so nested arrays and
        # call args break together when needed.
        parts: list[DocPart] = ["[", Break(5, indent=1, flat="")]
        for i, item in enumerate(items):
            parts.append(item)
            if i < len(items) - 1:
                parts.append(",")
                parts.append(Break(5, indent=1, flat=" "))
        parts.append(Break(5, indent=0, flat=""))
        parts.append("]")
        return self._pretty(parts)

    @to_string.register
    def _(self, arg: list):
        return self._render_list_items([self.to_string(x) for x in arg])


def render_query(query: "SelectStatement") -> str:
    return Renderer().to_string(query)


def render_environment(environment: "Environment") -> str:
    return Renderer().to_string(environment)
