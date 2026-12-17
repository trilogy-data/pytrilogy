"""Serialize a CTE's own limit and condition into script-datasource flags.

This is a *serializer*, not an optimizer. It does not decide what a script
scan should be filtered by -- the planner already put a ``condition`` and a
``limit`` on the node. All that happens here is expressing those in the
contract's grammar (see ``trilogy.io.contract``), and declining when they
cannot be expressed.

Declining is always safe for filters: the rendered SQL keeps its own WHERE, so
a pushed predicate is redundant and skipping one costs only the optimization.

A limit is different -- it is not redundant, because truncating the source
changes which rows exist. It rides along only when every one of these holds:

- the condition serialized **completely**, or there is none. A source that
  truncates to N rows and then has a leftover predicate applied returns fewer
  than N. (Same rule the script side applies in ``contract.effective_pushdown``.)
- the ``order_by`` serialized completely, or there is none. ``LIMIT`` renders
  after ``ORDER BY``, so the ordering has to travel *with* the limit -- then the
  source returns the same top N. An ordering that cannot travel keeps the limit
  home rather than blocking it outright.
- the CTE has no joins and no parents. A join can drop rows, so SQL would have
  had to read past N to produce N.
- the CTE is not grouping. N groups is not N input rows.

Ties are the one place this is visibly non-deterministic: ``order by state
limit 5`` over duplicate states has no single right answer, and the source's
five need not be SQL's five. That is SQL's own non-determinism, but it does mean
pushdown can change *which* equally-valid rows come back.
"""

from __future__ import annotations

import json
import math
import sys
from collections.abc import Collection, Sequence
from datetime import date, datetime
from typing import TYPE_CHECKING, Any

from trilogy.core.enums import BooleanOperator, ComparisonOperator, Ordering
from trilogy.core.models.build import (
    BuildComparison,
    BuildConditional,
    BuildParenthetical,
)
from trilogy.core.models.build_args import BuildConceptArgs
from trilogy.core.models.build_concept import BuildConcept
from trilogy.dialect.python_source import speaks_request
from trilogy.io.contract import (
    OPERATORS,
    REQUEST_FLAG,
    ContractError,
    Filter,
    Sort,
    SourceRequest,
    encode_request,
    typed_value,
)

# Only the plain directions travel. Every nulls-first/last variant changes which
# rows survive a LIMIT, and would have to be matched against pyarrow's null
# placement rather than assumed.
ASCENDING_ORDERS = frozenset({Ordering.ASCENDING})
DESCENDING_ORDERS = frozenset({Ordering.DESCENDING})

if TYPE_CHECKING:
    from trilogy.core.models.build_datasource import BuildDatasource
    from trilogy.core.models.execute import CTE

# The operators a plain ``--filter`` can spell. A plain filter is rendered
# unspaced (``state=CA``) so it survives shell splitting as a single token, which
# ``state like C%`` could not; the word operators travel only in ``--request``.
PUSHABLE_OPERATORS = frozenset(
    op for op in OPERATORS if not any(c.isalpha() or c == " " for c in op)
)

# Characters that would be mangled by, or could escape, the transport: a SQL
# string literal, then a shell command line, then shlex.split.
_UNSAFE_VALUE_CHARACTERS = frozenset("'\"\\`$&|;<>()[]{}*?!#\n\r\t ")
# cmd.exe expands ``%VAR%`` even inside the double quotes the Windows uv_run
# macro wraps the line in; a POSIX shell gives ``%`` no meaning.
_CMD_EXE_UNSAFE_CHARACTERS = _UNSAFE_VALUE_CHARACTERS | {"%"}


def runs_through_cmd_exe() -> bool:
    """Whether scripts here are launched through cmd.exe (see the uv_run macro)."""
    return sys.platform == "win32"


# Membership operators take a list; every other operator a single value.
_LIST_OPERATORS = frozenset({"in", "not in"})


def _operator_spelling(operator: ComparisonOperator | str) -> str | None:
    spelling = operator.value if isinstance(operator, ComparisonOperator) else operator
    return spelling if spelling in OPERATORS else None


def is_transport_safe(rendered: str, through_cmd_exe: bool | None = None) -> bool:
    """Whether a rendered filter survives SQL-literal + shell + shlex intact.

    ``args`` is embedded in a SQL string literal, concatenated into a shell
    command (a ``shellfs`` pipe, or a ``cmd.exe`` call on Windows) and then
    split with ``shlex``. Rather than escape correctly for all three, push only
    values that need no escaping -- keeping the rendered SQL readable, which is
    worth more here than covering every literal.

    ``through_cmd_exe`` defaults to this platform's transport; pass True for a
    value that must survive every platform's.
    """
    if through_cmd_exe is None:
        through_cmd_exe = runs_through_cmd_exe()
    unsafe = _CMD_EXE_UNSAFE_CHARACTERS if through_cmd_exe else _UNSAFE_VALUE_CHARACTERS
    return bool(rendered) and not (set(rendered) & unsafe)


def _literal(value: Any) -> str | None:
    """Render a literal for the wire, or None if it cannot be spelled."""
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, int):
        return str(value)
    if isinstance(value, float):
        return repr(value)
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, str):
        return value
    return None


_UNSPELLABLE = object()


def _native_value(value: Any) -> Any:
    """The value a filter carries, or ``_UNSPELLABLE``: one the contract types."""
    if isinstance(value, float):
        return value if math.isfinite(value) else _UNSPELLABLE
    if isinstance(value, (bool, int, str, datetime, date)):
        return value
    return _UNSPELLABLE


def _list_value(right: Any) -> Any:
    from trilogy.core.models.core import TupleWrapper

    if not isinstance(right, (TupleWrapper, list, tuple)):
        return _UNSPELLABLE
    values = [_native_value(v) for v in right]
    if _UNSPELLABLE in values:
        return _UNSPELLABLE
    try:
        # A list travels under one type; an empty or mixed one has none.
        typed_value(values)
    except ContractError:
        return _UNSPELLABLE
    return values


def _filter_value(op: str, right: Any) -> Any:
    if op in _LIST_OPERATORS:
        return _list_value(right)
    value = _native_value(right)
    # pyarrow's match_like reads `\` as an escape and DuckDB's LIKE does not,
    # so the source could drop a row SQL keeps.
    if op == "like" and not (isinstance(value, str) and "\\" not in value):
        return _UNSPELLABLE
    return value


def plain_filter(predicate: Filter) -> str | None:
    """``col<op>value`` when that token reaches the source as exactly this
    filter: transport-safe, and parsing back to the same column, operator and
    typed value (a string ``'123'`` would come back as the number 123, a date
    as a string)."""
    if predicate.op not in PUSHABLE_OPERATORS or not is_transport_safe(
        predicate.column
    ):
        return None
    rendered = _literal(predicate.value)
    if rendered is None or not is_transport_safe(rendered):
        return None
    token = f"{predicate.column}{predicate.op}{rendered}"
    try:
        return token if Filter.parse(token) == predicate else None
    except ContractError:
        return None


# A command line is finite: cmd.exe stops at 8191 characters, and base64 adds
# a third. A filter that does not fit (a long IN list) stays in SQL alone.
MAX_FILTER_BYTES = 2048


def _wire_size(predicate: Filter) -> int:
    return len(json.dumps(predicate.to_wire()))


def _conjuncts(condition: Any) -> list[Any] | None:
    """Flatten a top-level AND, or None if the shape is not a conjunction.

    The contract's filter list *is* a conjunction, so an OR has no faithful
    serialization and reports itself as unrepresentable rather than dropping a
    side.
    """
    if isinstance(condition, BuildParenthetical):
        return _conjuncts(condition.content)
    if isinstance(condition, BuildConditional):
        if condition.operator != BooleanOperator.AND:
            return None
        left, right = _conjuncts(condition.left), _conjuncts(condition.right)
        if left is None or right is None:
            return None
        return left + right
    return [condition]


def _column_for(datasource: BuildDatasource, concept: BuildConcept) -> str | None:
    from trilogy.core.models.execute_sources import _datasource_column_for_concept

    alias = _datasource_column_for_concept(datasource, concept)
    return alias if isinstance(alias, str) else None


def _filter_from(
    comparison: BuildComparison, datasource: BuildDatasource, encoded: bool
) -> Filter | None:
    operator = _operator_spelling(comparison.operator)
    if operator is None:
        return None
    left, right = comparison.left, comparison.right
    # Only `column <op> literal`; the mirrored form would need the operator
    # flipped, which is easy to get wrong for no additional coverage.
    if not isinstance(left, BuildConcept) or isinstance(right, BuildConcept):
        return None
    column = _column_for(datasource, left)
    if column is None:
        return None
    value = _filter_value(operator, right)
    if value is _UNSPELLABLE:
        return None
    predicate = Filter(column, operator, value)
    return predicate if encoded or plain_filter(predicate) else None


def _is_pin(
    conjunct: Any, datasource: BuildDatasource, inputs: Collection[str]
) -> bool:
    """``input = value``: it binds the call, so every row it returns holds it."""
    from trilogy.core.address_inputs import pinned_values

    return any(c in inputs for c in pinned_values(conjunct, datasource))


def _reads_input(
    conjunct: Any, datasource: BuildDatasource, inputs: Collection[str]
) -> bool:
    return isinstance(conjunct, BuildConceptArgs) and any(
        _column_for(datasource, c) in inputs for c in conjunct.concept_arguments
    )


def serialize_condition(
    condition: Any,
    datasource: BuildDatasource,
    encoded: bool,
    inputs: Collection[str] = (),
) -> tuple[tuple[Filter, ...], bool]:
    """``(filters, complete)`` for a condition. ``complete`` means every part
    of it is carried by ``filters``, which is what a limit may ride on.
    ``encoded`` is whether the source reads ``--request``; if not, only what a
    plain flag spells exactly travels. The pin binding an ``inputs`` column
    holds on every row of the call, so it costs nothing; any other conjunct
    reading one is left to the SQL (the source has no such column), and keeps
    the condition incomplete."""
    if condition is None:
        return (), True
    conjuncts = _conjuncts(condition)
    if conjuncts is None:
        return (), False
    filters: list[Filter] = []
    complete = True
    budget = MAX_FILTER_BYTES
    for conjunct in conjuncts:
        if _is_pin(conjunct, datasource, inputs):
            continue
        found = (
            _filter_from(conjunct, datasource, encoded)
            if isinstance(conjunct, BuildComparison)
            and not _reads_input(conjunct, datasource, inputs)
            else None
        )
        size = _wire_size(found) if found else 0
        if found is None or size > budget:
            complete = False
            continue
        budget -= size
        filters.append(found)
    return tuple(filters), complete


def serialize_order_by(
    order_by: Any, datasource: BuildDatasource, inputs: Collection[str] = ()
) -> tuple[tuple[Sort, ...], bool]:
    """``(sorts, complete)`` for an ORDER BY.

    An ordering only travels intact if *every* key does -- a partial sort is a
    different ordering, not a weaker one.
    """
    if order_by is None:
        return (), True
    sorts: list[Sort] = []
    for item in order_by.items:
        if not isinstance(item.expr, BuildConcept):
            return (), False
        column = _column_for(datasource, item.expr)
        if column in inputs:
            continue
        if column is None or not is_transport_safe(column):
            return (), False
        descending = item.order in DESCENDING_ORDERS
        if not descending and item.order not in ASCENDING_ORDERS:
            # nulls-first/last variants change which rows a LIMIT keeps.
            return (), False
        sorts.append(Sort(column, descending))
    return tuple(sorts), True


def _limit_is_safe(cte: CTE, condition_complete: bool, order_complete: bool) -> bool:
    """A limit is not redundant -- it changes which rows exist -- so it rides
    along only when everything that decides *which* rows travels with it."""
    if cte.limit is None or not (condition_complete and order_complete):
        return False
    # A join can drop rows and grouping collapses them, so in both cases SQL
    # would have had to read past N inputs to produce N outputs.
    return not cte.joins and not cte.parent_ctes and not cte.group_to_grain


def request_for_cte(
    cte: CTE,
    datasource: BuildDatasource,
    encoded: bool,
    inputs: Collection[str] = (),
) -> SourceRequest | None:
    """The contract request this CTE's own condition, ordering and limit imply.
    ``inputs`` are the columns the source takes as arguments, not outputs."""
    filters, condition_complete = serialize_condition(
        cte.condition, datasource, encoded, inputs
    )
    sorts, order_complete = serialize_order_by(cte.order_by, datasource, inputs)
    if not _limit_is_safe(cte, condition_complete, order_complete):
        # Without the limit an ordering buys the source nothing, and sorting
        # costs it its streaming.
        sorts, limit = (), None
    else:
        limit = cte.limit
    if not filters and limit is None:
        return None
    return SourceRequest(filters=filters, order_by=sorts, limit=limit)


def _plain_args(request: SourceRequest) -> str:
    parts: list[str] = []
    for predicate in request.filters:
        # Quoted because the operator glyphs `<` and `>` are redirects to the
        # POSIX shell that runs the shellfs pipe -- unquoted, `--filter id>30`
        # reaches the script as `id` plus a file named `30`. Single quotes, not
        # double: the Windows transport wraps the whole arg string in double
        # quotes for cmd.exe. Column and value are transport-safe, so the token
        # can never carry a quote of its own.
        parts.append(f"--filter '{plain_filter(predicate)}'")
    if request.order_by:
        # Must accompany the limit: without it the source truncates an
        # arbitrary N rows rather than the top N.
        parts.append("--order-by " + ",".join(s.render() for s in request.order_by))
    if request.limit is not None:
        parts.append(f"--limit {request.limit}")
    return " ".join(parts)


def render_args(request: SourceRequest | None, encoded: bool) -> str:
    """The command line for a request, as the ``uv_run`` macro's ``args``:
    one ``--request`` for a source that reads it, else plain flags (which
    ``request_for_cte`` limited to what they carry exactly)."""
    if request is None:
        return ""
    if encoded:
        # Base64url needs no quoting anywhere; see trilogy.io.contract.
        return f"{REQUEST_FLAG} {encode_request(request)}"
    return _plain_args(request)


def is_plain_arg(token: str) -> bool:
    """Survives every platform's transport and cannot read as a flag. A
    negative number stays plain, as a number was never a flag."""
    flaglike = token.startswith("-") and not _is_number(token)
    return is_transport_safe(token, through_cmd_exe=True) and not flaglike


def _is_number(token: str) -> bool:
    try:
        float(token)
    except ValueError:
        return False
    return True


def static_arg_tokens(
    args: Sequence[str], values: Sequence[str], location: str
) -> tuple[str, ...]:
    """Static arguments on the command line: in one ``--request`` for a source
    that reads it, else as plain tokens, whose ``values`` must need no quoting.
    (``args`` also holds the ``--name`` of each named value.)"""
    if not args:
        return ()
    if speaks_request(location):
        return (REQUEST_FLAG, encode_request(SourceRequest(args=tuple(args))))
    unsafe = [value for value in values if not is_plain_arg(value)]
    if unsafe:
        raise ContractError(
            f"Program argument {unsafe[0]!r} for {location} cannot be passed as a "
            "plain command-line token (it is empty, starts with '-', or holds "
            "whitespace, quotes, backslashes or shell metacharacters). Declare "
            "`[tool.trilogy]` `contract = 2` in the script's metadata to send "
            "it in --request instead."
        )
    return tuple(args)
