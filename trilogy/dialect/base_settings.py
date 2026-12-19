"""A dialect's settings: its templates, quoting and the class attributes
every dialect overrides (`DialectSettings`)."""

import re
from collections import defaultdict
from collections.abc import Callable
from typing import TYPE_CHECKING, Any, ClassVar, Literal

from jinja2 import Template

from trilogy.constants import CONFIG, Rendering
from trilogy.core.enums import (
    FunctionType,
    GroupMode,
    JoinType,
    Modifier,
    NullSort,
    UnnestMode,
    WindowType,
)
from trilogy.core.models.core import DataType
from trilogy.core.statements.execute import ProcessedQuery
from trilogy.core.utility import safe_quote
from trilogy.dialect.base_datatypes import (
    COMPLEX_DATATYPE_MAP,
    DATATYPE_MAP,
    DB_COLUMN_TYPE_MAP,
    INLINE_SAFE_PARAM_DATATYPES,
)
from trilogy.dialect.base_functions import (
    AGGREGATE_GRAIN_MATCH_MAP,
    FUNCTION_GRAIN_MATCH_MAP,
    FUNCTION_MAP,
    NAVIGATION_WINDOW_FUNCTION_MAP,
    NUMBERING_WINDOW_FUNCTION_MAP,
)

if TYPE_CHECKING:
    from trilogy.core.models.build.concept import BuildConcept
    from trilogy.core.models.execute.cte import CTE, UnionCTE
    from trilogy.dialect.config import DialectConfig
    from trilogy.dialect.read_resolution import ReadResolver
    from trilogy.staging import StagingConfig


def null_wrapper(
    lval: str, rval: str, modifiers: list[Modifier], jointype: JoinType | None = None
) -> str:
    # The base expansion is legal under every join type and ignores ``jointype``;
    # dialects that restrict a FULL OUTER JOIN's ON clause (BigQuery) key off it.
    if Modifier.NULLABLE in modifiers:
        return f"({lval} = {rval} or ({lval} is null and {rval} is null))"
    return f"{lval} = {rval}"


LOGGER_PREFIX = "[RENDERING]"


SQL_TEMPLATE: Template = Template("""{%- if output %}
{{output}}
{% endif %}{%- if ctes %}
WITH {% if recursive and recursive_keyword %}{{ recursive_keyword }}{% endif %}{% for cte in ctes %}
{% if quote_cte_names %}"{{cte.name}}"{% else %}{{cte.name}}{% endif %} as {% if cte.materialized %}MATERIALIZED {% endif %}(
{{cte.statement}}){% if not loop.last %},{% else %}
{% endif %}{% endfor %}{% endif %}
{%- if full_select -%}
{{full_select}}
{%- else -%}{%- if comment %}
-- {{ comment }}{% endif %}SELECT
{%- if limit is not none and limit_top %}
TOP {{ limit }}{% endif %}
{%- for select in select_columns %}
    {{ select }}{% if not loop.last %},{% endif %}{% endfor %}
{% if base %}FROM
    {{ base }}{% endif %}{% if joins %}
{%- for join in joins %}
    {{ join }}{% endfor %}{% endif %}
{%- if where %}
WHERE
    {{ where }}
{% endif -%}{%- if group_by %}
GROUP BY
{%- for group in group_by %}
    {{group}}{% if not loop.last %},{% endif %}{% endfor %}{% endif %}{% if having %}
HAVING
    {{ having }}
{% endif %}{% if qualify %}
QUALIFY
    {{ qualify }}
{% endif %}{%- if order_by %}
ORDER BY {% for order in order_by %}
    {{ order }}{% if not loop.last %},{% endif %}{% endfor %}{% endif %}
{%- if limit is not none and not limit_top %}
LIMIT {% if limit_parens %}({{ limit }}){% else %}{{ limit }}{% endif %}{% endif %}{% endif %}
""")


CREATE_TABLE_SQL_TEMPLATE = Template("""
CREATE {% if create_mode == "create_or_replace" %}OR REPLACE TABLE{% elif create_mode == "create_if_not_exists" %}TABLE IF NOT EXISTS{% else %}TABLE{% endif %} {{ name }} (
{%- for column in columns %}
    {{ column.name }} {{ type_map[column.name] }}{% if not loop.last %},{% endif %}
{%- endfor %}
)
{%- if partition_clause %}
{{ partition_clause }}
{%- endif %};
""".strip())


class DialectSettings:
    """A dialect's settings, quoting and templates: the bottom of
    `BaseDialect`'s layers."""

    NUMBERING_WINDOW_FUNCTION_MAP: ClassVar[
        dict[WindowType, Callable[[str, str], str]]
    ] = NUMBERING_WINDOW_FUNCTION_MAP

    NAVIGATION_WINDOW_FUNCTION_MAP: ClassVar[
        dict[WindowType, Callable[[str, str, str, int | None], str]]
    ] = NAVIGATION_WINDOW_FUNCTION_MAP

    FUNCTION_MAP: ClassVar[dict[FunctionType, Callable[..., str]]] = FUNCTION_MAP

    FUNCTION_GRAIN_MATCH_MAP: ClassVar[dict[FunctionType, Callable[..., str]]] = (
        FUNCTION_GRAIN_MATCH_MAP
    )

    QUOTE_CHARACTER = "`"

    CREATE_TABLE_SQL_TEMPLATE = CREATE_TABLE_SQL_TEMPLATE

    # Row cap spelling: TOP goes after SELECT, LIMIT after ORDER BY.
    LIMIT_STYLE: ClassVar[Literal["LIMIT", "TOP"]] = "LIMIT"

    LIMIT_PARENTHESIZED = False

    # Empty where WITH takes no RECURSIVE marker (SQL Server).
    RECURSIVE_KEYWORD = "RECURSIVE"

    QUOTE_CTE_NAMES = False

    DATATYPE_MAP: ClassVar[dict[DataType, str]] = DATATYPE_MAP

    # the name a `numeric(p,s)` renders with, when not DATATYPE_MAP's NUMERIC
    NUMERIC_TYPE_NAME: ClassVar[str | None] = None

    # datatypes a constant renders inline rather than binding as a parameter
    INLINE_PARAM_DATATYPES: ClassVar[frozenset[DataType]] = INLINE_SAFE_PARAM_DATATYPES

    COMPLEX_DATATYPE_MAP: ClassVar[dict[DataType, Callable[[str], str]]] = (
        COMPLEX_DATATYPE_MAP
    )

    DB_COLUMN_TYPE_MAP: ClassVar[dict[str, DataType]] = DB_COLUMN_TYPE_MAP

    UNNEST_MODE = UnnestMode.CROSS_APPLY

    GROUP_MODE = GroupMode.AUTO

    SUPPORTS_AGGREGATE_GROUPING_MODES = False

    # Per-dialect spelling of set-operation combinators between UnionCTE arms.
    # Keys are SetOperator values; dialects with non-standard spellings (e.g.
    # BigQuery's EXCEPT DISTINCT) override entries.
    SET_OPERATOR_MAP: ClassVar[dict[str, str]] = {
        "UNION ALL": "UNION ALL",
        "EXCEPT": "EXCEPT",
        "INTERSECT": "INTERSECT",
    }

    # Whether HAVING can reference a SELECT-list output alias. True for
    # DuckDB/BigQuery/Snowflake/MySQL; false for standard SQL (Postgres, MSSQL).
    # Gates the aggregate-predicate -> HAVING pushdown and lets that HAVING
    # render by alias instead of re-inlining the aggregate expression.
    SUPPORTS_ALIAS_IN_HAVING = False

    # Whether the dialect supports a QUALIFY clause, used to lower a window
    # function appearing in a `having` condition. False dialects reject instead.
    SUPPORTS_QUALIFY = False

    # Whether ``prepare_sources`` does anything. Off by default so the executor
    # skips walking a query's datasource tree on every execution.
    REQUIRES_SOURCE_PREPARATION = False

    # Whether a table function can take a joined row's column as an argument
    # (``LATERAL``): if not, a source whose inputs a join supplies reads
    # them first and is called once per value (``Executor``).
    LATERAL_TABLE_FUNCTIONS = False

    # Whether this dialect can produce a full-result summary (per-column stats
    # over the query with its output LIMIT removed). Gates whether `run` returns
    # it; dialects that set it True must override ``summarize_result``.
    SUPPORTS_RESULT_SUMMARY = False

    # Whether the dialect has FULL OUTER JOIN. Join resolution renders
    # row-preserving by default, so FULL is the natural form for a partial or
    # UNION-declared key; dialects without it (MySQL, MariaDB) get those joins
    # lowered to a UNION key spine by the optimizer instead.
    SUPPORTS_FULL_JOIN = True

    # Whether the dialect has an array type. Dialects without one raise on array
    # membership rather than emitting SQL that cannot parse.
    SUPPORTS_ARRAYS = True

    # Whether DDL and DML share one transaction the executor can roll back. When
    # True an audited table build is checked inside the write transaction and a
    # failed check rolls the write back. When False (BigQuery, Snowflake, MySQL,
    # ClickHouse, Presto/Trino) the build lands in a staging table, is checked
    # there, and is published by ``render_table_swap``.
    TRANSACTIONAL_DDL = True

    # Names for the derived source that exposes one row per array element. Shared
    # so the predicate wrapping it is identical in every dialect.
    ARRAY_MEMBER_SOURCE_ALIAS = "unnest_members"

    ARRAY_MEMBER_COLUMN = "unnest_member"

    EXPLAIN_KEYWORD = "EXPLAIN"

    NULL_WRAPPER = staticmethod(null_wrapper)

    ALIAS_ORDER_REFERENCING_ALLOWED = True

    # where an ORDER BY naming no placement sorts NULLs, and whether
    # NULLS FIRST/LAST parses
    NULL_SORT: ClassVar[NullSort] = NullSort.LAST

    NULLS_ORDER_SYNTAX: ClassVar[bool] = True

    # Case-insensitive regexes matched against driver error text. Keep them
    # permissive: driver wording shifts between versions, and a missed match
    # turns a recoverable "source is missing" into a hard failure.
    TABLE_NOT_FOUND_PATTERN: str | None = None

    HTTP_NOT_FOUND_PATTERN: str | None = None  # HTTP 404 errors (e.g., GCS)

    COLUMN_NOT_FOUND_PATTERN: str | None = None

    # (lower, like, not) spellings for dialects without native ILIKE
    ILIKE_AS_LOWER_LIKE: tuple[str, str, str] | None = None

    # `like` patterns escape with a backslash (trilogy.core.like_patterns);
    # dialects whose LIKE does so natively and takes no ESCAPE clause opt out.
    LIKE_ESCAPE_CLAUSE = True

    # whether a backslash escapes the next character inside a string literal
    STRING_LITERAL_BACKSLASH_ESCAPES = False

    # pattern characters, beyond `%` and `_`, a dialect's LIKE reads specially
    LIKE_SPECIAL_CHARACTERS = ""

    # A source that exists but cannot be parsed - a truncated or half-uploaded
    # object, the usual shape of a publish that died mid-write. Distinct from
    # not-found: the state probes report it loudly and treat the asset as
    # unbuilt, rather than letting the read error abort the run.
    CORRUPT_SOURCE_PATTERN: str | None = None

    # Types an APPEND may partition on. What can key a partition is a property
    # of the engine, not of the language, so this is checked here rather than at
    # parse time: BigQuery widens it to whatever its DDL can partition on, which
    # is how a DATETIME column stays legal in both places.
    SUPPORTED_PARTITION_KEY_TYPES: ClassVar[set[DataType]] = {
        DataType.DATE,
        DataType.TIMESTAMP,
    }

    def render_string_literal(self, value: str) -> str:
        # Standard SQL: backslash is a plain character; only the quote needs
        # escaping. Escape-character dialects (BigQuery, Snowflake) override.
        return "'" + value.replace("'", "''") + "'"

    def __init_subclass__(cls, **kwargs: Any) -> None:
        super().__init_subclass__(**kwargs)
        cls.FUNCTION_GRAIN_MATCH_MAP = {
            **cls.FUNCTION_MAP,
            **AGGREGATE_GRAIN_MATCH_MAP,
        }

    def __init__(
        self,
        rendering: Rendering | None = None,
        config: "DialectConfig | None" = None,
        staging: "StagingConfig | None" = None,
        instance_id: str | None = None,
    ):
        self.rendering = rendering or CONFIG.rendering
        self.config = config
        self.staging = staging
        self.instance_id = instance_id
        self.used_map: dict[str, set[str]] = defaultdict(set)
        # scoped concept-address -> rendered column ref substitutions, set while
        # rendering membership-subselect expression operands whose columns must
        # resolve against the existence source rather than the host CTE
        self._existence_ref_overrides: dict[str, str] = {}
        # COUNTs a comparison being rendered only tests against zero
        self._zero_tested_counts: frozenset[str] = frozenset()
        # the query being rendered's CTE names, as one alternation: see stable_key
        self._cte_names: re.Pattern[str] | None = None
        self._cte_plans: dict[str, str] = {}
        # a concept's render inside the CTE being rendered: see render_cte
        self._concept_renders: (
            dict[tuple[Any, ...], tuple[BuildConcept, CTE | UnionCTE, str]] | None
        ) = None
        # read resolution for the CTE being rendered: see render_cte
        self._reads: ReadResolver | None = None

    def render_null_flag(self, rendered: str) -> str:
        return f"CASE WHEN {rendered} IS NULL THEN 1 ELSE 0 END"

    def render_non_finite(self, value: float) -> str:
        return f"CAST('{value}' AS {self.DATATYPE_MAP[DataType.FLOAT]})"

    def safe_quote(self, name: str) -> str:
        return safe_quote(name, self.QUOTE_CHARACTER)

    def quote(self, name: str) -> str:
        return f"{self.QUOTE_CHARACTER}{name}{self.QUOTE_CHARACTER}"

    def stable_key(self, rendered: str) -> str:
        """Sort key for rendered SQL: each CTE name read as the plan it names.
        A name is drawn from the session's name map, so it follows what earlier
        statements planned; sorting the text itself would too."""
        if self._cte_names is None:
            return rendered
        return self._cte_names.sub(lambda m: self._cte_plans[m.group(1)], rendered)

    def render_sql_template(self, **kwargs: Any) -> str:
        return SQL_TEMPLATE.render(
            recursive_keyword=self.RECURSIVE_KEYWORD,
            quote_cte_names=self.QUOTE_CTE_NAMES,
            limit_top=self.LIMIT_STYLE == "TOP",
            limit_parens=self.LIMIT_PARENTHESIZED,
            **kwargs,
        )

    def render_settings(self, query: ProcessedQuery) -> str:
        """Engine settings a statement needs for its rows to mean what the
        query says, appended after its final select."""
        return ""
