"""The SQL a dialect writes for a statement: `BaseDialect`.

`BaseDialect` stands on a chain of layers, each owning one stage and calling
only itself and the layers below it: `base_settings` (class attributes,
quoting, templates), `base_catalog` (what it reads from its engine),
`base_expressions`, `base_concepts`, `base_membership`, `base_group_by`,
`base_ctes` and `base_partitions`. A dialect overrides a method wherever in
the chain it lives.
"""

from collections.abc import Sequence
from dataclasses import replace
from typing import Any

from trilogy.constants import CONFIG, DEFAULT_NAMESPACE, logger
from trilogy.core.enums import CreateMode, PersistMode, ShowCategory
from trilogy.core.internal import DEFAULT_CONCEPTS
from trilogy.core.models.author.concept import ConceptRef
from trilogy.core.models.datasource.datasource import Datasource
from trilogy.core.models.environment.environment import Environment
from trilogy.core.models.execute.recursive_cte import RecursiveCTE
from trilogy.core.query_persist import process_persist
from trilogy.core.query_processor import (
    process_call,
    process_chart,
    process_copy,
    process_query,
)
from trilogy.core.statements.author import (
    CallStatement,
    ChartStatement,
    ConceptDeclarationStatement,
    CopyStatement,
    CreateStatement,
    FunctionDeclaration,
    ImportStatement,
    MergeStatementV2,
    MockStatement,
    MultiSelectStatement,
    NaturalSelectStatement,
    PersistStatement,
    PublishStatement,
    RawSQLStatement,
    RowsetDerivationStatement,
    SelectStatement,
    ShowStatement,
    ValidateNaturalStatement,
    ValidateStatement,
)
from trilogy.core.statements.execute import (
    PROCESSED_STATEMENT_TYPES,
    ColumnInfo,
    ProcessedCallStatement,
    ProcessedChartCopyStatement,
    ProcessedChartStatement,
    ProcessedCopyStatement,
    ProcessedCreateStatement,
    ProcessedMockStatement,
    ProcessedNaturalSelectStatement,
    ProcessedPublishStatement,
    ProcessedQuery,
    ProcessedQueryPersist,
    ProcessedRawSQLStatement,
    ProcessedShowStatement,
    ProcessedStaticValueOutput,
    ProcessedValidateNaturalStatement,
    ProcessedValidateStatement,
)
from trilogy.core.table_processor import (
    CreateTableInfo,
    create_statement_to_persists,
    datasource_to_create_table_info,
    process_create_statement,
)
from trilogy.dialect.base_concepts import (
    BASE_INVALID,
    extract_invalid_reference_reasons,
)
from trilogy.dialect.base_partitions import PartitionWriter
from trilogy.dialect.base_settings import LOGGER_PREFIX
from trilogy.hooks.base_hook import BaseHook


def _chart_selects(chart: ChartStatement) -> list[SelectStatement]:
    return [layer.select for layer in chart.layers if layer.select is not None]


def _announce_statement(statement: Any, hooks: list[BaseHook]) -> None:
    """Hand each hook the statement (or the selects in it) before it is
    planned."""
    if isinstance(statement, PersistStatement):
        for hook in hooks:
            hook.process_persist_info(statement)
        return
    selects: list[SelectStatement] = []
    if isinstance(statement, ChartStatement):
        selects = _chart_selects(statement)
    elif isinstance(statement, CopyStatement):
        selects = (
            _chart_selects(statement.select)
            if isinstance(statement.select, ChartStatement)
            else [statement.select]
        )
    elif isinstance(statement, CallStatement) and statement.select is not None:
        selects = [statement.select]
    elif isinstance(statement, SelectStatement):
        selects = [statement]
    elif isinstance(statement, ValidateNaturalStatement):
        selects = [statement.expected]
    for hook in hooks:
        for select in selects:
            hook.process_select_info(select)
        if isinstance(statement, MultiSelectStatement):
            hook.process_multiselect_info(statement)
        elif isinstance(statement, RowsetDerivationStatement):
            hook.process_rowset_info(statement)


def _unplanned_output(statement: Any) -> PROCESSED_STATEMENT_TYPES:
    """A statement compiled as written, with nothing to plan."""
    if isinstance(statement, RawSQLStatement):
        return ProcessedRawSQLStatement(text=statement.text)
    elif isinstance(statement, ValidateStatement):
        return ProcessedValidateStatement(
            scope=statement.scope, targets=statement.targets
        )
    elif isinstance(statement, NaturalSelectStatement):
        return ProcessedNaturalSelectStatement(question=statement.question)
    elif isinstance(statement, MockStatement):
        return ProcessedMockStatement(
            scope=statement.scope,
            targets=statement.targets,
            scale_factor=statement.scale_factor,
        )
    assert isinstance(statement, PublishStatement)
    return ProcessedPublishStatement(
        scope=statement.scope, targets=statement.targets, action=statement.action
    )


def _show_columns(environment: Environment, *names: str) -> list[ConceptRef]:
    return [
        environment.concepts[DEFAULT_CONCEPTS[name].address].reference for name in names
    ]


def _show_values(
    environment: Environment, values: dict[str, str]
) -> ProcessedShowStatement:
    return ProcessedShowStatement(
        output_columns=_show_columns(environment, *values),
        output_values=[
            ProcessedStaticValueOutput(
                values=[
                    {DEFAULT_CONCEPTS[name].address: v for name, v in values.items()}
                ]
            )
        ],
    )


_UNPLANNED_STATEMENTS = (
    RawSQLStatement,
    ValidateStatement,
    NaturalSelectStatement,
    MockStatement,
    PublishStatement,
)


_DECLARATION_STATEMENTS = (
    ConceptDeclarationStatement,
    MergeStatementV2,
    ImportStatement,
    RowsetDerivationStatement,
    Datasource,
    FunctionDeclaration,
)


class BaseDialect(PartitionWriter):

    def create_show_output(
        self,
        environment: Environment,
        content: ShowCategory,
    ):
        if content == ShowCategory.CONCEPTS:
            output_columns = [
                environment.concepts[
                    DEFAULT_CONCEPTS["concept_address"].address
                ].reference,
                environment.concepts[
                    DEFAULT_CONCEPTS["concept_datatype"].address
                ].reference,
                environment.concepts[
                    DEFAULT_CONCEPTS["concept_description"].address
                ].reference,
            ]
            output_values = [
                {
                    DEFAULT_CONCEPTS["concept_address"].address: (
                        concept.name
                        if concept.namespace == DEFAULT_NAMESPACE
                        else concept.address
                    ),
                    DEFAULT_CONCEPTS["concept_datatype"].address: str(concept.datatype),
                    DEFAULT_CONCEPTS[
                        "concept_description"
                    ].address: concept.metadata.description
                    or "",
                }
                for _, concept in environment.concepts.items()
                if not concept.is_internal
            ]
        else:
            raise NotImplementedError(f"Show category {content} not implemented")
        return ProcessedShowStatement(
            output_columns=output_columns,
            output_values=[ProcessedStaticValueOutput(values=output_values)],
        )

    def _process_create(
        self,
        statement: CreateStatement,
        environment: Environment,
        hooks: list[BaseHook] | None = None,
    ) -> list[PROCESSED_STATEMENT_TYPES]:
        """A create is DDL only; `with data` follows the same DDL with the
        target's own query, so the table is left populated rather than empty.
        `create or replace ... with data` is then the same SQL as `overwrite`."""
        if not statement.populate:
            return [process_create_statement(statement, environment)]
        output: list[PROCESSED_STATEMENT_TYPES] = []
        for persist_statement in create_statement_to_persists(statement, environment):
            if hooks:
                for hook in hooks:
                    hook.process_persist_info(persist_statement)
            output.append(process_persist(environment, persist_statement, hooks=hooks))
        return output

    def generate_queries(
        self,
        environment: Environment,
        statements: Sequence[
            SelectStatement
            | MultiSelectStatement
            | PersistStatement
            | ShowStatement
            | ConceptDeclarationStatement
            | RowsetDerivationStatement
            | ImportStatement
            | RawSQLStatement
            | MergeStatementV2
            | CopyStatement
            | CallStatement
            | ValidateStatement
            | ValidateNaturalStatement
            | NaturalSelectStatement
            | CreateStatement
            | PublishStatement
            | MockStatement
            | ChartStatement
        ],
        hooks: list[BaseHook] | None = None,
    ) -> list[PROCESSED_STATEMENT_TYPES]:
        output: list[PROCESSED_STATEMENT_TYPES] = []
        for statement in statements:
            if hooks:
                _announce_statement(statement, hooks)
            output.extend(self._generate_statement(environment, statement, hooks))
        return output

    def _planned_query(
        self,
        environment: Environment,
        statement: SelectStatement | MultiSelectStatement,
        hooks: list[BaseHook] | None,
        rows_only: bool = False,
    ) -> ProcessedQuery:
        return process_query(
            environment,
            statement,
            hooks=hooks,
            having_alias=self.SUPPORTS_ALIAS_IN_HAVING,
            supports_full_join=self.SUPPORTS_FULL_JOIN,
            rows_only=rows_only,
        )

    def generate_query(
        self,
        environment: Environment,
        statement: SelectStatement | MultiSelectStatement,
        hooks: list[BaseHook] | None = None,
        rows_only: bool = False,
    ) -> ProcessedQuery:
        """One select; with `rows_only`, a build's: never the padded row a
        select beside a one-row value shows where it has no rows."""
        if hooks:
            _announce_statement(statement, hooks)
        return self._planned_query(environment, statement, hooks, rows_only)

    def _generate_statement(
        self,
        environment: Environment,
        statement: Any,
        hooks: list[BaseHook] | None,
    ) -> list[PROCESSED_STATEMENT_TYPES]:
        if isinstance(statement, PersistStatement):
            persist = process_persist(environment, statement, hooks=hooks)
            self.validate_partition_keys(persist)
            return [persist]
        elif isinstance(statement, ChartStatement):
            return [process_chart(environment, statement, hooks=hooks)]
        elif isinstance(statement, CopyStatement):
            return [process_copy(environment, statement, hooks=hooks)]
        elif isinstance(statement, CallStatement):
            return [process_call(environment, statement, hooks=hooks)]
        elif isinstance(statement, (SelectStatement, MultiSelectStatement)):
            return [self._planned_query(environment, statement, hooks)]
        elif isinstance(statement, ShowStatement):
            return [self._show_output(environment, statement.content, hooks)]
        elif isinstance(statement, CreateStatement):
            return self._process_create(statement, environment, hooks=hooks)
        elif isinstance(statement, ValidateNaturalStatement):
            # Compiling the expected select here IS the free tier: authored
            # answers that fail to build error out at parse/generate time.
            return [
                ProcessedValidateNaturalStatement(
                    question=statement.query.question,
                    expected=self._planned_query(
                        environment, statement.expected, hooks
                    ),
                    name=statement.name,
                    repetitions=statement.repetitions,
                    target=statement.target,
                    comparison=statement.comparison,
                    tags=statement.tags,
                    timeout=statement.timeout,
                )
            ]
        elif isinstance(statement, _UNPLANNED_STATEMENTS):
            return [_unplanned_output(statement)]
        elif isinstance(statement, _DECLARATION_STATEMENTS):
            return []
        raise NotImplementedError(type(statement))

    def _show_output(
        self,
        environment: Environment,
        content: Any,
        hooks: list[BaseHook] | None,
    ) -> ProcessedShowStatement:
        if isinstance(
            content, (SelectStatement, MultiSelectStatement, PersistStatement)
        ):
            return ProcessedShowStatement(
                output_columns=_show_columns(environment, "query_text"),
                output_values=[
                    self.generate_queries(  # type: ignore
                        environment, [content], hooks=hooks
                    )[-1]
                ],
            )
        elif isinstance(content, ShowCategory):
            return self.create_show_output(environment, content)
        elif isinstance(content, ValidateStatement):
            return ProcessedShowStatement(
                output_columns=_show_columns(
                    environment, "label", "query_text", "expected"
                ),
                output_values=[
                    ProcessedValidateStatement(
                        scope=content.scope, targets=content.targets
                    )
                ],
            )
        elif isinstance(content, ValidateNaturalStatement):
            expected = self._planned_query(environment, content.expected, hooks)
            return _show_values(
                environment,
                {
                    "label": content.name or "",
                    "query_text": content.query.question,
                    "expected": self.compile_statement(expected),
                },
            )
        elif isinstance(content, NaturalSelectStatement):
            return _show_values(environment, {"query_text": content.question})
        raise NotImplementedError(type(content))

    def render_column_type(self, column: ColumnInfo, target: CreateTableInfo) -> str:
        return self.render_expr(column.type)

    def compile_create_table_statements(
        self, target: CreateTableInfo, create_mode: CreateMode
    ) -> list[str]:
        """DDL for one target, split into individually executable statements.
        Dialects without a native CREATE OR REPLACE emit a separate DROP."""
        type_map = {}
        description_map = {}
        for c in target.columns:
            type_map[c.name] = self.render_column_type(c, target)
            description_map[c.name] = (
                self.render_string_literal(c.description) if c.description else ""
            )
        return [
            self.CREATE_TABLE_SQL_TEMPLATE.render(
                create_mode=create_mode.value,
                name=self.safe_quote(target.name),
                columns=target.columns,
                type_map=type_map,
                description_map=description_map,
                partition_clause=self.render_partition_clause(target),
            )
        ]

    def compile_create_table_statement(
        self, target: CreateTableInfo, create_mode: CreateMode
    ) -> str:
        return "\n".join(self.compile_create_table_statements(target, create_mode))

    def compile_statement(
        self,
        query: PROCESSED_STATEMENT_TYPES,
    ) -> str:
        if isinstance(query, ProcessedShowStatement):
            return ";\n".join(
                [
                    f"{self.EXPLAIN_KEYWORD} {self.compile_statement(x)}"
                    for x in query.output_values
                    if isinstance(x, (ProcessedQuery, ProcessedCopyStatement))
                ]
            )
        elif isinstance(query, ProcessedRawSQLStatement):
            return query.text

        elif isinstance(query, ProcessedValidateStatement):
            return "--Trilogy validate statements do not have a generic SQL representation;\nselect 1;"
        elif isinstance(query, ProcessedValidateNaturalStatement):
            return (
                "--Trilogy natural-query validation executes via trilogy "
                "unit/integration --include-type agent;\nselect 1;"
            )
        elif isinstance(query, ProcessedNaturalSelectStatement):
            return (
                "--Trilogy natural selects are answered by an agent at execution "
                "time and have no static SQL representation;\nselect 1;"
            )
        elif isinstance(query, ProcessedMockStatement):
            return "--Trilogy mock statements do not have a generic SQL representation;\nselect 1;"
        elif isinstance(query, ProcessedPublishStatement):
            return "--Trilogy publish statements do not have a generic SQL representation;\nselect 1;"
        elif isinstance(query, ProcessedCreateStatement):

            text = []
            for target in query.targets:
                text.append(
                    self.compile_create_table_statement(target, query.create_mode)
                )
            return "\n".join(text)
        elif isinstance(query, ProcessedChartStatement):
            return ";\n".join(
                self.compile_statement(layer.query)
                for layer in query.layers
                if layer.query is not None
            )
        elif isinstance(query, ProcessedChartCopyStatement):
            return self.compile_statement(query.chart)
        elif isinstance(query, ProcessedCallStatement):
            if query.query is not None:
                return (
                    "--Trilogy call statements run a script at execution time; "
                    f"argument select:\n{self.compile_statement(query.query)}"
                )
            return (
                "--Trilogy call statements do not have a SQL representation;\nselect 1;"
            )

        output = None
        if isinstance(query, ProcessedQueryPersist):
            if query.persist_mode == PersistMode.OVERWRITE:
                output = self._persist_overwrite_prefix(query)
            elif query.persist_mode == PersistMode.APPEND:
                if query.partition_by:
                    return self.generate_partitioned_insert(
                        query,
                        any(isinstance(x, RecursiveCTE) for x in query.ctes),
                        self.generate_ctes(query),
                    )
                else:
                    output = self._persist_insert_prefix(query)
            else:
                raise NotImplementedError(
                    f"Persist mode {query.persist_mode} not implemented"
                )

        return self._render_query(query, output)

    def _persist_overwrite_prefix(self, query: ProcessedQueryPersist) -> str:
        """What precedes the select in the one-string form of an OVERWRITE:
        the target's DDL, then the INSERT the select feeds."""
        info = datasource_to_create_table_info(query.datasource)
        ddl = self.compile_create_table_statement(info, query.create_mode)
        return f"{ddl} {self._persist_insert_prefix(query)}"

    def compile_overwrite_statements(self, query: ProcessedQueryPersist) -> list[str]:
        """An OVERWRITE as separately runnable statements: DDL, then INSERT.

        The executor runs these inside one implicit transaction and rolls it
        back on failure, which is what makes the pair atomic on engines with
        transactional DDL. An engine without one overrides this with a single
        statement instead (see BigQuery)."""
        info = datasource_to_create_table_info(query.datasource)
        return [
            *self.compile_create_table_statements(info, query.create_mode),
            self._render_query(query, self._persist_insert_prefix(query)),
        ]

    def _persist_insert_prefix(
        self, query: ProcessedQueryPersist, location: str | None = None
    ) -> str:
        return (
            "INSERT INTO "
            f"{self.safe_quote(location or query.output_to.address.location)} "
        )

    def render_insert_into(self, query: ProcessedQueryPersist, location: str) -> str:
        """The persist's select, written into ``location`` by positional INSERT.

        For a writer that performs the write through an engine API rather than
        by running SQL (see ``SupportsNativePersist``): it still needs the
        rows landed somewhere it can move them from, and the dialect remains
        the only thing that renders a select.

        It is an INSERT and not a bare select handed to an engine's
        destination-table setting, because a select's output columns are named
        after its *concepts* (``events_created_at_date``) while a datasource
        declares its own (``date``): a destination write would name the staged
        columns after the concepts and no longer match the target at all.

        ``INSERT INTO t <select>`` carries no column list, here or in
        ``_persist_insert_prefix``: the mapping from select to table is
        positional."""
        return self._render_query(query, self._persist_insert_prefix(query, location))

    def compile_statements(self, query: PROCESSED_STATEMENT_TYPES) -> list[str]:
        """The same SQL as ``compile_statement``, split into statements that can
        be run one per driver call. Some drivers (sqlite3) reject a multi-statement
        execute, so writers must issue a persist's DDL and INSERT separately."""
        if isinstance(query, ProcessedCreateStatement):
            return [
                statement
                for target in query.targets
                for statement in self.compile_create_table_statements(
                    target, query.create_mode
                )
            ]
        if isinstance(query, ProcessedQueryPersist):
            if query.persist_mode == PersistMode.OVERWRITE:
                return self.compile_overwrite_statements(query)
            if query.persist_mode == PersistMode.APPEND and query.partition_by:
                return self.generate_partitioned_insert_statements(
                    query,
                    any(isinstance(x, RecursiveCTE) for x in query.ctes),
                    self.generate_ctes(query),
                )
        return [self.compile_statement(query)]

    def _render_query(self, query, output: str | None) -> str:
        recursive = any(isinstance(x, RecursiveCTE) for x in query.ctes)
        compiled_ctes = self.generate_ctes(query)
        final = self.render_sql_template(
            recursive=recursive,
            output=output,
            full_select=compiled_ctes[-1].statement + self.render_settings(query),
            ctes=compiled_ctes[:-1],
        )

        if CONFIG.strict_mode and BASE_INVALID in final:
            # Surface the embedded reason(s) (e.g. "Missing source CTE for x.y")
            # so the failure names the unsourceable reference instead of dumping
            # the whole query with a generic message.
            reasons = extract_invalid_reference_reasons(final)
            detail = "; ".join(reasons) if reasons else "an unresolved reference"
            raise ValueError(
                f"Could not render the query: {detail}. A planned reference has no "
                "backing source CTE -- typically an unsupported cross-rowset or "
                "membership shape the planner could not wire. Review the rowset/join "
                "structure (or file an issue if the query looks valid).\n\n"
                f"Full SQL with sentinel(s):\n{final}"
            )
        logger.info(f"{LOGGER_PREFIX} Compiled query: {final}")
        return final

    def compile_without_limit(self, query: ProcessedQuery) -> str:
        """Re-render the query SQL with its output LIMIT removed, structurally
        (clear the output CTE's limit and recompile), never by editing the SQL
        text. The output LIMIT lives on the final CTE (``query.ctes[-1]``, also
        ``query.base``); inner-CTE limits (e.g. a rowset's own limit) are
        deliberately preserved."""
        if not query.ctes or query.ctes[-1].limit is None:
            return self.compile_statement(replace(query, limit=None))
        new_last = replace(query.ctes[-1], limit=None)
        unlimited = replace(
            query,
            ctes=[*query.ctes[:-1], new_last],
            limit=None,
            base=new_last if query.base is query.ctes[-1] else query.base,
        )
        return self.compile_statement(unlimited)

    def compile_statement_with_params(
        self,
        query: PROCESSED_STATEMENT_TYPES,
    ) -> tuple[str, dict[str, Any]]:
        """Return (sql, parameters) where sql contains :name placeholders and
        parameters maps name -> value (keys without the leading colon).

        Returns ({}, ) as the second element when rendering.parameters is False
        or the statement type carries no parameters.
        """
        import re

        sql = self.compile_statement(query)
        if not self.rendering.parameters or not isinstance(query, ProcessedQuery):
            return sql, {}
        param_keys = re.findall(r"(?<!:):([a-zA-Z_][a-zA-Z0-9_]*)", sql)
        return sql, {
            k: query.parameters[k] for k in param_keys if k in query.parameters
        }
