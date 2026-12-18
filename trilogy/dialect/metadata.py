from trilogy.core.enums import DatasourceState, PublishAction
from trilogy.core.models.datasource.datasource import Datasource
from trilogy.core.models.environment.environment import Environment
from trilogy.core.statements.author import (
    ConceptDeclarationStatement,
    ImportStatement,
    MergeStatementV2,
)
from trilogy.core.statements.execute import (
    ProcessedPublishStatement,
    ProcessedShowStatement,
    ProcessedStaticValueOutput,
    ProcessedValidateStatement,
)
from trilogy.dialect.base import BaseDialect
from trilogy.dialect.results import MockResult, generate_result_set
from trilogy.execution.validation.common import ValidationTest


def handle_concept_declaration(query: ConceptDeclarationStatement) -> MockResult:
    """Handle concept declaration statements without execution."""
    concept = query.concept
    return MockResult(
        [
            {
                "address": concept.address,
                "type": concept.datatype.value,
                "purpose": concept.purpose.value,
                "derivation": concept.derivation.value,
            }
        ],
        ["address", "type", "purpose", "derivation"],
    )


def handle_datasource(query: Datasource) -> MockResult:
    """Handle datasource queries without execution."""
    return MockResult(
        [
            {
                "name": query.name,
            }
        ],
        ["name"],
    )


def handle_import_statement(query: ImportStatement) -> MockResult:
    """Handle import statements without execution."""
    return MockResult(
        [
            {
                "path": query.path,
                "alias": query.alias,
            }
        ],
        ["path", "alias"],
    )


def handle_publish_statement(
    query: ProcessedPublishStatement, environment: Environment
) -> MockResult:
    """Handle publish statements by updating environment and returning result."""
    for x in query.targets:
        datasource = environment.datasources.get(x)
        if not datasource:
            raise ValueError(f"Datasource {x} not found in environment")
        if query.action == PublishAction.UNPUBLISH:
            datasource.status = DatasourceState.UNPUBLISHED
        else:
            datasource.status = DatasourceState.PUBLISHED

    return MockResult(
        [{"published": target} for target in query.targets],
        [
            "published",
        ],
    )


def handle_merge_statement(
    query: MergeStatementV2, environment: Environment
) -> MockResult:
    """Handle merge statements by updating environment and returning result."""
    for concept in query.sources:
        environment.add_merge_join(
            concept,
            query.targets[concept.address],
            modifiers=[],
            relation=query.join_relation,
        )

    return MockResult(
        [
            {
                "sources": ",".join([x.address for x in query.sources]),
                "targets": ",".join([x.address for _, x in query.targets.items()]),
            }
        ],
        ["source", "target"],
    )


def handle_processed_show_statement(
    query: ProcessedShowStatement, compiled_statements: list[str]
) -> MockResult:
    """Handle processed show statements without execution."""

    return generate_result_set(query.output_columns, compiled_statements)


def raw_validation_to_result(
    raw: list[ValidationTest], generator: BaseDialect | None = None
) -> MockResult | None:
    """Convert raw validation tests to mock result."""
    if not raw:
        return MockResult([], ["check_type", "expected", "result", "ran", "query"])
    output = []
    for row in raw:
        if row.raw_query and generator and not row.generated_query:
            try:
                row.generated_query = generator.compile_statement(row.raw_query)
            except Exception as e:
                row.generated_query = f"Error generating query: {e}"
        output.append(
            {
                "check_type": row.check_type.value,
                "expected": row.expected,
                "result": str(row.result) if row.result else None,
                "ran": row.ran,
                "query": row.generated_query if row.generated_query else "",
            }
        )
    return MockResult(output, ["check_type", "expected", "result", "ran", "query"])


def handle_processed_validate_statement(
    query: ProcessedValidateStatement, dialect: BaseDialect, validate_environment_func
) -> MockResult | None:
    """Handle processed validate statements."""
    results = validate_environment_func(query.scope, query.targets)
    return raw_validation_to_result(results, dialect)


def handle_show_statement_outputs(
    statement: ProcessedShowStatement,
    compiled_statements: list[str],
    environment: Environment,
    dialect: BaseDialect,
) -> list[MockResult]:
    """Handle show statement outputs without execution."""
    output = []
    for x in statement.output_values:
        if isinstance(x, ProcessedStaticValueOutput):
            output.append(generate_result_set(statement.output_columns, x.values))
        elif compiled_statements:

            output.append(
                generate_result_set(
                    statement.output_columns,
                    compiled_statements,
                )
            )
        elif isinstance(x, ProcessedValidateStatement):
            from trilogy.execution.validation.environment import validate_environment

            raw = validate_environment(environment, x.scope, x.targets)
            results = raw_validation_to_result(raw, dialect)
            if results:
                output.append(results)
        else:
            raise NotImplementedError(f"Cannot show type {type(x)} in show statement")
    return output
