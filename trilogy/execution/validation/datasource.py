from collections.abc import Iterator, Sequence
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
from typing import Any
from uuid import UUID

from trilogy import Environment, Executor
from trilogy.authoring import (
    ArrayType,
    DataType,
    MapType,
    NumericType,
    StructType,
    TraitDataType,
    arg_to_datatype,
)
from trilogy.constants import MagicConstants
from trilogy.core.enums import (
    BooleanOperator,
    ComparisonOperator,
    FunctionType,
    Modifier,
    Purpose,
)
from trilogy.core.exceptions import (
    DatasourceColumnBindingData,
    DatasourceColumnBindingError,
    DatasourceGrainValidationError,
    DatasourceModelValidationError,
    render_datatype,
)
from trilogy.core.models.build.concept import BuildConcept, BuildConceptArgs, BuildGrain
from trilogy.core.models.build.conditions import (
    BuildBetween,
    BuildComparison,
    BuildConditional,
    BuildParenthetical,
)
from trilogy.core.models.build.datasource import BuildColumnAssignment, BuildDatasource
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.build.functions import BuildFunction
from trilogy.core.models.core import (
    CONCRETE_TYPES,
    EnumType,
    TupleWrapper,
    ValidatedType,
    holds_unique_elements,
)
from trilogy.core.models.datasource.address import Address
from trilogy.core.models.execute.cte import CompiledCTE
from trilogy.core.statements.execute import ProcessedQuery
from trilogy.execution.validation.common import (
    SAMPLE_LIMIT,
    ExpectationType,
    ValidationTest,
    easy_query,
    grain_check_address,
    non_null_count_address,
    readable,
)
from trilogy.utility import unique

# distinct values of each column the type check reads
TYPE_SAMPLE_BUCKETS = 100
# columns sampled per scan: fewer scans a table against more engine state a scan
TYPE_SAMPLE_COLUMNS = 16
# repeated hashes read back by key before grouping every key
SUSPECT_LIMIT = 10_000
# types a hash is no narrower than
FIXED_WIDTH = {
    DataType.BOOL,
    DataType.INTEGER,
    DataType.BIGINT,
    DataType.FLOAT,
    DataType.DOUBLE,
    DataType.NUMBER,
    DataType.NUMERIC,
    DataType.DATE,
    DataType.DATETIME,
    DataType.TIMESTAMP,
    DataType.UNIX_SECONDS,
}
SOURCE_ROWS = "source_rows"
GRAIN_COUNT = "grain_check"


def row_to_dict(row: Any, columns: Sequence[str]) -> dict[str, Any]:
    """Pair a result row with the column names its own result reported.

    Position is the only accessor every engine shares. `_mapping` is
    SQLAlchemy-only, and the namedtuple rows built by `trilogy.dialect.results`
    renumber any field name that is not a valid identifier — so neither the
    mapping nor the field names can be read off the row itself.
    """
    return dict(zip(columns, row))


def describe_violation_row(
    row: Any,
    columns: Sequence[str],
    concept: BuildConcept,
    keys: list[BuildConcept],
) -> str:
    """``genus.name='genus' -> genus.image='image_url'`` — lead with the grain
    keys so the offending row can actually be located in the source table."""
    values = row_to_dict(row, columns)
    offending = f"{concept.address}={values.get(concept.safe_address)!r}"
    rendered_keys = ", ".join(
        f"{key.address}={values[key.safe_address]!r}"
        for key in keys
        if key.safe_address in values
    )
    return f"{rendered_keys} -> {offending}" if rendered_keys else offending


def multiple_keys_condition(
    distinct_keys: BuildConcept, non_null_keys: BuildConcept, rows: BuildConcept
) -> BuildConditional:
    """A group holding two key values, NULL counting as one: the planner groups
    by the property, so a NULL key and a `1` key are two keys there.
    `count(distinct k)` skips the NULL; `count(*) > count(k)` restores it."""
    return BuildConditional(
        left=BuildComparison(
            left=distinct_keys, right=1, operator=ComparisonOperator.GT
        ),
        right=BuildParenthetical(
            content=BuildConditional(
                left=BuildComparison(
                    left=non_null_keys, right=0, operator=ComparisonOperator.GT
                ),
                right=BuildComparison(
                    left=rows, right=non_null_keys, operator=ComparisonOperator.GT
                ),
                operator=BooleanOperator.AND,
            )
        ),
        operator=BooleanOperator.OR,
    )


def null_violation_condition(
    concepts: list[BuildConcept],
) -> BuildComparison | BuildConditional:
    checks = [
        BuildComparison(
            left=concept, operator=ComparisonOperator.IS, right=MagicConstants.NULL
        )
        for concept in concepts
    ]
    condition: BuildComparison | BuildConditional = checks[0]
    for check in checks[1:]:
        condition = BuildConditional(
            left=condition, right=check, operator=BooleanOperator.OR
        )
    return condition


def null_columns(
    datasource: BuildDatasource,
    env: Environment,
    build_env: BuildEnvironment,
    exec: Executor,
) -> set[str]:
    """Non-nullable columns that hold a NULL anywhere in the table.

    The planner trusts a non-nullable binding (an outer join turns inner, a
    partial source answers alone), so a sample cannot judge it. One scan finds
    whether any column breaks it; the columns named are those NULL on the
    returned rows, at least one of them."""
    concepts = unique(
        [
            build_env.concepts[col.concept.address]
            for col in datasource.columns
            if not col.is_nullable
        ],
        "address",
    )
    if not concepts:
        return set()
    query = easy_query(
        concepts=concepts,
        datasource=datasource,
        env=env,
        condition=null_violation_condition(concepts),
        limit=SAMPLE_LIMIT,
    )
    result = exec.execute_raw_sql(exec.generate_sql(query)[-1])
    columns = list(result.keys())
    return {
        column
        for row in result.fetchmany(SAMPLE_LIMIT)
        for column, value in row_to_dict(row, columns).items()
        if value is None
    }


def validate_unique_properties(
    datasource: BuildDatasource,
    env: Environment,
    build_env: BuildEnvironment,
    exec: Executor | None,
) -> list[ValidationTest]:
    results: list[ValidationTest] = []
    output_addresses = {concept.address for concept in datasource.concepts}
    unique_properties = [
        concept
        for concept in datasource.concepts
        if concept.purpose is Purpose.UNIQUE_PROPERTY and concept.keys
    ]
    for concept in unique_properties:
        for key_address in sorted(concept.keys or ()):
            if key_address not in output_addresses:
                continue
            key = build_env.concepts[key_address]
            key_count = build_env.concepts.get(grain_check_address(key))
            non_null_keys = build_env.concepts.get(non_null_count_address(key))
            if key_count is None or non_null_keys is None:
                continue
            query = easy_query(
                concepts=[
                    concept,
                    key_count,
                    non_null_keys,
                    build_env.concepts["grain_check"],
                ],
                datasource=datasource,
                env=env,
                condition=multiple_keys_condition(
                    key_count, non_null_keys, build_env.concepts["grain_check"]
                ),
                grain=BuildGrain(components={concept.address}),
                limit=10,
            )
            if exec is None:
                results.append(
                    ValidationTest(
                        raw_query=query,
                        check_type=ExpectationType.ROWCOUNT,
                        expected="0",
                        result=None,
                        ran=False,
                    )
                )
                continue
            sql = exec.generate_sql(query)[-1]
            result = exec.execute_raw_sql(sql)
            columns = list(result.keys())
            rows = result.fetchmany(10)
            error = None
            if rows:
                error = DatasourceModelValidationError(
                    f"Datasource {datasource.name} failed validation. Unique "
                    f"property {concept.address} maps to multiple "
                    f"{key.address} values: "
                    f"{[row_to_dict(row, columns) for row in rows]}"
                )
            results.append(
                ValidationTest(
                    raw_query=query,
                    generated_query=sql,
                    check_type=ExpectationType.ROWCOUNT,
                    expected="0",
                    result=error,
                    ran=True,
                )
            )
    return results


def _length(arg: BuildConcept | BuildFunction) -> BuildFunction:
    return BuildFunction(
        operator=FunctionType.LENGTH,
        arguments=[arg],
        output_data_type=DataType.INTEGER,
        output_purpose=Purpose.PROPERTY,
        arg_count=1,
    )


def _repeated_element_violation(concept: BuildConcept) -> BuildComparison:
    """A `::unique` list repeating an element: fewer distinct elements than
    elements."""
    distinct = BuildFunction(
        operator=FunctionType.ARRAY_DISTINCT,
        arguments=[concept],
        output_data_type=concept.datatype,
        output_purpose=Purpose.PROPERTY,
        arg_count=1,
    )
    return BuildComparison(
        left=_length(concept), operator=ComparisonOperator.NE, right=_length(distinct)
    )


def domain_violation_condition(
    concept: BuildConcept,
) -> BuildConditional | None:
    """A SQL-side predicate matching non-null rows whose value violates the
    concept's declared domain (ValidatedType ranges/regex or EnumType
    membership); None when the concept declares no checkable domain."""
    dt = concept.datatype
    while isinstance(dt, TraitDataType):
        dt = dt.type
    violation: BuildComparison | BuildConditional | BuildParenthetical | None = None
    if holds_unique_elements(concept.datatype):
        violation = _repeated_element_violation(concept)
    elif isinstance(dt, EnumType):
        if not dt.values:
            return None
        violation = BuildComparison(
            left=concept,
            operator=ComparisonOperator.NOT_IN,
            right=TupleWrapper(list(dt.values), type=dt.type),
        )
    elif isinstance(dt, ValidatedType):
        if dt.pattern is not None:
            # anchored to mirror the Python-side re.fullmatch semantics
            regex = BuildFunction(
                operator=FunctionType.REGEXP_CONTAINS,
                arguments=[concept, f"^(?:{dt.pattern})$"],
                output_data_type=DataType.BOOL,
                output_purpose=Purpose.PROPERTY,
                arg_count=2,
            )
            violation = BuildComparison(
                left=regex, operator=ComparisonOperator.EQ, right=False
            )
        elif dt.ranges:
            per_range: list[BuildComparison | BuildParenthetical] = []
            for r in dt.ranges:
                parts = []
                if r.min is not None:
                    parts.append(
                        BuildComparison(
                            left=concept, operator=ComparisonOperator.LT, right=r.min
                        )
                    )
                if r.max is not None:
                    parts.append(
                        BuildComparison(
                            left=concept, operator=ComparisonOperator.GT, right=r.max
                        )
                    )
                if len(parts) == 2:
                    per_range.append(
                        BuildParenthetical(
                            content=BuildConditional(
                                left=parts[0],
                                right=parts[1],
                                operator=BooleanOperator.OR,
                            )
                        )
                    )
                elif parts:
                    per_range.append(parts[0])
            if not per_range:
                return None
            violation = per_range[0]
            for nxt in per_range[1:]:
                violation = BuildConditional(
                    left=violation, right=nxt, operator=BooleanOperator.AND
                )
    if violation is None:
        return None
    return BuildConditional(
        left=BuildComparison(
            left=concept, operator=ComparisonOperator.IS_NOT, right=MagicConstants.NULL
        ),
        right=(
            violation
            if isinstance(violation, (BuildComparison, BuildParenthetical))
            else BuildParenthetical(content=violation)
        ),
        operator=BooleanOperator.AND,
    )


def validate_declared_domains(
    datasource: BuildDatasource,
    env: Environment,
    build_env: BuildEnvironment,
    exec: Executor | None,
) -> list[ValidationTest]:
    """Full-table SQL-side domain checks: unlike the sampled type checks, these
    scan every row of the datasource for values outside a declared
    ValidatedType range/regex or EnumType membership."""
    results: list[ValidationTest] = []
    seen: set[str] = set()
    for col in datasource.columns:
        concept = build_env.concepts[col.concept.address]
        if concept.address in seen:
            continue
        seen.add(concept.address)
        condition = domain_violation_condition(concept)
        if condition is None:
            continue
        # select the datasource grain alongside the offending value so the error
        # can point at a locatable row rather than a bare orphan value
        keys = [
            build_env.concepts[address]
            for address in sorted(datasource.grain.components)
            if address != concept.address and address in build_env.concepts
        ]
        selected = [concept, *keys]
        query = easy_query(
            concepts=selected,
            datasource=datasource,
            env=env,
            condition=condition,
            grain=BuildGrain(components={c.address for c in selected}),
            limit=SAMPLE_LIMIT,
        )
        if exec is None:
            results.append(
                ValidationTest(
                    raw_query=query,
                    check_type=ExpectationType.ROWCOUNT,
                    expected="0",
                    result=None,
                    ran=False,
                )
            )
            continue
        sql = exec.generate_sql(query)[-1]
        result = exec.execute_raw_sql(sql)
        columns = list(result.keys())
        rows = result.fetchmany(SAMPLE_LIMIT)
        error = None
        if rows:
            counted = (
                f"{len(rows)} row(s)"
                if len(rows) < SAMPLE_LIMIT
                else f"at least {SAMPLE_LIMIT} rows"
            )
            samples = "\n".join(
                f"  {describe_violation_row(r, columns, concept, keys)}" for r in rows
            )
            error = DatasourceModelValidationError(
                f"Datasource {datasource.name} ({datasource.safe_location}) failed "
                f"validation. {counted} violate declared domain "
                f"{render_datatype(concept.datatype)} for {concept.address}. "
                f"Either fix the source data or widen the declared type.\n{samples}"
            )
        results.append(
            ValidationTest(
                raw_query=query,
                generated_query=sql,
                check_type=ExpectationType.ROWCOUNT,
                expected="0",
                result=error,
                ran=True,
            )
        )
    return results


def containment_violation_condition(
    conditional: BuildComparison | BuildConditional | BuildParenthetical | BuildBetween,
) -> BuildComparison:
    """Rows that do not provably satisfy ``conditional``.

    ``(cond is not distinct from True) = False`` rather than a negation: there
    is no generic NOT, and a plain ``cond = False`` would evaluate to NULL for
    a NULL-keyed row and let it escape. A row whose key is NULL is outside the
    claimed slice just as much as one keyed to another partition.
    """
    return BuildComparison(
        left=BuildFunction(
            operator=FunctionType.IS_NOT_DISTINCT,
            # the claim is one operand: `is not distinct from` binds tighter
            # than the `and` joining its atoms.
            arguments=[BuildParenthetical(content=conditional), True],
            output_data_type=DataType.BOOL,
            output_purpose=Purpose.PROPERTY,
            arg_count=2,
        ),
        operator=ComparisonOperator.EQ,
        right=False,
    )


def validate_complete_where_containment(
    datasource: BuildDatasource,
    env: Environment,
    build_env: BuildEnvironment,
    exec: Executor | None,
) -> list[ValidationTest]:
    """A `complete where` is a containment claim the planner trusts and cannot
    enforce — it may name a column the source has no way to filter on, so query
    generation can only take it at its word and elide predicates it implies.
    Nothing else ever checks it, so a source that returns rows outside its own
    claim leaks them into every consumer with no error. This is the check that
    establishes the claim is true.

    Skipped, not failed, when the claim isn't evaluable against the datasource
    alone (a column it doesn't expose, or an existence subselect) — that is
    precisely the case generation can't inject either.
    """
    non_partial_for = datasource.non_partial_for
    if non_partial_for is None:
        return []
    conditional = non_partial_for.conditional
    if not isinstance(conditional, BuildConceptArgs):
        return []
    if any(arg for group in conditional.existence_arguments for arg in group):
        return []
    output_addresses = {concept.address for concept in datasource.concepts}
    claim_concepts = unique(list(conditional.row_arguments), "address")
    if not claim_concepts:
        return []
    if not all(c.address in output_addresses for c in claim_concepts):
        return []

    keys = [
        build_env.concepts[address]
        for address in sorted(datasource.grain.components)
        if address in build_env.concepts
    ]
    selected = unique(claim_concepts + keys, "address")
    query = easy_query(
        concepts=selected,
        datasource=datasource,
        env=env,
        condition=containment_violation_condition(conditional),
        grain=BuildGrain(components={c.address for c in selected}),
        limit=SAMPLE_LIMIT,
    )
    if exec is None:
        return [
            ValidationTest(
                raw_query=query,
                check_type=ExpectationType.ROWCOUNT,
                expected="0",
                result=None,
                ran=False,
            )
        ]
    sql = exec.generate_sql(query)[-1]
    result = exec.execute_raw_sql(sql)
    columns = list(result.keys())
    rows = result.fetchmany(SAMPLE_LIMIT)
    error = None
    if rows:
        counted = (
            f"{len(rows)} row(s)"
            if len(rows) < SAMPLE_LIMIT
            else f"at least {SAMPLE_LIMIT} rows"
        )
        samples = "\n".join(f"  {row_to_dict(r, columns)}" for r in rows)
        error = DatasourceModelValidationError(
            f"Datasource {datasource.name} ({datasource.safe_location}) failed "
            f"validation. {counted} fall outside its `complete where "
            f"{conditional}` claim. The planner trusts that claim and drops "
            "predicates it implies, so these rows leak into consumers "
            "unfiltered. Either filter the source (a `where` clause on the "
            "datasource, or the query/script behind it) or narrow the "
            f"claim.\n{samples}"
        )
    return [
        ValidationTest(
            raw_query=query,
            generated_query=sql,
            check_type=ExpectationType.ROWCOUNT,
            expected="0",
            result=error,
            ran=True,
        )
    ]


def validate_null_member_held(
    datasource: BuildDatasource,
    env: Environment,
    build_env: BuildEnvironment,
    exec: Executor,
) -> list[ValidationTest]:
    """A key that declares `?` has NULL in its domain, and a complete binding
    claims the whole domain: the planner joins two such bindings INNER on that
    word. A table that binds the key completely and holds no NULL row
    describes another world than its model; it holds a subset, which is `~`."""
    results: list[ValidationTest] = []
    for column in datasource.columns:
        concept = build_env.concepts.get(column.concept.address)
        if (
            concept is None
            or concept.purpose != Purpose.KEY
            or not concept.is_nullable
            or Modifier.PARTIAL in column.modifiers
        ):
            continue
        query = easy_query(
            concepts=[concept],
            datasource=datasource,
            env=env,
            condition=null_violation_condition([concept]),
            limit=1,
        )
        sql = exec.generate_sql(query)[-1]
        error = None
        if not exec.execute_raw_sql(sql).fetchmany(1):
            error = DatasourceModelValidationError(
                f"Datasource {datasource.name} ({datasource.safe_location}) failed"
                f" validation. It binds {concept.address} completely, and"
                f" {concept.address} declares NULL a member (`?`), but no row"
                " holds a NULL. The planner trusts a complete binding to hold"
                " every member, so rows naming the NULL member elsewhere would"
                f" find no partner here. Bind it as a subset (`~{concept.name}`),"
                " add the NULL member's row, or drop the `?` from the concept."
            )
        results.append(
            ValidationTest(
                raw_query=query,
                generated_query=sql,
                check_type=ExpectationType.ROWCOUNT,
                expected="1",
                result=error,
                ran=True,
            )
        )
    return results


def type_check(
    input: Any,
    expected_type: CONCRETE_TYPES,
    nullable: bool = True,
) -> bool:
    if input is None and nullable:
        return True

    target_type = expected_type
    while isinstance(target_type, TraitDataType):
        return type_check(input, target_type.data_type, nullable)

    if isinstance(target_type, EnumType):
        return (
            type_check(input, target_type.type, nullable)
            and input in target_type.values
        )

    if isinstance(target_type, ValidatedType):
        return type_check(
            input, target_type.type, nullable
        ) and target_type.check_value(input)

    if target_type == DataType.STRING:
        # drivers hand back a UUID column as uuid.UUID; ingest maps it to string
        return isinstance(input, (str, UUID))
    if target_type == DataType.BYTES:
        return isinstance(input, (bytes, bytearray, memoryview))
    if isinstance(input, bool) and target_type != DataType.BOOL:
        # python's bool is an int, so a BOOLEAN column would pass every numeric check
        return target_type == DataType.UNKNOWN
    if target_type in (DataType.INTEGER, DataType.BIGINT):
        return isinstance(input, int)
    if target_type in (
        DataType.FLOAT,
        DataType.DOUBLE,
        DataType.NUMBER,
        DataType.NUMERIC,
    ) or isinstance(target_type, NumericType):
        return isinstance(input, (float, int, Decimal))
    if target_type == DataType.BOOL:
        return isinstance(input, bool)
    if target_type == DataType.DATE:
        return isinstance(input, date) and not isinstance(input, datetime)
    if target_type == DataType.DATETIME:
        return isinstance(input, datetime) and input.tzinfo is None
    if target_type == DataType.TIMESTAMP:
        return isinstance(input, datetime) and input.tzinfo is not None
    if target_type == DataType.GEOGRAPHY:
        # Unsafe compatibility shim: some DuckDB geography values currently surface
        # as raw bytes, but not all bytes payloads are valid geometries.
        return isinstance(input, (bytes, bytearray, memoryview))
    if target_type == DataType.UNIX_SECONDS:
        return isinstance(input, (int, float))  # Unix timestamps are numeric
    if target_type == DataType.DATE_PART:
        return isinstance(
            input, str
        )  # assuming date parts are strings like "year", "month"
    if target_type == DataType.ARRAY or isinstance(target_type, ArrayType):
        return isinstance(input, list)
    if target_type == DataType.MAP or isinstance(target_type, MapType):
        return isinstance(input, dict)
    if target_type == DataType.STRUCT or isinstance(target_type, StructType):
        return isinstance(input, dict)
    if target_type == DataType.NULL:
        return input is None
    return target_type == DataType.UNKNOWN


def inferred_type_check(
    inferred_type: CONCRETE_TYPES,
    expected_type: CONCRETE_TYPES,
) -> bool:
    while isinstance(inferred_type, TraitDataType):
        inferred_type = inferred_type.data_type

    target_type = expected_type
    while isinstance(target_type, TraitDataType):
        target_type = target_type.data_type

    if isinstance(inferred_type, EnumType) or isinstance(target_type, EnumType):
        return (
            isinstance(inferred_type, EnumType)
            and isinstance(target_type, EnumType)
            and inferred_type == target_type
        )

    if isinstance(inferred_type, ValidatedType) or isinstance(
        target_type, ValidatedType
    ):
        return (
            isinstance(inferred_type, ValidatedType)
            and isinstance(target_type, ValidatedType)
            and inferred_type == target_type
        )

    return inferred_type == target_type


def validate_assertions(
    datasource: BuildDatasource,
    env: Environment,
    exec: Executor | None,
) -> list[ValidationTest]:
    """The datasource's ``assert`` clauses against the asset as published.

    A refresh checks them against a staged build; here there is one asset and
    no previous one, so an assertion that reads ``prior(...)`` is reported but
    not run. Every assertion is still planned against the asset, so one its
    columns cannot answer fails here rather than at the next build.
    """
    from trilogy.core.assertions import plan_assertion
    from trilogy.execution.assertions import (
        UnanswerableAssertionError,
        check_answerable,
        evaluate_assertion,
        render_assertion,
    )

    declared = env.datasources.get(datasource.identifier)
    if declared is None or not declared.assertions:
        return []
    results: list[ValidationTest] = []
    for assertion in declared.assertions:
        spelled = render_assertion(assertion)
        if exec is not None:
            try:
                check_answerable(exec, declared, assertion)
            except UnanswerableAssertionError as exc:
                results.append(
                    ValidationTest(
                        check_type=ExpectationType.ASSERTION,
                        expected=spelled,
                        ran=True,
                        result=DatasourceModelValidationError(str(exc)),
                    )
                )
                continue
        if exec is None or plan_assertion(assertion.condition).uses_prior:
            results.append(
                ValidationTest(
                    check_type=ExpectationType.ASSERTION, expected=spelled, ran=False
                )
            )
            continue
        address = (
            datasource.address
            if isinstance(datasource.address, Address)
            else Address(location=datasource.address)
        )
        failures = evaluate_assertion(exec, declared, assertion, address, None)
        results.append(
            ValidationTest(
                check_type=ExpectationType.ASSERTION,
                expected=spelled,
                ran=True,
                result=(
                    DatasourceModelValidationError(
                        f"Datasource {datasource.name} failed assertion: "
                        + "; ".join(failures)
                    )
                    if failures
                    else None
                ),
            )
        )
    return results


@dataclass(frozen=True)
class _TypeSample:
    """The sampled rows of a datasource's type query, with the engine's column types."""

    rows: Sequence[Any]
    columns: list[str]
    result_types: dict[str, CONCRETE_TYPES]


def _missing_grain_test(datasource: BuildDatasource) -> ValidationTest | None:
    datasource_output_addresses = {concept.address for concept in datasource.concepts}
    missing_grain_components = sorted(
        component
        for component in datasource.grain.components
        if component not in datasource_output_addresses
    )
    if not missing_grain_components:
        return None
    return ValidationTest(
        check_type=ExpectationType.LOGICAL,
        expected="grain_columns_present",
        ran=True,
        result=DatasourceGrainValidationError(
            "Datasource"
            f" {datasource.name} failed validation. Grain references"
            " concepts not present in datasource output:"
            f" {', '.join(missing_grain_components)}"
        ),
    )


def _type_query(
    validation_datasource: BuildDatasource,
    env: Environment,
    build_env: BuildEnvironment,
) -> ProcessedQuery:
    # we might have merged concepts, where both will map out to the same
    unique_outputs = unique(
        [
            build_env.concepts[col.concept.address]
            for col in validation_datasource.columns
        ],
        "address",
    )
    return easy_query(
        concepts=unique_outputs,
        datasource=validation_datasource,
        env=env,
        limit=100,
    )


@dataclass(frozen=True)
class _SourceRows:
    """A datasource's rows, undeduplicated, as a relation raw SQL can aggregate."""

    exec: Executor
    ctes: list[CompiledCTE]
    name: str
    columns: list[str]

    @property
    def qualified(self) -> list[str]:
        return [f"{self.name}.{column}" for column in self.columns]

    @property
    def row_hash(self) -> str | None:
        return self.exec.generator.row_hash(self.qualified)

    def render(self, select: str) -> str:
        return self.exec.generator.render_sql_template(
            recursive=False, output=None, full_select=select, ctes=self.ctes
        )


def _source_rows(
    datasource: BuildDatasource, concepts: list[BuildConcept], exec: Executor
) -> _SourceRows:
    generator = exec.generator
    compiled = generator.generate_ctes(
        easy_query(
            concepts=concepts,
            datasource=datasource,
            env=exec.environment,
            limit=None,
            group=False,
        )
    )
    return _SourceRows(
        exec=exec,
        ctes=[
            *compiled[:-1],
            CompiledCTE(name=SOURCE_ROWS, statement=compiled[-1].statement),
        ],
        name=(
            generator.quote(SOURCE_ROWS) if generator.QUOTE_CTE_NAMES else SOURCE_ROWS
        ),
        columns=[generator.quote(c.safe_address) for c in concepts],
    )


def _bucketed_type_sql(
    datasource: BuildDatasource, concepts: list[BuildConcept], exec: Executor
) -> str | None:
    """Up to TYPE_SAMPLE_BUCKETS distinct values of each concept, from every row.

    Values in different hash buckets differ, and ANY_VALUE skips NULLs, so a
    sparse or clustered column is sampled like any other, and the engine holds
    a fixed number of groups however many rows it reads."""
    rows = _source_rows(datasource, concepts, exec)
    if rows.row_hash is None:
        return None
    values = ", ".join(
        f"ANY_VALUE({qualified}) AS {column}"
        for qualified, column in zip(rows.qualified, rows.columns)
    )
    buckets = ", ".join(
        f"({exec.generator.row_hash([qualified])} % {TYPE_SAMPLE_BUCKETS})"
        for qualified in rows.qualified
    )
    return rows.render(
        f"SELECT {values} FROM {rows.name} GROUP BY GROUPING SETS ({buckets})"
    )


def _type_sample_sql(
    datasource: BuildDatasource,
    type_query: ProcessedQuery,
    build_env: BuildEnvironment,
    exec: Executor,
) -> list[str]:
    concepts = unique(
        [build_env.concepts[col.concept.address] for col in datasource.columns],
        "address",
    )
    bucketed = [
        _bucketed_type_sql(
            datasource, concepts[start : start + TYPE_SAMPLE_COLUMNS], exec
        )
        for start in range(0, len(concepts), TYPE_SAMPLE_COLUMNS)
    ]
    supported = [sql for sql in bucketed if sql is not None]
    return supported or [exec.generate_sql(type_query)[-1]]


def _sample_types(
    datasource: BuildDatasource,
    validation_datasource: BuildDatasource,
    type_query: ProcessedQuery,
    build_env: BuildEnvironment,
    exec: Executor,
) -> list[_TypeSample] | ValidationTest:
    samples: list[_TypeSample] = []
    for type_sql in _type_sample_sql(
        validation_datasource, type_query, build_env, exec
    ):
        try:
            result = exec.execute_raw_sql(type_sql)
            result_types = (
                exec.generator.get_result_column_types_for_validation(result) or {}
            )
            columns = list(result.keys())
            samples.append(_TypeSample(result.fetchall(), columns, result_types))
        except Exception as e:
            return ValidationTest(
                raw_query=type_query,
                generated_query=type_sql,
                check_type=ExpectationType.LOGICAL,
                expected="valid_sql",
                result=DatasourceModelValidationError(
                    f"Datasource {datasource.name} failed validation. Error executing type query {type_sql}: {e}"
                ),
                ran=True,
            )
    return samples


def _failed_value_type(
    rval: Any,
    col: BuildColumnAssignment,
    actual_address: str,
    exec: Executor,
    sample: _TypeSample,
    refined_type_cache: dict[tuple[str, str, str], CONCRETE_TYPES],
) -> CONCRETE_TYPES | None:
    """The type a sampled value fails its column's declared type with, if it does."""
    if type_check(rval, col.concept.datatype, col.is_nullable):
        return None
    if rval is None:
        return col.concept.datatype
    value_type = arg_to_datatype(rval)
    cache_key = (actual_address, str(value_type), str(col.concept.datatype))
    if cache_key not in refined_type_cache:
        refined_type_cache[cache_key] = (
            exec.generator.refine_runtime_value_type_for_validation(
                exec,
                rval,
                value_type,
                col.concept.datatype,
                result_type=sample.result_types.get(actual_address),
            )
        )
    value_type = refined_type_cache[cache_key]
    if inferred_type_check(value_type, col.concept.datatype):
        return None
    return value_type


def _type_binding_failure(
    col: BuildColumnAssignment, rval: Any, value_type: CONCRETE_TYPES
) -> DatasourceColumnBindingData:
    traits = None
    if isinstance(col.concept.datatype, TraitDataType):
        traits = col.concept.datatype.traits
    if traits and not isinstance(value_type, TraitDataType):
        value_type = TraitDataType(type=value_type, traits=traits)
    return DatasourceColumnBindingData(
        address=col.concept.address,
        value=rval,
        value_type=value_type,
        value_modifiers=[Modifier.NULLABLE] if rval is None else [],
        actual_type=col.concept.datatype,
        actual_modifiers=col.concept.modifiers,
    )


def _type_failures(
    datasource: BuildDatasource,
    build_env: BuildEnvironment,
    exec: Executor,
    sample: _TypeSample,
    cols_with_error: set[str],
) -> list[DatasourceColumnBindingData]:
    """Columns whose sampled values do not fit their declared type; at most one per column."""
    failures: list[DatasourceColumnBindingData] = []
    refined_type_cache: dict[tuple[str, str, str], CONCRETE_TYPES] = {}
    for row in sample.rows:
        values = row_to_dict(row, sample.columns)
        for col in datasource.columns:
            actual_address = build_env.concepts[col.concept.address].safe_address
            if actual_address in cols_with_error or actual_address not in values:
                continue
            rval = values[actual_address]
            value_type = _failed_value_type(
                rval, col, actual_address, exec, sample, refined_type_cache
            )
            if value_type is None:
                continue
            failures.append(_type_binding_failure(col, rval, value_type))
            cols_with_error.add(actual_address)
    return failures


def _null_failures(
    datasource: BuildDatasource,
    build_env: BuildEnvironment,
    null_addresses: set[str],
    cols_with_error: set[str],
) -> list[DatasourceColumnBindingData]:
    """Non-nullable columns holding a NULL, unless already failed on type."""
    failures: list[DatasourceColumnBindingData] = []
    for col in datasource.columns:
        actual_address = build_env.concepts[col.concept.address].safe_address
        if actual_address not in null_addresses or actual_address in cols_with_error:
            continue
        failures.append(
            DatasourceColumnBindingData(
                address=col.concept.address,
                value=None,
                value_type=col.concept.datatype,
                value_modifiers=[Modifier.NULLABLE],
                actual_type=col.concept.datatype,
                actual_modifiers=col.concept.modifiers,
            )
        )
        cols_with_error.add(actual_address)
    return failures


def _declared_checks(
    validation_datasource: BuildDatasource,
    env: Environment,
    build_env: BuildEnvironment,
    exec: Executor,
) -> list[ValidationTest]:
    return (
        validate_unique_properties(validation_datasource, env, build_env, exec)
        + validate_declared_domains(validation_datasource, env, build_env, exec)
        + validate_complete_where_containment(
            validation_datasource, env, build_env, exec
        )
        + validate_null_member_held(validation_datasource, env, build_env, exec)
        + validate_assertions(validation_datasource, env, exec)
    )


def _is_fixed_width(datatype: CONCRETE_TYPES) -> bool:
    if isinstance(datatype, (TraitDataType, ValidatedType, EnumType)):
        return _is_fixed_width(datatype.type)
    return isinstance(datatype, NumericType) or datatype in FIXED_WIDTH


def _grain_queries(
    datasource: BuildDatasource,
    keys: list[BuildConcept],
    grouped_sql: str,
    exec: Executor,
) -> Iterator[str]:
    """Queries whose rows are repeated keys; no rows from any proves the grain.

    Equal keys hash equal, so a table with no repeated hash holds its grain, for
    a fraction of the memory grouping the keys takes. Two keys can share a hash,
    so the suspects are read back by key. Only when a full list of suspects
    turns out innocent are all the keys grouped. Keys of fixed width alone are
    grouped outright: the engine packs them as tightly as their hash."""
    rows = _source_rows(datasource, keys, exec)
    if (
        rows.row_hash is None
        or all(_is_fixed_width(key.datatype) for key in keys)
        or not exec.generator.hash_finds_equal_keys(exec, grouped_sql)
    ):
        yield grouped_sql
        return
    repeated_sql = rows.render(
        f"SELECT {rows.row_hash} AS row_hash FROM {rows.name} "
        f"GROUP BY {rows.row_hash} HAVING COUNT(*) > 1 LIMIT {SUSPECT_LIMIT}"
    )
    suspects = [str(row[0]) for row in exec.execute_raw_sql(repeated_sql).fetchall()]
    if not suspects:
        return
    selected = ", ".join(
        f"{qualified} AS {column}"
        for qualified, column in zip(rows.qualified, rows.columns)
    )
    count = exec.generator.quote(GRAIN_COUNT)
    yield rows.render(
        f"SELECT {selected}, COUNT(*) AS {count} FROM {rows.name} "
        f"WHERE {rows.row_hash} IN ({', '.join(suspects)}) "
        f"GROUP BY {', '.join(rows.qualified)} "
        f"HAVING COUNT(*) > 1 LIMIT {SAMPLE_LIMIT}"
    )
    if len(suspects) == SUSPECT_LIMIT:
        yield grouped_sql


def _grain_test(
    datasource: BuildDatasource,
    validation_datasource: BuildDatasource,
    build_env: BuildEnvironment,
    exec: Executor,
) -> ValidationTest | None:
    """Rows that repeat the datasource's declared grain, if any."""
    keys = [build_env.concepts[name] for name in validation_datasource.grain.components]
    query = easy_query(
        concepts=[*keys, build_env.concepts[GRAIN_COUNT]],
        datasource=validation_datasource,
        env=exec.environment,
        condition=BuildComparison(
            left=build_env.concepts[GRAIN_COUNT],
            right=1,
            operator=ComparisonOperator.GT,
        ),
    )
    grouped_sql = exec.generate_sql(query)[-1]
    for sql in _grain_queries(validation_datasource, keys, grouped_sql, exec):
        result = exec.execute_raw_sql(sql)
        columns = list(result.keys())
        rows = result.fetchmany(SAMPLE_LIMIT)
        if rows:
            return ValidationTest(
                raw_query=query,
                generated_query=sql,
                check_type=ExpectationType.ROWCOUNT,
                expected="0",
                result=DatasourceModelValidationError(
                    f"Datasource {datasource.name} failed validation. Found rows that do not conform to grain: {[row_to_dict(r, columns) for r in rows]}"
                ),
                ran=True,
            )
    return None


def validate_datasource(
    datasource: BuildDatasource,
    env: Environment,
    build_env: BuildEnvironment,
    exec: Executor | None = None,
    fix: bool = False,
) -> list[ValidationTest]:
    missing_grain = _missing_grain_test(datasource)
    if missing_grain is not None:
        return [missing_grain]
    if not readable(datasource):
        return [
            ValidationTest(
                check_type=ExpectationType.LOGICAL,
                expected="datatype_match",
                ran=False,
            )
        ]
    validation_datasource = (
        exec.get_validation_cached_datasource(datasource) if exec else datasource
    )
    type_query = _type_query(validation_datasource, env, build_env)
    if not exec:
        return [
            ValidationTest(
                raw_query=type_query,
                check_type=ExpectationType.LOGICAL,
                expected="datatype_match",
                result=None,
                ran=False,
            )
        ]
    samples = _sample_types(
        datasource, validation_datasource, type_query, build_env, exec
    )
    if isinstance(samples, ValidationTest):
        return [samples]
    results: list[ValidationTest] = []
    cols_with_error: set[str] = set()
    failures = [
        failure
        for sample in samples
        for failure in _type_failures(
            datasource, build_env, exec, sample, cols_with_error
        )
    ]
    null_addresses = null_columns(validation_datasource, env, build_env, exec)
    failures += _null_failures(datasource, build_env, null_addresses, cols_with_error)
    if failures:
        results.append(
            ValidationTest(
                check_type=ExpectationType.LOGICAL,
                expected="datatype_match",
                ran=True,
                result=DatasourceColumnBindingError(
                    address=datasource.identifier, errors=failures
                ),
            )
        )
    results += _declared_checks(validation_datasource, env, build_env, exec)
    if not datasource.grain.components:
        return results
    grain = _grain_test(datasource, validation_datasource, build_env, exec)
    if grain is not None:
        results.append(grain)
    return results
