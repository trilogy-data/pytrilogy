"""A persist statement: its projection, the scoped stages it partitions and
the nulls it writes."""

from collections.abc import Sequence
from dataclasses import replace

from trilogy.core.enums import (
    NEVER_NULL_FUNCTIONS,
    DatasourceState,
    FunctionType,
    Modifier,
)
from trilogy.core.exceptions import UnresolvableQueryException
from trilogy.core.models.author.concept import ConceptRef
from trilogy.core.models.author.conditions import (
    Conditional,
    WhereClause,
    combine_staged_wheres,
    prepend_where_stage,
)
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.functions import BuildAggregateWrapper, BuildFunction
from trilogy.core.models.core import DataType
from trilogy.core.models.datasource.address import Address
from trilogy.core.models.datasource.datasource import Datasource
from trilogy.core.models.environment.environment import Environment
from trilogy.core.models.execute.cte import UnionCTE
from trilogy.core.processing.utility import unrenderable_outputs
from trilogy.core.processing.v4_helper.staged_where import CROSS_ROW_DERIVATIONS
from trilogy.core.query_processor import process_query
from trilogy.core.statements.author import (
    PersistStatement,
    SelectItem,
    SelectStatement,
)
from trilogy.core.statements.execute import (
    MaterializedDataset,
    ProcessedQuery,
    ProcessedQueryPersist,
)
from trilogy.hooks.base_hook import BaseHook


def _validate_persist_projection(
    statement: PersistStatement, select: ProcessedQuery
) -> None:
    """Reject a persist whose plan cannot render every column it declares.

    The write is positional: the select's Nth column lands in the datasource's
    Nth declared column, so a projection short one column shifts every column
    after it. The warehouse may not catch that (compatible shifted types, or a
    trailing column restoring the count), so the check runs here before any
    SQL is sent."""
    declared = [c for c in statement.datasource.columns if c.is_concrete]
    missing = unrenderable_outputs(
        select.base, [c.concept for c in declared], select.scoped_merge_map
    )
    if not missing:
        return
    aliases = {c.concept.address: c.alias for c in declared}
    detail = ", ".join(f"{aliases[address]} ({address})" for address in missing)
    target = statement.address
    raise UnresolvableQueryException(
        f"Persist to {target.location if isinstance(target, Address) else target}"
        f" would write "
        f"{len(declared) - len(missing)} of {len(declared)} declared columns: "
        f"the plan's final projection has no source for {detail}. Writing it "
        "would shift every later column into the wrong field."
    )


def _computes_cross_row(refs: Sequence[ConceptRef], environment: Environment) -> bool:
    """Whether any of `refs` computes an aggregate, group-to or window,
    directly or anywhere in its lineage."""
    pending = [ref.address for ref in refs]
    seen: set[str] = set()
    while pending:
        address = pending.pop()
        if address in seen:
            continue
        seen.add(address)
        concept = environment.concepts.get(address)
        if concept is None:
            continue
        if concept.derivation in CROSS_ROW_DERIVATIONS:
            return True
        pending.extend(source.address for source in concept.sources)
    return False


def _partition_scoped_stages(
    stages: Sequence[WhereClause], claim: WhereClause, environment: Environment
) -> list[WhereClause]:
    """Gate a partial datasource's build by its `complete where` claim.

    The claim's scalar atoms name the slice of the domain the target holds, and
    the unfiltered build already computes every projected aggregate inside that
    slice. A row gate that computes across rows, whether authored on the
    datasource or inside the claim itself, is evaluated in the same slice: the
    scalar atoms lead as their own stage and the cross-row conjuncts follow,
    so partition arms are proven complete over the slice rather than over the
    whole discriminator domain. A purely scalar gate is one conjunct either way
    and stays ANDed into stage 1."""
    conjuncts = (
        claim.conditional.decompose()
        if isinstance(claim.conditional, Conditional)
        else [claim.conditional]
    )
    cross_row = [
        c for c in conjuncts if _computes_cross_row(c.row_arguments, environment)
    ]
    if not cross_row and not (
        stages and _computes_cross_row(stages[0].row_arguments, environment)
    ):
        return prepend_where_stage(stages, claim)
    scalar = [c for c in conjuncts if not any(c is x for x in cross_row)]
    result = list(stages)
    if cross_row:
        gate = combine_staged_wheres([WhereClause(conditional=c) for c in cross_row])
        assert gate is not None
        result = prepend_where_stage(result, gate)
    if scalar:
        scope = combine_staged_wheres([WhereClause(conditional=c) for c in scalar])
        assert scope is not None
        result = [scope, *result]
    return result


def _lineage_operator(lineage: object) -> FunctionType | None:
    if isinstance(lineage, BuildAggregateWrapper):
        return lineage.function.operator
    return lineage.operator if isinstance(lineage, BuildFunction) else None


def _derives_null(
    concept: BuildConcept, nullable: set[str], memo: dict[str, bool]
) -> bool:
    if concept.address not in memo:
        memo[concept.address] = True  # a cycle stays conservative
        lineage = concept.lineage
        operator = _lineage_operator(lineage)
        args = [
            _derives_null(a, nullable, memo)
            for a in (lineage.concept_arguments if lineage else [])
        ]
        memo[concept.address] = (
            concept.address in nullable
            or concept.is_nullable
            or (
                operator not in NEVER_NULL_FUNCTIONS
                and (all(args) if operator == FunctionType.COALESCE else any(args))
                and bool(args)
            )
        )
    return memo[concept.address]


def written_nullable(select: ProcessedQuery) -> set[str]:
    """Addresses a write of `select` can store NULL in: a column any CTE holds
    NULL (its outer joins' padding included) and an output derived from one,
    such as `sum(v)` over a padded `v`."""
    nullable: set[str] = set()
    stack = list(select.ctes)
    while stack:
        cte = stack.pop()
        if isinstance(cte, UnionCTE):
            # a union holds NULL where an arm does
            stack.extend(cte.internal_ctes)
            continue
        nullable |= {c.address for c in cte.nullable_concepts}
    memo: dict[str, bool] = {}
    return {
        c.address
        for c in select.base.output_columns
        if _derives_null(c, nullable, memo)
    }


def _bind_written_nulls(datasource: Datasource, nullable: set[str]) -> None:
    """A datasource a persist creates binds `?` every column it writes NULL to,
    so a read of the copy keeps `x is not null` and a NOT NULL-by-default
    engine (ClickHouse) declares the column Nullable. In place: a later
    redeclaration prunes this same object."""
    for column in datasource.columns:
        if column.concept.address in nullable and not column.is_nullable:
            column.modifiers = [*column.modifiers, Modifier.NULLABLE]


def _key_rows(
    select: SelectStatement, datasource: Datasource
) -> SelectStatement | None:
    keys = [
        SelectItem(content=item.content)
        for item in select.selection
        if item.concept.address in datasource.grain.components
    ]
    if not keys:
        return None
    return replace(
        select, selection=keys, having_clause=None, order_by=None, limit=None
    )


def process_persist(
    environment: Environment,
    statement: PersistStatement,
    hooks: list[BaseHook] | None = None,
) -> ProcessedQueryPersist:
    ds: Datasource = environment.datasources.get(
        statement.datasource.identifier, statement.datasource
    )
    original_status = ds.status
    # For partial datasources, scope the source query to the partition condition so
    # the planner treats sources with matching non_partial_for as non-partial and
    # selects them directly rather than resorting to a covering union.
    select_stmt = statement.select
    # Inject an authored `complete where` whether the partiality comes from the
    # `partial datasource` keyword or from a `~` column; both must gate the
    # write. A datasource created from a persist-with-WHERE already embeds the
    # condition in its SELECT, and injecting again would duplicate it (and push
    # its HAVING atoms into a pre-aggregation WHERE).
    if ds.non_partial_for and not ds.non_partial_for_embedded:
        select_stmt = replace(
            select_stmt,
            where_clauses=_partition_scoped_stages(
                select_stmt.where_clauses, ds.non_partial_for, environment
            ),
        )
    # set to unpublished to avoid circular refs
    try:
        ds.status = DatasourceState.UNPUBLISHED
        select = process_query(
            environment=environment, statement=select_stmt, hooks=hooks
        )
    finally:
        ds.status = original_status
    _validate_persist_projection(statement, select)
    if statement.datasource.identifier not in environment.datasources:
        _bind_written_nulls(statement.datasource, written_nullable(select))

    arg_dict = {k: v for k, v in select.__dict__.items()}
    partition_by: list[str] = []
    partition_types: list[DataType] = []
    for addr in statement.partition_by:
        for c in statement.datasource.columns:
            if c.concept.address == addr and c.is_concrete:
                partition_by.append(c.alias)  # type: ignore
                partition_types.append(c.concept.output_datatype)
                break
    return ProcessedQueryPersist(
        **arg_dict,
        output_to=MaterializedDataset(address=statement.address),
        persist_mode=statement.persist_mode,
        partition_by=partition_by,
        datasource=statement.datasource,
        partition_types=partition_types,
        create_mode=statement.create_mode,
        key_rows=_key_rows(select_stmt, statement.datasource),
    )
