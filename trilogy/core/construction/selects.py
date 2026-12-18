"""The concepts a multiselect's align, a union's columns and a derive
clause define."""

from __future__ import annotations

from typing import TYPE_CHECKING

from trilogy.constants import DEFAULT_NAMESPACE
from trilogy.core.construction.nullability import _expr_is_nullable
from trilogy.core.enums import Derivation, Granularity, Modifier, Purpose
from trilogy.core.exceptions import InvalidSyntaxException
from trilogy.core.models.author.concept import Concept, Grain
from trilogy.core.models.author.conditions import HavingClause, WhereClause
from trilogy.core.models.author.lineage import (
    AlignClause,
    AlignItem,
    MultiSelectLineage,
    UnionSelectLineage,
)
from trilogy.core.models.core import (
    CONCRETE_TYPES,
    DataType,
    TraitDataType,
    ValidatedType,
    arg_to_datatype,
    is_compatible_datatype,
    merge_datatypes,
)

if TYPE_CHECKING:
    from trilogy.core.models.environment.environment import Environment
    from trilogy.core.statements.author import SelectStatement
if TYPE_CHECKING:
    from trilogy.core.models.author.naming import ArbitraryInput


def align_item_to_concept(
    parent: AlignItem,
    align_clause: AlignClause,
    selects: list[SelectStatement],
    environment: Environment,
    where: WhereClause | None = None,
    having: HavingClause | None = None,
    limit: int | None = None,
) -> Concept:
    align = parent
    # Align tolerates any datatypes the engine can coerce together: traits are
    # pure annotations (``numeric(15,2)::usd`` aligns with bare ``numeric(15,2)``)
    # and the whole integer/bigint/float/numeric family is mutually compatible
    # (so ``date_dim.moy`` bigint aligns with ``month(date)`` int::month). Use the
    # structural compatibility check rather than exact-inner-type grouping.
    raw_datatypes = [c.datatype for c in align.concepts]
    if any(
        not is_compatible_datatype(a, b)
        for i, a in enumerate(raw_datatypes)
        for b in raw_datatypes[i + 1 :]
    ):
        raise InvalidSyntaxException(
            f"Datatypes do not align for merged statements {align.alias}, have {set(raw_datatypes)}"
        )
    # Prefer a trait-bearing representative so the merged concept keeps the richer
    # type information; otherwise widen across the compatible set.
    merged_datatype = next(
        (dt for dt in raw_datatypes if isinstance(dt, TraitDataType)),
        merge_datatypes(raw_datatypes),
    )

    new_selects = [x.as_lineage(environment) for x in selects]
    multi_lineage = MultiSelectLineage(
        selects=new_selects,
        align=align_clause,
        namespace=align.namespace,
        where_clause=where,
        having_clause=having,
        limit=limit,
        hidden_components={y for x in new_selects for y in x.hidden_components},
    )
    grain = Grain()
    new = Concept(
        name=align.alias,
        datatype=merged_datatype,
        purpose=Purpose.PROPERTY,
        lineage=multi_lineage,
        grain=grain,
        namespace=align.namespace,
        granularity=Granularity.MULTI_ROW,
        derivation=Derivation.MULTISELECT,
        keys={x.address for x in align.concepts},
    )
    return new


def union_item_to_concept(
    parent: AlignItem,
    align_clause: AlignClause,
    selects: list[SelectStatement],
    environment: Environment,
    purpose: Purpose | None = None,
    datatype: DataType | TraitDataType | ValidatedType | None = None,
    nullable: bool = False,
    keys: set[str] | None = None,
    lineage: UnionSelectLineage | None = None,
) -> Concept:
    """Build one positional output concept of a relational ``union(...)`` TVF.

    Mirrors :func:`align_item_to_concept` (the arm/positional binding shape is
    shared) but the concept's lineage is a ``UnionSelectLineage`` and its
    derivation is ``TVF_UNION`` so it lowers to a column-stack UNION rather than
    a FULL-JOIN merge. ``purpose``/``datatype`` override the inferred values
    when the output signature is explicit; ``nullable`` only ever forces
    nullability ON, since a stacked column carries NULL wherever any arm does.
    """
    align = parent
    merged_datatype = _union_output_datatype(align, datatype)

    # A KEY output is its own grain component; a PROPERTY is keyed on `keys`,
    # the set op's grain (its arms' grain positions, plus a UNION ALL's arm
    # key). Never a metric: a metric output would be dropped from downstream
    # grain and break consumers that re-aggregate the stacked result.
    if lineage is None:
        lineage = _union_lineage(align, align_clause, selects, environment)
    union_lineage = lineage
    purpose = purpose or Purpose.KEY
    new = Concept(
        name=align.alias,
        datatype=merged_datatype,
        purpose=purpose,
        lineage=union_lineage,
        grain=(
            Grain(components={f"{align.namespace}.{align.alias}"})
            if purpose == Purpose.KEY
            else Grain(components=keys or set())
        ),
        namespace=align.namespace,
        granularity=Granularity.MULTI_ROW,
        derivation=Derivation.TVF_UNION,
        keys=keys if purpose != Purpose.KEY else None,
        # A stacked column is nullable wherever ANY arm's is: the arms are
        # rows of one column, not sides of a join. Read as non-nullable,
        # sibling aggregates over it rejoin on their shared group keys with
        # plain `=` and silently drop the NULL group, which GROUP BY treats as
        # a value.
        modifiers=(
            [Modifier.NULLABLE]
            if nullable
            or any(_expr_is_nullable(c, environment) for c in align.concepts)
            else []
        ),
    )
    return new


def _union_output_datatype(
    align: AlignItem, datatype: DataType | TraitDataType | ValidatedType | None
) -> CONCRETE_TYPES:
    raw_datatypes = [c.datatype for c in align.concepts]
    if any(
        not is_compatible_datatype(a, b)
        for i, a in enumerate(raw_datatypes)
        for b in raw_datatypes[i + 1 :]
    ):
        raise InvalidSyntaxException(
            f"Datatypes do not align for union output {align.alias}, "
            f"have {set(raw_datatypes)}"
        )
    inferred = next(
        (dt for dt in raw_datatypes if isinstance(dt, TraitDataType)),
        merge_datatypes(raw_datatypes),
    )
    if datatype is not None and not all(
        is_compatible_datatype(datatype, dt) for dt in raw_datatypes
    ):
        raise InvalidSyntaxException(
            f"Output column '{align.alias}' declared as {datatype} but arms "
            f"produce incompatible types {set(raw_datatypes)}"
        )
    return datatype if datatype is not None else inferred


def _union_lineage(
    align: AlignItem,
    align_clause: AlignClause,
    selects: list[SelectStatement],
    environment: Environment,
) -> UnionSelectLineage:
    new_selects = [x.as_lineage(environment) for x in selects]
    return UnionSelectLineage(
        selects=new_selects,
        align=align_clause,
        namespace=align.namespace,
        hidden_components={y for x in new_selects for y in x.hidden_components},
    )


def derive_item_to_concept(
    parent: ArbitraryInput,
    name: str,
    lineage: MultiSelectLineage,
    namespace: str | None = None,
) -> Concept:
    datatype = arg_to_datatype(parent)
    grain = Grain()
    new = Concept(
        name=name,
        datatype=datatype,
        purpose=Purpose.PROPERTY,
        lineage=lineage,
        grain=grain,
        namespace=namespace or DEFAULT_NAMESPACE,
        granularity=Granularity.MULTI_ROW,
        derivation=Derivation.MULTISELECT,
        # A derive output is computed at the merge grain, so its keys are the
        # aligned concepts. Without this it has no keys and gets treated as a
        # grain component itself, forcing a spurious top-level GROUP BY over the
        # derived metric columns.
        keys={item.aligned_concept for item in lineage.align.items},
    )
    return new
