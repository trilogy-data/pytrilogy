"""Author statement lineages: rowsets, subselects and subqueries, and the
selects and multiselects concepts are derived from."""

from __future__ import annotations

from dataclasses import dataclass
from dataclasses import field as dc_field
from functools import cached_property
from typing import TYPE_CHECKING, Any

from trilogy.constants import DEFAULT_NAMESPACE
from trilogy.core.enums import JoinType, SetOperator
from trilogy.core.models.author.concept import (
    Concept,
    ConceptArgs,
    ConceptRef,
    Grain,
    LooseConceptList,
    Metadata,
    Namespaced,
    ReferenceReplaceable,
    address_with_namespace,
    get_concept_arguments,
)
from trilogy.core.models.author.conditions import combine_staged_wheres
from trilogy.core.models.core import ArrayType, DataType, DataTyped
from trilogy.utility import unique

if TYPE_CHECKING:
    from trilogy.core.models.author.conditions import HavingClause, WhereClause
    from trilogy.core.models.author.expressions import Expr, ReferenceReplacements
    from trilogy.core.models.author.functions import AggregateGrouping, OrderItem


@dataclass
class SubselectItem(ReferenceReplaceable, DataTyped, Namespaced, ConceptArgs):
    content: ConceptRef
    where: WhereClause | None = None
    order_by: list[OrderItem] = dc_field(default_factory=list)
    limit: int | None = None
    outer_arguments: list[ConceptRef] = dc_field(default_factory=list)

    def __post_init__(self):
        if isinstance(self.content, Concept):
            self.content = ConceptRef(
                address=self.content.address, datatype=self.content.datatype
            )

    def __repr__(self):
        parts = [f"subselect({self.content}"]
        if self.where:
            parts.append(f" where {self.where}")
        if self.order_by:
            parts.append(f" order by {self.order_by}")
        if self.limit:
            parts.append(f" limit {self.limit}")
        return "".join(parts) + ")"

    def __str__(self):
        return self.__repr__()

    def with_reference_replacement(self, replacements: ReferenceReplacements):
        return SubselectItem(
            content=(
                self.content.with_reference_replacement(replacements)
                if isinstance(self.content, ReferenceReplaceable)
                else self.content
            ),
            where=(
                self.where.with_reference_replacement(replacements)
                if self.where
                else None
            ),
            order_by=[
                x.with_reference_replacement(replacements) for x in self.order_by
            ],
            limit=self.limit,
            outer_arguments=[
                (
                    x.with_reference_replacement(replacements)
                    if isinstance(x, ReferenceReplaceable)
                    else x
                )
                for x in self.outer_arguments
            ],
        )

    def with_namespace(self, namespace: str) -> SubselectItem:
        return SubselectItem(
            content=(
                self.content.with_namespace(namespace)
                if isinstance(self.content, Namespaced)
                else self.content
            ),
            where=(self.where.with_namespace(namespace) if self.where else None),
            order_by=[x.with_namespace(namespace) for x in self.order_by],
            limit=self.limit,
            outer_arguments=[x.with_namespace(namespace) for x in self.outer_arguments],
        )

    @property
    def output_datatype(self):
        return ArrayType(type=self.content.datatype)

    @property
    def concept_arguments(self) -> list[ConceptRef]:
        # When outer_arguments exist, only expose those to the main query.
        # Inner concepts are resolved separately in gen_subselect_node.
        if self.outer_arguments:
            return list(self.outer_arguments)
        args: list[ConceptRef] = [self.content]
        if self.where:
            args += self.where.concept_arguments
        for item in self.order_by:
            args += get_concept_arguments(item)
        return args


@dataclass
class SubqueryItem(ReferenceReplaceable, DataTyped, ConceptArgs, Namespaced):
    """An inline ``(select …)`` subquery.

    Desugared at hydration into an anonymous rowset. A single-output subquery
    IS that rowset concept (``content``) — build lowers it to the bare concept,
    so a grain-less body cross-joins. A multi-output subquery (only valid as the
    RHS of a tuple ``in``/``not in``) carries every projected output in
    ``contents``; build lowers it to a ROW_TUPLE so membership is row-wise, the
    same shape as authored ``(a, b) in (rs.a, rs.b)``. The ``select`` payload is
    authoring-only: the renderer uses it to reproduce the inline ``(select …)``
    form instead of leaking the synthetic ``_subquery_*`` rowset statement.
    """

    content: ConceptRef
    select: Any
    name: str = ""
    contents: list[ConceptRef] = dc_field(default_factory=list)

    def __post_init__(self):
        if isinstance(self.content, Concept):
            self.content = ConceptRef(
                address=self.content.address, datatype=self.content.datatype
            )
        if not self.contents:
            self.contents = [self.content]

    def __repr__(self):
        if self.is_row:
            return f"<Subquery: ({', '.join(str(c) for c in self.contents)})>"
        return f"<Subquery: {self.content!s}>"

    def __str__(self):
        return self.__repr__()

    @property
    def is_row(self) -> bool:
        return len(self.contents) > 1

    def with_reference_replacement(self, replacements: ReferenceReplacements):
        return SubqueryItem(
            content=(
                self.content.with_reference_replacement(replacements)
                if isinstance(self.content, ReferenceReplaceable)
                else self.content
            ),
            select=self.select,
            name=self.name,
            contents=[
                (
                    c.with_reference_replacement(replacements)
                    if isinstance(c, ReferenceReplaceable)
                    else c
                )
                for c in self.contents
            ],
        )

    def with_namespace(self, namespace: str) -> SubqueryItem:
        return SubqueryItem(
            content=(
                self.content.with_namespace(namespace)
                if isinstance(self.content, Namespaced)
                else self.content
            ),
            select=self.select,
            name=self.name,
            contents=[
                c.with_namespace(namespace) if isinstance(c, Namespaced) else c
                for c in self.contents
            ],
        )

    @property
    def output(self) -> ConceptRef:
        return self.content

    @property
    def output_datatype(self):
        return self.content.datatype

    @property
    def concept_arguments(self) -> list[ConceptRef]:
        return list(self.contents)


@dataclass
class RowsetLineage(Namespaced, ReferenceReplaceable):
    name: str
    derived_concepts: list[ConceptRef]
    select: SelectLineage | MultiSelectLineage
    scalar: bool = False

    def with_namespace(self, namespace: str):
        return RowsetLineage(
            name=self.name,
            derived_concepts=[
                x.with_namespace(namespace) for x in self.derived_concepts
            ],
            select=self.select.with_namespace(namespace),
            scalar=self.scalar,
        )


@dataclass
class RowsetItem(ReferenceReplaceable, DataTyped, ConceptArgs, Namespaced):
    content: ConceptRef
    rowset: RowsetLineage

    def __repr__(self):
        return f"<Rowset<{self.rowset.name}>: {self.content!s}>"

    def __str__(self):
        return self.__repr__()

    def with_namespace(self, namespace: str) -> RowsetItem:
        return RowsetItem(
            content=self.content.with_namespace(namespace),
            rowset=self.rowset.with_namespace(namespace),
        )

    @property
    def output(self) -> ConceptRef:
        return self.content

    @property
    def output_datatype(self):
        return self.content.datatype

    @property
    def concept_arguments(self):
        return [self.content]


@dataclass
class OrderBy(ReferenceReplaceable, Namespaced):
    items: list[OrderItem]

    def with_namespace(self, namespace: str) -> OrderBy:
        return OrderBy(items=[x.with_namespace(namespace) for x in self.items])

    @property
    def concept_arguments(self):
        base = []
        for x in self.items:
            base += x.concept_arguments
        return base


@dataclass
class AlignClause(Namespaced):
    items: list[AlignItem]

    def with_namespace(self, namespace: str) -> AlignClause:
        return AlignClause(items=[x.with_namespace(namespace) for x in self.items])


@dataclass
class DeriveItem(Namespaced, DataTyped, ConceptArgs, ReferenceReplaceable):
    expr: Expr
    name: str
    namespace: str

    @property
    def derived_concept(self) -> str:
        return f"{self.namespace}.{self.name}"
        # return ConceptRef(
        #     address=f"{self.namespace}.{self.name}",
        #     datatype=arg_to_datatype(self.expr),
        # )

    def with_namespace(self, namespace):
        return DeriveItem(
            expr=(self.expr.with_namespace(namespace) if self.expr else None),
            name=self.name,
            namespace=namespace,
        )

    def with_reference_replacement(self, replacements: ReferenceReplacements):
        return DeriveItem(
            expr=(
                self.expr.with_reference_replacement(replacements)
                if isinstance(self.expr, ReferenceReplaceable)
                else self.expr
            ),
            name=self.name,
            namespace=self.namespace,
        )


@dataclass
class DeriveClause(ReferenceReplaceable, Namespaced):
    items: list[DeriveItem]

    def with_namespace(self, namespace: str) -> DeriveClause:
        return DeriveClause(
            items=[
                x.with_namespace(namespace) if isinstance(x, Namespaced) else x
                for x in self.items
            ]
        )

    def with_reference_replacement(self, replacements: ReferenceReplacements):
        return DeriveClause(
            items=[
                (
                    x.with_reference_replacement(replacements)
                    if isinstance(x, ReferenceReplaceable)
                    else x
                )
                for x in self.items
            ]
        )


@dataclass
class SelectLineage(ReferenceReplaceable, Namespaced):
    selection: list[ConceptRef]
    hidden_components: set[str]
    local_concepts: dict[str, Concept]
    order_by: OrderBy | None = None
    limit: int | None = None
    meta: Metadata = dc_field(default_factory=lambda: Metadata())
    grain: Grain = dc_field(default_factory=Grain)
    # Ordered `then where` stages, and the ONLY stored form of the row gate:
    # `where_clause` is their AND fold, derived. A flat where is a single
    # stage, so this is empty only when there is no where at all.
    where_clauses: list[WhereClause] = dc_field(default_factory=list)
    having_clause: HavingClause | None = None
    # Query-scoped JOINs declared on this select (`subset|union join a = b`).
    # Carried through to discovery so a select built as a sub-node (e.g. a union
    # arm) applies its own joins — the top-level build reads these off the
    # statement, but a nested arm only sees its lineage.
    scoped_joins: list[tuple[str, str, JoinType]] = dc_field(default_factory=list)
    # SELECT-level multi-level grouping (`by rollup (a, b)` etc.). A select
    # property, not a concept property: the build factory applies it to every
    # un-pinned aggregate materialized in this select's projection scope, so no
    # shared authoring object ever carries the spec.
    grouping: AggregateGrouping | None = None
    # WHERE atoms over stored scalars the select also shows, taken out of the
    # WHERE: they keep every row or none, never the scalar's own row
    # (`populations._row_gate`).
    row_gate: WhereClause | None = None
    _folded_where: WhereClause | None = dc_field(
        default=None, init=False, repr=False, compare=False
    )
    _folded_from: list[WhereClause] | None = dc_field(
        default=None, init=False, repr=False, compare=False
    )

    @property
    def where_clause(self) -> WhereClause | None:
        """The AND fold of `where_clauses` — the canonical row gate.

        Derived rather than stored so the gate and its staged decomposition
        cannot describe two different conditions. Memoized on the stage list's
        identity: folding allocates, and conditions are compared by identity in
        places, so a fresh object per read would be both wasteful and wrong.
        """
        if self._folded_from is not self.where_clauses:
            self._folded_where = combine_staged_wheres(self.where_clauses)
            self._folded_from = self.where_clauses
        return self._folded_where

    @property
    def first_where_stage(self) -> WhereClause | None:
        """Stage 1 of the chain — the only stage read back against the SELECT.

        A later stage's aggregate has its inputs gated by the earlier stages,
        so an identical-looking spelling is a genuinely different computation
        and the rules that redirect a WHERE aggregate to HAVING must not see
        it."""
        return self.where_clauses[0] if self.where_clauses else None

    @property
    def output_components(self) -> list[ConceptRef]:
        return self.selection

    def with_namespace(self, namespace):
        return SelectLineage(
            selection=[x.with_namespace(namespace) for x in self.selection],
            hidden_components=self.hidden_components,
            local_concepts={
                x: y.with_namespace(namespace) for x, y in self.local_concepts.items()
            },
            order_by=self.order_by.with_namespace(namespace) if self.order_by else None,
            limit=self.limit,
            meta=self.meta,
            grain=self.grain.with_namespace(namespace),
            where_clauses=[x.with_namespace(namespace) for x in self.where_clauses],
            having_clause=(
                self.having_clause.with_namespace(namespace)
                if self.having_clause
                else None
            ),
            scoped_joins=[
                (
                    address_with_namespace(s, namespace),
                    address_with_namespace(t, namespace),
                    jt,
                )
                for s, t, jt in self.scoped_joins
            ],
            grouping=self.grouping.with_namespace(namespace) if self.grouping else None,
        )


@dataclass
class MultiSelectLineage(ReferenceReplaceable, ConceptArgs, Namespaced):
    selects: list[SelectLineage]
    align: AlignClause
    namespace: str
    hidden_components: set[str]
    order_by: OrderBy | None = None
    limit: int | None = None
    where_clause: WhereClause | None = None
    having_clause: HavingClause | None = None
    derive: DeriveClause | None = None

    @property
    def grain(self):
        base = Grain()
        for select in self.selects:
            base += select.grain
        return base

    @property
    def output_components(self) -> list[ConceptRef]:
        align_hidden: set[str] = set()
        for item in self.align.items:
            if item.hidden:
                align_hidden.add(item.aligned_concept)
        select_hidden = self.hidden_components - align_hidden
        output = [
            ConceptRef(address=x, datatype=DataType.UNKNOWN)
            for x in self.derived_concepts
        ]
        for select in self.selects:
            output += select.output_components
        return [x for x in output if x.address not in select_hidden]

    def with_namespace(self, namespace: str) -> MultiSelectLineage:
        return type(self)(
            selects=[c.with_namespace(namespace) for c in self.selects],
            align=self.align.with_namespace(namespace),
            derive=self.derive.with_namespace(namespace) if self.derive else None,
            namespace=namespace,
            hidden_components=self.hidden_components,
            order_by=self.order_by.with_namespace(namespace) if self.order_by else None,
            limit=self.limit,
            where_clause=(
                self.where_clause.with_namespace(namespace)
                if self.where_clause
                else None
            ),
            having_clause=(
                self.having_clause.with_namespace(namespace)
                if self.having_clause
                else None
            ),
        )

    @property
    def derived_concepts(self) -> set[str]:
        output = set()
        for item in self.align.items:
            output.add(item.aligned_concept)
        if self.derive:
            for ditem in self.derive.items:
                output.add(ditem.derived_concept)
        return output

    @property
    def concept_arguments(self):
        output = []
        for select in self.selects:
            output += select.output_components
        return unique(output, "address")


@dataclass
class UnionSelectLineage(MultiSelectLineage):
    """Positional column-stack (SQL UNION ALL / EXCEPT / INTERSECT) of arm
    selects.

    Shares the multiselect arm structure, but `align` items carry positional
    output bindings (output *i* <- each arm's *i*-th column) and the build
    combiner is a `UnionNode`, not the FULL-JOIN of a multiselect. The visible
    output is exactly the bound union columns — the arms' internal (per-arm
    mangled) columns are never exposed. For EXCEPT the arm order is semantic
    (left-fold), so it must be preserved end-to-end.
    """

    operator: SetOperator = SetOperator.UNION_ALL

    def with_namespace(self, namespace: str) -> UnionSelectLineage:
        base = super().with_namespace(namespace)
        assert isinstance(base, UnionSelectLineage)
        base.operator = self.operator
        return base

    @property
    def output_components(self) -> list[ConceptRef]:
        # Align-item order is the positional output order; arms' own columns are
        # internal and must not surface.
        return [
            ConceptRef(address=item.aligned_concept, datatype=DataType.UNKNOWN)
            for item in self.align.items
        ]


@dataclass
class RollupSelectLineage(UnionSelectLineage):
    """Relational `rollup`/`cube`/`grouping sets` TVF: the rows of ONE arm
    select computed at every grouping set of its `by rollup (...)` spec.

    Its outputs are new concepts bound positionally to the arm's columns: a
    rolled key is a dimension of this relation whose subtotal NULL is a value,
    so nothing outside the arm tracks grouping-set padding. `grouping` is the
    arm's spec, in arm addresses."""

    grouping: AggregateGrouping | None = None

    def with_namespace(self, namespace: str) -> RollupSelectLineage:
        base = super().with_namespace(namespace)
        assert isinstance(base, RollupSelectLineage)
        base.grouping = (
            self.grouping.with_namespace(namespace) if self.grouping else None
        )
        return base


@dataclass
class AlignItem(Namespaced):
    alias: str
    concepts: list[ConceptRef]
    namespace: str = DEFAULT_NAMESPACE
    hidden: bool = False

    def __post_init__(self):
        output = []
        for item in self.concepts:
            if isinstance(item, Concept):
                output.append(item.reference)
            else:
                output.append(item)
        self.concepts = output

    @cached_property
    def concepts_lcl(self) -> LooseConceptList:
        return LooseConceptList(concepts=self.concepts)

    @property
    def aligned_concept(self) -> str:
        return f"{self.namespace}.{self.alias}"

    def with_namespace(self, namespace: str) -> AlignItem:
        return AlignItem(
            alias=self.alias,
            concepts=[c.with_namespace(namespace) for c in self.concepts],
            namespace=namespace,
            hidden=self.hidden,
        )


@dataclass
class Comment:
    text: str


from trilogy.core.models.copying import install_dataclass_deepcopy

install_dataclass_deepcopy(globals())
