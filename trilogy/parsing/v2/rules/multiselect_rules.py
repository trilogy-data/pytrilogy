from __future__ import annotations

from dataclasses import dataclass, field

from trilogy.core.construction.selects import (
    align_item_to_concept,
    derive_item_to_concept,
)
from trilogy.core.enums import Modifier
from trilogy.core.exceptions import InvalidSyntaxException
from trilogy.core.models.author.concept import Concept, ConceptRef
from trilogy.core.models.author.conditions import Comparison, HavingClause
from trilogy.core.models.author.functions import Function, WindowItem
from trilogy.core.models.author.lineage import (
    AlignClause,
    AlignItem,
    DeriveClause,
    DeriveItem,
    MultiSelectLineage,
    OrderBy,
)
from trilogy.core.statements.author import MultiSelectStatement, SelectStatement
from trilogy.parsing.v2.rules.concept_rules import metadata_from_meta
from trilogy.parsing.v2.rules_context import (
    HydrateFunction,
    NodeHydrator,
    RuleContext,
    core_meta,
    fail,
    hydrated_children,
)
from trilogy.parsing.v2.select_finalize.finalize import finalize_select_statement
from trilogy.parsing.v2.select_finalize.undefined import (
    collect_clause_undefined,
    raise_collected_undefined,
)
from trilogy.parsing.v2.syntax import SyntaxNode, SyntaxNodeKind


def align_item(
    node: SyntaxNode,
    context: RuleContext,
    hydrate: HydrateFunction,
) -> AlignItem:
    args = hydrated_children(node, hydrate)
    hidden = False
    rest = list(args)
    if rest and rest[0] is Modifier.HIDDEN:
        hidden = True
        rest = rest[1:]
    alias = str(rest[0])
    concepts = [context.concepts.reference(str(a)) for a in rest[1:]]
    return AlignItem(
        alias=alias,
        namespace=context.environment.namespace,
        concepts=concepts,
        hidden=hidden,
    )


def align_clause(
    node: SyntaxNode,
    context: RuleContext,
    hydrate: HydrateFunction,
) -> AlignClause:
    return AlignClause(items=hydrated_children(node, hydrate))


def derive_item(
    node: SyntaxNode,
    context: RuleContext,
    hydrate: HydrateFunction,
) -> DeriveItem:
    args = hydrated_children(node, hydrate)
    return DeriveItem(
        expr=args[0], name=str(args[1]), namespace=context.environment.namespace
    )


def derive_clause(
    node: SyntaxNode,
    context: RuleContext,
    hydrate: HydrateFunction,
) -> DeriveClause:
    return DeriveClause(items=hydrated_children(node, hydrate))


@dataclass
class _MultiSelectNodes:
    selects: list[SyntaxNode] = field(default_factory=list)
    align: SyntaxNode | None = None
    derive: SyntaxNode | None = None
    having: SyntaxNode | None = None
    order_by: SyntaxNode | None = None
    limit: SyntaxNode | None = None


def _multiselect_nodes(node: SyntaxNode) -> _MultiSelectNodes:
    nodes = _MultiSelectNodes()
    for child in node.child_nodes():
        kind = child.kind
        if kind == SyntaxNodeKind.SELECT_STATEMENT:
            nodes.selects.append(child)
        elif kind == SyntaxNodeKind.ALIGN_CLAUSE:
            nodes.align = child
        elif kind == SyntaxNodeKind.DERIVE_CLAUSE:
            nodes.derive = child
        elif kind == SyntaxNodeKind.HAVING:
            nodes.having = child
        elif kind == SyntaxNodeKind.ORDER_BY:
            nodes.order_by = child
        elif kind == SyntaxNodeKind.LIMIT:
            nodes.limit = child
    return nodes


def _reject_shared_arm_outputs(selects: list[SelectStatement]) -> dict[str, int]:
    """Each arm output's address and its arm."""
    # Arms sharing an output address collapse to one graph node (concepts are
    # keyed by address), so codegen can't tell which arm's CTE a reference points
    # at — it emits INVALID_REFERENCE_BUG / drops virtual aliases. Reject with an
    # actionable message: use distinct names per arm and tie them with `align`.
    seen: dict[str, int] = {}
    for arm_index, sel in enumerate(selects):
        for out_ref in sel.output_components:
            prior = seen.get(out_ref.address)
            if prior is not None and prior != arm_index:
                short = out_ref.address.split(".", 1)[-1]
                raise InvalidSyntaxException(
                    f"Multi-select arms must use distinct output names; "
                    f"'{short}' appears in more than one arm. Give each arm its "
                    f"own name and tie them with `align` "
                    f"(e.g. `... as {short}1` / `... as {short}2`, "
                    f"`align grp: {short}1, {short}2`)."
                )
            seen[out_ref.address] = arm_index
    return seen


def _reject_align_reusing_arm_output(
    align_c: AlignClause, arm_outputs: dict[str, int]
) -> None:
    # An `align` group output is a NEW merged concept tying one column from each
    # arm. If its name reuses an arm output address, the two collapse to one
    # graph node (concepts are keyed by address) and codegen can't tell which
    # arm's CTE the merged dimension came from — it emits INVALID_REFERENCE_BUG.
    # Reject with the same actionable shape: give the align group its own name.
    for item in align_c.items:
        if item.aligned_concept in arm_outputs:
            short = item.alias
            members = ", ".join(c.address.split(".", 1)[-1] for c in item.concepts)
            raise InvalidSyntaxException(
                f"Multi-select align group '{short}' reuses an arm output name; "
                f"give the align group its own name, distinct from every arm "
                f"column (e.g. `align {short}_grp: {members}`)."
            )


def _multiselect_lineage(
    selects: list[SelectStatement],
    align_c: AlignClause,
    derive: DeriveClause | None,
    limit_val: int | None,
    context: RuleContext,
) -> MultiSelectLineage:
    new_selects = [x.as_lineage(context.environment) for x in selects]
    multi_hidden: set[str] = {y for x in new_selects for y in x.hidden_components}
    for item in align_c.items:
        if item.hidden:
            multi_hidden.add(item.aligned_concept)
    return MultiSelectLineage(
        selects=new_selects,
        align=align_c,
        derive=derive,
        namespace=context.environment.namespace,
        having_clause=None,
        limit=limit_val,
        hidden_components=multi_hidden,
    )


def _derive_concept(
    derived: DeriveItem,
    lineage: MultiSelectLineage,
    node: SyntaxNode,
    context: RuleContext,
) -> Concept:
    derivation = derived.expr
    name = derived.name
    if isinstance(derivation, ConceptRef):
        raise fail(
            node,
            f"Invalid derive expression `{name} <- {derivation.address}`: "
            "`derive` builds NEW computed columns and needs an expression "
            "(a function, comparison, or window), not a bare concept "
            f"reference. To carry `{derivation.address}` through, list it "
            "directly in a SELECT arm (and `align` it if shared across "
            f"arms); to rename it, use `... as {name}` in a SELECT arm.",
        )
    if not isinstance(derivation, (Function, Comparison, WindowItem)):
        raise fail(
            node,
            f"Invalid derive expression {derivation}, must be a function, "
            "comparison, or window expression.",
        )
    return derive_item_to_concept(
        derivation, name, lineage, namespace=context.environment.namespace
    )


def multi_select_statement(
    node: SyntaxNode,
    context: RuleContext,
    hydrate: HydrateFunction,
) -> MultiSelectStatement:
    # Phased hydration: align-derived concepts (e.g. `report_date`) are
    # registered in the environment before clauses that may reference them
    # (ORDER BY, HAVING, DERIVE) get hydrated.
    nodes = _multiselect_nodes(node)
    if nodes.align is None:
        raise fail(node, "Multi-select statement requires an align clause")

    selects: list[SelectStatement] = [hydrate(n) for n in nodes.selects]
    align_c: AlignClause = hydrate(nodes.align)

    # Finalize inner selects so as_lineage / align_item_to_concept see
    # populated grain and local_concepts.
    for sel in selects:
        finalize_select_statement(sel, context)
    _reject_align_reusing_arm_output(align_c, _reject_shared_arm_outputs(selects))

    # A multi-select has no top-level WHERE: a pre-combination filter would have
    # to sit before the first arm (indistinguishable from that arm's own WHERE),
    # so per-arm WHERE is the only input filter. Post-combination filtering of
    # aligned/derived outputs is expressed with HAVING (below).
    limit_val: int | None = hydrate(nodes.limit).count if nodes.limit else None

    derived_concepts: list = []
    for x in align_c.items:
        concept = align_item_to_concept(
            x,
            align_c,
            selects,
            where=None,
            having=None,
            limit=limit_val,
            environment=context.environment,
        )
        derived_concepts.append(concept)
        context.add_multiselect_concept(concept, meta=core_meta(node.meta))

    # DERIVE only builds the clause (no concept refs needed yet); register its
    # output concepts before hydrating HAVING / ORDER BY, which may reference
    # those derived outputs (e.g. `cnt_2000 <= cnt_1999`).
    derive: DeriveClause | None = hydrate(nodes.derive) if nodes.derive else None
    lineage = _multiselect_lineage(selects, align_c, derive, limit_val, context)
    if derive:
        for derived in derive.items:
            concept = _derive_concept(derived, lineage, node, context)
            derived_concepts.append(concept)
            context.add_multiselect_concept(concept, meta=core_meta(node.meta))

    # Hydrate after align- AND derive-derived concepts are registered so these
    # clauses can resolve them.
    having: HavingClause | None = hydrate(nodes.having) if nodes.having else None
    order_by_val: OrderBy | None = hydrate(nodes.order_by) if nodes.order_by else None
    # order_list defers unresolved identifiers to placeholders; validate them
    # here (the inner selects' finalize never sees the multi-select ORDER BY).
    if order_by_val is not None:
        ms_line = node.meta.line if node.meta else None
        undefined = collect_clause_undefined(
            context, "ORDER BY", order_by_val.concept_arguments, ms_line
        )
        if undefined:
            raise_collected_undefined(context, undefined)
    return MultiSelectStatement(
        selects=selects,
        align=align_c,
        namespace=context.environment.namespace,
        having_clause=having,
        order_by=order_by_val,
        limit=limit_val,
        meta=metadata_from_meta(node.meta),
        derived_concepts=derived_concepts,
        derive=derive,
    )


MULTISELECT_NODE_HYDRATORS: dict[SyntaxNodeKind, NodeHydrator] = {
    SyntaxNodeKind.ALIGN_ITEM: align_item,
    SyntaxNodeKind.ALIGN_CLAUSE: align_clause,
    SyntaxNodeKind.DERIVE_ITEM: derive_item,
    SyntaxNodeKind.DERIVE_CLAUSE: derive_clause,
    SyntaxNodeKind.MULTI_SELECT_STATEMENT: multi_select_statement,
}
