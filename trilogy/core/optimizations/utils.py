import dataclasses
from typing import cast

from trilogy.core.enums import (
    BooleanOperator,
    Derivation,
    FunctionType,
    SourceType,
)
from trilogy.core.models.build.concept import BuildConcept, BuildConceptArgs
from trilogy.core.models.build.condition_utility import merge_conditions_and_dedup
from trilogy.core.models.build.conditions import (
    BoolExpr,
    BuildConditional,
    BuildParenthetical,
)
from trilogy.core.models.build.datasource import BuildDatasource
from trilogy.core.models.build.functions import BuildFilterItem, BuildFunction
from trilogy.core.models.build.lineage import BuildRollupSelectLineage, BuildRowsetItem
from trilogy.core.models.execute.cte import CTE, UnionCTE
from trilogy.core.models.execute.datasource import QueryDatasource
from trilogy.core.models.execute.joins import Join
from trilogy.core.processing.utility import (
    PADS_LEFT_JOIN_TYPES,
    PADS_RIGHT_JOIN_TYPES,
)
from trilogy.utility import UniqueList, unique

# Derivations whose rows cannot be re-scoped: a window, unnest or recursive
# output changes meaning when its CTE is folded into, or filtered by, another.
SENSITIVE_DERIVATIONS = frozenset(
    {Derivation.WINDOW, Derivation.UNNEST, Derivation.RECURSIVE}
)

# a CTE of these sources reshapes its rows; it is not a plain projection
ROW_RESHAPING_SOURCE_TYPES = (
    SourceType.GROUP,
    SourceType.WINDOW,
    SourceType.UNNEST,
    SourceType.RECURSIVE,
    SourceType.SUBSELECT,
    SourceType.UNION,
)


def propagate_existence_sources(
    branch: CTE, consumer: CTE | UnionCTE, addresses: set[str]
) -> bool:
    """Give ``branch`` the source entries a pushed-down condition needs for its
    existence arguments, copied from whichever map the consumer resolved them
    through, and the dependencies that back them. True when anything moved."""
    changed = False
    for address in addresses:
        if address in branch.source_map or address in branch.existence_source_map:
            continue
        if address in consumer.source_map:
            origin = list(consumer.source_map[address])
            branch.source_map[address] = origin
        elif address in consumer.existence_source_map:
            origin = list(consumer.existence_source_map[address])
            branch.existence_source_map[address] = origin
        else:
            continue
        for source in consumer.dependency_nodes():
            if source.name in origin:
                branch.add_dependency(source)
        changed = True
    return changed


def existence_linked(cte: CTE, parent: CTE) -> bool:
    """True when an existence subselect on either CTE reads from the other.
    Merging the pair would make the exists() reference the CTE it renders in,
    or a name that no longer exists."""
    return any(
        parent.name in (sources or []) for sources in cte.existence_source_map.values()
    ) or any(
        cte.name in (sources or []) for sources in parent.existence_source_map.values()
    )


def carry_child_state(parent: CTE, cte: CTE) -> None:
    """Move the child's state onto the parent it is being merged into.

    Nullability: an under-reported nullable set lets SimplifyNullSafeJoins
    falsely prove a key non-null and downgrade IS NOT DISTINCT FROM to `=`,
    dropping NULL-keyed groups. Existence references: an `IN (<set>)` resolves
    its set columns through existence_source_map, and dropping those entries
    strands the membership and lets the feeder CTE be pruned as unreferenced.
    Partiality: a dropped partial mark lets a later reader take a proof
    on a key the merged CTE binds partially (a region domain's span on the
    solid stream) as forcing it present, and INNER-narrow the join that pads
    it. DISTINCT counts: the child's aggregates now render over the parent's
    rows, the stream that repeats their counted keys. LIMIT is the last
    logical operation of a SELECT, so the child's limit and ORDER BY apply
    unchanged to the merged CTE. Grouping sets: the child's aggregates now
    render on the parent, so the pass they run in does too. Collapsed
    filters: the child's columns now render on the parent, collapsed as the
    child's plan decided (`CTE.collapsed_filters`)."""
    parent.collapsed_filters = parent.collapsed | cte.collapsed
    if cte.grouping_sets is not None:
        parent.grouping_sets = cte.grouping_sets
    parent.distinct_counts = parent.distinct_counts | cte.distinct_counts
    parent.at_grain_aggregates = parent.at_grain_aggregates | cte.at_grain_aggregates
    parent.partial_sources = {**parent.partial_sources, **cte.partial_sources}
    nullable_addresses = {c.address for c in parent.nullable_concepts}
    for column in cte.nullable_concepts:
        if column.address not in nullable_addresses:
            parent.nullable_concepts.append(column)
    partial_addresses = {c.address for c in parent.partial_concepts}
    for column in cte.partial_concepts:
        if column.address not in partial_addresses:
            parent.partial_concepts.append(column)
    for address, sources in cte.existence_source_map.items():
        if address not in parent.existence_source_map:
            parent.existence_source_map[address] = sources
        for source in sources:
            # a folded feeder renders from the raw datasource this records
            if (inlined := cte.inlined_parent_for_source(source)) is not None:
                parent.add_inlined_datasource(inlined)
    if cte.limit is not None:
        parent.limit = cte.limit
        parent.order_by = cte.order_by


def output_addresses(cte: CTE | UnionCTE) -> set[str]:
    return {c.address for c in cte.output_columns}


def cte_source_keys(cte: CTE | UnionCTE) -> set[str]:
    return {cte.name, cte.safe_identifier}


def seed_ctes(cte: CTE | UnionCTE) -> list[CTE | UnionCTE]:
    """The CTE supplying the FROM clause: the LEFT side of the chain's first
    join, resolved in priority order:
      - ``joins[0].left`` (explicit).
      - The ``pair.node``\\s of the first join, which by construction
        supply its left values and so name the FROM directly. This must beat
        the parent scan: a parent consumed only through an existence subselect
        never reaches the join chain, and seeding from it makes the real FROM
        table's columns look right-only, so a WHERE proof on a shared join key
        would falsely promote the join.
      - A ``parent_cte`` that is not consumed as any join's right side,
        skipping existence-only parents.
      - A ``pair.node`` on any later join, covering a chain whose left
        is an inlined CTE with no ``parent_cte`` and no explicit ``left``."""
    if not isinstance(cte, CTE) or not cte.joins:
        return []
    first = cte.joins[0]
    if not isinstance(first, Join):
        return []
    if first.left is not None:
        return [first.left]
    right_names = {j.right.name for j in cte.joins if isinstance(j, Join)}
    first_pair_seeds: list[CTE | UnionCTE] = []
    seen_pair_names: set[str] = set()
    for pair in first.pairs or []:
        if pair.node.name not in right_names and pair.node.name not in seen_pair_names:
            seen_pair_names.add(pair.node.name)
            first_pair_seeds.append(pair.node)
    if first_pair_seeds:
        return first_pair_seeds
    existence = {s for vals in cte.existence_source_map.values() for s in vals}
    for parent in cte.dependency_nodes(include_inlined=True):
        if (
            isinstance(parent, (CTE, UnionCTE))
            and parent.name not in right_names
            and not (cte_source_keys(parent) & existence)
        ):
            return [parent]
    for j in cte.joins:
        if not isinstance(j, Join):
            continue
        for pair in j.pairs or []:
            if pair.node.name not in right_names:
                return [pair.node]
    return []


def accumulated_left_ctes(cte: CTE | UnionCTE, idx: int) -> UniqueList[CTE | UnionCTE]:
    """What join ``idx`` reads on its left (left-deep): its explicit left, the
    FROM (``seed_ctes``) and every prior join's right side."""
    if not isinstance(cte, CTE):
        return UniqueList()
    join = cte.joins[idx] if idx < len(cte.joins) else None
    left: list[CTE | UnionCTE] = []
    if isinstance(join, Join) and join.left is not None:
        left.append(join.left)
    left.extend(seed_ctes(cte))
    left.extend(prior.right for prior in cte.joins[:idx] if isinstance(prior, Join))
    return unique(left, "name")


def zero_filled_reads(cte: CTE, condition: BoolExpr | None) -> set[str]:
    """COUNTs ``condition`` reads that ``cte`` renders coalesced to 0
    (``CTE.zero_fills_count``): a null-rejecting atom over one is satisfied by
    a padded row, so it is not a non-null proof."""
    if not isinstance(condition, BuildConceptArgs):
        return set()
    return cte.zero_filled_counts(condition.row_arguments)


def join_padded_ctes(cte: CTE) -> list[tuple[Join, list[CTE | UnionCTE]]]:
    """Each of ``cte``'s joins with the sides it NULL-pads: the right of a
    LEFT/FULL, and everything on its left (plus its key sources) of a
    RIGHT/FULL."""
    out: list[tuple[Join, list[CTE | UnionCTE]]] = []
    for idx, join in enumerate(cte.joins or []):
        if not isinstance(join, Join):
            continue
        padded: list[CTE | UnionCTE] = []
        if join.join_type in PADS_RIGHT_JOIN_TYPES:
            padded.append(join.right)
        if join.join_type in PADS_LEFT_JOIN_TYPES:
            padded.extend(accumulated_left_ctes(cte, idx))
            padded.extend(pair.node for pair in join.pairs or [])
        out.append((join, padded))
    return out


def null_padded_nodes(cte: CTE) -> list[CTE | UnionCTE]:
    """The sides ``cte``'s own outer joins NULL-pad (``join_padded_ctes``)."""
    return [node for _, padded in join_padded_ctes(cte) for node in padded]


def prune_strands_pseudonym_twin(parent: CTE, kept: list[BuildConcept]) -> bool:
    """Whether narrowing `parent` to the `kept` columns drops a column a kept one
    renders through. A lineage arg spelled by a lineage-less merge key (`upper(label)`
    after `merge xx_label into label`) has no expression of its own; the
    renderer reads it off the CTE's pseudonym-twin column."""
    dropped = output_addresses(parent) - {c.address for c in kept}
    stack = list(kept)
    seen: set[str] = set()
    while stack:
        concept = stack.pop()
        if concept.address in seen or concept.lineage is None:
            continue
        seen.add(concept.address)
        for arg in concept.lineage.concept_arguments:
            if arg.lineage is not None:
                stack.append(arg)
            elif not parent.source_map.get(arg.address) and any(
                p in dropped for p in arg.pseudonyms
            ):
                return True
    return False


def keyed_on(cte: CTE, key: BuildConcept) -> bool:
    """One row of `cte` per value of `key`: its grain is the key's identity."""
    grain = set(cte.grain.components)
    return bool(grain) and grain <= key.equivalent_addresses


def is_grouped_cte(cte: CTE) -> bool:
    return cte.group_to_grain or cte.source.source_type == SourceType.GROUP


def base_datasource(
    datasource: BuildDatasource | QueryDatasource,
) -> BuildDatasource | QueryDatasource | None:
    if isinstance(datasource, QueryDatasource):
        return datasource.base_datasource
    return None


def datasource_providing(
    cte: CTE, addresses: set[str]
) -> BuildDatasource | QueryDatasource | None:
    """The first datasource of `cte`'s source that outputs every address."""
    for ds in cte.source.datasources:
        if addresses <= {c.address for c in ds.output_concepts}:
            return ds
    return None


def render_cte_used_map(cte: CTE | UnionCTE) -> dict[str, set[str]]:
    """Render ``cte`` against a throwaway dialect and return the per-parent map
    of addresses it actually consumed. The renderer follows alias/lineage
    chains, so it captures concepts reached via ``output_column.lineage`` that
    a shallow ``output_columns`` scan would miss."""
    from trilogy.dialect.base import BaseDialect

    renderer = BaseDialect()
    renderer.SUPPORTS_AGGREGATE_GROUPING_MODES = True
    renderer.SUPPORTS_QUALIFY = True
    renderer.render_cte(cte)
    return dict(renderer.used_map)


def condition_contains_atom(atom: object, condition: object | None) -> bool:
    if condition is None:
        return False
    if condition == atom:
        return True
    if isinstance(condition, BuildParenthetical):
        return condition_contains_atom(atom, condition.content)
    if (
        isinstance(condition, BuildConditional)
        and condition.operator == BooleanOperator.AND
        and (
            condition_contains_atom(atom, condition.left)
            or condition_contains_atom(atom, condition.right)
        )
    ):
        return True
    # a parenthesized conjunction is held when each of its conjuncts is
    if isinstance(atom, BuildParenthetical):
        return condition_contains_atom(atom.content, condition)
    if isinstance(atom, BuildConditional) and atom.operator == BooleanOperator.AND:
        return condition_contains_atom(
            atom.left, condition
        ) and condition_contains_atom(atom.right, condition)
    return False


def strip_condition_atom(
    condition: BoolExpr | None,
    atom: object,
) -> BoolExpr | None:
    if condition is None or condition == atom:
        return None
    if not (
        isinstance(condition, BuildConditional)
        and condition.operator == BooleanOperator.AND
    ):
        return condition
    left = strip_condition_atom(cast(BoolExpr | None, condition.left), atom)
    right = strip_condition_atom(cast(BoolExpr | None, condition.right), atom)
    if left is None:
        return right
    if right is None:
        return left
    return BuildConditional(left=left, operator=BooleanOperator.AND, right=right)


def append_condition(
    condition: BoolExpr | None,
    atom: BoolExpr,
) -> BoolExpr:
    if condition is None:
        return atom
    # Dedup on AND-atoms so re-appending a predicate the condition already
    # carries returns `condition` unchanged instead of growing `X AND X`.
    return merge_conditions_and_dedup(atom, condition)


def add_datasource_sorted(
    cte: CTE, datasource: BuildDatasource | QueryDatasource
) -> None:
    if datasource in cte.source.datasources:
        return
    cte.source.datasources = sorted(
        cte.source.datasources + [datasource],
        key=lambda x: x.identifier,
    )


def rename_reference(column: BuildConcept) -> BuildConcept | None:
    """The single column a pure rename re-labels, else None.

    Three rename shapes exist: a rowset boundary output (`with rs as select x
    ...` exposing `rs.x` over `x`), a concept alias (`select x as y`), and a
    filter (`x ? cond`) whose predicate the CTE's rows already satisfy (the
    renderer emits the content bare then; `consumed_parent_column` is what
    confirms the bare render). All render as `<content's sql> as <new name>`,
    so a CTE whose novel outputs are all renames of parent columns folds into
    the parent, which renders the rename from lineage (no source_map entry)
    against its own columns."""
    lineage = column.lineage
    if isinstance(lineage, BuildRowsetItem):
        return lineage.content
    if isinstance(lineage, BuildRollupSelectLineage):
        # a rollup TVF's output re-labels its one arm's column
        return next(
            (
                item.concepts[0]
                for item in lineage.align.items
                if item.alias == column.name
            ),
            None,
        )
    if isinstance(lineage, BuildFilterItem) and isinstance(
        lineage.content, BuildConcept
    ):
        return lineage.content
    if isinstance(lineage, BuildFunction) and lineage.operator == FunctionType.ALIAS:
        args = lineage.concept_arguments
        if len(args) == 1:
            return args[0]
    if isinstance(lineage, BuildFunction) and lineage.operator == FunctionType.GROUP:
        # `sum(x) by k` re-labels the aggregate a parent already grouped to k;
        # `group(x) by k` over rows already at k re-labels x
        args = lineage.concept_arguments
        if args:
            return args[0]
    return None


def consumed_parent_column(
    column: BuildConcept, cte: CTE, parent: CTE
) -> BuildConcept | None:
    """The parent output column `cte` actually renders `column` from, when that
    render is a bare parent-column reference (`"parent"."T"`); None otherwise.

    Pseudonym recovery may pick any exposed twin T, including a scoped-join
    canonical whose coalesce expression the lineage chain never mentions, so T
    is recovered from the actual render rather than predicted from lineage."""
    from trilogy.dialect.base import BaseDialect

    renderer = BaseDialect()
    try:
        with renderer.one_render_per_concept():
            rendered = renderer.render_concept_sql(column, cte, alias=False)
    except Exception:  # unrenderable: not a bare reference
        return None
    q = renderer.QUOTE_CHARACTER
    prefix = f"{q}{parent.safe_identifier}{q}.{q}"
    if not (rendered.startswith(prefix) and rendered.count(q) == 4):
        return None
    consumed_name = rendered[len(prefix) : -1]
    return next(
        (c for c in parent.output_columns if c.safe_address == consumed_name), None
    )


def rebind_rename_to_consumed(
    column: BuildConcept, consumed: BuildConcept
) -> BuildConcept:
    """Rebind a rename column's lineage to the exact parent column object it
    consumed, so the merged CTE always renders it through that object.

    A rename's lineage resolves against whatever bindings the CTE has when
    rendered; later phases add bindings that can flip it to a same-address
    side-variant (a raw column where the child read the coalescing canonical,
    which NULLs one-sided keys on a FULL union-join axis). Pinning the consumed
    object makes the rename and the parent's own output the same object."""
    lineage = column.lineage
    # A filter item is left alone: its consumed column may be the parent's own
    # MAX-collapsed twin of the same filter, and `CASE WHEN cond THEN max(...)`
    # nests aggregates. The merged parent renders it from its content.
    if isinstance(lineage, BuildRowsetItem) and lineage.content is not consumed:
        return dataclasses.replace(
            column, lineage=dataclasses.replace(lineage, content=consumed)
        )
    if (
        isinstance(lineage, BuildFunction)
        and lineage.operator in (FunctionType.ALIAS, FunctionType.GROUP)
        and lineage.arguments
        and lineage.arguments[0] is not consumed
    ):
        return dataclasses.replace(
            column,
            lineage=dataclasses.replace(
                lineage, arguments=[consumed, *lineage.arguments[1:]]
            ),
        )
    return column


def reaches(node: CTE | UnionCTE, target: str, internal_ctes: bool = False) -> bool:
    """``node`` IS ``target`` or reads from it, at any depth; ``internal_ctes``
    also walks into a union's arms."""
    seen: set[str] = set()
    stack: list[CTE | UnionCTE] = [node]
    while stack:
        current = stack.pop()
        if current.name == target:
            return True
        if current.name in seen:
            continue
        seen.add(current.name)
        stack.extend(current.dependency_nodes())
        if internal_ctes and isinstance(current, UnionCTE):
            stack.extend(current.internal_ctes)
    return False


def is_sole_consumer(
    cte: CTE,
    parent: CTE,
    inverse_map: dict[str, list[CTE | UnionCTE]],
) -> bool:
    """Return True if cte is the only consumer of parent in the inverse map."""
    children = {c.name for c in inverse_map.get(parent.name, [])}
    return len(children) == 1 and cte.name in children


def repoint_consumers(
    old: CTE,
    new: CTE,
    inverse_map: dict[str, list[CTE | UnionCTE]],
) -> None:
    """Redirect all consumers of old to new and update the inverse map."""
    consumers = inverse_map.get(old.name, [])
    for child in consumers:
        child.replace_dependency(old, new)
    if consumers:
        inverse_map[new.name] = inverse_map.get(new.name, []) + consumers
