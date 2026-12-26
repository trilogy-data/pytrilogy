from collections.abc import Collection
from enum import Enum
from typing import TYPE_CHECKING

from trilogy.constants import CONFIG
from trilogy.core.enums import (
    Derivation,
    SourceType,
)
from trilogy.core.models.build.concept import (
    BuildConcept,
    BuildConceptArgs,
    LooseBuildConceptList,
)
from trilogy.core.models.build.condition_atoms import decompose_condition
from trilogy.core.models.build.condition_utility import gather_windows
from trilogy.core.models.build.functions import BuildAggregateWrapper, BuildWindowItem
from trilogy.core.models.build.lineage import BuildRowsetItem
from trilogy.core.models.execute.cte import CTE, UnionCTE
from trilogy.core.models.execute.recursive_cte import RecursiveCTE
from trilogy.core.optimizations.base_optimization import MergedCTEMap, OptimizationRule
from trilogy.core.optimizations.render_probe import consumed_parent_column, fold_growth
from trilogy.core.optimizations.utils import (
    ROW_RESHAPING_SOURCE_TYPES,
    SENSITIVE_DERIVATIONS,
    append_condition,
    carry_child_state,
    existence_linked,
    is_grouped_cte,
    is_sole_consumer,
    output_addresses,
    prune_strands_pseudonym_twin,
    rebind_rename_to_consumed,
    rename_reference,
    repoint_consumers,
)
from trilogy.utility import append_new, assume_unique, unique

if TYPE_CHECKING:
    from trilogy.core.domain_graph import DomainGraph


class MergeMode(Enum):
    AGGREGATE = "aggregate"
    WINDOW = "window"
    BASIC = "basic"
    # A CTE that only re-projects a subset of its single parent's columns: no
    # local computation, no WHERE, no join, no regroup. It folds away entirely
    # and its consumers read the parent directly.
    PASSTHROUGH = "passthrough"


def is_projection_shape(cte: CTE) -> bool:
    if cte.group_to_grain or cte.joins:
        return False
    if cte.source.source_type in ROW_RESHAPING_SOURCE_TYPES:
        return False
    # A column with a non-empty source_map entry is pulled from upstream as a
    # plain column, safe to pass through whatever its derivation. Only a
    # column computed locally (inline aggregate/window render) disqualifies
    # the fold.
    return all(
        bool(cte.source_map.get(concept.address))
        or (
            concept.derivation not in SENSITIVE_DERIVATIONS
            and concept.derivation != Derivation.AGGREGATE
            and not isinstance(
                concept.lineage, (BuildAggregateWrapper, BuildWindowItem)
            )
        )
        for concept in cte.output_columns
    )


def is_passthrough_projection(cte: CTE) -> bool:
    return cte.condition is None and is_projection_shape(cte)


def computes_sensitive_derivation(cte: CTE) -> bool:
    """A window/unnest/recursive value rendered by this CTE itself (not pulled
    from upstream), including a window nested inside arithmetic. A WHERE
    folded in from a child would then apply before that derivation instead of
    over its output."""
    materialized = {addr for addr, sources in cte.source_map.items() if sources}
    # shared: lineage walked for an earlier column held no window
    seen: set[str] = set()
    for column in cte.output_columns:
        if column.address in materialized:
            continue
        if column.derivation in SENSITIVE_DERIVATIONS:
            return True
        if gather_windows(column.lineage, materialized, seen):
            return True
    return False


def is_filtered_projection(cte: CTE, parent: CTE) -> bool:
    """A WHERE (plus ORDER BY/LIMIT) over a subset of the parent's own
    columns. Folded, the predicate evaluates in the parent's scope, where the
    renderer classifies each atom as WHERE, HAVING, or QUALIFY by what it
    references, so the rows it keeps are the same."""
    if cte.condition is None or not is_projection_shape(cte):
        return False
    if computes_sensitive_derivation(parent) or tests_total_as_rows(cte, parent):
        return False
    parent_outputs = parent.output_lcl
    return all(column.address in parent_outputs for column in cte.output_columns)


def tests_total_as_rows(cte: CTE, parent: CTE) -> bool:
    """A filter on a keyless total's one row that reads none of its aggregates:
    folded, it renders as the parent's WHERE, and the total over no rows is
    still a row where the filter dropped it."""
    if parent.grain.components or not is_grouped_cte(parent) or cte.condition is None:
        return False
    aggregated = {
        c.address for c in parent.output_columns if c.derivation == Derivation.AGGREGATE
    }
    return any(
        not {c.address for c in atom.concept_arguments} & aggregated
        for atom in decompose_condition(cte.condition)
    )


def renders_off_parent_output(
    column: BuildConcept, cte: CTE, parent: CTE, parent_outputs: set[str]
) -> bool:
    """True when `column` is a rename the merged parent renders identically to
    the child: the child renders it as a bare parent-column reference. A
    parent-side source_map binding for the column's own address is
    disqualifying; it wins over the lineage render and can name a raw column
    where the child read a derived one. Lineage-less pseudonym twins never
    fold: candidate recovery re-runs in the parent's richer binding context
    and can settle on a different twin than it did in the child."""
    if parent.source_map.get(column.address):
        return False
    if rename_reference(column) is None:
        return False
    return consumed_parent_column(column, cte, parent) is not None


def folds_as_having(cte: CTE, parent: CTE) -> bool:
    """A consumed filter over a plain grouped parent keeps the same rows there:
    each atom reads columns the parent reads from upstream, or renders as its
    HAVING. Under ROLLUP a WHERE would change the subtotals."""
    if (
        cte.condition is None
        or any(cte.condition.existence_arguments)
        or not is_grouped_cte(parent)
        or parent.grouping_sets is not None
    ):
        return False
    materialized = {a for a, sources in parent.source_map.items() if sources}
    aggregated = parent.rowset_aggregates()
    return all(
        {c.address for c in atom.concept_arguments} <= materialized | aggregated
        for atom in decompose_condition(cte.condition)
    )


def passthrough_renders_from_parent(cte: CTE, parent: CTE) -> bool:
    """Every output the parent doesn't already expose is a rename of one it does."""
    parent_outputs = output_addresses(parent)
    for column in cte.output_columns:
        if column.address in parent_outputs:
            continue
        if not renders_off_parent_output(column, cte, parent, parent_outputs):
            return False
    return True


def has_unsafe_derivations(cte: CTE) -> bool:
    """Check if a CTE derives any concepts that can't be merged into an aggregate.
    A column pulled from upstream is a plain column whatever its derivation."""
    for concept in cte.output_columns:
        if cte.source_map.get(concept.address):
            continue
        if concept.derivation in SENSITIVE_DERIVATIONS:
            return True
        if isinstance(concept.lineage, BuildWindowItem):
            return True
    return False


def has_basic_derivation(cte: CTE) -> bool:
    return any(concept.derivation == Derivation.BASIC for concept in cte.output_columns)


def renders_grain_matched_aggregate(cte: CTE) -> bool:
    """An aggregate rendered by a CTE that does not group is a scalar row
    projection: the dialect uses the single-row forms
    (`AGGREGATE_GRAIN_MATCH_MAP`, `sum(x) -> x`) unless `group_to_grain`.
    ROLLUP / GROUPING SETS are excluded: they render off the CTE's own
    grouping mode, which a fold relocates."""
    if (
        cte.group_to_grain
        or cte.source.source_type == SourceType.GROUP
        or cte.grouping_sets is not None
    ):
        return False
    aggregates = [
        concept
        for concept in cte.output_columns
        if not cte.source_map.get(concept.address)
        and (
            concept.derivation == Derivation.AGGREGATE
            or isinstance(concept.lineage, BuildAggregateWrapper)
        )
    ]
    return bool(aggregates)


def produces_unbound_rowset(cte: CTE, domain_graph: "DomainGraph | None") -> bool:
    """True if `cte` is a rowset node whose rename output backs an unbound
    merge/scoped canonical key: a key with no datasource binding, renderable
    only through this rename. Collapsing folds the rename away and strands the
    key.

    A rowset output that is unaliased (no pseudonyms) or backs a bound key
    (resolvable from its own datasource columns) is safe to fold. With no
    domain graph, any aliased rowset output is treated as unbound."""
    for column in cte.output_columns:
        if not isinstance(column.lineage, BuildRowsetItem):
            continue
        for pseudonym in column.pseudonyms:
            if domain_graph is None or not domain_graph.binding_sources(pseudonym):
                return True
    return False


def unbound_rowset_blocks_merge(
    cte: CTE,
    parent: CTE,
    merge_mode: MergeMode,
    domain_graph: "DomainGraph | None",
) -> bool:
    if merge_mode == MergeMode.PASSTHROUGH and is_grouped_cte(parent):
        return False
    if merge_mode in (MergeMode.PASSTHROUGH, MergeMode.BASIC):
        # An identity fold (every child output address is one the parent
        # already outputs) removes no rename, so every unbound key stays
        # renderable through the parent's own column. TVF union-arm layers
        # (`SELECT x as x` over synthetic concepts whose pseudonyms are never
        # bound) classify as BASIC, so the carve-out covers BASIC too.
        parent_outputs = parent.output_lcl
        if all(c.address in parent_outputs for c in cte.output_columns):
            return False
    return produces_unbound_rowset(cte, domain_graph) or produces_unbound_rowset(
        parent, domain_graph
    )


def grouped_unbound_passthrough_should_wait(
    cte: CTE, domain_graph: "DomainGraph | None"
) -> bool:
    if get_merge_mode(cte) != MergeMode.PASSTHROUGH:
        return False
    parents = cte.dependency_nodes()
    if len(parents) != 1 or not isinstance(parents[0], CTE):
        return False
    parent = parents[0]
    return (
        is_grouped_cte(parent)
        and get_merge_mode(parent) == MergeMode.AGGREGATE
        and bool(parent.dependency_nodes())
        and (
            produces_unbound_rowset(cte, domain_graph)
            or produces_unbound_rowset(parent, domain_graph)
        )
    )


def get_merge_mode(cte: CTE) -> MergeMode | None:
    if cte.group_to_grain or cte.source.source_type == SourceType.GROUP:
        return MergeMode.AGGREGATE
    if cte.source.source_type == SourceType.WINDOW:
        return MergeMode.WINDOW
    if has_basic_derivation(cte) or renders_grain_matched_aggregate(cte):
        return MergeMode.BASIC
    if is_projection_shape(cte):
        return MergeMode.PASSTHROUGH
    return None


def lineage_contains_aggregate(
    concept: BuildConcept, seen: set[str], materialized: Collection[str] = ()
) -> bool:
    """True if `concept`'s lineage tree contains an aggregate the CTE renders
    ITSELF, directly or wrapped in a filter/function/rowset (`sum(x) ? cond`,
    `coalesce(sum(x), 0)`). Folding such a column into an AGGREGATE child's
    `sum(...)` would nest aggregates.

    `materialized` are the addresses the CTE pulls from upstream as plain
    columns; the walk stops at one, because it renders as a column reference
    and nests nothing. Without that bound a projection over a precomputed
    aggregate (`zip_p_count > 10 ? zip`, reading the count out of its parent)
    reads as inline aggregation and blocks a sound fold."""
    if concept.address in seen or concept.address in materialized:
        return False
    seen.add(concept.address)
    lineage = concept.lineage
    if isinstance(lineage, BuildAggregateWrapper):
        return True
    if isinstance(lineage, BuildConceptArgs):
        return any(
            lineage_contains_aggregate(arg, seen, materialized)
            for arg in lineage.concept_arguments
        )
    return False


def parent_is_ineligible(parent: CTE, merge_mode: MergeMode) -> bool:
    if merge_mode == MergeMode.PASSTHROUGH:
        # A passthrough adds no computation, WHERE, or regroup, so no parent
        # shape is unsafe; UNION/RECURSIVE parents are excluded in `optimize`.
        return False
    if merge_mode == MergeMode.AGGREGATE:
        return parent.group_to_grain or parent.source.source_type in (
            SourceType.GROUP,
            SourceType.WINDOW,
            SourceType.SUBSELECT,
        )
    if merge_mode == MergeMode.WINDOW:
        return (
            parent.group_to_grain
            or parent.condition is not None
            or parent.source.source_type
            in (
                SourceType.GROUP,
                SourceType.FILTER,
                SourceType.SUBSELECT,
                SourceType.WINDOW,
            )
        )
    # BASIC: a scalar projection over a GROUP parent folds into the GROUP's
    # SELECT list, but only for the subset `basic_fold_into_group_is_safe`
    # admits (checked in `optimize`). WINDOW/SUBSELECT/UNNEST parents cannot
    # absorb a downstream row projection without changing row shape.
    return parent.source.source_type in (
        SourceType.WINDOW,
        SourceType.SUBSELECT,
        SourceType.UNNEST,
    )


def basic_fold_into_group_is_safe(parent: CTE, cte: CTE) -> bool:
    """Gate the BASIC-into-GROUP fold to the provably row-preserving subset.

    GROUP BY renders solely from ``parent.group_concepts``, which the BASIC
    merge path leaves untouched, and a BASIC child never regroups. The
    remaining requirement is that every output the child derives locally is a
    scalar row projection over the parent's grain keys and aggregates:
    aggregate / window / unnest / recursive columns the child computes anew
    cannot ride in the parent's GROUP BY select. The same column kinds merely
    passed through from the parent are already computed there and are fine.
    A stored partial the parent rolls up renders as its aggregate, so a child
    column reading one stays apart: folded, it nests in the column's own
    grouping render (`max(CASE WHEN max(hi) ...)`)."""
    parent_outputs = parent.output_lcl
    rolled = {c.address for c in parent.rollup_concepts}
    for column in cte.output_columns:
        if column.address in parent_outputs:
            continue
        if rolled and any(a.address in rolled for a in column.concept_arguments):
            return False
        if (
            column.derivation in SENSITIVE_DERIVATIONS
            or column.derivation == Derivation.AGGREGATE
        ):
            return False
        if isinstance(column.lineage, (BuildAggregateWrapper, BuildWindowItem)):
            return False
    return True


def child_has_merge_blockers(cte: CTE, merge_mode: MergeMode) -> bool:
    if merge_mode == MergeMode.WINDOW and cte.condition is not None:
        return True
    # a fold would move the grouping sets onto the parent's rows
    return merge_mode == MergeMode.AGGREGATE and cte.grouping_sets is not None


def aggregate_inputs(cte: CTE) -> set[str]:
    """Every address the aggregates `cte` computes itself read, through
    filters and expressions (`count(species ? n > 0)` reads `n`)."""
    out: set[str] = set()
    stack = [
        arg
        for column in cte.output_columns
        if not cte.source_map.get(column.address)
        and column.lineage is not None
        and (
            column.derivation == Derivation.AGGREGATE
            or isinstance(column.lineage, BuildAggregateWrapper)
        )
        for arg in column.lineage.concept_arguments
    ]
    while stack:
        concept = stack.pop()
        if concept.address in out:
            continue
        out.add(concept.address)
        if concept.lineage is not None:
            stack.extend(concept.lineage.concept_arguments)
    return out


def apply_child_merge(parent: CTE, cte: CTE, merge_mode: MergeMode) -> None:
    for column in cte.output_columns:
        if column not in parent.output_columns:
            # A rename consumed as a bare parent-column reference is pinned to
            # the consumed object so its render cannot drift to another
            # same-address variant (see rebind_rename_to_consumed).
            consumed = (
                consumed_parent_column(column, cte, parent)
                if rename_reference(column) is not None
                else None
            )
            # a passthrough of the parent's own rename reads itself
            if consumed is not None and consumed.address != column.address:
                column = rebind_rename_to_consumed(column, consumed)
            if not append_new(parent.output_columns, column):
                continue
            # The child derives this column over the parent's rows. A column
            # of the same address the parent's own inputs expose is the value
            # BELOW the parent (a rename of a ROLLUP key computed before the
            # pass), so the folded column keeps rendering from its lineage.
            # So is a set of the same address the parent only reads by a
            # subselect (the WHERE's `k in (k ? c)` under the select's own).
            if not cte.source_map.get(column.address) and (
                merge_mode == MergeMode.BASIC
                or column.address in parent.existence_source_map
            ):
                parent.source_map[column.address] = []
    # so is an aggregate's input the child computes and no longer shows
    # (`count(k ? c)` once its group folded into the child)
    for address, sources in cte.source_map.items():
        if not sources and address in parent.existence_source_map:
            parent.source_map[address] = []

    carry_child_state(parent, cte)
    # a re-aggregate the child computed reads its partial where the parent does
    for address, partial in cte.partial_sources.items():
        parent.source_map[address] = list(parent.source_map.get(partial.address, []))

    # AND-combine the child's WHERE into the parent. For AGGREGATE merges the
    # child's condition is the pre-aggregation WHERE and the parent becomes the
    # aggregate, so its WHERE carries the predicate forward. WINDOW merges with
    # a conditioned child are blocked by `child_has_merge_blockers`; a
    # conditioned BASIC child arrives through the filtered-projection branch.
    # Dedup on AND-atoms so a chain of merges cannot re-stamp `H AND H AND H`.
    if cte.condition is not None:
        parent.condition = append_condition(parent.condition, cte.condition)

    if merge_mode == MergeMode.AGGREGATE:
        # Keep only columns the child exposes; everything else is rolled up.
        parent.output_columns = assume_unique(
            [
                column
                for column in parent.output_columns
                if column.address in cte.output_lcl
            ]
        )
        parent.grain = cte.grain
        # The child's re-sum of a summary column now runs over the parent's
        # rows, and so does the parent's, except one an aggregate the child
        # computes reads: that is the aggregate's input, already at the
        # child's input grain, and re-summing it there would nest them. Nor
        # is a value the child groups by: it is a key of the child's rows.
        kept = aggregate_inputs(cte) | cte.grain.components
        parent.rollup_concepts = unique(
            cte.rollup_concepts
            + [r for r in parent.rollup_concepts if r.address not in kept],
            "address",
        )
        parent.regroup(True)
    elif merge_mode == MergeMode.WINDOW:
        # The parent's intermediate columns may still be referenced by window
        # expressions, so extend without pruning.
        parent.source.source_type = SourceType.WINDOW
    # BASIC / PASSTHROUGH keep the parent's source_type; HideUnusedConcepts
    # prunes later.


def inherit_hidden(parent: CTE, cte: CTE) -> None:
    """The merged CTE answers only the child's consumers: it shows what the
    child showed, and a column the child hid (its consumers read none of it,
    so its inputs may be pruned above) stays hidden."""
    shown = {c.address for c in cte.output_columns} - cte.hidden_concepts
    parent.hidden_concepts = (parent.hidden_concepts - shown) | cte.hidden_concepts


class CollapseSingleParent(OptimizationRule):
    """Collapse a child CTE into its single parent, eliminating a subquery.

    The parent must be consumed only by this child (a rename-only projection
    is the exception), derive no unsafe derivations, and be a shape the
    child's ``MergeMode`` can fold into.
    """

    def __init__(
        self,
        domain_graph: "DomainGraph | None" = None,
        passthrough_only: bool = False,
    ) -> None:
        super().__init__()
        self.domain_graph = domain_graph
        # A bare passthrough is pure noise regardless of aggregate merging, so
        # it collapses even when the merge_aggregate config gating the full
        # rule is off.
        self.passthrough_only = passthrough_only

    def optimize(
        self, cte: CTE | UnionCTE, inverse_map: dict[str, list[CTE | UnionCTE]]
    ) -> tuple[bool, MergedCTEMap | None]:
        if isinstance(cte, (UnionCTE, RecursiveCTE)):
            return False, None

        if cte.joins:
            return False, None

        merge_mode = self._child_merge_mode(cte)
        if merge_mode is None:
            return False, None
        parent = self._single_parent(cte)
        if parent is None:
            return False, None
        filtered = self._filtered_projection_mode(cte, parent, merge_mode, inverse_map)
        if filtered is None:
            return False, None
        merge_mode, filtered_projection = filtered
        if not self._parent_admits(cte, parent, merge_mode):
            return False, None
        if self._consumer_reads_parent(cte, parent, inverse_map):
            return False, None
        shared_mode = self._shared_parent_mode(cte, parent, merge_mode, inverse_map)
        if shared_mode is None:
            return False, None
        merge_mode = shared_mode
        if not self._derivations_admit(cte, parent, merge_mode, filtered_projection):
            return False, None
        parent_outputs = parent.output_lcl
        if self._strands_pseudonym_rename(cte, parent, parent_outputs):
            return False, None
        if merge_mode == MergeMode.AGGREGATE and self._aggregate_fold_nests(
            cte, parent, parent_outputs
        ):
            return False, None
        if self._fold_bloats(cte, parent):
            return False, None

        self.log(
            f"Collapsing {merge_mode.value} CTE {cte.name} into parent {parent.name} ({parent.source.source_type})."
        )

        sole_consumer = all(
            c.name == cte.name for c in inverse_map.get(parent.name, [])
        )
        apply_child_merge(parent, cte, merge_mode)
        if sole_consumer:
            inherit_hidden(parent, cte)
        repoint_consumers(cte, parent, inverse_map)

        return True, {cte.name: parent.name}

    def _fold_bloats(self, cte: CTE, parent: CTE) -> bool:
        # An engine plans SQL in time proportional to its size and gains
        # nothing per row from the fold, so a fold that repeats a computed
        # column's expression at every read stays a CTE.
        growth = fold_growth(cte, parent)
        if growth <= CONFIG.optimizations.fold_growth_budget:
            return False
        self.log(
            f"Folding {cte.name} into {parent.name} repeats {growth} "
            "terms of computed columns, skipping"
        )
        return True

    def _child_merge_mode(self, cte: CTE) -> MergeMode | None:
        """The child's merge mode, or None when the child alone rules out a fold."""
        merge_mode = get_merge_mode(cte)
        if merge_mode is None:
            self.debug(
                f"CTE {cte.name} matches no merge mode "
                f"(source {cte.source.source_type}, group_to_grain "
                f"{cte.group_to_grain}), skipping"
            )
            return None

        if self.passthrough_only and (
            merge_mode != MergeMode.PASSTHROUGH or cte.condition is not None
        ):
            return None

        if child_has_merge_blockers(cte, merge_mode):
            self.debug(f"CTE {cte.name} has child-specific merge blockers, skipping")
            return None
        return merge_mode

    def _single_parent(self, cte: CTE) -> CTE | None:
        parents = cte.dependency_nodes()
        if not parents:
            return None

        if len(parents) != 1:
            self.debug(f"CTE {cte.name} has multiple parents, skipping")
            return None

        parent = parents[0]
        if cte.base_alias != parent.safe_identifier:
            self.debug(
                f"CTE {cte.name} base alias {cte.base_alias} does not match parent {parent.safe_identifier}, skipping"
            )
            return None
        if isinstance(parent, (UnionCTE, RecursiveCTE)):
            self.debug(f"Parent {parent.name} is union/recursive, skipping")
            return None
        return parent

    def _filtered_projection_mode(
        self,
        cte: CTE,
        parent: CTE,
        merge_mode: MergeMode,
        inverse_map: dict[str, list[CTE | UnionCTE]],
    ) -> tuple[MergeMode, bool] | None:
        """The mode and whether the child folds as a filtered projection, or
        None for a filter that stays."""
        # A row-shape child with a WHERE folds only when it is the statement's
        # final projection (no consumer) over a subset of the parent's own
        # columns. A consumed filter is predicate pushdown's job, whose guards
        # cover null-extension and union parents; a BASIC child computing its
        # own columns under a WHERE stays.
        if cte.condition is None or merge_mode not in (
            MergeMode.BASIC,
            MergeMode.PASSTHROUGH,
        ):
            return merge_mode, False
        # consumed, it folds only into a grouped parent it alone reads:
        # there the WHERE becomes the parent's HAVING, on the same rows
        consumed = bool(inverse_map.get(cte.name)) and not (
            is_sole_consumer(cte, parent, inverse_map) and folds_as_having(cte, parent)
        )
        if consumed or not is_filtered_projection(cte, parent):
            self.debug(f"CTE {cte.name} is a consumed or local filter, skipping")
            return None
        return MergeMode.PASSTHROUGH, True

    def _parent_admits(self, cte: CTE, parent: CTE, merge_mode: MergeMode) -> bool:
        # A limited parent is an opaque boundary: folding the child's shape
        # into it moves work below the limit. A limited child is fine, LIMIT
        # evaluates last and `apply_child_merge` carries it across.
        if parent.limit is not None:
            self.debug(f"Parent {parent.name} carries a row limit, skipping")
            return False
        if parent_is_ineligible(parent, merge_mode):
            self.debug(
                f"Parent {parent.name} is ineligible type {parent.source.source_type}, skipping"
            )
            return False
        if merge_mode == MergeMode.AGGREGATE and prune_strands_pseudonym_twin(
            parent, cte.output_columns
        ):
            self.debug(
                f"AGGREGATE fold of {cte.name} would prune a pseudonym twin "
                f"{parent.name} renders a kept column through, skipping"
            )
            return False
        if (
            merge_mode == MergeMode.BASIC
            and is_grouped_cte(parent)
            and not basic_fold_into_group_is_safe(parent, cte)
        ):
            self.debug(
                f"BASIC fold of {cte.name} into GROUP parent {parent.name} is "
                "not row-preserving (grain change or non-scalar output), skipping"
            )
            return False
        if merge_mode == MergeMode.PASSTHROUGH and not passthrough_renders_from_parent(
            cte, parent
        ):
            # The child renders a column the parent neither exposes nor can
            # express as a rename, so folding would drop it.
            self.debug(
                f"Passthrough {cte.name} renders a column absent from parent "
                f"{parent.name}, skipping"
            )
            return False
        # An existence subselect must read from a CTE other than its host, in
        # either direction: a child exists() over the parent would reference
        # the CTE it lives in, and a parent exists() over the child would be
        # repointed to name the parent itself.
        if existence_linked(cte, parent):
            self.debug(
                f"CTE {cte.name} and parent {parent.name} are linked by an "
                "existence reference; merging would self-reference, skipping"
            )
            return False
        return True

    def _consumer_reads_parent(
        self, cte: CTE, parent: CTE, inverse_map: dict[str, list[CTE | UnionCTE]]
    ) -> bool:
        # A consumer that already reads the parent, as a CTE or as a table it
        # inlined, would hold the parent twice under one name after the repoint.
        if any(
            parent.name
            in {d.name for d in consumer.dependency_nodes(include_inlined=True)}
            for consumer in inverse_map.get(cte.name, [])
            if isinstance(consumer, CTE)
        ):
            self.debug(
                f"A consumer of {cte.name} already reads {parent.name}, skipping"
            )
            return True
        return False

    def _shared_parent_mode(
        self,
        cte: CTE,
        parent: CTE,
        merge_mode: MergeMode,
        inverse_map: dict[str, list[CTE | UnionCTE]],
    ) -> MergeMode | None:
        # A shared parent only accepts a rename-only projection, whose fold
        # merely appends output columns (no condition, regroup, or joins) and
        # leaves the other consumers unaffected. That covers PASSTHROUGH and
        # BASIC CTEs whose only local computation is aliasing. A limited child
        # is excluded: its LIMIT on a shared parent would truncate siblings.
        if is_sole_consumer(cte, parent, inverse_map):
            return merge_mode
        rename_only = (
            merge_mode in (MergeMode.PASSTHROUGH, MergeMode.BASIC)
            and cte.limit is None
            and is_passthrough_projection(cte)
            and passthrough_renders_from_parent(cte, parent)
        )
        if not rename_only:
            self.debug(f"Parent {parent.name} has multiple children, skipping")
            return None
        return MergeMode.PASSTHROUGH

    def _derivations_admit(
        self, cte: CTE, parent: CTE, merge_mode: MergeMode, filtered_projection: bool
    ) -> bool:
        # A filtered projection only needs the parent's local window/unnest
        # columns ruled out (done in `is_filtered_projection`): its WHERE
        # cannot disturb a window the parent merely carries from upstream.
        if not filtered_projection and has_unsafe_derivations(parent):
            self.log(f"Parent {parent.name} has unsafe derivations, skipping")
            return False

        # A rowset node whose rename backs an unbound merge/scoped key must
        # stay: collapsing strands the key.
        if unbound_rowset_blocks_merge(cte, parent, merge_mode, self.domain_graph):
            self.debug(
                f"CTE {cte.name} or parent {parent.name} is a rowset node backing "
                "an unbound key, skipping"
            )
            return False
        return True

    def _strands_pseudonym_rename(
        self, cte: CTE, parent: CTE, parent_outputs: LooseBuildConceptList
    ) -> bool:
        # A source_map entry pointing at the parent under an address the parent
        # does not itself output is a pseudonym rename (a merge node exposing a
        # canonical key from a side that materializes its pseudonym). That
        # mapping exists only in this CTE's source_map; `apply_child_merge`
        # does not carry it, and a lineage-less key has no local derivation to
        # fall back on, so the collapsed CTE could never render the address.
        renders_from_lineage = {
            column.address
            for column in cte.output_columns
            if renders_off_parent_output(column, cte, parent, set(parent_outputs))
        }
        for address, sources in cte.source_map.items():
            if (
                parent.name in sources
                and address not in parent_outputs
                # A rename whose referent the parent exposes renders from
                # lineage after the fold and needs no source_map entry.
                and address not in renders_from_lineage
                # A re-aggregate reads its partial, which the parent outputs
                # and `apply_child_merge` rebinds.
                and not (
                    (partial := cte.partial_sources.get(address)) is not None
                    and partial.address in parent_outputs
                )
            ):
                self.log(
                    f"CTE {cte.name} sources {address} from parent {parent.name} "
                    "under a pseudonym rename the merge cannot carry, skipping"
                )
                return True
        return False

    def _aggregate_fold_nests(
        self, cte: CTE, parent: CTE, parent_outputs: LooseBuildConceptList
    ) -> bool:
        # A parent column rendered inline (no source_map entry) whose
        # lineage contains an aggregate the parent also renders itself
        # would fold inside the child's `sum(...)`, producing illegal
        # nested aggregates. An aggregate the parent reads from its own
        # parent renders as a column reference and nests nothing.
        materialized = {
            address for address, sources in parent.source_map.items() if sources
        }
        for x in parent.output_columns:
            if lineage_contains_aggregate(x, set(), materialized):
                self.log(
                    f"Parent {parent.name} renders inline aggregate {x.address}, skipping"
                )
                return True
        # An aggregate argument renders inside the merged CTE by lineage
        # re-derivation; it is not an output, so the rename rebind cannot
        # pin it. A ROWSET boundary re-exposure re-derived in the parent's
        # context can settle on a different, unrenderable same-address
        # twin, so the boundary CTE that materializes it must stay.
        for column in cte.output_columns:
            for arg in column.concept_arguments:
                if (
                    arg.derivation == Derivation.ROWSET
                    and arg.address not in parent_outputs
                ):
                    self.log(
                        f"Aggregate argument {arg.address} of {column.address} "
                        f"is a rowset re-exposure parent {parent.name} does "
                        "not output, skipping"
                    )
                    return True
        return False
