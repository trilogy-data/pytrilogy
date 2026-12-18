from collections import Counter
from typing import TypeGuard

from trilogy.core.enums import Derivation, Purpose
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.condition_utility import membership_set_addresses
from trilogy.core.models.build.functions import BuildAggregateWrapper
from trilogy.core.models.build.rowsets import handle_content
from trilogy.core.models.execute.cte import CTE, UnionCTE
from trilogy.core.models.execute.filters import collapses_at
from trilogy.core.models.execute.joins import Join
from trilogy.core.models.execute.recursive_cte import RecursiveCTE
from trilogy.core.optimizations.base_optimization import MergedCTEMap, OptimizationRule
from trilogy.core.optimizations.render_probe import render_cte_used_map
from trilogy.core.optimizations.utils import (
    SENSITIVE_DERIVATIONS,
    carry_child_state,
    existence_linked,
    is_grouped_cte,
    is_sole_consumer,
    output_addresses,
    prune_strands_pseudonym_twin,
    repoint_consumers,
)
from trilogy.core.processing.grain_utility import rows_identity_at
from trilogy.utility import append_new, assume_unique

# The child must be pure scalar transforms so its GROUP BY is vacuous
# relative to the parent.
CHILD_INELIGIBLE_DERIVATIONS = SENSITIVE_DERIVATIONS | {Derivation.AGGREGATE}


def _aggregate_inputs(concept: BuildConcept) -> list[BuildConcept]:
    """The concepts an aggregate column reads, unwrapping rowset items. A rowset
    concept over `sum(x)` reports ROWSET derivation and wraps the real aggregate."""
    lineage = concept.lineage
    if (content := handle_content(concept)) is not None:
        if content.address != concept.address:
            return _aggregate_inputs(content)
        return []
    if isinstance(lineage, BuildAggregateWrapper):
        return list(lineage.function.concept_arguments)
    return []


def _drops_dedup_measure(cte: CTE, parent: CTE) -> bool:
    """True when a child aggregate would coarsen past a non-aggregate parent's
    GROUP BY that deduplicates on the very measure being aggregated.

    A non-aggregate parent GROUP BY keyed by real keys is a vacuous DISTINCT
    and safe to fold into. When the parent's grain folds in a non-key measure
    and the child aggregates that measure, dropping the parent's group
    double-counts the rows the dedup collapsed. Aggregating a parent-grain key
    stays safe (the key is already unique), so only non-key grain components
    trip this."""
    parent_grain = set(parent.grain.components)
    for column in cte.output_columns:
        for arg in _aggregate_inputs(column):
            if arg.address in parent_grain and arg.purpose != Purpose.KEY:
                return True
    return False


def _drops_planned_collapse(cte: CTE, parent: CTE) -> bool:
    """The parent collapses a filter to its grain (`MAX(CASE ...)`) that the
    child's grain would not: the fused CTE carries the parent's stamp
    (`CTE.collapsed_filters`) to a grain that drops the filter's keys, where
    the collapse answers one value for many rows."""
    grain = set(cte.grain.components)
    return any(
        parent.filter_collapses_to_grain(c) and not collapses_at(c, grain)
        for c in parent.output_columns
    )


def _restamped_collapses(cte: CTE, parent: CTE) -> frozenset[str]:
    """The merged CTE's collapses at the child's grain: the child's own, and
    the parent's that still collapse there. One that does not passed
    `_drops_planned_collapse` elided, every row passing its predicate, so it is
    a group key; kept, the stamp outlived the WHERE that elided it, which
    pushdown can move below, and the filter collapsed at its own grain to one
    row (`Filters.set_dedup_keeps_its_group`, 539591)."""
    grain = set(cte.grain.components)
    kept = {
        c.address
        for c in parent.output_columns
        if c.address in parent.collapsed and collapses_at(c, grain)
    }
    return frozenset(kept) | cte.collapsed


def _is_child_ineligible(concept: BuildConcept, cte: CTE, parent: CTE) -> bool:
    if concept.derivation not in CHILD_INELIGIBLE_DERIVATIONS:
        return False
    return cte.source_map.get(concept.address) != [parent.name]


def _identity_group_single_use_aggregate(cte: CTE, parent: CTE) -> bool:
    """Whether `parent` is an identity grouping safe to fuse into `cte`."""
    if not parent.source.datasources:
        return False
    right_ids = {
        source.identifier
        for join in parent.joins
        if isinstance(join, Join)
        for source in (join.right.source, join.right.source.base_datasource)
        if source is not None
    }
    roots = [
        source
        for source in parent.source.datasources
        if source.identifier not in right_ids
    ]
    # the planner's identity proof (`is_identity_group`); a declared grain
    # alone is not one (a list's repeated element pairs its row twice)
    if len(roots) != 1 or not rows_identity_at(roots[0], parent.joins, parent.grain):
        return False
    parent_outputs = output_addresses(parent)
    input_counts: Counter[str] = Counter()
    for concept in cte.output_columns:
        if concept.derivation != Derivation.AGGREGATE:
            continue
        inputs = _aggregate_inputs(concept)
        if not inputs or any(arg.address not in parent_outputs for arg in inputs):
            return False
        input_counts.update(arg.address for arg in inputs)
    return bool(input_counts) and max(input_counts.values()) == 1


def _active_parent_ctes(cte: CTE) -> list[CTE | UnionCTE]:
    parents = cte.dependency_nodes()
    # Every path below falls back to `parents`; skip the render.
    if len(parents) < 2:
        return parents
    referenced = set(render_cte_used_map(cte))
    active = [parent for parent in parents if parent.name in referenced]
    if active:
        return active
    referenced = {
        source
        for source_list in [
            *cte.source_map.values(),
            *cte.existence_source_map.values(),
        ]
        for source in source_list
    }
    active = [parent for parent in parents if parent.name in referenced]
    return active or parents


def _groups_alone(cte: CTE | UnionCTE) -> TypeGuard[CTE]:
    """A plain CTE that only groups: no join, no WHERE to carry."""
    if isinstance(cte, (UnionCTE, RecursiveCTE)):
        return False
    return not cte.joins and not cte.condition and is_grouped_cte(cte)


def _child_columns_fold(cte: CTE, parent: CTE) -> bool:
    identity_aggregate_fold = _identity_group_single_use_aggregate(cte, parent)
    return not any(
        _is_child_ineligible(concept, cte, parent)
        and not (identity_aggregate_fold and concept.derivation == Derivation.AGGREGATE)
        for concept in cte.output_columns
    )


def _parent_has_aggregate(parent: CTE) -> bool:
    """Whether the parent computes an aggregate, so its GROUP BY holds. A value
    over an aggregate the parent computes (`sum(a) * sum(b)`) holds it as much
    as the aggregate does."""
    rollups = {c.address for c in parent.rollup_concepts}
    return any(
        concept.derivation == Derivation.AGGREGATE
        or (
            concept.derivation == Derivation.BASIC
            and parent._has_local_aggregate(concept, rollups)
        )
        for concept in parent.output_columns
    )


def _keeps_parent_grain(cte: CTE, parent: CTE) -> bool:
    """Whether the child's grain covers the parent's, compared via
    equivalent_addresses so aliased keys count as equal."""
    child_grain_addresses: set[str] = set()
    for column in cte.output_columns:
        if column.address in cte.grain.components:
            child_grain_addresses.update(column.equivalent_addresses)
    return all(
        component in child_grain_addresses for component in parent.grain.components
    )


def _fuse_into_parent(
    cte: CTE, parent: CTE, inverse_map: dict[str, list[CTE | UnionCTE]]
) -> None:
    # An empty source_map entry makes the renderer compute the expression
    # from concept lineage.
    for x in cte.output_columns:
        append_new(parent.output_columns, x)
        if x.address not in parent.source_map:
            parent.source_map[x.address] = []

    collapsed = _restamped_collapses(cte, parent)
    carry_child_state(parent, cte)
    parent.collapsed_filters = collapsed

    # The child's output_columns already carry the hidden group-by keys,
    # so the GROUP BY survives the swap.
    cte_output_addresses = output_addresses(cte)
    parent.output_columns = assume_unique(
        [x for x in parent.output_columns if x.address in cte_output_addresses]
    )
    parent.grain = cte.grain
    parent.hidden_concepts = parent.hidden_concepts.union(cte.hidden_concepts)

    repoint_consumers(cte, parent, inverse_map)


class MergeIrrelevantGroupBy(OptimizationRule):
    """Merge a GROUP BY CTE into its parent GROUP BY CTE when the grouping is redundant.

    When a CTE groups by keys that are all functionally determined by its parent's
    grain, the GROUP BY adds no new deduplication. We fold the child's computed columns
    into the parent, replace the parent's grain/output with the child's (coarser) grain,
    and eliminate the child CTE.
    """

    def __init__(self) -> None:
        super().__init__()
        self.completed: set[str] = set()

    def optimize(
        self, cte: CTE | UnionCTE, inverse_map: dict[str, list[CTE | UnionCTE]]
    ) -> tuple[bool, MergedCTEMap | None]:
        if not _groups_alone(cte) or cte.name in self.completed:
            return False, None
        parent = self._grouped_parent(cte)
        if parent is None:
            return False, None
        if self._link_blocked(cte, parent, inverse_map):
            return False, None
        if not _child_columns_fold(cte, parent):
            return False, None
        if any(c.derivation in SENSITIVE_DERIVATIONS for c in parent.output_columns):
            return False, None
        if self._columns_blocked(cte, parent):
            return False, None

        self.log(f"Merging  group-by {cte.name} into irrelevant parent {parent.name}")
        _fuse_into_parent(cte, parent, inverse_map)
        self.completed.add(cte.name)
        self.completed.add(parent.name)
        return True, {cte.name: parent.name}

    def _grouped_parent(self, cte: CTE) -> CTE | None:
        """The one grouped parent `cte` reads, narrowing its parents to it."""
        active_parents = _active_parent_ctes(cte)
        if len(active_parents) != 1:
            return None
        cte.parent_ctes = assume_unique(active_parents)
        parent = active_parents[0]
        if cte.base_alias != parent.safe_identifier:
            self.debug(
                f"CTE {cte.name} base alias {cte.base_alias} != parent {parent.safe_identifier}, skipping"
            )
            return None
        if isinstance(parent, (UnionCTE, RecursiveCTE)):
            return None
        # A limited parent is an opaque boundary (fusing the child's group into
        # it would re-aggregate below the limit); a limited child is fine, its
        # limit transfers to the merged CTE below.
        if parent.limit is not None:
            return None
        if not is_grouped_cte(parent):
            return None
        return parent

    def _link_blocked(
        self, cte: CTE, parent: CTE, inverse_map: dict[str, list[CTE | UnionCTE]]
    ) -> bool:
        if not is_sole_consumer(cte, parent, inverse_map):
            self.debug(f"Parent {parent.name} has multiple children, skipping")
            return True
        # An existence subselect must read from a CTE other than its host;
        # merging either side of an existence link makes the exists()
        # reference the CTE it renders in (or a dropped name).
        if existence_linked(cte, parent):
            self.debug(
                f"CTE {cte.name} and parent {parent.name} are linked by an "
                "existence reference; merging would self-reference, skipping"
            )
            return True
        # a set column the parent also reads as a set (`x in S` beside the
        # HAVING's `S` over the kept rows) would render off that set's feeder
        if output_addresses(cte) & membership_set_addresses(parent.condition):
            self.debug(
                f"CTE {cte.name} outputs a set {parent.name} reads as a membership, "
                "skipping"
            )
            return True
        return False

    def _columns_blocked(self, cte: CTE, parent: CTE) -> bool:
        parent_has_aggregate = _parent_has_aggregate(parent)
        if prune_strands_pseudonym_twin(parent, cte.output_columns):
            self.debug(
                f"Merging {cte.name} would prune a pseudonym twin {parent.name} "
                "renders a kept column through, skipping"
            )
            return True
        if _drops_planned_collapse(cte, parent):
            self.debug(
                f"CTE {cte.name}'s grain drops a filter {parent.name} collapses, skipping"
            )
            return True
        if not parent_has_aggregate and _drops_dedup_measure(cte, parent):
            self.debug(
                f"CTE {cte.name} aggregates a measure {parent.name} deduplicates on, skipping"
            )
            return True
        # When the parent computes aggregates its GROUP BY grain matters: the
        # child must preserve it.
        return parent_has_aggregate and not _keeps_parent_grain(cte, parent)
