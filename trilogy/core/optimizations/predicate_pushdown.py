from collections.abc import Mapping
from dataclasses import dataclass

from trilogy.core.enums import (
    Derivation,
    JoinType,
    SetOperator,
    SourceType,
)
from trilogy.core.models.build import (
    BuildComparison,
    BuildConceptArgs,
    BuildConditional,
    BuildDatasource,
    BuildParenthetical,
    BuildWindowItem,
    and_atoms,
)
from trilogy.core.models.execute import (
    CTE,
    DatasourceCTE,
    Join,
    RecursiveCTE,
    UnionCTE,
)
from trilogy.core.optimizations.atom_contract import (
    register_remover,
    removable,
)
from trilogy.core.optimizations.base_optimization import MergedCTEMap, OptimizationRule
from trilogy.core.optimizations.utils import (
    ROW_RESHAPING_SOURCE_TYPES,
    append_condition,
    condition_contains_atom,
    null_padded_nodes,
    output_addresses,
    propagate_existence_sources,
    reaches,
    strip_condition_atom,
    zero_filled_reads,
)
from trilogy.core.processing.condition_utility import (
    combine_condition_atoms,
    condition_proves_non_null,
    condition_value_implies,
    conditions_mutually_exclusive,
    gather_windows,
    is_scalar_condition,
    membership_set_addresses,
)
from trilogy.core.processing.utility import equivalent_addresses
from trilogy.utility import assume_unique, unique


def _predicate_safe_past_null_extension(
    candidate: BuildComparison | BuildConditional | BuildParenthetical,
    cte: CTE | UnionCTE,
    parent_cte: CTE | UnionCTE,
) -> bool:
    """A predicate that NULL operands can satisfy (`x IS NULL`, null-defaulted
    coalesce forms) may hold at this CTE precisely because an outer join
    null-extended the parent's columns: a presence probe's `IS NULL` is true
    exactly on the rows the parent contributed nothing to. Evaluated inside
    the parent it reads real rows instead and inverts meaning. Only
    null-rejecting predicates commute with a null-extending join: rows they
    keep must have real parent values, so pre- and post-join filtering agree."""
    # `null_padded_nodes` also names the implicit left of a RIGHT/FULL join:
    # the FROM base and every side joined before it.
    if not isinstance(cte, CTE) or not _parent_nullable_in_cte(cte, parent_cte.name):
        return True
    # a COUNT this CTE coalesces to 0 (`zero_fills_count`) is accepted by
    # `count = 0` on the very rows the join padded
    proven = condition_proves_non_null(candidate) - zero_filled_reads(cte, candidate)
    return {x.address for x in candidate.row_arguments} <= proven


def _feeds_another_set(
    address: str, feeders: Mapping[str, list[str]], parent: CTE | UnionCTE
) -> bool:
    """One set address can name two sets: the WHERE's reads every row, a
    select target's or the HAVING's the rows the WHERE kept
    (`SelectGrain.select_set_reads_kept_rows`). A parent stating a membership
    over the other feeder neither applies the consumer's nor may adopt it."""
    ours = feeders.get(address)
    theirs = parent.existence_source_map.get(address)
    return ours is not None and theirs is not None and set(ours) != set(theirs)


def _promotion_would_cycle(
    target: CTE | UnionCTE, sources: list[CTE | UnionCTE]
) -> bool:
    """True if making ``target`` depend on any of ``sources`` closes a cycle.

    Promoting an existence source adds a ``target -> source`` edge. If a source
    already transitively depends on ``target`` (two existence filters on the
    same concept pushing into each other's producers), the new edge makes the
    CTE graph cyclic and ``reorder_ctes`` cannot sort it.
    """
    return any(reaches(s, target.name) for s in sources)


def _consumer_outer_joins_union(consumer: CTE | UnionCTE, union: UnionCTE) -> bool:
    """True if ``consumer`` references ``union`` on the nullable side of an
    outer join; pushing predicates into the union branches there changes
    which rows survive the join. That side is the right of a LEFT/FULL, and
    of a RIGHT/FULL everything before it, the FROM base included
    (`null_padded_nodes`)."""
    if not isinstance(consumer, CTE):
        return True
    return any(node.name == union.name for node in null_padded_nodes(consumer))


def _branch_constraint_implies(branch: CTE | UnionCTE, condition) -> bool:
    """True if the branch's base_datasource ``non_partial_for`` constraint
    value-implies the condition, so it is tautologically true on rows from
    this branch (a datasource ``complete where channel='CATALOG'`` makes a
    pushed ``channel in ('WEB','CATALOG')`` redundant there)."""
    if not isinstance(branch, CTE):
        return False
    base = branch.source.base_datasource
    if not isinstance(base, BuildDatasource) or base.non_partial_for is None:
        return False
    return condition_value_implies(base.non_partial_for.conditional, condition)


def _parent_covers_condition(
    parent: CTE | UnionCTE,
    condition,
    feeders: Mapping[str, list[str]] | None = None,
) -> bool:
    """True if the consumer's ``condition`` is implied by ``parent``.

    A UnionCTE has no top-level condition, so every branch's condition (or
    its base datasource's ``non_partial_for`` constraint) must cover the atom.
    """
    if isinstance(parent, UnionCTE):
        if not parent.internal_ctes:
            return False
        return all(
            condition_contains_atom(condition, branch.condition)
            or _branch_constraint_implies(branch, condition)
            for branch in parent.internal_ctes
        )
    if condition_contains_atom(condition, parent.condition):
        return not feeders or not any(
            _feeds_another_set(a.address, feeders, parent)
            for group in (
                condition.existence_arguments
                if isinstance(condition, BuildConceptArgs)
                else []
            )
            for a in group
        )
    # Transitive hop: the parent may merely pass through rows an ancestor
    # already filtered (a join CTE reading a HAVING-filtered group). Every
    # source of every referenced column must be a covering, non-NULL-padded
    # ancestor, and one: values read off two ancestors met on a row neither
    # tested (`min(x) by city` off one group, `min(x) by species` off another,
    # paired by an ungated row stream: `Filters.paired_values_passed_apart`).
    if not isinstance(condition, BuildConceptArgs):
        return False
    grandparents = {p.name: p for p in parent.dependency_nodes()}
    needed: set[str] = set()
    for c in condition.row_arguments:
        sources = parent.source_map.get(c.address)
        if not sources or not all(s in grandparents for s in sources):
            return False
        needed.update(sources)
    if len(needed) != 1:
        return False
    return all(
        not _parent_nullable_in_cte(parent, name)
        and _parent_covers_condition(grandparents[name], condition, feeders)
        for name in needed
    )


def _parent_holds_the_same_concepts(candidate: BuildConceptArgs, parent: CTE) -> bool:
    """Every concept the predicate reads is the parent's concept of that
    address, not only a namesake: a select-pinned value is not the column
    persisting it at its own grain (`grain_pin`)."""
    held = {c.address: c.canonical_address for c in parent.output_columns}
    if parent.is_root_datasource and parent.source.base_datasource is not None:
        for c in parent.source.base_datasource.output_concepts:
            held.setdefault(c.address, c.canonical_address)
    return all(
        held.get(x.address, x.canonical_address) == x.canonical_address
        for x in candidate.row_arguments
    )


def _parent_holds_partial(
    candidate: BuildConceptArgs,
    parent: CTE,
    inverse_map: dict[str, list[CTE | UnionCTE]],
) -> bool:
    """A child of `parent` re-aggregates a column the predicate reads under
    the same address, so `parent` holds one partial per finer group, not the
    value the predicate tests (`Rollup.coarse_gate_on_partial_misfilters`)."""
    rolled = {
        c.address
        for child in inverse_map.get(parent.name, [])
        if isinstance(child, CTE) and child.group_to_grain
        for c in child.rollup_concepts
    }
    return any(arg.address in rolled for arg in candidate.row_arguments)


def _parent_materialized_addrs(parent: CTE | UnionCTE) -> set[str]:
    """Addresses a parent CTE exposes as plain output columns: a non-empty
    ``source_map`` entry means the concept is pulled from upstream rather than
    derived inline. Handed to ``is_scalar_condition`` so an aggregate-derived
    concept already materialized in the parent counts as scalar there.
    """
    if isinstance(parent, UnionCTE):
        return output_addresses(parent)
    return {addr for addr, sources in parent.source_map.items() if sources}


def _unjoined_feeders(cte: CTE) -> set[str]:
    """Set feeders of `cte` that are neither its FROM nor a side of a join."""
    feeders = {name for names in cte.existence_source_map.values() for name in names}
    joined = {cte.base_alias}
    for join in cte.joins or []:
        if isinstance(join, Join):
            joined |= {side.name for side in (join.left, join.right) if side}
    return feeders - joined


def _rendered_source_columns(parent: CTE) -> set[str]:
    """Addresses `parent` reads from an upstream CTE that renders them. A
    column its source hides (`hide_unused_concepts`) is no column to filter
    on: pushing onto it renders a WHERE over a missing column, and the pass
    that drops the pushed copy re-arms the push, so the plan never settles."""
    hidden = {p.name: p.hidden_concepts for p in parent.parent_ctes}
    # nor is a set it reads by subselect a source of its rows, whatever other
    # column the set's CTE outputs: a feeder outside the FROM renders none
    # (`Rewrite.moved_membership_reads_its_set`)
    feeders = _unjoined_feeders(parent)
    return {
        address
        for address, sources in parent.source_map.items()
        if sources
        and not all(address in hidden.get(s, ()) or s in feeders for s in sources)
    }


def _parent_nullable_in_cte(cte: CTE, parent_name: str) -> bool:
    """True if ``parent_name`` is on the nullable side of any outer join on
    ``cte``. A nullable parent can be NULL-padded by the join, so rows whose
    filter column is NULL slip through a removed predicate but would have
    failed the original WHERE."""
    return any(node.name == parent_name for node in null_padded_nodes(cte))


def _passes_padding_a_child_adds(
    candidate: BuildConditional | BuildComparison | BuildParenthetical,
    parent: CTE | UnionCTE,
    children: list[CTE | UnionCTE],
) -> bool:
    """A child that outer-joins the parent tests the atom on rows the join
    padded too. One the all-NULL row passes (`cost is null`) keeps those
    rows, so filtering the parent first changes which rows the child pads:
    a product the WHERE drops comes back as a padded NULL cost."""
    if set(condition_proves_non_null(candidate)) & {
        c.address for c in candidate.row_arguments
    }:
        return False
    return any(
        isinstance(child, CTE) and _parent_nullable_in_cte(child, parent.name)
        for child in children
    )


def _consumer_may_emit_without_parent(cte: CTE, parent_name: str) -> bool:
    for j in cte.joins or []:
        if not isinstance(j, Join):
            continue
        if j.join_type == JoinType.FULL:
            return True
        if j.join_type != JoinType.RIGHT_OUTER:
            continue
        if isinstance(j.right, (CTE, UnionCTE)) and j.right.name == parent_name:
            continue
        return True
    return False


def _predicate_safe_past_windows(candidate, cte: CTE | UnionCTE) -> bool:
    """True if ``candidate`` can be pushed into/below ``cte`` without changing
    the result of any window function ``cte`` computes.

    A row predicate may only cross a window when it references only that
    window's PARTITION BY keys: dropping whole partitions leaves every surviving
    row's window value unchanged. A predicate on an ORDER BY key or any other
    input changes lead/lag/rank results, so it must stay above the window.
    Window virt-concepts are not in ``source_map``, so detection keys off
    output-column lineage, including windows nested inside arithmetic.
    """
    materialized = _parent_materialized_addrs(cte)
    window_lineages: list[BuildWindowItem] = []
    for col in cte.output_columns:
        window_lineages.extend(gather_windows(col.lineage, materialized))
    if not window_lineages:
        return True
    if not isinstance(candidate, BuildConceptArgs):
        return False
    row_args = {x.address for x in candidate.row_arguments}
    if not row_args:
        return False
    for lineage in window_lineages:
        partition = {p.address for p in lineage.over}
        if not row_args.issubset(partition):
            return False
    return True


def _reads_rollup(candidate, cte: CTE | UnionCTE) -> bool:
    """``candidate`` reads a summary column ``cte`` re-aggregates. The parent
    binds the per-group value under the same address, so the predicate is a
    HAVING on the rolled-up value and means nothing on the parent's rows."""
    if not (isinstance(cte, CTE) and cte.group_to_grain and cte.rollup_concepts):
        return False
    if not isinstance(candidate, BuildConceptArgs):
        return False
    rolled = {c.address for c in cte.rollup_concepts}
    return any(arg.address in rolled for arg in candidate.row_arguments)


def _predicate_safe_past_grouping(candidate, cte: CTE | UnionCTE) -> bool:
    """True if ``candidate`` can be applied inside ``cte`` without changing any
    aggregate it computes.

    A scalar predicate lands in a grouping CTE as a pre-aggregation WHERE,
    which preserves the aggregates only when the predicate is constant within
    each group and so drops whole groups: every row argument must be a group
    key (or pseudonym of one), or a property whose keys are all group keys.
    Anything else filters rows inside groups and silently changes the
    aggregates. This holds for every atom regardless of provenance;
    pre-aggregation placement of a WHERE is discovery's job, not this pass's.

    An atom over an aggregate lands as a HAVING, which may name only grouped
    columns: a property its keys determine is no column there
    (`tree_form = 'broadleaf' or sum(x) < 0` over a group by species).
    """
    if isinstance(cte, UnionCTE) or not cte.group_to_grain:
        return True
    if not isinstance(candidate, BuildConceptArgs):
        return False
    group_addrs = equivalent_addresses(cte.group_concepts)
    having = any(arg.is_aggregate for arg in candidate.row_arguments)
    for arg in candidate.row_arguments:
        if arg.address in group_addrs or set(arg.pseudonyms) & group_addrs:
            continue
        if (
            arg.keys
            and set(arg.keys).issubset(group_addrs)
            and (arg.is_aggregate or not having)
        ):
            continue
        return False
    return True


@dataclass(frozen=True)
class _CandidateReads:
    """What a pushed candidate reads: its row columns, its existence sets and
    every concept argument."""

    row: set[str]
    existence: set[str]
    all_inputs: set[str]


def _candidate_reads(candidate: BuildConceptArgs) -> _CandidateReads:
    return _CandidateReads(
        row={x.address for x in candidate.row_arguments},
        existence={y.address for x in candidate.existence_arguments for y in x},
        all_inputs={x.address for x in candidate.concept_arguments},
    )


@dataclass(frozen=True)
class _Promotion:
    """An existence source the consumer reads that moves onto the parent."""

    address: str
    source_names: list[str]
    existence_only: bool
    sources: list[CTE | UnionCTE]
    inlined_sources: list[DatasourceCTE]


def _union_reachable(union: UnionCTE) -> set[str]:
    # Each branch's ``source_map`` often carries concepts beyond the
    # union's ``output_columns`` that the rendered UNION ALL still emits.
    union_reachable = output_addresses(union)
    for b in union.internal_ctes:
        union_reachable |= set(b.source_map.keys())
    return union_reachable


def _union_consumers_carry(
    union: UnionCTE,
    candidate: BuildConditional | BuildComparison | BuildParenthetical,
    inverse_map: dict[str, list[CTE | UnionCTE]],
) -> bool:
    children = inverse_map.get(union.name, [])
    if not children:
        return False
    if not all(
        condition_contains_atom(candidate, child.condition) for child in children
    ):
        return False
    return not any(_consumer_outer_joins_union(child, union) for child in children)


def _branch_already_holds(
    branch: CTE, candidate: BuildConditional | BuildComparison | BuildParenthetical
) -> bool:
    if branch.condition is not None and condition_contains_atom(
        candidate, branch.condition
    ):
        return True
    # A branch whose partial-datasource constraint already implies the
    # candidate would only carry a tautology.
    return _branch_constraint_implies(branch, candidate)


def _root_base_reads(branch: CTE, row_conditions: set[str]) -> set[str]:
    """The row columns a root branch's base datasource can filter on: all of
    them, or none."""
    if not branch.is_root_datasource:
        return set()
    base = branch.source.base_datasource
    if base is None:
        return set()
    extra = {x.address for x in base.output_concepts}
    return row_conditions if row_conditions.issubset(extra) else set()


def _branch_accepts(
    cte: CTE | UnionCTE,
    branch: CTE,
    candidate: BuildConditional | BuildComparison | BuildParenthetical,
    row_conditions: set[str],
    existence_extras: set[str],
) -> bool:
    if branch.condition is not None and not is_scalar_condition(branch.condition):
        return False
    non_materialized = [k for k, v in branch.source_map.items() if v == []]
    concrete = [x for x in branch.output_columns if x.address in non_materialized]
    if any(isinstance(x.lineage, BuildWindowItem) for x in concrete):
        return False
    if not _predicate_safe_past_grouping(candidate, branch):
        return False
    if not _parent_holds_the_same_concepts(candidate, branch):
        return False
    join_derived_addrs = {x.address for x in branch.join_derived_concepts}
    if row_conditions & join_derived_addrs:
        return False
    materialized = {k for k, v in branch.source_map.items() if v != []}
    materialized |= _root_base_reads(branch, row_conditions)
    if not row_conditions.issubset(materialized):
        return False
    for x in existence_extras:
        if (
            x not in cte.source_map
            and x not in cte.existence_source_map
            and x not in branch.source_map
            and x not in branch.existence_source_map
        ):
            return False
    return True


def _actionable_branches(
    cte: CTE | UnionCTE,
    union: UnionCTE,
    candidate: BuildConditional | BuildComparison | BuildParenthetical,
    row_conditions: set[str],
    existence_extras: set[str],
) -> list[CTE] | None:
    """The branches the candidate is pushed into, or None when one branch
    rules the push out."""
    actionable: list[CTE] = []
    for branch in union.internal_ctes:
        assert isinstance(branch, CTE)
        if _branch_already_holds(branch, candidate):
            continue
        if not _branch_accepts(
            cte, branch, candidate, row_conditions, existence_extras
        ):
            return None
        actionable.append(branch)
    return actionable


def _materialize_root_reads(branch: CTE, row_conditions: set[str]) -> None:
    if not branch.is_root_datasource:
        return
    base = branch.source.base_datasource
    if base is None:
        return
    materialized_now = {k for k, v in branch.source_map.items() if v != []}
    extra = {x.address for x in base.output_concepts}
    if row_conditions.issubset(extra):
        for x in row_conditions:
            if x not in materialized_now:
                branch.source_map[x] = [base.name]


def _plain_projection_row_scalars(
    parent_cte: CTE,
    candidate: BuildConditional | BuildComparison | BuildParenthetical,
    row_conditions: set[str],
    materialized: set[str],
) -> set[str]:
    # A row scalar the parent computes itself (a BASIC over its own row,
    # `is_returned <- return_id is not null`) is a column of the row the
    # WHERE tests; the renderer inlines its expression there as the SELECT
    # does. Only in a plain projection: a recursive member, group, window,
    # unnest, subselect or union computes it over rows the WHERE would
    # change. Aggregates and windows are not row scalars and stay above.
    if parent_cte.source.source_type in ROW_RESHAPING_SOURCE_TYPES or not (
        is_scalar_condition(candidate, materialized=materialized)
    ):
        return set()
    return {
        column.address
        for column in parent_cte.output_columns
        if column.address in row_conditions
        and column.derivation == Derivation.BASIC
        and column.address not in materialized
        and not gather_windows(column.lineage, materialized)
    }


def _materialize_root_base(
    parent_cte: CTE, row_conditions: set[str], materialized: set[str]
) -> None:
    """A root datasource can filter on any of its base's output concepts."""
    if not parent_cte.is_root_datasource:
        return
    base = parent_cte.source.base_datasource
    assert base is not None  # is_root_datasource guarantees this
    extra_check = {x.address for x in base.output_concepts}
    if row_conditions.issubset(extra_check):
        for x in row_conditions:
            if x not in materialized:
                materialized.add(x)
                parent_cte.source_map[x] = [base.name]


def _promotion_sources(
    cte: CTE | UnionCTE, source_names: list[str]
) -> tuple[list[CTE | UnionCTE], list[DatasourceCTE]]:
    dep_sources = [
        parent for parent in cte.dependency_nodes() if parent.name in source_names
    ]
    inlined_sources = (
        [
            ip
            for s in source_names
            if (ip := cte.inlined_parent_for_source(s)) is not None
        ]
        if isinstance(cte, CTE)
        else []
    )
    return dep_sources, inlined_sources


def _apply_push(
    parent_cte: CTE,
    candidate: BuildConditional | BuildComparison | BuildParenthetical,
    promotions: list[_Promotion],
    existence_conditions: set[str],
) -> None:
    if parent_cte.condition:
        parent_cte.condition = append_condition(parent_cte.condition, candidate)
    else:
        parent_cte.condition = candidate
    for p in promotions:
        if p.existence_only:
            parent_cte.existence_source_map[p.address] = list(p.source_names)
        else:
            parent_cte.source_map[p.address] = list(p.source_names)
            if p.address in existence_conditions:
                parent_cte.existence_source_map[p.address] = list(p.source_names)
        for source in p.sources:
            parent_cte.add_dependency(source)
        for inlined in p.inlined_sources:
            parent_cte.add_inlined_datasource(inlined)


class PredicatePushdown(OptimizationRule):
    def __init__(self, having_alias: bool = False) -> None:
        super().__init__()
        self.complete: dict[str, bool] = {}
        # Aggregate predicates relocate into a group HAVING only when the
        # target dialect can reference SELECT aliases there.
        self.having_alias = having_alias

    def _push_into_union_branches(
        self,
        cte: CTE | UnionCTE,
        parent_cte: UnionCTE,
        candidate: BuildConditional | BuildComparison | BuildParenthetical | None,
        inverse_map: dict[str, list[CTE | UnionCTE]],
    ) -> bool:
        """AND-extend each surviving branch's condition with ``candidate``.

        Mirrors the plain-CTE path in ``_check_parent``: only fires when every
        consumer of the union already carries the atom (so applying it once
        per branch is identical to applying it post-union).
        """
        if not isinstance(candidate, BuildConceptArgs):
            return False
        reads = _candidate_reads(candidate)
        if not reads.row:
            return False
        if parent_cte.source.source_type == SourceType.FILTER:
            return False
        # EXCEPT/INTERSECT arms participate in whole-row set comparison, so
        # branch source_map extras are not safe to filter on.
        if parent_cte.operator != SetOperator.UNION_ALL.value:
            return False
        union_reachable = _union_reachable(parent_cte)
        if not reads.row.issubset(union_reachable):
            return False
        # Existence concepts produced inside the union itself cannot be
        # referenced as external IN targets from a branch.
        if reads.existence and reads.existence.intersection(union_reachable):
            return False
        existence_extras = reads.all_inputs - reads.row
        if not _union_consumers_carry(parent_cte, candidate, inverse_map):
            return False
        if not all(isinstance(b, CTE) for b in parent_cte.internal_ctes):
            return False
        actionable = _actionable_branches(
            cte, parent_cte, candidate, reads.row, existence_extras
        )
        if not actionable:
            return False

        union_dependencies_changed = False
        for branch in actionable:
            _materialize_root_reads(branch, reads.row)
            branch.condition = append_condition(branch.condition, candidate)
            if propagate_existence_sources(branch, cte, existence_extras):
                union_dependencies_changed = True
            self.log(
                f"Pushed {candidate} into union branch {branch.name} of {parent_cte.name}"
            )

        if union_dependencies_changed:
            # Re-derive union.parent_ctes so reorder_ctes sees the new edges.
            parent_cte.parent_ctes = unique(
                [
                    p
                    for branch in parent_cte.internal_ctes
                    for p in branch.dependency_nodes()
                ],
                "name",
            )
        return True

    def _prune_union_parent(
        self,
        parent_cte: UnionCTE,
        candidate: BuildConditional | BuildComparison | BuildParenthetical | None,
        inverse_map: dict[str, list[CTE | UnionCTE]],
    ) -> bool:
        if not isinstance(candidate, BuildConceptArgs):
            return False
        # Dropping an arm of EXCEPT/INTERSECT changes the set result; prune
        # UNION ALL stacks only.
        if parent_cte.operator != SetOperator.UNION_ALL.value:
            return False
        children = inverse_map.get(parent_cte.name, [])
        if not children:
            return False
        if not all(
            condition_contains_atom(candidate, child.condition) for child in children
        ):
            return False
        row_conditions = {x.address for x in candidate.row_arguments}
        if not row_conditions:
            return False
        union_outputs = output_addresses(parent_cte)
        if not row_conditions.issubset(union_outputs):
            return False

        # Dropping branches changes the rows every consumer sees, so every
        # consumer must already carry this filter.
        children = inverse_map.get(parent_cte.name, [])
        if not children or not all(
            condition_contains_atom(candidate, child.condition) for child in children
        ):
            return False

        kept = []
        dropped = []
        for internal in parent_cte.internal_ctes:
            base = internal.source.base_datasource
            if (
                isinstance(base, BuildDatasource)
                and base.non_partial_for
                and conditions_mutually_exclusive(
                    candidate, base.non_partial_for.conditional
                )
            ):
                dropped.append(internal)
            else:
                kept.append(internal)
        if not dropped or not kept:
            return False

        self.log(
            f"Pruning union {parent_cte.name} from {len(parent_cte.internal_ctes)} "
            f"to {len(kept)} branch(es) using {candidate}"
        )
        parent_cte.internal_ctes = kept
        kept_identifiers = {cte.source.identifier for cte in kept}
        parent_cte.source.datasources = [
            source
            for source in parent_cte.source.datasources
            if source.identifier in kept_identifiers
        ]
        parent_cte.parent_ctes = unique(
            [parent for cte in kept for parent in cte.dependency_nodes()],
            "name",
        )
        return True

    def _check_parent(
        self,
        cte: CTE | UnionCTE,
        parent_cte: CTE | UnionCTE,
        candidate: BuildConditional | BuildComparison | BuildParenthetical | None,
        inverse_map: dict[str, list[CTE | UnionCTE]],
    ):
        if not isinstance(candidate, BuildConceptArgs):
            return False
        # Filtering before a LIMIT changes which rows fill it, and filtering a
        # recursion's rows changes which edges its walk can reach.
        if parent_cte.limit is not None or isinstance(parent_cte, RecursiveCTE):
            return False
        if isinstance(parent_cte, UnionCTE):
            pruned = self._prune_union_parent(parent_cte, candidate, inverse_map)
            pushed = self._push_into_union_branches(
                cte, parent_cte, candidate, inverse_map
            )
            return pruned or pushed
        if not isinstance(parent_cte, CTE):
            return False
        reads = _candidate_reads(candidate)
        if not self._parent_admits(cte, parent_cte, candidate, inverse_map):
            return False
        materialized = self._parent_filterable(parent_cte, candidate, reads)
        if materialized is None:
            return False
        if reads.row.issubset(materialized):
            children = inverse_map.get(parent_cte.name, [])
            if all(
                condition_contains_atom(candidate, child.condition)
                for child in children
            ) and not _passes_padding_a_child_adds(candidate, parent_cte, children):
                return self._push_into_parent(
                    cte, parent_cte, candidate, reads, children
                )
        self.debug(
            f"conditions {reads.row} not subset of parent {parent_cte.name} parent has {materialized} "
        )
        return False

    def _parent_admits(
        self,
        cte: CTE | UnionCTE,
        parent_cte: CTE,
        candidate: BuildConditional | BuildComparison | BuildParenthetical,
        inverse_map: dict[str, list[CTE | UnionCTE]],
    ) -> bool:
        if condition_contains_atom(candidate, parent_cte.condition):
            return False
        if not _predicate_safe_past_windows(candidate, parent_cte):
            self.debug(
                f"CTE {parent_cte.name} computes a window whose result a pushed "
                f"{candidate} would change (predicate not on partition keys); not pushing"
            )
            return False
        if not _predicate_safe_past_grouping(candidate, parent_cte):
            self.debug(
                f"CTE {parent_cte.name} groups by keys that do not determine a pushed "
                f"{candidate} (would filter rows inside groups); not pushing"
            )
            return False
        if not _predicate_safe_past_null_extension(candidate, cte, parent_cte):
            self.debug(
                f"CTE {parent_cte.name} is null-extended by {cte.name}'s outer join "
                f"and {candidate} is not null-rejecting; not pushing"
            )
            return False
        if not _parent_holds_the_same_concepts(candidate, parent_cte):
            return False
        if _parent_holds_partial(candidate, parent_cte, inverse_map):
            self.debug(
                f"{parent_cte.name} holds a partial of {candidate}'s value that a "
                "child re-aggregates under the same address; not pushing"
            )
            return False
        return True

    def _parent_filterable(
        self,
        parent_cte: CTE,
        candidate: BuildConditional | BuildComparison | BuildParenthetical,
        reads: _CandidateReads,
    ) -> set[str] | None:
        """The columns the parent's WHERE can test, or None when it cannot
        take the candidate at all. A root datasource gains its base's."""
        materialized = _rendered_source_columns(parent_cte)

        if not reads.row or not materialized:
            return None
        materialized |= _plain_projection_row_scalars(
            parent_cte, candidate, reads.row, materialized
        )
        outputs = output_addresses(parent_cte)
        # An existence concept the parent itself produces cannot be its own
        # external IN target.
        if reads.existence and reads.existence.intersection(outputs):
            return None
        if reads.existence:
            self.log(
                f"Not pushing up existence {candidate} to {parent_cte.name} as it is a filter node"
            )
            if parent_cte.source.source_type == SourceType.FILTER:
                return None
        _materialize_root_base(parent_cte, reads.row, materialized)
        return materialized

    def _push_into_parent(
        self,
        cte: CTE | UnionCTE,
        parent_cte: CTE,
        candidate: BuildConditional | BuildComparison | BuildParenthetical,
        reads: _CandidateReads,
        children: list[CTE | UnionCTE],
    ) -> bool:
        promotions = self._existence_promotions(cte, parent_cte, candidate, reads)
        if promotions is None:
            return False
        if any(_promotion_would_cycle(parent_cte, p.sources) for p in promotions):
            self.log(
                f"Not pushing {candidate} into {parent_cte.name}: existence "
                "source already depends on it (would create a CTE cycle)"
            )
            return False
        self.log(
            f"All concepts [{reads.row}] and existence conditions [{reads.existence}] not block pushup of [{output_addresses(parent_cte)}]found on {parent_cte.name} with existing {parent_cte.condition} and all it's {len(children)} children include same filter; pushing up {candidate}"
        )
        # parent-relative, as for the candidate: an atom pushed here
        # earlier over a column the parent materializes is a WHERE
        if parent_cte.condition and not is_scalar_condition(
            parent_cte.condition,
            materialized=_parent_materialized_addrs(parent_cte),
        ):
            self.log("Parent condition is not scalar, not safe to push up")
            return False
        # the fixpoint contract (atom_contract): never add what a
        # remover drops, or the two undo each other every pass
        if remover := removable(parent_cte, candidate):
            self.debug(
                f"Not pushing {candidate} into {parent_cte.name}: "
                f"{remover} would drop it"
            )
            return False
        _apply_push(parent_cte, candidate, promotions, reads.existence)
        return True

    def _existence_promotions(
        self,
        cte: CTE | UnionCTE,
        parent_cte: CTE,
        candidate: BuildConditional | BuildComparison | BuildParenthetical,
        reads: _CandidateReads,
    ) -> list[_Promotion] | None:
        """Existence sources to promote onto the parent, computed before any
        mutation so the cycle guard can veto the whole push."""
        # The consumer may source an existence concept from a dependency
        # CTE or from an already-inlined datasource; both propagate so
        # the pushed subselect renders against a real source. A feeder
        # listed in both of the consumer's maps promotes into both: the
        # renderer's WHERE/QUALIFY split reads ``source_map`` while the
        # sibling-feeder chaining guard in ``optimize`` reads only
        # ``existence_source_map``.
        promotions: list[_Promotion] = []
        for x in reads.all_inputs.difference(reads.row):
            if _feeds_another_set(x, cte.existence_source_map, parent_cte):
                self.log(
                    f"Not pushing {candidate} into {parent_cte.name}: "
                    f"it reads set {x} off another feeder"
                )
                return None
            if x in parent_cte.source_map or x in parent_cte.existence_source_map:
                continue
            # an empty source is a column `cte` computes, not a feeder
            existence_only = not cte.source_map.get(x)
            if existence_only and x not in cte.existence_source_map:
                continue
            source_names = (
                cte.existence_source_map[x] if existence_only else cte.source_map[x]
            )
            dep_sources, inlined_sources = _promotion_sources(cte, source_names)
            resolved = {p.name for p in dep_sources} | {
                ip.datasource.safe_identifier for ip in inlined_sources
            }
            # A source name backed by neither a dependency CTE nor an
            # inlined datasource would render as a phantom table.
            if any(s not in resolved for s in source_names):
                self.log(
                    f"Not pushing {candidate} into {parent_cte.name}: "
                    f"existence source {x} ({source_names}) is not resolvable"
                )
                return None
            promotions.append(
                _Promotion(
                    x, source_names, existence_only, dep_sources, inlined_sources
                )
            )
        return promotions

    def _push_having_into_group_parent(
        self,
        parent_cte: CTE | UnionCTE,
        candidate: BuildConditional | BuildComparison | BuildParenthetical | None,
        inverse_map: dict[str, list[CTE | UnionCTE]],
    ) -> bool:
        """Relocate a non-scalar (aggregate-result) predicate into a group
        parent's HAVING and strip the redundant copy from safe consumers.

        Filtering inside the group is identical to filtering its output
        downstream, and doing it before the consumers' joins/aggregations
        prunes rows early. The renderer splits a group CTE's condition into
        WHERE (scalar atoms) and HAVING (non-scalar atoms) emitted by alias.

        Safe because the predicate's columns are produced by ``parent_cte``
        (a real GROUP BY), every consumer already AND-carries the atom, and no
        consumer leaves ``parent_cte`` on the nullable side of an outer join.
        The downstream copy is only redundant when each consumer row must map
        to a surviving HAVING-passed group row.
        """
        if not isinstance(parent_cte, CTE):
            return False
        # Filtering before a LIMIT changes which rows fill it, and filtering a
        # recursion's rows changes which edges its walk can reach.
        if parent_cte.limit is not None or isinstance(parent_cte, RecursiveCTE):
            return False
        if not parent_cte.group_to_grain:
            return False
        if not isinstance(candidate, BuildConceptArgs):
            return False
        if any(arg for group in candidate.existence_arguments for arg in group):
            return False
        row_conditions = {x.address for x in candidate.row_arguments}
        if not row_conditions:
            return False
        # The filtered columns must be produced by this group so HAVING can
        # reference them and no row filter is pushed past the group.
        outputs = output_addresses(parent_cte)
        if not row_conditions.issubset(outputs):
            return False
        if condition_contains_atom(candidate, parent_cte.condition):
            return False
        children = inverse_map.get(parent_cte.name, [])
        if not children:
            return False
        for child in children:
            # Every consumer must AND-carry the atom and source the filtered
            # columns from this group, with the group non-nullable in the child
            # (a NULL-padded row would bypass the removed predicate).
            if not isinstance(child, CTE):
                return False
            if not condition_contains_atom(candidate, child.condition):
                return False
            if _parent_nullable_in_cte(child, parent_cte.name):
                return False
            # the consumer coalesces a padded COUNT to 0 (`zero_fills_count`):
            # its `count = 0` accepts rows the group has no row for
            if zero_filled_reads(child, candidate):
                return False
            # The relocated predicate applies before any window the consumer
            # computes over the parent's rows, changing lead/lag/rank results
            # unless it only drops whole partitions.
            if not _predicate_safe_past_windows(candidate, child):
                return False
            for addr in row_conditions:
                if parent_cte.name not in (child.source_map.get(addr) or []):
                    return False
        if parent_cte.condition:
            parent_cte.condition = append_condition(parent_cte.condition, candidate)
        else:
            parent_cte.condition = candidate
        retained_consumers: list[str] = []
        stripped_consumers: list[str] = []
        for child in children:
            assert isinstance(child, CTE)
            if _consumer_may_emit_without_parent(child, parent_cte.name):
                retained_consumers.append(child.name)
                continue
            child.condition = strip_condition_atom(child.condition, candidate)
            stripped_consumers.append(child.name)
        self.log(
            f"Relocated aggregate predicate {candidate} into group parent "
            f"{parent_cte.name} as HAVING; stripped redundant copy from "
            f"{stripped_consumers}; retained copy on {retained_consumers}"
        )
        return True

    def optimize(
        self, cte: CTE | UnionCTE, inverse_map: dict[str, list[CTE | UnionCTE]]
    ) -> tuple[bool, MergedCTEMap | None]:
        # TODO - pushdown through unions
        if isinstance(cte, (UnionCTE, RecursiveCTE)):
            return False, None
        parents = cte.dependency_nodes()
        if not parents:
            self.debug(f"No parent CTEs for {cte.name}")
            return False, None

        if not cte.condition:
            self.debug(f"No CTE condition for {cte.name}")
            return False, None

        if self.complete.get(cte.name):
            self.debug("Have done this CTE before")
            return False, None

        self.debug(
            f"Checking {cte.name} for predicate pushdown with {len(parents)} parents"
        )
        if isinstance(cte.condition, BuildConditional):
            candidates = cte.condition.decompose()
        else:
            candidates = [cte.condition]
        self.debug(
            f"Have {len(candidates)} candidates to try to push down from parent {type(cte.condition)}"
        )
        existence_feeders = _existence_feeders(cte)
        optimized = False
        for candidate in candidates:
            pushed = self._push_candidate(
                cte, candidate, parents, existence_feeders, inverse_map
            )
            optimized = optimized or pushed

        self.complete[cte.name] = True
        return optimized, None

    def _push_candidate(
        self,
        cte: CTE,
        candidate,
        parents: list[CTE | UnionCTE],
        existence_feeders: set[str],
        inverse_map: dict[str, list[CTE | UnionCTE]],
    ) -> bool:
        if _reads_rollup(candidate, cte):
            self.debug(
                f"Not pushing {candidate} from {cte.name}: it reads a value "
                "the CTE rolls up"
            )
            return False
        candidate_has_existence = _has_existence(candidate)
        optimized = False
        for parent_cte in parents:
            if candidate_has_existence and parent_cte.name in existence_feeders:
                self.debug(
                    f"Not pushing existence predicate {candidate} into "
                    f"{parent_cte.name}: sibling existence feeder of {cte.name}"
                )
                continue
            pushed = self._route_to_parent(cte, parent_cte, candidate, inverse_map)
            optimized = optimized or pushed
        return optimized

    def _route_to_parent(
        self,
        cte: CTE,
        parent_cte: CTE | UnionCTE,
        candidate,
        inverse_map: dict[str, list[CTE | UnionCTE]],
    ) -> bool:
        # Scalarity is parent-relative: a predicate on an aggregate-lineage
        # concept is scalar inside a parent that materializes that concept
        # as a plain output column. Pushing it there prunes rows earlier.
        parent_materialized = _parent_materialized_addrs(parent_cte)
        if is_scalar_condition(candidate, materialized=parent_materialized):
            pushed = self._check_parent(
                cte=cte,
                parent_cte=parent_cte,
                candidate=candidate,
                inverse_map=inverse_map,
            )
            if pushed:
                self.complete[parent_cte.name] = False
            self.debug(f"Pushed down {candidate} from {cte.name} to {parent_cte.name}")
            return pushed
        if self.having_alias:
            # Non-scalar even for this parent; only a group parent can
            # carry it as HAVING.
            pushed = self._push_having_into_group_parent(
                parent_cte=parent_cte,
                candidate=candidate,
                inverse_map=inverse_map,
            )
            if pushed:
                self.complete[parent_cte.name] = False
            return pushed
        self.debug(
            f"Skipping non-scalar {candidate} into {parent_cte.name}; "
            "dialect has no HAVING-by-alias support"
        )
        return False


def _existence_feeders(cte: CTE) -> set[str]:
    """CTEs feeding this consumer's existence subselects. Sibling membership
    atoms of one AND-group are mutually redundant inside each other's feeder
    sets (the final AND already intersects them), and each push would promote
    the other feeder as a dependency, chaining feeder k over feeders 1..k-1:
    O(N^2) SQL and a join fan-out blow-up in the executing engine."""
    feeders: set[str] = set()
    for sources in cte.existence_source_map.values():
        feeders.update(sources)
    return feeders


def _has_existence(candidate) -> bool:
    return isinstance(candidate, BuildConceptArgs) and any(
        arg for group in candidate.existence_arguments for arg in group
    )


def _atom_sourced_only_from_parents(atom, cte: CTE) -> bool:
    """True if every concept referenced by `atom` is materialized in `cte`
    via a parent CTE rather than via one of `cte`'s own joined base
    datasources. Atoms that reference inline-join columns must stay in
    `cte` because no upstream filter constrains those columns."""
    if not isinstance(atom, BuildConceptArgs) or _reads_rollup(atom, cte):
        return False
    parent_names = {p.name for p in cte.dependency_nodes()}
    for c in atom.row_arguments:
        sources = cte.source_map.get(c.address)
        if not sources:
            return False
        if not all(s in parent_names for s in sources):
            return False
    return True


def _atom_covered_by_applicable_parents(
    atom, cte: CTE, existence_only: set[str]
) -> bool:
    """True if every non-existence parent that exposes `atom`'s row
    arguments already enforces `atom`. Parents that do not expose those
    concepts cannot filter on them and are irrelevant."""
    atom_args = {c.address for c in atom.row_arguments}
    relevant_parents = [
        p
        for p in cte.dependency_nodes()
        if p.name not in existence_only and atom_args.issubset(output_addresses(p))
    ]
    if not relevant_parents:
        return False
    return all(_parent_enforces(cte, p, atom) for p in relevant_parents)


def _parent_enforces(cte: CTE, parent: CTE | UnionCTE, condition) -> bool:
    """`parent` applies `condition` for `cte`: it states it over the same
    sets (`_feeds_another_set`)."""
    return _parent_covers_condition(parent, condition, cte.existence_source_map)


def _set_feeders(cte: CTE) -> set[str]:
    """Parents `cte` reads only as a subselect: one enforcing an atom filters
    its own set, never `cte`'s rows (a set written in the select, planned under
    the WHERE its host is also under)."""
    feeders = {name for names in cte.existence_source_map.values() for name in names}
    rows = {
        name
        for address, names in cte.source_map.items()
        if address not in cte.existence_source_map
        for name in names
    }
    return feeders - rows


@dataclass
class _Removal:
    surviving: list
    # parents feeding only the dropped existence filter
    existence_only: list[str]


def _pushdown_removal(cte: CTE, condition) -> _Removal | None:
    """What `PredicatePushdownRemove` does to `cte` under `condition`: the
    atoms its parents already enforce are dropped. None when it drops none."""
    parents = cte.dependency_nodes()
    if not parents or condition is None:
        return None
    flattened_existence = membership_set_addresses(condition)
    existence_only = [
        parent.name
        for parent in parents
        if all(x.address in flattened_existence for x in parent.output_columns)
        and len(flattened_existence) > 0
    ]
    if (
        all(
            _parent_enforces(cte, parent, condition)
            for parent in parents
            if parent.name not in existence_only
        )
        and not any(isinstance(x, BuildDatasource) for x in cte.source.datasources)
        and not _reads_rollup(condition, cte)
    ):
        return _Removal([], existence_only)
    # Per-conjunct removal: even when the full condition is not covered,
    # an atom sourced entirely from parent CTEs and covered by every parent
    # that exposes its concepts is redundant.
    existence_set = set(existence_only) | _set_feeders(cte)
    atoms = and_atoms(condition)
    surviving: list = []
    for atom in atoms:
        if not (
            _atom_sourced_only_from_parents(atom, cte)
            and _atom_covered_by_applicable_parents(atom, cte, existence_set)
        ):
            surviving.append(atom)
            continue
        # A source parent on the nullable side of an outer join here lets
        # NULL-padded rows bypass the parent's filter; keep the atom.
        atom_sources: set[str] = set()
        if isinstance(atom, BuildConceptArgs):
            for c in atom.row_arguments:
                atom_sources.update(cte.source_map.get(c.address, []) or [])
        if any(_parent_nullable_in_cte(cte, src) for src in atom_sources):
            surviving.append(atom)
    if len(surviving) == len(atoms):
        return None
    return _Removal(
        surviving, _unread_feeders(cte, condition, existence_set, surviving)
    )


def _unread_feeders(
    cte: CTE, condition, feeders: set[str], surviving: list
) -> list[str]:
    """The set feeders only the dropped atoms read: their atom was pushed
    below, so they feed nothing here. A set the select also reads stays."""
    dropped = membership_set_addresses(condition) - membership_set_addresses(
        combine_condition_atoms(surviving)
    )
    reads: dict[str, set[str]] = {}
    for address, names in cte.existence_source_map.items():
        for name in names:
            reads.setdefault(name, set()).add(address)
    return [
        parent.name
        for parent in cte.dependency_nodes()
        if parent.name in feeders and reads.get(parent.name, {""}) <= dropped
    ]


@register_remover("predicate_pushdown.remove")
def pushdown_remove_drops(cte: CTE, atom) -> bool:
    condition = (
        cte.condition
        if cte.condition is not None and atom in and_atoms(cte.condition)
        else append_condition(cte.condition, atom)
    )
    removal = _pushdown_removal(cte, condition)
    return removal is not None and atom not in removal.surviving


class PredicatePushdownRemove(OptimizationRule):
    def optimize(
        self, cte: CTE | UnionCTE, inverse_map: dict[str, list[CTE | UnionCTE]]
    ) -> tuple[bool, MergedCTEMap | None]:
        if isinstance(cte, UnionCTE):
            return False, None
        removal = _pushdown_removal(cte, cte.condition)
        if removal is None:
            return False, None
        self.log(
            f"Removing atoms of {cte.name}'s WHERE its parents already enforce; "
            f"{len(removal.surviving)} remain"
        )
        cte.condition = combine_condition_atoms(removal.surviving)
        if removal.existence_only:
            cte.parent_ctes = assume_unique(
                [
                    x
                    for x in cte.dependency_nodes()
                    if x.name not in removal.existence_only
                ]
            )
        return True, None
