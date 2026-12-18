"""The branches a predicate can be pushed into, and what each already holds."""

from trilogy.core.models.build.concept import BuildConceptArgs
from trilogy.core.models.build.condition_implication import condition_value_implies
from trilogy.core.models.build.condition_utility import is_scalar_condition
from trilogy.core.models.build.conditions import (
    BuildComparison,
    BuildConditional,
    BuildParenthetical,
)
from trilogy.core.models.build.datasource import BuildDatasource
from trilogy.core.models.build.functions import BuildWindowItem
from trilogy.core.models.execute.cte import CTE, UnionCTE
from trilogy.core.optimizations.predicate_pushdown_safety import (
    _predicate_safe_past_grouping,
)
from trilogy.core.optimizations.utils import condition_contains_atom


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
