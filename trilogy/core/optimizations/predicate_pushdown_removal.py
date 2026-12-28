"""Removing a pushed predicate a parent enforces."""

from collections.abc import Mapping
from dataclasses import dataclass

from trilogy.core.models.build.concept import BuildConceptArgs
from trilogy.core.models.build.condition_utility import (
    combine_condition_atoms,
    membership_set_addresses,
)
from trilogy.core.models.build.conditions import and_atoms
from trilogy.core.models.build.datasource import BuildDatasource
from trilogy.core.models.execute.cte import CTE, UnionCTE
from trilogy.core.optimizations.predicate_pushdown_branches import (
    _branch_constraint_implies,
)
from trilogy.core.optimizations.predicate_pushdown_safety import _parent_nullable_in_cte
from trilogy.core.optimizations.utils import condition_contains_atom, output_addresses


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
    # a total's WHERE filters the rows it reads, never its own row
    applied = (
        parent.condition_placement.having
        if parent.aggregates_all_rows
        else parent.condition
    )
    if condition_contains_atom(condition, applied):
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
            and not _parent_nullable_in_cte(cte, parent.name)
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
