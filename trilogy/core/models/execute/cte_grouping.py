"""A CTE's grouping: the concepts it groups by, the filters it collapses
to its grain, and where its condition is placed."""

from __future__ import annotations

from collections.abc import Iterable
from typing import TYPE_CHECKING

from trilogy.core.enums import (
    Derivation,
    FunctionClass,
    FunctionType,
    Granularity,
    JoinType,
    Purpose,
)
from trilogy.core.exceptions import UnionOutputResolutionError
from trilogy.core.models.build.concept import (
    BuildConcept,
    BuildConceptArgs,
    get_concept_row_arguments,
)
from trilogy.core.models.build.condition_atoms import decompose_condition
from trilogy.core.models.build.condition_implication import condition_implies
from trilogy.core.models.build.condition_utility import (
    contains_window,
    is_scalar_condition,
    references_any_concept,
)
from trilogy.core.models.build.conditions import BoolExpr
from trilogy.core.models.build.functions import (
    BuildFilterItem,
    BuildFunction,
)
from trilogy.core.models.build.lineage import BuildMultiSelectLineage, BuildRowsetItem
from trilogy.core.models.execute.cte_reads import CTEReads
from trilogy.core.models.execute.cte_sources import CTEFields
from trilogy.core.models.execute.filters import (
    _computed_over,
    _reads_same_sets,
    collapsed_filters,
    zero_filled_counts,
)
from trilogy.core.models.execute.joins import Join
from trilogy.core.models.execute.sources import ConditionPlacement
from trilogy.utility import unique

if TYPE_CHECKING:
    from trilogy.core.models.execute.cte import UnionCTE


def filter_case_elided(cte: CTEFields | UnionCTE, lineage: BuildFilterItem) -> bool:
    """A filter's per-row CASE WHEN is redundant, and renders as bare content,
    when every AND-atom of its predicate holds on every row this CTE reads
    (`_atom_holds`). One predicate may be held partly by the CTE's own WHERE
    and partly by parents, as when pushdown moves some atoms of the WHERE
    into a parent's HAVING."""

    where_cond = lineage.where.conditional
    own = cte.condition
    if own is not None and (own == where_cond or condition_implies(own, where_cond)):
        return True
    return all(
        _atom_holds(cte, atom, lineage) for atom in decompose_condition(where_cond)
    )


def _atom_holds(
    cte: CTEFields | UnionCTE, atom: BoolExpr, lineage: BuildFilterItem
) -> bool:
    """The CTE's own condition implies the atom, or, under no join that could
    NULL-pad a row (INNER only), every column the atom reads comes from plain
    CTE parents where it holds: a group parent's HAVING holding the filter's
    aggregate condition, or a projection passing that column through from
    one."""

    if not isinstance(cte, CTEFields):
        return False
    if cte.condition is not None and (
        atom == cte.condition or condition_implies(cte.condition, atom)
    ):
        return True
    if any(
        not isinstance(join, Join) or join.join_type != JoinType.INNER
        for join in cte.joins
    ):
        return False
    parents = {parent.name: parent for parent in cte.parent_ctes}
    refs = get_concept_row_arguments(atom)
    return bool(refs) and all(
        (sources := cte.source_map.get(r.address))
        and all(
            isinstance(parent := parents.get(source), CTEFields)
            and _reads_same_sets(cte, parent, lineage)
            and _atom_holds(parent, atom, lineage)
            for source in sources
        )
        for r in refs
    )


class CTEGrouping(CTEReads):
    """A CTE's grouping: the concepts it groups by, the counts it zero-fills,
    the filters it collapses to its grain, and where its condition is placed."""

    def zero_fills_count(self, c: BuildConcept) -> bool:
        """A COUNT this CTE renders coalesced to 0, as its source decided
        (``QueryDatasource.zero_filled``). A predicate over such a count
        accepts the padded rows, so it proves nothing about the side that
        padded them."""
        return c.address in self.zero_filled

    def zero_filled_counts(self, concepts: Iterable[BuildConcept]) -> set[str]:
        return {c.address for c in concepts if c.address in self.zero_filled}

    def regroup(self, group: bool) -> None:
        """Turn this CTE's GROUP BY on or off after planning. Its source's
        zero-fill decision assumed the old shape: a CTE that now groups
        computes its own counts and pads only those it re-sums; one that no
        longer groups passes every padded count through."""
        kept = (
            self.region_zero_filled
            if group and not self.group_to_grain
            else self.zero_filled
        )
        self.group_to_grain = group
        self.collapsed_filters = collapsed_filters(self)
        self.zero_filled = zero_filled_counts(
            self.output_columns,
            self.nullable_concepts,
            self.rollup_concepts if group else None,
            kept,
        )

    @property
    def collapsed(self) -> frozenset[str]:
        return self.collapsed_filters or frozenset()

    def filter_collapses_to_grain(self, c: BuildConcept) -> bool:
        """A filter virtual this CTE collapses to its grain (`collapsed_filters`)
        renders as ``MAX(CASE ...)`` and stays out of the GROUP BY, unless its
        CASE never fans out here: this CTE's own WHERE reads it, or its
        predicate holds on every row (`filter_case_elided`), so the bare
        content, which the grain determines, stays a group key.

        The grain half is the planner's: decided on the grain the CTE is born
        with, re-decided where the optimizer regroups it (`regroup`), and
        carried where it folds a child in (`carry_child_state`). The WHERE and
        elision half reads the final CTE, since pushdown moves conditions
        after planning."""
        if c.address not in self.collapsed or not isinstance(
            c.lineage, BuildFilterItem
        ):
            return False
        if self.source_map.get(c.address, []):
            # this CTE's own WHERE runs before the GROUP BY and reads the row
            return not (
                isinstance(self.condition, BuildConceptArgs)
                and c.address in {a.address for a in self.condition.row_arguments}
            )
        return not filter_case_elided(self, c.lineage)

    @property
    def condition_placement(self) -> ConditionPlacement:

        if not self.condition:
            return ConditionPlacement()
        materialized = {
            address for address, sources in self.source_map.items() if sources
        }
        # Rollup carriers render as SUM(input) here, so an atom reading one is
        # aggregated even though its input column is materialized.
        aggregated = (
            {concept.address for concept in self.rollup_concepts}
            if self.group_to_grain
            else set()
        )
        # A filtered column collapsed to the grain renders as MAX(CASE ...)
        # (`filter_collapses_to_grain`): an atom on it is a HAVING
        # (`having f is not null`).
        aggregated |= {
            c.address for c in self.output_columns if self.filter_collapses_to_grain(c)
        }
        aggregated |= self.rowset_aggregates()
        # so is an atom reading a value computed here off one
        # (`count(id) by city / count(id)` over a re-summed count)
        aggregated |= {
            c.address
            for c in self.output_columns
            if c.address not in materialized
            and _computed_over(c, aggregated, materialized)
        }
        where: BoolExpr | None = None
        having: BoolExpr | None = None
        qualify: BoolExpr | None = None
        for atom in decompose_condition(self.condition):
            if contains_window(atom, materialized=materialized):
                qualify = qualify + atom if qualify else atom
            elif self.group_to_grain and (
                not is_scalar_condition(atom, materialized=materialized)
                or references_any_concept(atom, aggregated)
            ):
                having = having + atom if having else atom
            else:
                where = where + atom if where else atom
        if having is None and qualify is None:
            return ConditionPlacement(where=self.condition)
        return ConditionPlacement(where=where, having=having, qualify=qualify)

    @property
    def group_concepts(self) -> list[BuildConcept]:
        if not self.group_to_grain:
            return []
        rollup_addresses = {c.address for c in self.rollup_concepts}
        # Two keys that render as one column or expression are one key
        # (distinct aliases over the same column).
        keys: list[BuildConcept] = []
        bindings: set[tuple[str, ...]] = set()
        outputs = self.output_columns
        candidates = outputs + [
            value
            for c in outputs
            if c.derivation == Derivation.BASIC
            and self._has_local_aggregate(c, rollup_addresses)
            for value in self._read_values(c, rollup_addresses)
        ]
        for c in unique(candidates + self._having_values(), "address"):
            if self._check_is_not_in_group(c, rollup_addresses) or (
                c.address in self.hidden_concepts
                and c.derivation == Derivation.MULTISELECT
            ):
                continue
            binding = self.render_binding(c)
            if binding in bindings:
                continue
            bindings.add(binding)
            keys.append(c)
        return keys

    def _having_values(self) -> list[BuildConcept]:
        """A parent's one-row value the HAVING reads (`sum(n) != t.m`): a key
        of every group, which grouping by leaves the aggregates as they are."""
        having = self.condition_placement.having
        if having is None:
            return []
        outputs = {c.address for c in self.output_columns}
        return [
            c
            for c in having.row_arguments
            if c.granularity == Granularity.SINGLE_ROW
            and c.address not in outputs
            and self.source_map.get(c.address)
        ]

    def rowset_aggregates(self) -> set[str]:
        """Rowset outputs rendering an aggregate this grouped CTE computes."""
        if not self.group_to_grain:
            return set()
        rollup = {c.address for c in self.rollup_concepts}
        return {
            c.address
            for c in self.output_columns
            if c.derivation == Derivation.ROWSET
            and self._has_local_aggregate(c, rollup)
        }

    def _has_local_aggregate(self, c: BuildConcept, rollup_addresses: set[str]) -> bool:

        # does the rendered column value of `c` contain an aggregate computed
        # in this CTE? A concept sourced from a parent is a plain column here,
        # so any aggregate in its lineage was already materialized upstream,
        # unless it is a partial this CTE re-sums.
        if c.address in rollup_addresses:
            return True
        if len(self.source_map.get(c.address, [])) > 0:
            return False
        if c.derivation == Derivation.AGGREGATE:
            return True
        # a rowset output renders as its underlying content here; mirror
        # check_is_not_in_group and recurse so a rowset aggregate is still
        # recognized as aggregate-bearing (e.g. inside a `agg / dim` ratio).
        if c.derivation == Derivation.ROWSET and isinstance(c.lineage, BuildRowsetItem):
            return self._has_local_aggregate(c.lineage.content, rollup_addresses)
        if (
            c.purpose == Purpose.METRIC
            and isinstance(c.lineage, BuildFunction)
            and c.lineage.operator in FunctionClass.AGGREGATE_FUNCTIONS.value
        ):
            return True
        # A predicate input a parent materializes is a plain column above;
        # one folded into this CTE (`min(height) ? ...` collapsed into the
        # `min`'s GROUP) is computed here like the content.
        # An elided CASE renders the content alone.
        if c.derivation == Derivation.FILTER and isinstance(c.lineage, BuildFilterItem):
            args = (
                c.lineage.content_concept_arguments
                if filter_case_elided(self, c.lineage)
                else c.lineage.rendered_concept_arguments
            )
            return any(self._has_local_aggregate(x, rollup_addresses) for x in args)
        if c.derivation == Derivation.BASIC and c.lineage:
            return any(
                self._has_local_aggregate(x, rollup_addresses)
                for x in c.lineage.rendered_concept_arguments
            )
        return False

    def _check_is_not_in_group(
        self, c: BuildConcept, rollup_addresses: set[str]
    ) -> bool:
        if c.address in rollup_addresses:
            return True
        if self.filter_collapses_to_grain(c):
            return True
        if len(self.source_map.get(c.address, [])) > 0:
            return False
        if c.derivation == Derivation.ROWSET:
            assert isinstance(c.lineage, BuildRowsetItem)
            return self._check_is_not_in_group(c.lineage.content, rollup_addresses)

        # An aligned multiselect column resolves, in this arm CTE, to the
        # underlying per-arm concept and inherits its group-ness: aligning
        # an aggregate must not add it to the GROUP BY; aligning a dimension
        # keeps it a group key. Derive items are computed at the merge
        # grain, never a group key here.
        if c.derivation == Derivation.MULTISELECT:
            assert isinstance(c.lineage, BuildMultiSelectLineage)
            if c.address in c.lineage.calculated_derivations:
                return True
            try:
                return self._check_is_not_in_group(
                    c.lineage.find_source(c, self), rollup_addresses
                )
            except UnionOutputResolutionError:
                return False

        if c.derivation == Derivation.CONSTANT:
            return True
        if c.purpose == Purpose.CONSTANT and c.is_aggregate:
            return True

        if (
            c.derivation in (Derivation.BASIC, Derivation.FILTER, Derivation.GROUP_TO)
            and c.lineage
        ):
            # A GROUP_TO (`group(agg, key)`) renders as its inner aggregate
            # value, so it follows that aggregate and is never a group key.
            if (
                isinstance(c.lineage, BuildFunction)
                and c.lineage.operator == FunctionType.GROUP
            ):
                return self._check_is_not_in_group(
                    c.lineage.concept_arguments[0], rollup_addresses
                )
            if all(
                self._check_is_not_in_group(x, rollup_addresses)
                for x in c.lineage.rendered_concept_arguments
            ):
                return True
            # a basic expression mixing a group key with a locally-computed
            # aggregate (e.g. a ratio `a / sum(x)`) contains an aggregate and
            # cannot appear in GROUP BY
            return bool(self._has_local_aggregate(c, rollup_addresses))
        return c.purpose == Purpose.METRIC

    def _read_values(
        self, c: BuildConcept, rollup_addresses: set[str]
    ) -> list[BuildConcept]:
        # an aggregate value a parent computed, read bare inside an
        # expression this CTE aggregates (`sum(n) / total` beside a joined
        # grand total): constant per group, so a group key of its own
        if self.source_map.get(c.address) and c.address not in rollup_addresses:
            return [c] if c.is_aggregate else []
        if c.derivation != Derivation.BASIC or c.lineage is None:
            return []
        return [
            value
            for x in c.lineage.rendered_concept_arguments
            for value in self._read_values(x, rollup_addresses)
        ]
