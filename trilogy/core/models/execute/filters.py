"""A CTE's filters at its grain: the counts a filter zero-fills, and when
a filter collapses to the grain it is read at."""

from __future__ import annotations

from collections.abc import Iterable
from typing import TYPE_CHECKING

from trilogy.core.enums import Derivation, Granularity
from trilogy.core.models.build.concept import BuildConcept, BuildConceptArgs
from trilogy.core.models.build.conditions import and_atoms
from trilogy.core.models.build.functions import BuildFilterItem
from trilogy.core.models.build.lineage import BuildMultiSelectLineage

if TYPE_CHECKING:
    from trilogy.core.models.execute.cte import UnionCTE
    from trilogy.core.models.execute.cte_sources import CTEFields


def _spells(side: BuildConcept, spellings: set[str]) -> bool:
    return bool(({side.address} | set(side.pseudonyms)) & spellings)


def _computed_over(
    concept: BuildConcept, targets: set[str], materialized: set[str]
) -> bool:
    """`concept` is computed, through values no source column holds, off one
    of `targets`."""
    if not targets or concept.lineage is None:
        return False
    return any(
        arg.address in targets
        or (
            arg.address not in materialized
            and _computed_over(arg, targets, materialized)
        )
        for arg in concept.concept_arguments
    )


def _same_conjunction(left: object, right: object) -> bool:
    """One AND of the same atoms, however it nests: two plans of one CTE can
    group `a and b and c` differently."""
    if left == right:
        return True
    a, b = and_atoms(left), and_atoms(right)
    return len(a) == len(b) and all(x in b for x in a) and all(y in a for y in b)


def zero_filled_counts(
    outputs: Iterable[BuildConcept],
    nullable: Iterable[BuildConcept],
    rolled: Iterable[BuildConcept] | None,
    stamped: frozenset[str],
) -> frozenset[str]:
    """Every COUNT a source renders coalesced to 0: one a merge padded onto a
    region's rows (`stamped`), or one a join left NULL, which counts an empty
    group, as the granular path says. A grouping source (`rolled` given)
    computes its own counts, so only a pre-aggregated one it re-sums can be
    padded. A multiselect align vetoes all of them: a NULL count there means
    the entity is absent from that arm, not 0 facts."""
    outputs = list(outputs)
    if any(isinstance(o.lineage, BuildMultiSelectLineage) for o in outputs):
        return frozenset()
    nullable = list(nullable)
    padded = {c.address for c in nullable}
    if rolled is not None:
        padded &= {c.address for c in rolled}
    # either spelling of an address may be the COUNT: a rowset handle output
    # over one, or a count only the WHERE reads
    return stamped | {
        c.address for c in nullable + outputs if c.zero_on_empty and c.address in padded
    }


def _reads_same_sets(
    cte: CTEFields | UnionCTE, parent: CTEFields, lineage: BuildFilterItem
) -> bool:
    """A parent's WHERE guarantees a membership only against the set this CTE
    reads: one text is two sets where a WHERE reads every row and a select
    target the rows it kept (`Filters.kept_set_is_no_where_set`)."""
    return all(
        set(cte.existence_source_map.get(m.address, ()))
        == set(parent.existence_source_map.get(m.address, ()))
        for group in lineage.where.existence_arguments
        for m in group
    )


def collapses_at(c: BuildConcept, grain: set[str]) -> bool:
    """A filter whose keys the grain holds but whose predicate reads outside
    it is a property of the grain, not a grouping key: the per-row ``CASE
    WHEN cond THEN content END`` fans a key out into ``{content, NULL}``, so
    a GROUP BY on it breaks the stream's dedup to the grain. A keyless
    one-value filter collapses only in a one-row group."""
    if not isinstance(c.lineage, BuildFilterItem):
        return False
    keys = c.keys or set()
    if keys:
        if not keys <= grain:
            return False
    elif grain or c.granularity != Granularity.SINGLE_ROW:
        return False
    return not {a.address for a in c.lineage.where.row_arguments} <= grain


def collapsed_filters(cte: CTEFields) -> frozenset[str]:
    """The filters a grouping CTE renders (an output, or an argument of one
    it computes) that collapse at its grain (`collapses_at`). An aggregate
    it evaluates (or re-sums) is one value per group, like a grain key: a
    predicate reading only those needs no collapse, and wrapped in one it
    nests the aggregate inside the MAX."""
    if not cte.group_to_grain:
        return frozenset()
    grain = set(cte.grain.components)
    grain |= {c.address for c in cte.rollup_concepts}
    grain |= {
        c.address
        for c in cte.output_columns
        if c.derivation == Derivation.AGGREGATE and not cte.source_map.get(c.address)
    }
    found: set[str] = set()
    seen: set[str] = set()
    stack = list(cte.output_columns)
    while stack:
        c = stack.pop()
        if c.address in seen:
            continue
        seen.add(c.address)
        if collapses_at(c, grain):
            found.add(c.address)
        if not cte.source_map.get(c.address) and isinstance(
            c.lineage, BuildConceptArgs
        ):
            stack.extend(c.lineage.concept_arguments)
    return frozenset(found)
