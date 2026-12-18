"""The optimizer's render probes: questions about a CTE that only its SQL
answers (which parent columns a render consumes, what a column renders to).

Each asks a fresh base dialect rather than the statement's, so no decision
depends on the target engine. This module is the optimizer's one read of the
dialect layer."""

from typing import TYPE_CHECKING

from trilogy.constants import CONFIG
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.execute.cte import CTE, UnionCTE
from trilogy.core.models.execute.joins import Join
from trilogy.core.models.execute.recursive_cte import RecursiveCTE

if TYPE_CHECKING:
    from trilogy.dialect.base import BaseDialect


def _probe_dialect() -> "BaseDialect":
    from trilogy.dialect.base import BaseDialect

    return BaseDialect()


def _rendered(
    renderer: "BaseDialect", columns: list[BuildConcept], cte: CTE
) -> list[str]:
    out: list[str] = []
    with renderer.one_render_per_concept():
        for column in columns:
            try:
                out.append(renderer.render_concept_sql(column, cte, alias=False))
            except Exception:  # unrenderable here: nothing to repeat
                out.append("")
    return out


def fold_growth(cte: CTE, parent: CTE) -> int:
    """Characters of SQL `cte` folded into `parent` repeats: every read past
    the first of a column the parent computes becomes a copy of its
    expression."""
    computed = [
        c for c in parent.output_columns if not parent.source_map.get(c.address)
    ]
    if not computed:
        return 0
    reads = [c for c in cte.output_columns if c.address not in cte.hidden_concepts]
    if cte.condition is not None:
        reads += cte.condition.rendered_concept_arguments
    renderer = _probe_dialect()
    q = renderer.QUOTE_CHARACTER
    child_sql = "\n".join(_rendered(renderer, reads, cte))
    growth = 0
    for column, expression in zip(computed, _rendered(renderer, computed, parent)):
        reference = f"{q}{parent.safe_identifier}{q}.{q}{column.safe_address}{q}"
        growth += max(child_sql.count(reference) - 1, 0) * len(expression)
    return growth


def may_read(cte: CTE, parent: CTE | UnionCTE) -> set[str] | None:
    """Every address a render of `cte` could read off `parent`, without the
    render: a bound on `render_cte_used_map(cte)[parent.name]`, so an address
    outside it is provably unread. None when no bound is known.

    The renderer attributes a read to a parent from only four places: a
    column or existence read off a source its maps name (a composite
    membership may instead pick any parent carrying the whole tuple), a join
    key or guard, and a semi-join feeder. The maps over-attribute (an entry
    the consumer never renders is metadata), so this proves a column unread,
    never read."""
    if isinstance(cte, RecursiveCTE) or cte.renders_inline(parent):
        return None
    if any(semi.source is not None for semi in cte.semi_join_filters):
        return None  # a feeder rendered in place reads its own parents here
    carried = {c.address for c in parent.output_columns}
    bound: set[str] = set()
    for mapping in (cte.source_map, cte.existence_source_map):
        bound.update(
            address
            for address, sources in mapping.items()
            if parent.name in sources or address in carried
        )
    for join in cte.joins:
        if not isinstance(join, Join):
            continue
        for pair in join.pairs or []:
            bound.update((pair.left.address, pair.right.address))
        bound.update(term.concept.address for clause in join.guard for term in clause)
    for semi in cte.semi_join_filters:
        if semi.feeder == parent.name:
            bound.update(member.address for _, member in semi.keys)
    return bound


def _check_read_bounds(cte: CTE, used: dict[str, set[str]]) -> None:
    for parent in cte.parent_ctes:
        bound = may_read(cte, parent)
        if bound is None:
            continue
        escaped = used.get(parent.name, set()) - bound
        if escaped:
            raise RuntimeError(
                f"{cte.name} renders {sorted(escaped)} off {parent.name}, "
                "outside may_read's bound"
            )


def render_cte_used_map(cte: CTE | UnionCTE) -> dict[str, set[str]]:
    """Render ``cte`` against a throwaway dialect and return the per-parent map
    of addresses it actually consumed. The renderer follows alias/lineage
    chains, so it captures concepts reached via ``output_column.lineage`` that
    a shallow ``output_columns`` scan would miss."""
    renderer = _probe_dialect()
    renderer.SUPPORTS_AGGREGATE_GROUPING_MODES = True
    renderer.SUPPORTS_QUALIFY = True
    renderer.render_cte(cte)
    used = dict(renderer.used_map)
    if CONFIG.optimizations.enforce_fixpoint_contract and isinstance(cte, CTE):
        _check_read_bounds(cte, used)
    return used


def consumed_parent_column(
    column: BuildConcept, cte: CTE, parent: CTE
) -> BuildConcept | None:
    """The parent output column `cte` actually renders `column` from, when that
    render is a bare parent-column reference (`"parent"."T"`); None otherwise.

    Pseudonym recovery may pick any exposed twin T, including a scoped-join
    canonical whose coalesce expression the lineage chain never mentions, so T
    is recovered from the actual render rather than predicted from lineage."""
    renderer = _probe_dialect()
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
