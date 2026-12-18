from typing import TYPE_CHECKING

from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.execute.cte import CTE

if TYPE_CHECKING:
    from trilogy.dialect.base import BaseDialect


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
    from trilogy.dialect.base import BaseDialect

    computed = [
        c for c in parent.output_columns if not parent.source_map.get(c.address)
    ]
    if not computed:
        return 0
    reads = [c for c in cte.output_columns if c.address not in cte.hidden_concepts]
    if cte.condition is not None:
        reads += cte.condition.rendered_concept_arguments
    renderer = BaseDialect()
    q = renderer.QUOTE_CHARACTER
    child_sql = "\n".join(_rendered(renderer, reads, cte))
    growth = 0
    for column, expression in zip(computed, _rendered(renderer, computed, parent)):
        reference = f"{q}{parent.safe_identifier}{q}.{q}{column.safe_address}{q}"
        growth += max(child_sql.count(reference) - 1, 0) * len(expression)
    return growth
