"""The optimizer's probes of a CTE's render: which parent columns it
consumes, how much a fold repeats and which parent column a bare reference
renders to. All are resolved, never rendered
(`trilogy.dialect.read_resolution`).

Each asks a fresh base dialect rather than the statement's, so no decision
depends on the target engine. This module is the optimizer's one read of the
dialect layer."""

from contextlib import suppress
from typing import TYPE_CHECKING

from trilogy.constants import CONFIG
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.execute.cte import CTE, UnionCTE
from trilogy.core.models.execute.joins import Join
from trilogy.core.models.execute.recursive_cte import RecursiveCTE

if TYPE_CHECKING:
    from trilogy.dialect.base import BaseDialect
    from trilogy.dialect.read_resolution import ReadNode


def _probe_dialect() -> "BaseDialect":
    from trilogy.dialect.base import BaseDialect

    return BaseDialect()


def fold_growth(cte: CTE, parent: CTE) -> int:
    """How much `cte` folded into `parent` repeats, counted off the read
    tree with nothing rendered: every read past the first of a column the
    parent computes becomes a copy of its expression, weighed by the terms
    that expression renders."""
    computed = [
        c for c in parent.output_columns if not parent.source_map.get(c.address)
    ]
    if not computed:
        return 0
    counts = _read_tree(_fold_reads(cte), cte).read_counts()
    growth = 0
    for column in computed:
        repeats = counts[(parent.name, column.address)] - 1
        if repeats > 0:
            growth += repeats * _read_tree([column], parent).size()
    return growth


def _fold_reads(cte: CTE) -> list[BuildConcept]:
    reads = [c for c in cte.output_columns if c.address not in cte.hidden_concepts]
    if cte.condition is not None:
        reads += cte.condition.rendered_concept_arguments
    return reads


def _read_tree(columns: list[BuildConcept], cte: CTE) -> "ReadNode":
    from trilogy.dialect.read_resolution import ReadNode, ReadResolver

    resolver = ReadResolver(_probe_dialect())
    node = ReadNode()
    for column in columns:
        with suppress(Exception):  # unrenderable here: nothing to repeat
            node.children.append(resolver.concept(column, cte))
    return node


def may_read(cte: CTE, parent: CTE | UnionCTE) -> set[str] | None:
    """Every address a render of `cte` could read off `parent`, without the
    render: a bound on `cte_used_map(cte)[parent.name]`, so an address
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


def cte_used_map(cte: CTE | UnionCTE) -> dict[str, set[str]]:
    """The per-parent map of addresses a render of ``cte`` consumes, resolved
    without rendering it. The resolver follows alias/lineage chains as the
    renderer does, so it captures concepts reached via
    ``output_column.lineage`` that a shallow ``output_columns`` scan would
    miss."""
    from trilogy.dialect.read_resolution import ReadResolver

    used = ReadResolver(_used_map_dialect()).cte(cte).used_map()
    if CONFIG.optimizations.enforce_fixpoint_contract:
        _check_rendered_reads(cte, used)
        if isinstance(cte, CTE):
            _check_read_bounds(cte, used)
    return used


def _used_map_dialect() -> "BaseDialect":
    renderer = _probe_dialect()
    renderer.SUPPORTS_AGGREGATE_GROUPING_MODES = True
    renderer.SUPPORTS_QUALIFY = True
    return renderer


def _check_rendered_reads(cte: CTE | UnionCTE, resolved: dict[str, set[str]]) -> None:
    """The resolver decides as the renderer does: every probe under the
    contract renders too, and the two must read alike."""
    renderer = _used_map_dialect()
    renderer.render_cte(cte)
    rendered = {k: v for k, v in renderer.used_map.items() if v and "INVALID" not in k}
    if resolved == rendered:
        return
    raise RuntimeError(
        f"{cte.name} resolves reads its render does not make: "
        + "; ".join(
            f"{k}: +{sorted(resolved.get(k, set()) - rendered.get(k, set()))}"
            f" -{sorted(rendered.get(k, set()) - resolved.get(k, set()))}"
            for k in sorted(set(resolved) | set(rendered))
            if resolved.get(k) != rendered.get(k)
        )
    )


def consumed_parent_column(
    column: BuildConcept, cte: CTE, parent: CTE
) -> BuildConcept | None:
    """The parent output column `cte` actually renders `column` from, when that
    render is a bare parent-column reference (`"parent"."T"`); None otherwise.

    Pseudonym recovery may pick any exposed twin T, including a scoped-join
    canonical whose coalesce expression the lineage chain never mentions, so T
    is the column the read tree resolves, not one predicted from lineage."""
    from trilogy.dialect.read_resolution import ReadResolver

    bare: tuple[str, str] | None = None
    with suppress(Exception):  # unresolvable: not a bare reference
        bare = ReadResolver(_probe_dialect()).concept(column, cte).bare
    consumed = _parent_output(bare, parent)
    if CONFIG.optimizations.enforce_fixpoint_contract:
        _check_rendered_column(column, cte, parent, consumed)
    return consumed


def _parent_output(bare: tuple[str, str] | None, parent: CTE) -> BuildConcept | None:
    if bare is None or bare[0] != parent.safe_identifier:
        return None
    return next((c for c in parent.output_columns if c.safe_address == bare[1]), None)


def _check_rendered_column(
    column: BuildConcept, cte: CTE, parent: CTE, resolved: BuildConcept | None
) -> None:
    """The resolved bare column must be the one a render writes."""
    renderer = _probe_dialect()
    rendered = ""
    with suppress(Exception), renderer.one_render_per_concept():
        rendered = renderer.render_concept_sql(column, cte, alias=False)
    q = renderer.QUOTE_CHARACTER
    prefix = f"{q}{parent.safe_identifier}{q}.{q}"
    bare = rendered.startswith(prefix) and rendered.count(q) == 4
    expected = _parent_output(
        (parent.safe_identifier, rendered[len(prefix) : -1]) if bare else None, parent
    )
    if expected is not resolved:
        raise AssertionError(
            f"bare column of {column.address} in {cte.name} resolved"
            f" {resolved and resolved.address}, rendered {rendered!r}"
        )
