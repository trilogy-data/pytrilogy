"""Warnings read off the scopes: a filtered window, and a scoped join
side nothing reads."""

from __future__ import annotations

from trilogy.core.enums import JoinType
from trilogy.core.models.environment.environment import Environment
from trilogy.core.scope_diagnostics.render import _render_scoped_join
from trilogy.core.scope_diagnostics.scopes import DerivedValueScope, _short
from trilogy.core.statements.author import SelectJoin


def _window_filter_is_deliberate(scope: DerivedValueScope) -> bool:
    """The bookend shape: widen the window's navigation axis in the WHERE so
    `lag`/`lead` have neighbours, then narrow back to the reporting range in the
    HAVING. Either signal — the WHERE axis re-constrained post-window, or a
    WHERE that only touches concepts the window orders by — means the author
    already split the work between the two clauses, so telling them to use a
    HAVING is noise."""
    if not scope.where_concepts:
        # filters came from filtered arguments or a consumed rowset, not from a
        # statement WHERE — nothing here proves intent either way
        return False
    if scope.where_concepts & scope.having_concepts:
        return True
    return bool(scope.order_by_concepts) and scope.where_concepts.issubset(
        scope.order_by_concepts
    )


def scoped_join_unused_side_warnings(
    environment: Environment, join_clauses: list[SelectJoin], used_datasources: set[str]
) -> list[dict]:
    """A scoped join whose one side is referenced only as its join key plans
    without that side: `subset join prem.k = pa.k` with nothing else from
    `prem` scans `pa` alone, and a projected `prem.k` renders from `pa`. The
    rows are right by the never-drop-a-row rule, but nothing tells the reader
    the narrow side was dropped, so name it with the pin and the inversion.
    Owners are the side's model as authored, whatever this plan's scope hid.
    ``used_datasources`` are the identifiers the finished plan reads from."""
    out: list[dict] = []
    for join in join_clauses:
        for side, other in (
            (join.source_address, join.target_address),
            (join.target_address, join.source_address),
        ):
            owners = sorted(
                ds.identifier
                for ds in environment.datasources.values()
                if any(c.address == side for c in ds.output_concepts)
            )
            if not owners or set(owners) & used_datasources:
                continue
            short_side, short_other = _short(side), _short(other)
            hints = [
                (
                    f"to keep only rows present in {owners[0]}, add "
                    f"`where {short_side} is not null`"
                )
            ]
            if (join.authored or join.join_type) is JoinType.SUBSET:
                hints.append(
                    f"to drive the query from {owners[0]}, write "
                    f"`subset join {short_other} = {short_side}`"
                )
            out.append(
                {
                    "kind": "scoped_join_side_unused",
                    "side": short_side,
                    "join": _render_scoped_join(join),
                    "message": (
                        f"`{short_side}` is referenced only as a join key, so its "
                        f"model ({', '.join(owners)}) contributed no rows: the key "
                        f"was read from `{short_other}`'s side and no row was "
                        f"dropped. {'; '.join(hints)}."
                    ),
                }
            )
    return out


def derived_value_warnings(scopes: list[DerivedValueScope]) -> list[dict]:
    """Actionable warnings distilled from the factual scope records: computation
    shapes that usually mean a filter or grain was misapplied. Observational
    only — each entry names the value, its computed form, and the fix.

    Two patterns are flagged:

    - a window value in the SELECT with a WHERE clause filtering its inputs —
      WHERE removes rows BEFORE the window computes, so filtering the window
      result needs a HAVING (suppressed for the deliberate bookend shape, see
      `_window_filter_is_deliberate`);
    - an aggregate in the WHERE that pinned no grain and so inherited the
      SELECT grain instead of computing a single global value."""
    out: list[dict] = []
    for scope in scopes:
        if (
            scope.kind == "window"
            and scope.role == "selected_output"
            and scope.input_row_filters
            and not _window_filter_is_deliberate(scope)
        ):
            out.append(
                {
                    "kind": "window_filter_needs_having",
                    "name": scope.name,
                    "expression": scope.expression,
                    "input_row_filters": scope.input_row_filters,
                    "message": (
                        f"WHERE ({'; '.join(scope.input_row_filters)}) removes rows "
                        f"BEFORE the window '{scope.expression}' is computed, so it "
                        "cannot filter on the window result. To keep only rows by "
                        "the post-window value (e.g. a rank cutoff), filter it in a "
                        "HAVING clause instead."
                    ),
                }
            )
        if (
            scope.kind == "aggregate"
            and scope.role == "where_gate"
            and scope.grain_inherited
            and scope.group_by != ["*"]
        ):
            grain = ", ".join(scope.group_by)
            out.append(
                {
                    "kind": "where_aggregate_inherited_grain",
                    "name": scope.name,
                    "expression": scope.expression,
                    "group_by": scope.group_by,
                    "message": (
                        f"Aggregate '{scope.expression}' in the WHERE clause pinned "
                        f"no grain, so it inherited the SELECT grain (group_by: "
                        f"{grain}) rather than computing a single global value. If "
                        "you meant a global comparison, pin it with `by *`."
                    ),
                }
            )
    return out
