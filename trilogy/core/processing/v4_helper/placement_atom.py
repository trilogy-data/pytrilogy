"""One WHERE atom's placement: its candidate groups, the upstream-most of
them, a region domain's own placement and the relation hosts it reads
through."""

from trilogy.core.models.build.condition_null_proofs import gather_non_null_proofs
from trilogy.core.models.build.conditions import BoolExpr

from .placement_base import ConditionPlacement, PlacementReason, _PlacementScope
from .placement_candidates import _atom_candidates
from .placement_elected_hosts import (
    _elected_hosts,
    _post_aggregation_hosts,
    _reads_past_region_domain,
    _row_stream_hosts,
)
from .placement_host_filters import (
    _cross_grain_hosts,
    _disconnected_gate,
    _joined_rows_placement,
    _unbarred_hosts,
    _within_producer_closures,
)
from .placement_region_domain import _region_domain_placement
from .placement_relation_hosts import _at_final, _relation_hosts
from .placement_upstream import _upstream_most_placements


def _holds_on_null(atom: BoolExpr, row_inputs: set[str]) -> bool:
    """Whether a padded row can pass the atom. A membership that rejects a
    NULL of every column it reads keeps its upstream hosts; OR'd with
    another family's atom (`user_id = 3 or product_id in <set>`) it holds
    where its own column pads, so it is tested where the region's rows join
    back."""
    return not any(atom.existence_arguments) or not row_inputs <= (
        gather_non_null_proofs(atom)
    )


def _place_atom(atom: BoolExpr, scope: _PlacementScope) -> list[ConditionPlacement]:
    """Where one decomposed condition atom is injected."""
    row_inputs = {c.address for c in atom.row_arguments}
    if (placed := _joined_rows_placement(atom, row_inputs, scope)) is not None:
        return placed
    candidates = _atom_candidates(atom, row_inputs, scope)
    candidates, placed = _relation_hosts(atom, row_inputs, candidates, scope)
    if placed is not None:
        return placed
    candidates, placed = _post_aggregation_hosts(atom, row_inputs, candidates, scope)
    if placed is not None:
        return placed
    restricted, placed = _within_producer_closures(atom, row_inputs, candidates, scope)
    if placed is not None:
        return placed
    if _holds_on_null(atom, row_inputs) and _reads_past_region_domain(
        row_inputs, scope
    ):
        return [_region_domain_placement(atom, row_inputs, candidates, scope)]
    if (placed := _disconnected_gate(atom, row_inputs, candidates, scope)) is not None:
        return placed
    cross_grain = _cross_grain_hosts(row_inputs, restricted, scope)
    if cross_grain is not None:
        if not cross_grain:
            return [_at_final(atom, PlacementReason.FINAL_CROSS_GRAIN_AGGREGATE)]
        restricted = cross_grain
    unbarred = list(restricted)
    restricted = _row_stream_hosts(
        row_inputs, _unbarred_hosts(row_inputs, restricted, scope), scope
    )
    if not restricted:
        return [_at_final(atom, PlacementReason.FINAL_RECONVERGENCE)]
    chosen_groups = _elected_hosts(row_inputs, restricted, scope)
    return _upstream_most_placements(atom, chosen_groups, unbarred, scope)
