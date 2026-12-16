"""Plan_source's finish: the region holders it reads and the scans it marks
grouped."""

from __future__ import annotations

from collections.abc import Sequence

from trilogy.core.processing.aggregate_rollup import at_own_grain
from trilogy.core.processing.nodes import MergeNode, SelectNode, StrategyNode
from trilogy.core.processing.nodes.base_node import region_reads
from trilogy.core.processing.nodes.select_node_v2 import row_chain
from trilogy.core.processing.v4_helper.condition_injection import condition_row_args
from trilogy.core.processing.v4_helper.source_request import SourceRequest


def _mark_grouped_at_source(node: StrategyNode) -> None:
    """Mark each node of a source plan that groups datasource rows; the
    caller may re-wrap or drop the plan's top node."""
    seen: set[int] = set()
    stack = [node]
    while stack:
        current = stack.pop()
        if id(current) in seen:
            continue
        seen.add(id(current))
        if current.force_group:
            current.grouped_at_source = True
        stack.extend(current.parents)


def _holder_node(
    scan: SelectNode, spans: frozenset[str], holders: Sequence[StrategyNode]
) -> StrategyNode | None:
    """The built node holding `spans`' rows that renders what `scan` reads off
    the holder's table."""
    wanted = {c.address for c in scan.output_concepts}
    stack, seen = list(holders), set[int]()
    while stack:
        current = stack.pop()
        if id(current) in seen or not spans <= region_reads(current):
            continue
        seen.add(id(current))
        holder = next((n for n in row_chain(current) if spans <= n.region_spans), None)
        if (
            holder is not None
            and holder.grain is not None
            and holder.grain.components <= wanted
            and wanted <= {c.address for c in current.usable_outputs}
            and not wanted & {c.address for c in current.partial_concepts}
        ):
            return current
        if not current.region_boundary:
            stack.extend(current.parents)
    return None


def _read_holders(
    node: StrategyNode, holders: Sequence[StrategyNode], reads: frozenset[str]
) -> StrategyNode:
    """A scan binding a holder span the group reads whole re-reads the
    holder's table: the plan reads the holder's built node there instead, so
    the merge joining it joins the holder's rows (`merge_node_joins.joined_scope`)."""
    if (
        isinstance(node, SelectNode)
        and node.datasource is not None
        and node.conditions is None
    ):
        partial = {c.address for c in node.partial_concepts}
        spans = reads & ({c.address for c in node.output_concepts} - partial)
        held = _holder_node(node, spans, holders) if spans else None
        if held is None:
            return node
        if {c.address for c in held.usable_outputs} == {
            c.address for c in node.output_concepts
        }:
            return held.copy()
        return SelectNode(
            input_concepts=list(node.output_concepts),
            output_concepts=list(node.output_concepts),
            environment=node.environment,
            parents=[held.copy()],
            grain=node.grain,
        )
    if not isinstance(node, MergeNode):
        return node
    parents = [_read_holders(parent, holders, reads) for parent in node.parents]
    if all(new is old for new, old in zip(parents, node.parents)):
        return node
    clone = node.copy()
    clone.replace_parents(parents)
    clone.rebuild_cache()
    return clone


def _gates_a_pending_partial(request: SourceRequest, node: StrategyNode) -> bool:
    """The request's WHERE reads an aggregate a node of `node` filters on while
    holding it only as a partial finer than its own grain (`sum(x) by city` off `(city, species)` summary
    rows): filtered there, it is re-summed at the select's grain, never its
    own (`Rollup.gate_partial_resummed_off_its_grain`). The aggregate's own
    group answers it instead."""
    gated = {
        c.address
        for clause in (request.conditions, request.deferred_conditions)
        if clause is not None
        for c in condition_row_args(clause)
        if c.is_aggregate
    }
    if not gated:
        return False
    stack = [node]
    while stack:
        current = stack.pop()
        stack.extend(current.parents)
        if current.conditions is None:
            continue
        applied = gated & {c.address for c in current.conditions.row_arguments}
        resolved = current.resolve()
        if any(
            c.address in applied and not at_own_grain(c, resolved.grain)
            for c in resolved.rollup_concepts
        ):
            return True
    return False
