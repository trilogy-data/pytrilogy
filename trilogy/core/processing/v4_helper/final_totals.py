"""FINAL's totals beside its rows: a total the select shows is one row whatever
the WHERE keeps, so the rows are LEFT joined onto it, filtered first. One only
the WHERE reads is a gate, joined with the rows it tests."""

from dataclasses import dataclass

from trilogy.core import graph as nx
from trilogy.core.enums import Derivation, Granularity, JoinType
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.processing.nodes import GroupNode, MergeNode, StrategyNode
from trilogy.core.processing.nodes.base_node import NodeJoin
from trilogy.utility import unique

from .constants import FINAL_NODE_ID
from .group_build import _is_total_group
from .models import GroupAttrs


@dataclass(frozen=True)
class _TotalSides:
    """The groups holding the totals shown, and the rows beside them."""

    totals: dict[str, list[BuildConcept]]
    rows: list[BuildConcept]


def total_sides(
    built: dict[str, StrategyNode],
    attrs: dict[str, GroupAttrs],
    mandatory_list: list[BuildConcept],
    shown: frozenset[str],
    group_graph: nx.DiGraph,
) -> _TotalSides | None:
    """The totals' own groups apart from the rows, or None where no total is
    shown or one has no group (a summary holding it with the rows). One built at
    another grain is no total: left to the merge, whose guards name it. So is
    one a gate at FINAL is still to test: its row is not sure."""
    totals: dict[str, list[BuildConcept]] = {}
    for gid in built if shown else ():
        if (
            _holds_total(attrs[gid])
            and _one_row(built[gid])
            and _past_gates(gid, attrs, group_graph)
        ):
            members = set(attrs[gid].members)
            own = [c for c in mandatory_list if c.address in shown & members]
            totals |= {gid: own} if own else {}
    held = {c.address for concepts in totals.values() for c in concepts}
    if not shown or held != shown:
        return None
    rows = [c for c in mandatory_list if c.address not in held]
    if rows and all(c.granularity == Granularity.SINGLE_ROW for c in rows):
        return None
    if any(c.grain.total and not c.grain.components for c in rows):
        return None
    return _TotalSides(totals, rows)


def _past_gates(
    gid: str, attrs: dict[str, GroupAttrs], group_graph: nx.DiGraph
) -> bool:
    """Every gate of one-row values FINAL tests is tested below `gid` too."""
    below = {gid, *nx.ancestors(group_graph, gid)} & attrs.keys()
    return all(
        any(atom in attrs[g].condition_atoms for g in below)
        for atom in attrs[FINAL_NODE_ID].condition_atoms
        if all(c.granularity == Granularity.SINGLE_ROW for c in atom.row_arguments)
    )


def _holds_total(group: GroupAttrs) -> bool:
    """Its own group, or a summary's that gives only totals."""
    return _is_total_group(group) or group.derivation == Derivation.ROOT


def total_nodes(
    sides: _TotalSides, built: dict[str, StrategyNode]
) -> list[StrategyNode]:
    heads: list[StrategyNode] = []
    for gid, concepts in sides.totals.items():
        head = built[gid].copy()
        head.set_output_concepts(unique(concepts, "address"))
        heads.append(head)
    return heads


def beside_totals(
    totals: list[StrategyNode],
    rows: list[StrategyNode],
    outputs: list[BuildConcept],
    environment: BuildEnvironment,
) -> StrategyNode:
    if len(totals) == 1 and not rows:
        return totals[0]
    return join_onto(totals[0], rows, totals[1:], outputs, environment)


def kept_sides(
    node: StrategyNode | None, rows: bool
) -> tuple[list[StrategyNode], list[StrategyNode]] | None:
    """The totals and the rows of a plan FINAL joined (`beside_totals`)."""
    if node is None or node.conditions is not None:
        return None
    if rows:
        joins = (node.node_joins or []) if isinstance(node, MergeNode) else []
        kept = any(join.keeps_row for join in joins)
        return (node.parents[:-1], node.parents[-1:]) if kept else None
    totals = node.parents if isinstance(node, MergeNode) else [node]
    sure = all(_one_row(t) and not _passed_on(t) for t in totals)
    return (totals, []) if sure else None


def _one_row(node: StrategyNode) -> bool:
    """A group of all it reads, by no key: a summary's holds its keys' values."""
    return (
        isinstance(node, GroupNode)
        and node.conditions is None
        and all(c.granularity == Granularity.SINGLE_ROW for c in node.output_concepts)
    )


def _passed_on(total: StrategyNode) -> bool:
    """The total is one row in a parent already: a gate between can drop it."""
    held = {c.address for c in total.output_concepts if c.is_aggregate}
    return any(
        held & {c.address for c in p.usable_outputs}
        and not p.resolve().grain.components
        for p in total.parents
    )


def _apart(base: StrategyNode, beside: list[StrategyNode]) -> list[StrategyNode]:
    """The nodes that resolve to a source of their own: one read off another's
    rows, by the same grouping, is merged into it."""
    by_source = {n.resolve().identifier: n for n in [*reversed(beside), base]}
    return [n for n in beside if by_source[n.resolve().identifier] is n]


def join_onto(
    base: StrategyNode,
    rows: list[StrategyNode],
    beside: list[StrategyNode],
    outputs: list[BuildConcept],
    environment: BuildEnvironment,
    depth: int = 0,
    full: bool = False,
) -> StrategyNode:
    """`base`'s row, the one-row values beside it and the rows, each NULL where
    it has none; `full` where `base` may have no row either."""
    padded = [(p, JoinType.FULL if full else JoinType.LEFT_OUTER) for p in rows]
    left = [(p, JoinType.LEFT_OUTER) for p in beside]
    joined = [*padded, *left] if full else [*left, *padded]
    parents = [base, *(p for p, _ in joined)]
    own = _apart(base, parents[1:])
    return MergeNode(
        input_concepts=unique(
            [c for p in parents for c in p.usable_outputs], "address"
        ),
        output_concepts=unique(outputs, "address"),
        environment=environment,
        parents=parents,
        node_joins=[
            NodeJoin(left=base, right=p, join_type=how, concepts=[], keeps_row=True)
            for p, how in joined
            if any(p is n for n in own)
        ],
        partial_concepts=unique(
            [c for p in parents for c in p.partial_concepts], "address"
        ),
        nullable_concepts=unique(
            [c for p in parents[0 if full else 1 :] for c in p.usable_outputs],
            "address",
        ),
        preserve_parents=True,
        depth=depth,
    )
