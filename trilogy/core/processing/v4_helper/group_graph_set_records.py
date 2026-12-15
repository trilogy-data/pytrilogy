"""The records the concept-set passes share: a group's facts and an input pass."""

from collections.abc import Iterable
from dataclasses import dataclass, field

from trilogy.core import graph as nx
from trilogy.core.enums import Derivation

from .edges import EdgeMap
from .group_behaviors import Behavior
from .group_graph_base import Demand
from .models import GroupAttrs


def _leaf_inputs(
    starts: Iterable[str], primaries: set[str], lineage_parents: dict[str, set[str]]
) -> set[str]:
    """The first non-primary lineage ancestors of the primaries in `starts`:
    the columns a group actually consumes for them. Walks through primaries
    computed inside the group (a primary whose lineage arg is another primary,
    such as a chained rename) so the demand bottoms out on real inputs, not
    intermediates."""
    leaves: set[str] = set()
    for c in starts:
        stack = list(lineage_parents.get(c, set()))
        seen: set[str] = set()
        while stack:
            p = stack.pop()
            if p in seen:
                continue
            seen.add(p)
            if p in primaries:
                stack.extend(lineage_parents.get(p, set()))
            else:
                leaves.add(p)
    return leaves


@dataclass
class GroupFacts:
    primary: set[str]
    grain: frozenset[str]
    derivation: Derivation | None
    behavior: Behavior
    native_grain: frozenset[str] = frozenset()

    def regrain(self, grain: frozenset[str]) -> None:
        """Re-anchor the rows this group emits, declared and native alike."""
        self.grain = grain
        self.native_grain = grain


@dataclass
class GroupIOPlan:
    capability: dict[str, set[str]] = field(default_factory=dict)
    outputs: dict[str, set[str]] = field(default_factory=dict)
    inputs: dict[str, set[str]] = field(default_factory=dict)

    @classmethod
    def for_groups(cls, group_graph: nx.DiGraph) -> "GroupIOPlan":
        return cls(
            capability={gid: set() for gid in group_graph.nodes},
            outputs={gid: set() for gid in group_graph.nodes},
            inputs={gid: set() for gid in group_graph.nodes},
        )


@dataclass
class _InputPass:
    """What `_concept_sets` derives before its reverse pass, read by
    each group's inputs (`_group_inputs`)."""

    demand: "Demand"
    attrs: dict[str, GroupAttrs]
    domain_carried: dict[str, set[str]]
    domain_gids: set[str]
    domain_members: dict[str, set[str]]
    existence_demand: dict[str, set[str]]
    facts: dict[str, GroupFacts]
    final_condition_args: set[str]
    final_gate_grains: frozenset[str]
    group_edges: EdgeMap
    group_graph: nx.DiGraph
    io: GroupIOPlan
    lineage_sub: nx.DiGraph
    mandatory_alias_addresses: set[str]
    region_join_keys: frozenset[str]
    solid: set[str]
    pin_anchors: dict[str, frozenset[str]]
    # the group holding a scoped rowset join's rows under the WHERE, if any
    joined_rows: str | None
    # the rowsets each aggregate group's rows come from (`GroupBucket.populations`)
    populations: dict[str, frozenset[str]]
