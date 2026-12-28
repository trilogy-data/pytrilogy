"""FINAL assembly's facts record and the filter-argument reads its steps share."""

from collections.abc import Callable, Collection
from dataclasses import dataclass

from trilogy.core import graph as nx
from trilogy.core.constants import ALL_ROWS_ADDRESS
from trilogy.core.enums import Derivation
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.conditions import BuildWhereClause
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.processing.node_generators.presence_probe import is_presence_probe
from trilogy.core.processing.nodes import StrategyNode

from .condition_injection import condition_row_args
from .final_parts import _final_dedup_targets
from .grain_contract import _dedup_to_targets
from .models import FinalAssemblyContract, GroupAttrs
from .planned_key_sides import _group_region_reads
from .strategy_common import _concepts_at, _gate_grain_keys


def _filter_arg_producers(
    group_graph: nx.DiGraph,
    attrs: dict[str, GroupAttrs],
    candidates: Collection[str],
    missing_addrs: Collection[str],
    spans: frozenset[str] = frozenset(),
) -> dict[str, str]:
    """The group producing each `missing_addr`: a FINAL-deferred filter's
    row-arg that isn't a user output (a global aggregate compared against a
    per-key aggregate)."""
    return {
        addr: gid
        for addr in sorted(missing_addrs)
        if (gid := _filter_arg_producer(group_graph, attrs, candidates, addr, spans))
    }


def _filter_arg_producer(
    group_graph: nx.DiGraph,
    attrs: dict[str, GroupAttrs],
    candidates: Collection[str],
    addr: str,
    spans: frozenset[str],
) -> str | None:
    """The most derived of `candidates` outputting `addr`; beside a region's
    rows, one carrying every span first, one reading those rows before a scan
    that lacks them, and an aggregate group only for what it computes. A one-row value comes from a group
    computing it at its own grain, never off rows that merely carry it (a
    `count(tree_id) by *` beside every tree joins on nothing)."""
    return max(
        (
            gid
            for gid in candidates
            if addr in attrs[gid].output_concepts
            # an unnest makes its rows, and carries nothing onto them
            and (
                attrs[gid].derivation != Derivation.UNNEST
                or addr in attrs[gid].primary_members
            )
        ),
        key=lambda gid: (
            spans <= set(attrs[gid].output_concepts),
            attrs[gid].grain_components == {ALL_ROWS_ADDRESS},
            # an aggregate group builds what it computes, never a coarser
            # value its stated set carries beside (`count_distinct(tag) by
            # species` on the `city, species` group)
            attrs[gid].derivation != Derivation.AGGREGATE
            or addr in attrs[gid].primary_members,
            spans <= _group_region_reads(group_graph, attrs, gid),
            sum(1 for a in nx.ancestors(group_graph, gid) if a in candidates),
        ),
        default=None,
    )


def _region_paired_args(
    filter_only: set[str],
    available: set[str],
    spans: frozenset[str],
    environment: BuildEnvironment,
) -> set[str]:
    """The FINAL atom's hidden inputs no contributor supplies. Beside a
    region's rows an aggregate pairs on its grain, read off the row stream
    (`coalesce(sum(amount) by status, 0)` needs each row's `status`)."""
    missing = filter_only - available
    if not spans:
        return missing
    grain = _gate_grain_keys(_concepts_at(environment, missing))
    return missing | (grain - available)


def _final_dedup(
    node: StrategyNode,
    holds: frozenset[str],
    mandatory_list: list[BuildConcept],
    final_contract: FinalAssemblyContract,
    environment: BuildEnvironment,
) -> tuple[StrategyNode, frozenset[str]]:
    """`_group_to_grain_if_required`, and what of `holds` the dedup keeps."""
    targets = _final_dedup_targets(node, mandatory_list, final_contract, environment)
    if targets is None:
        return node, holds
    return _dedup_to_targets(node, targets, environment), holds & {
        t.address for t in targets
    }


_ApplyFinalConditions = Callable[[StrategyNode, str, frozenset[str]], StrategyNode]


@dataclass(frozen=True)
class _FinalFacts:
    """What every FINAL path reads: the plan's inputs, the WHERE deferred onto
    FINAL, the output contract, the filter-only args that WHERE reads, the
    groups that may produce them, and `apply`, which puts a contributor under
    that WHERE."""

    group_graph: nx.DiGraph
    attrs: dict[str, GroupAttrs]
    built: dict[str, StrategyNode]
    mandatory_list: list[BuildConcept]
    environment: BuildEnvironment
    conditions: BuildWhereClause | None
    contract: FinalAssemblyContract
    filter_only_addrs: set[str]
    arg_candidates: list[str]
    apply: _ApplyFinalConditions

    @property
    def probe_args(self) -> list[BuildConcept]:
        if self.conditions is None:
            return []
        return [
            arg
            for arg in condition_row_args(self.conditions)
            if is_presence_probe(arg.address)
        ]
