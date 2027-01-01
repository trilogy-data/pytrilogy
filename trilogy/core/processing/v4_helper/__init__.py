"""Helpers behind `concept_strategies_v4.search_concepts`.

Each stage of discovery lives in its own module:

    constants         : derivation classifications, FINAL sentinel
    history           : V4History, the per-request cache bundle
    models            : BuildInfo result bundle + internal GroupBucket
    materialized_roots : the materialized-root pre-pass
                        (over materialized_rollups and materialized_scan)
    plan_front        : the roots one graph build plans from
    front_build       : one discovery's build from its concept graph
    concept_graph     : stage 1: build the concept-lineage DAG
                        (steps: concept_graph_walk, _grains, _backfill,
                        _alternatives, _aggregates, _relations,
                        _conditions, _existence, over concept_graph_base)
    keyspace          : the plan's row universe (keyspace_regions,
                        _region_reads, _witness, _unnamed, over
                        keyspace_entities and keyspace_facts)
    region_domains    : a region's own rows as a domain (region_domain_scope,
                        _feeds, _streams, over region_domain_base);
                        region_entry says where its rows enter
    group_graph       : stage 2: collapse concepts into co-projectable groups
                        (steps: group_graph_sets, _reads, _contracts,
                        _buckets, _conditions, over group_graph_base;
                        the sets' steps: group_graph_io, _facts,
                        _capability, over group_graph_set_records)
    group_rules       : stage 2: the per-derivation grouping rules
                        (group_rule_roots, _aggregates, _signatures, over
                        group_rule_base)
    gate_members      : stage 3: which members of a key the source of an
                        aggregate gate in the WHERE has to hold
    member_rows       : stage 2: the aggregates reading only the rows that
                        name a member of a key
    condition_placement : stage 2: place the WHERE's atoms on groups
                        (steps: placement_atom, placement_relation_hosts,
                        placement_exposing, placement_scope, placement_base;
                        the atom's steps: placement_upstream,
                        _region_domain, _candidates, _elected_hosts,
                        _host_filters)
    root_partition    : stage 2: split the root demand by reader
                        (root_peel, root_dimension_clusters,
                        root_condition_scans, over root_partition_base)
    strategy_builder  : stage 3/4: walk groups and emit a StrategyNode tree
                        (plan_folds, build_cover, group_build and
                        final_assembly, over the shared reads in
                        planned_keys, grain_contract, existence_wiring,
                        parent_folds, group_demand, group_parts and
                        strategy_common)
    group_build       : stage 3: one group's node, over group_parents
                        (group_parent_reads, _slices, _dedup, _shapes) and
                        group_merge (group_premerge, group_merge_aggregates,
                        _passengers)
    planned_keys      : the keys a plan carries (planned_key_sides,
                        _widening, _lookups, planned_join_keys)
    final_assembly    : stage 4: FINAL (final_sole_contributor and
                        final_facts, over final_assembly_records)
    final_merge       : stage 4: FINAL over several contributors
                        (final_merge_sides, _bridges, _roots)
    join_plan         : FINAL's join plan (join_plan_carries, _pairings,
                        over join_plan_held, _identity and _model)

Source selection for one group is its own stack, layered so that only the
bottom of it reads build models:

    network_model       : the vocabulary: candidates, covers, obligations, cost
    network_build       : stage A: label the network (with its steps
                          network_candidates, network_inputs and
                          network_nulls, the ONLY build-model reader)
    network_coalescing  : stage A: presence probes and union-join axis families
    network_topology    : how a cover hangs together; shared by the two stages
    network_obligations : what a partial cover still owes
    network_search      : stages B/C: enumerate, reduce, cost, choose
    source_planning     : turns the chosen sources into StrategyNodes; keeps
                          its recursion (plan_source and the planners that
                          call it back). Its steps: source_search,
                          source_bridge, source_bridge_scan,
                          source_connectors, source_merge,
                          source_finer_rollup, source_summary_rows and
                          source_holders, over source_request
"""

from .concept_graph import build_concept_graph
from .concept_graph_walk import classify_depth
from .constants import (
    FINAL_NODE_ID,
    GROUPING_DERIVATIONS,
    ROW_SHAPE_BARRIER_DERIVATIONS,
)
from .group_graph import build_group_graph
from .history import V4History
from .models import (
    BuildInfo,
    ConceptAttrs,
    FinalAssemblyContract,
    GroupAttrs,
    GroupBucket,
    GroupInputContract,
    InputChannel,
)
from .strategy_builder import build_strategy_node

__all__ = [
    "FINAL_NODE_ID",
    "GROUPING_DERIVATIONS",
    "ROW_SHAPE_BARRIER_DERIVATIONS",
    "BuildInfo",
    "ConceptAttrs",
    "FinalAssemblyContract",
    "GroupAttrs",
    "GroupBucket",
    "GroupInputContract",
    "InputChannel",
    "V4History",
    "build_concept_graph",
    "build_group_graph",
    "build_strategy_node",
    "classify_depth",
]
