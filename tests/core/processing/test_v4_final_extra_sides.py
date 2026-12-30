from dataclasses import dataclass
from types import SimpleNamespace

import pytest

from trilogy import Environment
from trilogy.core import graph as nx
from trilogy.core.enums import AggregateGroupingMode, ComparisonOperator, Derivation
from trilogy.core.exceptions import UnbuiltGroupException
from trilogy.core.models.build.conditions import BuildComparison, BuildWhereClause
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.processing.nodes import GroupNode
from trilogy.core.processing.nodes.select_node_v2 import SelectNode
from trilogy.core.processing.v4_helper.constants import FINAL_NODE_ID
from trilogy.core.processing.v4_helper.edges import EdgeAttrs, EdgeKind
from trilogy.core.processing.v4_helper.final_assembly import (
    _assemble_final_node,
    _final_extra_sides,
    _uncovered_final_side,
)
from trilogy.core.processing.v4_helper.final_assembly_records import _final_dedup
from trilogy.core.processing.v4_helper.final_merge import _join_gate_hosts
from trilogy.core.processing.v4_helper.final_parts import _FinalExtras
from trilogy.core.processing.v4_helper.final_sole_contributor import (
    _group_applies_conditions,
    _row_condition_before_aggregate,
)
from trilogy.core.processing.v4_helper.group_parent_reads import _parent_nodes_for
from trilogy.core.processing.v4_helper.models import (
    DepthLabel,
    FinalAssemblyContract,
    GroupAttrs,
)
from trilogy.core.processing.v4_helper.planned_key_sides import (
    _planned_region_reads,
    _planned_side,
)
from trilogy.core.processing.v4_helper.strategy_common import (
    _bridge_candidates,
    _FinalCover,
)

MODEL = """
key tree_id string;
property tree_id.raw_species string;
auto genus <- substring(raw_species, 1, 3);
auto x_genus <- count(tree_id) by genus;
auto is_oak <- case when raw_species = 'oak' then 1 else 0 end;
auto oaks <- sum(is_oak);
datasource trees (tree_id: tree_id, sp: raw_species)
grain (tree_id)
address trees;
"""


def _build_env() -> BuildEnvironment:
    return Environment().parse(MODEL)[0].materialize_for_select()


def _trees_scan(env: BuildEnvironment, *addresses: str) -> SelectNode:
    columns = [env.concepts[a] for a in addresses]
    return SelectNode(
        input_concepts=columns,
        output_concepts=columns,
        environment=env,
        datasource=env.datasources["trees"],
    )


def _attrs(derivation: Derivation | None, *outputs: str) -> GroupAttrs:
    return GroupAttrs(
        depth_label=DepthLabel.D0, derivation=derivation, output_concepts=outputs
    )


def test_gate_key_no_side_renders_is_joined_from_its_row_stream():
    build = _build_env()
    graph = nx.DiGraph()
    for gid in ("rows", "agg", "basic", FINAL_NODE_ID):
        graph.add_node(gid)
    attrs = {
        "rows": _attrs(Derivation.ROOT, "local.tree_id"),
        "agg": _attrs(Derivation.AGGREGATE, "local.x_genus", "local.genus"),
        "basic": _attrs(Derivation.BASIC, "local.genus", "local.tree_id"),
        FINAL_NODE_ID: _attrs(None),
    }

    extras = _final_extra_sides(
        graph,
        {},
        attrs,
        ["agg", "basic"],
        {"rows": [build.concepts["local.tree_id"]]},
        [],
        {"local.x_genus"},
        build,
    )

    assert extras.arg_producers == {"local.x_genus": "agg"}
    assert extras.gate_hosts == {"local.genus": "basic"}
    assert extras.groups == ["agg", "basic"]


def test_root_side_carries_an_argument_it_outputs():
    build = _build_env()
    graph = nx.DiGraph()
    for gid in ("rows", "basic", FINAL_NODE_ID):
        graph.add_node(gid)
    attrs = {
        "rows": _attrs(Derivation.ROOT, "local.tree_id", "local.raw_species"),
        "basic": _attrs(Derivation.BASIC, "local.genus", "local.tree_id"),
        FINAL_NODE_ID: _attrs(None),
    }

    extras = _final_extra_sides(
        graph,
        {},
        attrs,
        ["rows", "basic"],
        {"rows": [build.concepts["local.tree_id"]]},
        [],
        {"local.raw_species"},
        build,
    )

    assert extras.carried == {"local.raw_species": "rows"}
    assert extras.carried_by("rows") == ["local.raw_species"]
    assert extras.arg_producers == {}
    assert extras.groups == []


@dataclass
class _Node:
    output_concepts: list[SimpleNamespace]


def _node(*addresses: str) -> _Node:
    return _Node([SimpleNamespace(address=a) for a in addresses])


def test_gate_key_no_parent_carries_joins_its_planned_host():
    rows, basic = _node("local.tree_id"), _node("local.genus", "local.tree_id")
    extras = _FinalExtras({"local.x_genus": "agg"}, {"local.genus": "basic"})
    keys = frozenset({"local.genus"})

    assert _join_gate_hosts([rows], keys, extras, {"basic": basic}) == [rows, basic]
    assert _join_gate_hosts([basic], keys, extras, {"basic": basic}) == [basic]
    with pytest.raises(UnbuiltGroupException, match="built nothing"):
        _join_gate_hosts([rows], keys, extras, {})


def test_planned_side_that_built_nothing_raises():
    with pytest.raises(UnbuiltGroupException, match="built nothing"):
        _planned_side({}, "basic")


def test_uncovered_final_is_the_first_planned_group():
    first, second = _node("local.a"), _node("local.b")
    assert _uncovered_final_side({"b": second, "a": first}, ["a", "b"]) is first
    with pytest.raises(UnbuiltGroupException, match="built nothing"):
        _uncovered_final_side({"b": second}, ["a", "b"])


def test_bridge_candidates_are_planned_groups_decided_before_the_consumer():
    graph = nx.DiGraph()
    graph.add_edges_from([("root", "basic"), ("basic", "agg")])
    graph.add_edges_from((g, FINAL_NODE_ID) for g in ("root", "basic", "agg"))
    attrs = {
        g: _attrs(Derivation.ROOT) for g in ("root", "basic", "agg", FINAL_NODE_ID)
    }
    planned = ["root", "basic", "agg"]
    assert _bridge_candidates(graph, {}, attrs, planned, "agg") == ["basic", "root"]
    assert _bridge_candidates(graph, {}, attrs, planned) == ["agg", "basic", "root"]
    assert _bridge_candidates(graph, {}, attrs, ["root", "agg"], "agg") == ["root"]


def test_a_group_with_no_edge_to_final_bridges_nothing_there():
    graph = nx.DiGraph()
    graph.add_edges_from([("domain", "agg"), ("agg", FINAL_NODE_ID)])
    attrs = {g: _attrs(Derivation.ROOT) for g in ("domain", "agg", FINAL_NODE_ID)}
    planned = ["domain", "agg"]
    assert _bridge_candidates(graph, {}, attrs, planned) == ["agg"]
    assert _bridge_candidates(graph, {}, attrs, planned, "agg") == ["domain"]


def test_condition_phase_group_bridges_last():
    graph = nx.DiGraph()
    graph.add_edges_from([("root", "agg"), ("root_d1", "gate")])
    graph.add_edges_from((g, FINAL_NODE_ID) for g in ("root", "agg", "root_d1", "gate"))
    attrs = {g: _attrs(Derivation.ROOT) for g in ("root", "agg", FINAL_NODE_ID)}
    for g in ("root_d1", "gate"):
        attrs[g] = GroupAttrs(
            depth_label=DepthLabel.ROOT_D1, derivation=Derivation.ROOT
        )
    planned = ["root_d1", "gate", "root", "agg"]
    assert _bridge_candidates(graph, {}, attrs, planned) == [
        "agg",
        "root",
        "gate",
        "root_d1",
    ]


def test_cover_holds_what_a_contributor_renders_and_is_owed():
    env = _build_env()
    genus = env.concepts["local.genus"]
    cover = _FinalCover(
        ["basic"],
        {},
        {"basic": [genus]},
        {},
        {"basic": frozenset({"local.tree_id"})},
    )
    assert cover.holds("basic") == {"local.tree_id", "local.genus"}
    assert cover.holds("other") == set()


def _placed_atom_graph(
    host: str, mode: AggregateGroupingMode
) -> tuple[nx.DiGraph, dict[str, GroupAttrs], BuildWhereClause]:
    env = _build_env()
    atom = BuildComparison(
        left=env.concepts["local.raw_species"],
        right="oak",
        operator=ComparisonOperator.EQ,
    )
    graph = nx.DiGraph()
    graph.add_edges_from(
        [
            ("root", "agg"),
            ("agg", "basic"),
            ("basic", FINAL_NODE_ID),
            ("side", FINAL_NODE_ID),
        ]
    )
    attrs = {
        "root": _attrs(Derivation.ROOT, "local.tree_id", "local.raw_species"),
        "agg": GroupAttrs(
            depth_label=DepthLabel.D0,
            derivation=Derivation.AGGREGATE,
            primary_members=("local.x_genus",),
            grain_components=frozenset({"local.genus"}),
            grouping_mode=mode,
        ),
        "basic": _attrs(Derivation.BASIC, "local.genus"),
        "side": _attrs(Derivation.ROOT, "local.tree_id", "local.raw_species"),
        FINAL_NODE_ID: _attrs(None),
    }
    attrs[host].condition_atoms.append(atom)
    return graph, attrs, BuildWhereClause(conditional=atom)


@pytest.mark.parametrize(
    "host,mode,applied",
    [
        ("basic", AggregateGroupingMode.STANDARD, True),
        ("root", AggregateGroupingMode.ROLLUP, True),
        ("root", AggregateGroupingMode.STANDARD, True),
        ("side", AggregateGroupingMode.STANDARD, False),
        ("agg", AggregateGroupingMode.STANDARD, False),
    ],
)
def test_sole_contributor_reads_where_condition_placement_put_the_atom(
    host: str, mode: AggregateGroupingMode, applied: bool
):
    graph, attrs, where = _placed_atom_graph(host, mode)
    assert _group_applies_conditions(graph, attrs, "basic", where) is applied


@pytest.mark.parametrize(
    "derivation,member,column,applied",
    [
        (Derivation.AGGREGATE, "local.x_genus", "local.raw_species", True),
        (Derivation.AGGREGATE, "local.x_genus", "local.oaks", False),
        (Derivation.AGGREGATE, "local.oaks", "local.raw_species", False),
        (Derivation.AGGREGATE, "local.oaks", "local.tree_id", True),
        (Derivation.WINDOW, "local.x_genus", "local.raw_species", False),
    ],
)
def test_row_condition_applies_before_an_aggregate_whose_input_rows_hold_it(
    derivation: Derivation, member: str, column: str, applied: bool
):
    env = _build_env()
    graph = nx.DiGraph()
    graph.add_edges_from([("root", "agg"), ("agg", FINAL_NODE_ID)])
    attrs = {
        "root": _attrs(Derivation.ROOT, "local.tree_id", "local.raw_species"),
        "agg": GroupAttrs(
            depth_label=DepthLabel.D0,
            derivation=derivation,
            primary_members=(member,),
            output_concepts=(member, "local.genus"),
        ),
        FINAL_NODE_ID: _attrs(None),
    }
    where = BuildWhereClause(
        conditional=BuildComparison(
            left=env.concepts[column], right="oak", operator=ComparisonOperator.EQ
        )
    )
    assert _row_condition_before_aggregate(graph, attrs, "agg", where, env) is applied


@pytest.mark.parametrize(
    "dedup,node_type,held",
    [
        (True, GroupNode, {"local.raw_species"}),
        (False, SelectNode, {"local.tree_id", "local.raw_species"}),
    ],
)
def test_final_dedup_holds_only_what_its_projection_keeps(
    dedup: bool, node_type: type, held: set[str]
):
    env = _build_env()
    species = env.concepts["local.raw_species"]
    scan = _trees_scan(env, "local.tree_id", species.address)
    contract = FinalAssemblyContract(
        output_addresses=frozenset({species.address}), deduplicate_to_grain=dedup
    )

    node, holds = _final_dedup(
        scan,
        frozenset({"local.tree_id", species.address}),
        [species],
        contract,
        env,
    )

    assert type(node) is node_type
    assert holds == held


def test_uncovered_final_dedups_its_first_planned_group():
    env = _build_env()
    species = env.concepts["local.raw_species"]
    scan = _trees_scan(env, "local.tree_id", species.address)
    attrs = {
        "scan": _attrs(Derivation.ROOT, "local.tree_id", "local.raw_species"),
        FINAL_NODE_ID: GroupAttrs(
            depth_label=DepthLabel.D0,
            final_contract=FinalAssemblyContract(
                output_addresses=frozenset({species.address})
            ),
        ),
    }
    cover = _FinalCover(["scan"], {}, {}, {})

    final = _assemble_final_node(
        nx.DiGraph(), {}, attrs, {"scan": scan}, [species], env, None, None, {}, cover
    )

    assert isinstance(final, GroupNode)
    assert [c.address for c in final.output_concepts] == [species.address]


@dataclass
class _Wrap:
    parents: list


def test_parent_region_reads_are_its_planned_groups():
    graph = nx.DiGraph()
    graph.add_edge("domain", "rows")
    graph.add_node("solid")
    attrs = {
        "domain": GroupAttrs(
            depth_label=DepthLabel.D0,
            derivation=Derivation.ROOT,
            extent_spans=frozenset({"local.tree_id"}),
        ),
        "rows": _attrs(Derivation.BASIC, "local.genus"),
        "solid": _attrs(Derivation.ROOT, "local.tree_id"),
    }
    rows, solid = _Wrap([]), _Wrap([])
    origin = {id(rows): "rows", id(solid): "solid"}

    assert _planned_region_reads(graph, attrs, [_Wrap([rows]), solid], origin) == [
        frozenset({"local.tree_id"}),
        frozenset(),
    ]
    with pytest.raises(ValueError, match="no planned group"):
        _planned_region_reads(graph, attrs, [_Wrap([])], origin)


def test_parent_covered_only_by_a_sibling_holding_its_planned_regions():
    env = _build_env()
    built = {gid: _trees_scan(env, "local.tree_id") for gid in ("domain", "sib")}
    graph = nx.DiGraph()
    graph.add_edge("domain", "agg")
    graph.add_edge("sib", "agg")
    attrs = {
        "domain": GroupAttrs(
            depth_label=DepthLabel.D0,
            derivation=Derivation.ROOT,
            output_concepts=("local.tree_id",),
            extent_spans=frozenset({"local.tree_id"}),
        ),
        "sib": _attrs(Derivation.AGGREGATE, "local.tree_id"),
        "agg": _attrs(Derivation.AGGREGATE, "local.x_genus"),
    }

    parents = _parent_nodes_for(
        graph,
        {},
        attrs,
        built,
        "agg",
        env,
        None,
        None,
        needed={"local.tree_id"},
        root_requests={},
        mandatory_list=[],
        aggregate_inputs=["domain", "sib"],
    )

    assert [p.group_id for p in parents] == ["domain", "sib"]


def test_a_set_bridges_nothing():
    graph = nx.DiGraph()
    graph.add_edges_from([("root", "set"), ("set", "rows")])
    graph.add_edges_from((g, FINAL_NODE_ID) for g in ("root", "set", "rows"))
    edges = {
        ("root", "set"): EdgeAttrs(kind=EdgeKind.LINEAGE),
        ("set", "rows"): EdgeAttrs(kind=EdgeKind.EXISTENCE),
    }
    attrs = {g: _attrs(Derivation.ROOT) for g in ("root", "rows", FINAL_NODE_ID)}
    attrs["set"] = _attrs(Derivation.FILTER)
    assert _bridge_candidates(graph, edges, attrs, ["root", "set", "rows"]) == [
        "rows",
        "root",
    ]
