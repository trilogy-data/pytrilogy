"""Unit tests for per-derivation group IO behaviors.

These run on synthetic nx graphs and GroupBucket fixtures — no
BuildEnvironment, no SQL. The point is to pin the per-derivation
contracts so we can reason about each rule in isolation.

Node state lives in a side dict (``dict[str, ConceptAttrs]``) keyed by
concept-graph node id, mirroring production; the graph itself carries only
topology + lineage edges. ``_cg`` builds both from a compact spec.
"""

from collections import defaultdict

import pytest

from trilogy.core import graph as nx
from trilogy.core.enums import (
    AggregateGroupingMode,
    BooleanOperator,
    ComparisonOperator,
    Derivation,
    Granularity,
    Purpose,
)
from trilogy.core.graph_models import ReferenceGraph
from trilogy.core.models.build.concept import BuildConcept, BuildGrain
from trilogy.core.models.build.conditions import (
    BuildComparison,
    BuildConditional,
    BuildWhereClause,
)
from trilogy.core.models.build.datasource import BuildColumnAssignment, BuildDatasource
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.core import DataType
from trilogy.core.models.environment.environment import Environment
from trilogy.core.processing.nodes import (
    FilterNode,
    GroupNode,
    MergeNode,
    SelectNode,
    StrategyNode,
)
from trilogy.core.processing.v4_helper import (
    build_cover,
    final_merge,
    final_parts,
    functional_dependency,
    group_merge,
)
from trilogy.core.processing.v4_helper.build_cover import _merge_sides
from trilogy.core.processing.v4_helper.concept_graph_base import (
    node_id,
)
from trilogy.core.processing.v4_helper.constants import (
    FINAL_NODE_ID,
    DepthLabel,
    EdgeKind,
)
from trilogy.core.processing.v4_helper.edges import EdgeMap, add_edge
from trilogy.core.processing.v4_helper.final_assembly import _elide_passthrough_tree
from trilogy.core.processing.v4_helper.final_merge_sides import _final_parent_shaped
from trilogy.core.processing.v4_helper.final_parts import _group_to_grain_if_required
from trilogy.core.processing.v4_helper.final_sole_contributor import (
    _hide_final_only_grain_keys,
)
from trilogy.core.processing.v4_helper.functional_dependency import AttrClosures
from trilogy.core.processing.v4_helper.grain_contract import (
    _input_contract_carry_demands,
    _input_contract_projection_grain,
)
from trilogy.core.processing.v4_helper.group_behaviors import (
    GROUP_BEHAVIORS,
    _lineage_parent_addrs,
    behavior_for,
    can_preserve_grain_subset,
    can_preserve_grouping,
    native_grain_basic_inherited,
    native_grain_declared,
    native_grain_filter_inputs,
)
from trilogy.core.processing.v4_helper.group_demand import _input_contract_join_keys
from trilogy.core.processing.v4_helper.group_graph_base import (
    Demand,
    shape_through_bridges,
)
from trilogy.core.processing.v4_helper.group_graph_buckets import (
    _add_final_node,
)
from trilogy.core.processing.v4_helper.group_graph_conditions import (
    _virtual_filter_scoped_columns,
)
from trilogy.core.processing.v4_helper.group_graph_contracts import (
    _refresh_input_contracts,
    _refresh_shapes_rows,
)
from trilogy.core.processing.v4_helper.group_merge import _apply_input_contracts
from trilogy.core.processing.v4_helper.group_parent_reads import _parent_nodes_for
from trilogy.core.processing.v4_helper.group_parts import ParentBuild
from trilogy.core.processing.v4_helper.group_premerge import _pre_merge_parents
from trilogy.core.processing.v4_helper.group_rule_aggregates import partition_aggregates
from trilogy.core.processing.v4_helper.group_rule_roots import partition_roots
from trilogy.core.processing.v4_helper.group_rule_signatures import (
    partition_basics_by_signature,
)
from trilogy.core.processing.v4_helper.group_rules import partition_constants
from trilogy.core.processing.v4_helper.history import V4History
from trilogy.core.processing.v4_helper.join_plan import plan_final_join
from trilogy.core.processing.v4_helper.join_plan_held import _joined_on
from trilogy.core.processing.v4_helper.models import (
    ConceptAttrs,
    FinalAssemblyContract,
    GroupAttrs,
    GroupBucket,
    GroupInputContract,
    InputChannel,
)
from trilogy.core.processing.v4_helper.parent_folds import _fold_passthrough_parents
from trilogy.core.processing.v4_helper.planned_key_sides import (
    _join_elected_bridges,
    _region_reads_by_side,
    side_members,
)
from trilogy.core.processing.v4_helper.strategy_common import (
    _filter_intrinsic_pushdown_safe,
    _required_final_contract,
)

_NO_READS: defaultdict[int, frozenset[str]] = defaultdict(frozenset)


GROUP_PRESERVERS = [can_preserve_grain_subset, can_preserve_grouping]


def _demand(
    concept_attrs: dict, concept_edges: EdgeMap, environment: BuildEnvironment
) -> Demand:
    return Demand(
        nx.DiGraph(), concept_edges, concept_attrs, [], environment, frozenset()
    )


@pytest.fixture
def empty_environment() -> BuildEnvironment:
    return BuildEnvironment()


def _attrs(address: str, spec: dict) -> ConceptAttrs:
    return ConceptAttrs(
        address=address,
        label=spec.get("label", ""),
        derivation=spec.get("derivation", Derivation.ROOT),
        purpose=spec.get("purpose", Purpose.KEY),
        granularity=spec.get("granularity", Granularity.MULTI_ROW),
        depth_label=spec.get("depth_label", DepthLabel.STAR),
        grain_components=frozenset(spec.get("grain", ())),
        grouping_mode=spec.get("grouping_mode"),
        boundary=spec.get("rowset_name"),
        aggregate_input_grain=frozenset(spec.get("aggregate_input_grain", ())),
        existence_only=spec.get("existence_only", False),
        keys=frozenset(spec.get("keys", ())),
    )


def _cg(
    nodes: dict[str, dict],
) -> tuple[nx.DiGraph, EdgeMap, dict[str, ConceptAttrs]]:
    """Build a tiny concept graph + typed edge map + typed attrs side dict from
    {address: {'grain': set, 'derivation': ..., 'parents': [..]}}. Node id ==
    address here (blank/bare labels), matching how production keys non-labeled
    nodes."""
    g: nx.DiGraph = nx.DiGraph()
    edges: EdgeMap = {}
    attrs: dict[str, ConceptAttrs] = {}
    for addr, spec in nodes.items():
        g.add_node(addr)
        attrs[addr] = _attrs(addr, spec)
    for addr, spec in nodes.items():
        for parent in spec.get("parents", ()):
            add_edge(g, edges, parent, addr, EdgeKind.LINEAGE)
    return g, edges, attrs


def _item(address: str, **spec) -> tuple[str, ConceptAttrs]:
    """A `(node_id, ConceptAttrs)` pair as the grouping rules consume them."""
    return address, _attrs(address, spec)


def _bucket(
    derivation: Derivation,
    primaries: list[str],
    grain: set[str] | None = None,
) -> GroupBucket:
    return GroupBucket(
        depth_label=DepthLabel.STAR,
        derivation=derivation,
        grain_components=frozenset(grain or ()),
        primary_members=list(primaries),
        primary_node_ids=list(primaries),
    )


def _noop_ensure(derivation: Derivation) -> None:
    pass


def test_final_node_declares_logical_output_grain_contract():
    customer_id = _build_concept("customer.id", Purpose.KEY)
    customer_name = _build_concept(
        "customer.name",
        Purpose.PROPERTY,
        datatype=DataType.STRING,
        grain={customer_id.address},
        keys={customer_id.address},
    )
    total_revenue = _build_concept(
        "total_revenue",
        Purpose.METRIC,
        derivation=Derivation.AGGREGATE,
        grain={customer_id.address},
        is_aggregate=True,
    )
    concept_graph = nx.DiGraph()
    concept_attrs = {
        concept.address: ConceptAttrs(
            address=concept.address,
            label="",
            derivation=concept.derivation,
            purpose=concept.purpose,
            granularity=concept.granularity,
            depth_label=DepthLabel.STAR,
            grain_components=frozenset(concept.grain.components),
        )
        for concept in (customer_id, customer_name, total_revenue)
    }
    concept_graph.add_nodes_from(concept_attrs)
    group_graph = nx.DiGraph()
    group_edges: EdgeMap = {}
    attrs: dict[str, GroupAttrs] = {}
    buckets = {
        "root": GroupBucket(
            depth_label=DepthLabel.ROOT,
            derivation=Derivation.ROOT,
            grain_components=frozenset(),
            primary_members=[customer_id.address, customer_name.address],
        ),
        "agg": GroupBucket(
            depth_label=DepthLabel.D0,
            derivation=Derivation.AGGREGATE,
            grain_components=frozenset({customer_id.address}),
            primary_members=[total_revenue.address],
        ),
    }
    for gid, bucket in buckets.items():
        group_graph.add_node(gid)
        attrs[gid] = GroupAttrs(
            depth_label=bucket.depth_label,
            derivation=bucket.derivation,
            grain_components=bucket.grain_components,
            primary_members=tuple(bucket.primary_members),
        )

    _add_final_node(
        group_graph,
        group_edges,
        attrs,
        buckets,
        mandatory_list=[customer_id, customer_name, total_revenue],
    )

    contract = attrs[FINAL_NODE_ID].final_contract
    assert contract is not None
    assert contract.output_addresses == {
        customer_id.address,
        customer_name.address,
        total_revenue.address,
    }
    assert contract.required_grain == {customer_id.address}
    assert contract.deduplicate_to_grain is True


@pytest.mark.parametrize("carried", [True, False])
def test_final_merge_grain_takes_a_non_grouping_contributor_grain(
    empty_environment: BuildEnvironment, carried: bool
):
    """A BASIC contributor's grain is a merge axis too, if its rows carry it.

    `customer_status <- case ... min(order_date) by user` is BASIC, not
    grouping, but it sits at user grain and its CTE emits that key. Counting
    only grouping contributors left the merge grain empty, so a ROOT sibling
    holding a foreign key got no join key and FINAL fell to `FULL JOIN ON 1=1`.
    A grain the group never reads or outputs is no join axis (issue #769).
    """
    user_id = _build_concept("user_id", Purpose.KEY)
    center_id = _build_concept(
        "center_id",
        Purpose.KEY,
        grain={"local.center_id"},
        keys={user_id.address},
    )
    customer_status = _build_concept(
        "customer_status",
        Purpose.PROPERTY,
        datatype=DataType.STRING,
        derivation=Derivation.BASIC,
        grain={user_id.address},
        keys={user_id.address},
    )
    group_graph = nx.DiGraph()
    attrs = {
        "root": GroupAttrs(
            depth_label=DepthLabel.ROOT,
            derivation=Derivation.ROOT,
            output_concepts=(center_id.address,),
        ),
        "basic": GroupAttrs(
            depth_label=DepthLabel.STAR,
            derivation=Derivation.BASIC,
            grain_components=frozenset({user_id.address}),
            input_concepts=(user_id.address,) if carried else (),
            output_concepts=(customer_status.address,),
        ),
        FINAL_NODE_ID: GroupAttrs(depth_label=DepthLabel.FINAL),
    }
    group_graph.add_nodes_from(attrs)
    for concept in (user_id, center_id, customer_status):
        empty_environment.concepts[concept.address] = concept

    plan = plan_final_join(
        group_graph,
        attrs,
        {"root": [center_id], "basic": [customer_status]},
        [customer_status, center_id],
        empty_environment,
    )

    expected = {user_id.address} if carried else set()
    assert plan.carry_demands["root"] == expected


def test_stage3_requires_declared_final_contract():
    attrs = {FINAL_NODE_ID: GroupAttrs(depth_label=DepthLabel.FINAL)}

    with pytest.raises(ValueError, match="FINAL contract missing"):
        _required_final_contract(attrs)


def test_input_contract_declares_projection_grain_with_barrier_sibling():
    store_id = _build_concept("store.id", Purpose.KEY)
    ride_date = _build_concept("ride_date", Purpose.KEY)
    station_name = _build_concept(
        "station.name",
        Purpose.PROPERTY,
        datatype=DataType.STRING,
        grain={store_id.address},
        keys={store_id.address},
    )
    group_graph = nx.DiGraph()
    group_edges: EdgeMap = {}
    attrs = {
        "agg_parent": GroupAttrs(
            depth_label=DepthLabel.D0,
            derivation=Derivation.AGGREGATE,
            grain_components=frozenset({ride_date.address}),
            output_concepts=("daily_rides", ride_date.address),
        ),
        "dim_parent": GroupAttrs(
            depth_label=DepthLabel.ROOT,
            derivation=Derivation.ROOT,
            output_concepts=(store_id.address, station_name.address),
        ),
        "consumer": GroupAttrs(
            depth_label=DepthLabel.D0,
            derivation=Derivation.AGGREGATE,
            grain_components=frozenset({store_id.address}),
            input_concepts=(
                "daily_rides",
                ride_date.address,
                store_id.address,
                station_name.address,
            ),
        ),
    }
    group_graph.add_nodes_from(attrs)
    add_edge(group_graph, group_edges, "agg_parent", "consumer", EdgeKind.LINEAGE)
    add_edge(group_graph, group_edges, "dim_parent", "consumer", EdgeKind.LINEAGE)

    concept_attrs = {
        store_id.address: _attrs(store_id.address, {"purpose": Purpose.KEY}),
        ride_date.address: _attrs(ride_date.address, {"purpose": Purpose.KEY}),
        station_name.address: _attrs(
            station_name.address, {"purpose": Purpose.PROPERTY}
        ),
        "daily_rides": _attrs("daily_rides", {"purpose": Purpose.METRIC}),
    }
    _refresh_input_contracts(
        group_graph, group_edges, attrs, _demand(concept_attrs, {}, BuildEnvironment())
    )

    dim_contract = next(
        item
        for item in attrs["consumer"].input_contracts
        if item.parent_group_id == "dim_parent"
    )
    assert dim_contract.channel == InputChannel.ROW_STREAM
    assert dim_contract.may_project_dimension is True
    assert attrs["consumer"].input_grain == {store_id.address, ride_date.address}
    assert dim_contract.required_grain == {store_id.address}
    assert dim_contract.preserve_keys == {store_id.address}
    assert _input_contract_join_keys(attrs["consumer"]) == {
        store_id.address,
        ride_date.address,
    }


def test_input_contract_declares_shared_row_parent_join_key():
    """Two row parents of a joining consumer share a KEY output (`order`) that is
    the lineage source of the consumer's grouping grain (`top_orders <- order`):
    it is declared a sourcing key so both parents are read and projected with it
    and the merge joins on it instead of ON 1=1 (top_x_by_metric). No pairing
    reads it, so it is no carry demand."""
    group_graph = nx.DiGraph()
    group_edges: EdgeMap = {}
    attrs = {
        "fact": GroupAttrs(
            depth_label=DepthLabel.ROOT,
            derivation=Derivation.ROOT,
            output_concepts=("local.amount", "local.order", "local.order_item"),
        ),
        "dim": GroupAttrs(
            depth_label=DepthLabel.STAR,
            derivation=Derivation.BASIC,
            output_concepts=("local.order", "local.top_orders"),
        ),
        "consumer": GroupAttrs(
            depth_label=DepthLabel.D0,
            derivation=Derivation.AGGREGATE,
            grain_components=frozenset({"local.top_orders"}),
            input_concepts=("local.amount", "local.order_item", "local.top_orders"),
        ),
    }
    group_graph.add_nodes_from(attrs)
    add_edge(group_graph, group_edges, "fact", "consumer", EdgeKind.LINEAGE)
    add_edge(group_graph, group_edges, "dim", "consumer", EdgeKind.LINEAGE)

    concept_attrs = {
        "local.order": _attrs("local.order", {"purpose": Purpose.KEY}),
        "local.order_item": _attrs("local.order_item", {"purpose": Purpose.KEY}),
        "local.amount": _attrs("local.amount", {"purpose": Purpose.PROPERTY}),
        "local.top_orders": _attrs("local.top_orders", {"purpose": Purpose.PROPERTY}),
    }
    # `top_orders` is derived from `order`, so `order` is a lineage ancestor of
    # the consumer's grouping grain — the precondition for it to be a bridge key.
    concept_graph = nx.DiGraph()
    concept_edges: EdgeMap = {}
    concept_graph.add_nodes_from(concept_attrs)
    add_edge(
        concept_graph,
        concept_edges,
        "local.order",
        "local.top_orders",
        EdgeKind.LINEAGE,
    )
    _refresh_input_contracts(
        group_graph,
        group_edges,
        attrs,
        _demand(concept_attrs, concept_edges, BuildEnvironment()),
    )

    assert "local.order" in attrs["consumer"].sourcing_keys
    assert "local.order" in attrs["consumer"].projection_grain
    for contract in attrs["consumer"].input_contracts:
        assert "local.order" not in contract.preserve_keys
    # `amount` is a shared-but-non-key measure (only on the fact side anyway):
    # never a bridge key. `top_orders` is not shared by both parents.
    assert "local.amount" not in attrs["consumer"].sourcing_keys


def test_sibling_grains_fix_the_projection_not_the_carry_demand():
    group_graph = nx.DiGraph()
    group_edges: EdgeMap = {}
    attrs = {
        "lines": GroupAttrs(
            depth_label=DepthLabel.ROOT,
            derivation=Derivation.ROOT,
            output_concepts=("local.order_id", "local.qty"),
        ),
        "domain": GroupAttrs(
            depth_label=DepthLabel.ROOT,
            derivation=Derivation.ROOT,
            output_concepts=("local.order_id", "local.status"),
            extent_spans=frozenset({"local.order_id"}),
        ),
        "consumer": GroupAttrs(
            depth_label=DepthLabel.D0,
            derivation=Derivation.BASIC,
            input_concepts=("local.qty", "local.status"),
        ),
    }
    group_graph.add_nodes_from(attrs)
    add_edge(group_graph, group_edges, "lines", "consumer", EdgeKind.LINEAGE)
    add_edge(group_graph, group_edges, "domain", "consumer", EdgeKind.LINEAGE)
    _refresh_input_contracts(
        group_graph, group_edges, attrs, _demand({}, {}, BuildEnvironment())
    )

    assert "local.order_id" in attrs["consumer"].projection_grain
    for contract in attrs["consumer"].input_contracts:
        assert "local.order_id" not in contract.preserve_keys


def test_relation_keys_are_sourced_and_paired_never_stitched_or_projected():
    contract = GroupInputContract(
        parent_group_id="rowset",
        consumer_group_id="consumer",
        required_grain=frozenset({"local.name"}),
        relation_keys=frozenset({"local.customer_id"}),
        may_project_dimension=True,
    )
    consumer = GroupAttrs(
        depth_label=DepthLabel.D0,
        derivation=Derivation.BASIC,
        input_contracts=(contract,),
        input_grain=frozenset({"local.name"}),
    )

    assert contract.preserve_keys == {"local.name", "local.customer_id"}
    assert _input_contract_join_keys(consumer) == contract.preserve_keys
    assert _joined_on(consumer) == {"local.name"}
    assert _input_contract_projection_grain(consumer) == {"local.name"}


def test_projection_grain_is_the_consumers_and_gated_by_its_present_edges():
    dim = GroupInputContract(
        parent_group_id="dim",
        consumer_group_id="consumer",
        required_grain=frozenset({"local.store_id"}),
        may_project_dimension=True,
    )
    agg = GroupInputContract(
        parent_group_id="agg",
        consumer_group_id="consumer",
        required_grain=frozenset({"local.ride_date"}),
    )
    consumer = GroupAttrs(
        depth_label=DepthLabel.D0,
        derivation=Derivation.AGGREGATE,
        input_contracts=(dim, agg),
        input_grain=frozenset({"local.store_id", "local.ride_date"}),
        projection_grain=frozenset({"local.order_id"}),
    )

    assert _input_contract_projection_grain(consumer, {"dim", "agg"}) == {
        "local.store_id",
        "local.ride_date",
        "local.order_id",
    }
    assert _input_contract_projection_grain(consumer, {"agg"}) == set()


def test_each_row_parent_reads_its_own_edge_carry_demand():
    rows = GroupInputContract(
        parent_group_id="rows",
        consumer_group_id="consumer",
        required_grain=frozenset({"local.name"}),
        relation_keys=frozenset({"local.customer_id"}),
    )
    exists = GroupInputContract(
        parent_group_id="exists",
        consumer_group_id="consumer",
        channel=InputChannel.EXISTENCE,
    )
    consumer = GroupAttrs(
        depth_label=DepthLabel.D0,
        derivation=Derivation.BASIC,
        input_contracts=(rows, exists),
    )

    assert _input_contract_carry_demands(consumer) == {"rows": rows.preserve_keys}


def test_input_contract_keeps_existence_parent_side_channel():
    group_graph = nx.DiGraph()
    group_edges: EdgeMap = {}
    attrs = {
        "existence_src": GroupAttrs(
            depth_label=DepthLabel.D1,
            derivation=Derivation.ROOT,
            output_concepts=("local.zip",),
        ),
        "consumer": GroupAttrs(
            depth_label=DepthLabel.STAR,
            derivation=Derivation.BASIC,
            input_concepts=("local.customer_id",),
        ),
    }
    group_graph.add_nodes_from(attrs)
    add_edge(group_graph, group_edges, "existence_src", "consumer", EdgeKind.EXISTENCE)

    _refresh_input_contracts(
        group_graph, group_edges, attrs, _demand({}, {}, BuildEnvironment())
    )

    contract = attrs["consumer"].input_contracts[0]
    assert contract.channel == InputChannel.EXISTENCE
    assert contract.required_grain == set()
    assert contract.preserve_keys == set()
    assert contract.may_project_dimension is False


def _build_concept(
    name: str,
    purpose: Purpose,
    *,
    datatype: DataType = DataType.INTEGER,
    derivation: Derivation = Derivation.ROOT,
    grain: set[str] | None = None,
    keys: set[str] | None = None,
    is_aggregate: bool = False,
) -> BuildConcept:
    return BuildConcept(
        name=name,
        canonical_name=name,
        datatype=datatype,
        purpose=purpose,
        build_is_aggregate=is_aggregate,
        derivation=derivation,
        grain=BuildGrain(components=grain or set()),
        keys=keys,
        namespace="local",
    )


# ----- can_preserve_grain_subset --------------------------------------


class TestCanPreserveGrainSubset:
    def test_address_is_a_grain_key(self):
        cg, ce, ca = _cg({"week_seq": {"grain": {"date.id"}}})
        assert (
            can_preserve_grain_subset(cg, ce, ca, frozenset({"week_seq"}), "week_seq")
            is True
        )

    def test_grain_strict_subset(self):
        cg, ce, ca = _cg(
            {
                "text_id": {"grain": {"customer.id"}},
                "customer.id": {"grain": {"customer.id"}},
            }
        )
        assert (
            can_preserve_grain_subset(cg, ce, ca, frozenset({"customer.id"}), "text_id")
            is True
        )

    def test_grain_not_a_subset(self):
        cg, ce, ca = _cg({"item.id": {"grain": {"item.id"}}})
        assert (
            can_preserve_grain_subset(cg, ce, ca, frozenset({"week_seq"}), "item.id")
            is False
        )

    def test_empty_column_grain_always_passes(self):
        # Constants / scalars have empty grain — always rideable.
        cg, ce, ca = _cg({"the_year": {"grain": set()}})
        assert (
            can_preserve_grain_subset(cg, ce, ca, frozenset({"week_seq"}), "the_year")
            is True
        )

    def test_unknown_address_blocked(self):
        cg, ce, ca = _cg({})
        # Not in attrs -> can't reason about it -> conservative reject.
        assert can_preserve_grain_subset(cg, ce, ca, frozenset(), "phantom") is False

    def test_q02_basic_carries_week_seq(self):
        """Regression: q02's BASIC at inherited grain {week_seq} must
        let `sales.date.week_seq` ride through. The compiler reports
        week_seq.grain = {date.id}, which is NOT a subset of {week_seq};
        the address-in-grain branch is what unblocks it."""
        cg, ce, ca = _cg({"sales.date.week_seq": {"grain": {"sales.date.id"}}})
        assert (
            can_preserve_grain_subset(
                cg, ce, ca, frozenset({"sales.date.week_seq"}), "sales.date.week_seq"
            )
            is True
        )

    def test_q04_basic_blocks_row_grain_leak(self):
        """Regression: q04's BASIC at {customer.id} must NOT carry
        through row-grain roots like date.year. Without this block,
        the BASIC's implicit GROUP-BY inflates to per-row."""
        cg, ce, ca = _cg({"date.year": {"grain": {"date.id"}}})
        assert (
            can_preserve_grain_subset(
                cg, ce, ca, frozenset({"customer.id"}), "date.year"
            )
            is False
        )


# ----- _lineage_parent_addrs ------------------------------------------


class TestLineageParentAddrs:
    def test_unknown_address_is_empty(self):
        cg, ce, ca = _cg({})
        assert _lineage_parent_addrs(cg, ce, ca, "phantom") == set()

    def test_collects_only_lineage_parents(self):
        cg, ce, ca = _cg(
            {
                "channel_label": {"grain": {"channel.id"}},
                "s_channel": {
                    "grain": {"channel.id"},
                    "parents": ["channel_label"],
                },
            }
        )
        assert _lineage_parent_addrs(cg, ce, ca, "s_channel") == {"channel_label"}

    def test_labelled_only_column_reads_its_labelled_copy(self):
        cg, ce, ca = _cg(
            {
                "[@condition]channel_label": {"grain": {"channel.id"}},
                "[@condition]s_channel": {"parents": ["[@condition]channel_label"]},
            }
        )
        ca["[@condition]channel_label"].address = "channel_label"
        ca["[@condition]s_channel"].address = "s_channel"
        assert _lineage_parent_addrs(cg, ce, ca, "s_channel") == {"channel_label"}


# ----- can_preserve_grouping ------------------------------------------


class TestCanPreserveGrouping:
    def test_address_is_a_group_key(self):
        cg, ce, ca = _cg({"channel.id": {"grain": {"channel.id"}}})
        assert (
            can_preserve_grouping(cg, ce, ca, frozenset({"channel.id"}), "channel.id")
            is True
        )

    def test_unknown_address_blocked(self):
        cg, ce, ca = _cg({})
        assert can_preserve_grouping(cg, ce, ca, frozenset(), "phantom") is False

    def test_grain_subset_rides_through(self):
        cg, ce, ca = _cg({"text_id": {"grain": {"customer.id"}}})
        assert (
            can_preserve_grouping(cg, ce, ca, frozenset({"customer.id"}), "text_id")
            is True
        )

    def test_rename_of_grain_keys_rides_through(self):
        """q05: `s_channel` is a BASIC rename of the group key
        `channel_label`. Its own grain isn't a subset of the GROUP BY, but
        every lineage parent IS a group key, so it rides through."""
        cg, ce, ca = _cg(
            {
                "channel_label": {"grain": {"channel.id"}},
                "s_channel": {
                    "grain": {"date.id"},  # misleading non-subset grain
                    "parents": ["channel_label"],
                    "derivation": Derivation.BASIC,
                },
            }
        )
        assert (
            can_preserve_grouping(cg, ce, ca, frozenset({"channel_label"}), "s_channel")
            is True
        )

    def test_constant_empty_grain_rides_through(self):
        cg, ce, ca = _cg(
            {"the_year": {"grain": set(), "derivation": Derivation.CONSTANT}}
        )
        assert (
            can_preserve_grouping(cg, ce, ca, frozenset({"week_seq"}), "the_year")
            is True
        )

    def test_row_varying_empty_grain_blocked(self):
        """A row-varying empty-grain column (a CASE that isn't a key rename)
        would land in the SELECT with no GROUP BY entry — invalid SQL."""
        cg, ce, ca = _cg({"flag": {"grain": set(), "derivation": Derivation.BASIC}})
        assert (
            can_preserve_grouping(cg, ce, ca, frozenset({"week_seq"}), "flag") is False
        )

    def test_empty_grain_with_determined_keys_rides_through(self):
        """A keyed empty-grain column (a select-processing virtual bound to a
        group key) is FD-determined by the grain: grouping by it is
        cardinality-neutral, so it rides."""
        cg, ce, ca = _cg(
            {
                "week_seq": {"grain": {"week_seq"}},
                "virt": {
                    "grain": set(),
                    "keys": {"week_seq"},
                    "derivation": Derivation.BASIC,
                },
            }
        )
        assert (
            can_preserve_grouping(cg, ce, ca, frozenset({"week_seq"}), "virt") is True
        )

    def test_filter_virtual_declared_keys_do_not_ride(self):
        """q16 shape: an empty-grain FILTER virtual declares keys={content key}
        but renders CASE WHEN pred THEN content END, so its value varies with
        the predicate input `receipt`, which the grain does not determine.
        The declared-keys FD must not admit it."""
        cg, ce, ca = _cg(
            {
                "order.id": {"grain": {"order.id"}},
                "receipt": {"grain": {"line.id"}},
                "_virt_filter": {
                    "grain": set(),
                    "keys": {"order.id"},
                    "derivation": Derivation.FILTER,
                    "parents": ["order.id", "receipt"],
                },
            }
        )
        assert (
            can_preserve_grouping(cg, ce, ca, frozenset({"order.id"}), "_virt_filter")
            is False
        )

    def test_filter_virtual_rides_when_all_inputs_determined(self):
        """The same FILTER virtual rides once every lineage input (content and
        predicate columns) is determined by the grain: the CASE is then fully
        determined per group."""
        cg, ce, ca = _cg(
            {
                "order.id": {"grain": {"order.id"}},
                "order.status": {"grain": {"order.id"}},
                "_virt_filter": {
                    "grain": set(),
                    "keys": {"order.id"},
                    "derivation": Derivation.FILTER,
                    "parents": ["order.id", "order.status"],
                },
            }
        )
        assert (
            can_preserve_grouping(cg, ce, ca, frozenset({"order.id"}), "_virt_filter")
            is True
        )

    def test_non_subset_grain_with_non_key_parents_blocked(self):
        cg, ce, ca = _cg(
            {
                "row_thing": {"grain": {"item.id"}},
                "derived": {
                    "grain": {"item.id"},
                    "parents": ["row_thing"],
                    "derivation": Derivation.BASIC,
                },
            }
        )
        assert (
            can_preserve_grouping(cg, ce, ca, frozenset({"week_seq"}), "derived")
            is False
        )


# ----- native_grain_declared ------------------------------------------


def test_native_grain_declared_uses_bucket_grain():
    cg, ce, ca = _cg({})
    bucket = _bucket(
        Derivation.AGGREGATE,
        primaries=["sum_x"],
        grain={"week_seq"},
    )
    assert native_grain_declared(bucket, cg, ce, ca) == frozenset({"week_seq"})


def test_native_grain_declared_empty_when_no_grain():
    cg, ce, ca = _cg({})
    bucket = _bucket(Derivation.AGGREGATE, primaries=["count_x"])
    assert native_grain_declared(bucket, cg, ce, ca) == frozenset()


# ----- native_grain_basic_inherited -----------------------------------


class TestNativeGrainBasicInherited:
    def test_inherits_from_aggregate_parents(self):
        """q02 shape: BASIC primary's lineage parents are aggregates at
        {week_seq}. Inherited grain should be {week_seq}, not the
        compiler-reported source row grain on the BASIC itself."""
        cg, ce, ca = _cg(
            {
                "agg_sum": {"grain": {"week_seq"}},
                "round_result": {
                    "grain": {"item.id", "order_id"},
                    "parents": ["agg_sum"],
                },
            }
        )
        bucket = _bucket(
            Derivation.BASIC,
            primaries=["round_result"],
            grain={"item.id", "order_id"},  # the misleading source grain
        )
        assert native_grain_basic_inherited(bucket, cg, ce, ca) == frozenset(
            {"week_seq"}
        )

    def test_falls_back_to_declared_when_no_lineage(self):
        cg, ce, ca = _cg({"constant_one": {"grain": set()}})
        bucket = _bucket(
            Derivation.BASIC,
            primaries=["constant_one"],
            grain={"customer.id"},
        )
        # constant_one has no lineage parents -> use declared
        assert native_grain_basic_inherited(bucket, cg, ce, ca) == frozenset(
            {"customer.id"}
        )

    def test_q04_basic_inherits_customer_grain(self):
        """q04 shape: BASIC primaries rename root concepts at {customer.id}.
        Inherited grain matches declared grain — both should land on
        {customer.id}."""
        cg, ce, ca = _cg(
            {
                "text_id": {"grain": {"customer.id"}},
                "customer_id_local": {"grain": {"customer.id"}, "parents": ["text_id"]},
            }
        )
        bucket = _bucket(
            Derivation.BASIC,
            primaries=["customer_id_local"],
            grain={"customer.id"},
        )
        assert native_grain_basic_inherited(bucket, cg, ce, ca) == frozenset(
            {"customer.id"}
        )

    def test_unions_grains_across_multiple_primaries(self):
        cg, ce, ca = _cg(
            {
                "agg_by_week": {"grain": {"week_seq"}},
                "agg_by_item": {"grain": {"item.id"}},
                "combo": {"grain": set(), "parents": ["agg_by_week", "agg_by_item"]},
            }
        )
        bucket = _bucket(Derivation.BASIC, primaries=["combo"])
        assert native_grain_basic_inherited(bucket, cg, ce, ca) == frozenset(
            {"week_seq", "item.id"}
        )


def test_labelled_bucket_reads_parents_by_node_id():
    cg, ce, ca = _cg(
        {
            "[@condition]agg_sum": {"grain": {"week_seq"}},
            "[@condition]round_result": {
                "grain": {"item.id"},
                "parents": ["[@condition]agg_sum"],
            },
        }
    )
    bucket = _bucket(Derivation.BASIC, ["round_result"], grain={"item.id"})
    bucket.primary_node_ids = ["[@condition]round_result"]
    assert native_grain_basic_inherited(bucket, cg, ce, ca) == {"week_seq"}


@pytest.mark.parametrize("existence_only", [False, True])
def test_filter_set_read_only_through_in_keeps_declared_grain(existence_only: bool):
    cg, ce, ca = _cg(
        {
            "[@condition]id": {"grain": {"id"}},
            "[@condition]visits": {
                "derivation": Derivation.FILTER,
                "parents": ["[@condition]id"],
                "existence_only": existence_only,
            },
        }
    )
    bucket = _bucket(Derivation.FILTER, ["visits"])
    bucket.primary_node_ids = ["[@condition]visits"]
    expected = frozenset() if existence_only else frozenset({"id"})
    assert native_grain_filter_inputs(bucket, cg, ce, ca) == expected


# ----- registry --------------------------------------------------------


@pytest.mark.parametrize(
    "derivation",
    [
        Derivation.BASIC,
        Derivation.AGGREGATE,
        Derivation.GROUP_TO,
        Derivation.WINDOW,
        Derivation.FILTER,
        Derivation.SUBSELECT,
    ],
)
def test_registry_covers_known_derivation(derivation: Derivation):
    assert derivation in GROUP_BEHAVIORS
    assert behavior_for(derivation) is GROUP_BEHAVIORS[derivation]


def test_root_uses_default_behavior():
    """ROOT is the scan: it takes the scan path before any preservation
    question, so it needs no registry entry."""
    assert Derivation.ROOT not in GROUP_BEHAVIORS
    assert behavior_for(Derivation.ROOT) is behavior_for(None)


def test_behavior_for_unknown_returns_default():
    """Unenumerated derivations get the conservative default — declared grain
    + subset preservation. The check is that it doesn't crash and that
    it produces a usable Behavior."""
    beh = behavior_for(Derivation.MULTISELECT)
    assert beh is not None
    assert beh.native_grain is native_grain_declared
    assert beh.can_preserve is can_preserve_grain_subset


# ----- graph label / sub-graph partitioning ---------------------------


def test_node_id_default_label_is_bare_address():
    """Default-label keys stay as bare addresses so existing single-label
    consumers (everything pre-rowset) keep working without changes."""

    assert node_id("", "local.sales") == "local.sales"


def test_node_id_labeled_prefix():
    """Labeled keys carry the sub-graph name as a bracketed prefix so an
    inner copy of a concept can't collide with the outer copy."""

    assert node_id("q5_results", "local.channel_label") == (
        "[q5_results]local.channel_label"
    )


def test_partition_basics_does_not_merge_across_labels():
    """Two BASICs with identical grain but different labels must NOT
    end up in the same bucket — that's the regression that produced the
    q05 cycle (outer renames and rowset-internal derives at compatible
    grain collapsing through the rowset boundary)."""

    items = [
        _item("local.sales", derivation=Derivation.BASIC, label=""),
        _item(
            "[q5_results]local.sales_metric",
            derivation=Derivation.BASIC,
            label="q5_results",
        ),
    ]
    cg, ce, ca = _cg(
        {
            "local.sales": {"derivation": Derivation.BASIC},
            "[q5_results]local.sales_metric": {
                "derivation": Derivation.BASIC,
                "label": "q5_results",
            },
        }
    )
    buckets = partition_basics_by_signature(items, cg, ce, ca, {}, _noop_ensure)
    assert len(buckets) == 2
    labels = sorted(b.label for b in buckets)
    assert labels == ["", "q5_results"]


def test_partition_basics_does_merge_within_label():
    """The label split shouldn't break the within-label subset-merge
    behavior: two compatible-grain BASICs at the same label still collapse
    to a single bucket (the q04 case)."""

    items = [
        _item(
            "local.customer_id",
            derivation=Derivation.BASIC,
            grain={"customer.id"},
        ),
        _item(
            "local.customer_first_name",
            derivation=Derivation.BASIC,
            grain={"customer.id"},
        ),
    ]
    cg, ce, ca = _cg(
        {
            "local.customer_id": {"derivation": Derivation.BASIC},
            "local.customer_first_name": {"derivation": Derivation.BASIC},
        }
    )
    buckets = partition_basics_by_signature(items, cg, ce, ca, {}, _noop_ensure)
    assert len(buckets) == 1
    assert {m for m in buckets[0].primary_members} == {
        "local.customer_id",
        "local.customer_first_name",
    }


def test_partition_basics_merges_nested_nonempty_signatures():

    items = [
        _item("local.key_alias", derivation=Derivation.BASIC),
        _item(
            "local.metric",
            derivation=Derivation.BASIC,
            grain={"source.key", "lookup.key"},
        ),
    ]
    cg, ce, ca = _cg(
        {
            "source.key": {"derivation": Derivation.ROWSET},
            "source.value": {"derivation": Derivation.ROWSET},
            "lookup.value": {"derivation": Derivation.ROWSET},
            "local.key_alias": {
                "derivation": Derivation.BASIC,
                "parents": ["source.key"],
            },
            "local.metric": {
                "derivation": Derivation.BASIC,
                "grain": {"source.key", "lookup.key"},
                "parents": ["source.value", "lookup.value"],
            },
        }
    )
    primary_group = {
        "source.key": "grp:source",
        "source.value": "grp:source",
        "lookup.value": "grp:lookup",
    }

    buckets = partition_basics_by_signature(
        items, cg, ce, ca, primary_group, _noop_ensure
    )

    assert len(buckets) == 1
    assert set(buckets[0].primary_members) == {"local.key_alias", "local.metric"}


def test_partition_basics_empty_signature_does_not_merge_into_sourced_basic():

    items = [
        _item("local.constant_label", derivation=Derivation.BASIC),
        _item("local.metric", derivation=Derivation.BASIC),
    ]
    cg, ce, ca = _cg(
        {
            "source.value": {"derivation": Derivation.ROWSET},
            "local.constant_label": {"derivation": Derivation.BASIC},
            "local.metric": {
                "derivation": Derivation.BASIC,
                "parents": ["source.value"],
            },
        }
    )

    buckets = partition_basics_by_signature(
        items,
        cg,
        ce,
        ca,
        {"source.value": "grp:source"},
        _noop_ensure,
    )

    assert len(buckets) == 2


def test_partition_basics_root_signature_subset_does_not_merge():

    items = [
        _item("local.root_rename", derivation=Derivation.BASIC),
        _item("local.aggregate_derive", derivation=Derivation.BASIC),
    ]
    cg, ce, ca = _cg(
        {
            "root.week_seq": {"derivation": Derivation.ROOT},
            "local.year_flag": {"derivation": Derivation.AGGREGATE},
            "local.root_rename": {
                "derivation": Derivation.BASIC,
                "parents": ["root.week_seq"],
            },
            "local.aggregate_derive": {
                "derivation": Derivation.BASIC,
                "parents": ["root.week_seq", "local.year_flag"],
            },
        }
    )
    primary_group = {
        "root.week_seq": "grp:root:root:empty",
        "local.year_flag": "grp:aggregate:d0:root.week_seq",
    }

    buckets = partition_basics_by_signature(
        items, cg, ce, ca, primary_group, _noop_ensure
    )

    assert len(buckets) == 2


def test_partition_aggregates_uses_input_grain():

    items = [
        _item(
            "local.numcust",
            derivation=Derivation.AGGREGATE,
            grain={"local.cntrycode"},
            aggregate_input_grain={"local.cntrycode", "local.id"},
        ),
        _item(
            "local.totacctbal",
            derivation=Derivation.AGGREGATE,
            grain={"local.cntrycode"},
            aggregate_input_grain={"local.cntrycode", "local.id"},
        ),
        _item(
            "local.line_total",
            derivation=Derivation.AGGREGATE,
            grain={"local.cntrycode"},
            aggregate_input_grain={"local.cntrycode", "line.id"},
        ),
    ]
    cg, ce, ca = _cg({node: {} for node, _ in items})
    buckets = partition_aggregates(items, cg, ce, ca, {}, _noop_ensure)

    merged = [
        bucket
        for bucket in buckets
        if set(bucket.primary_members) == {"local.numcust", "local.totacctbal"}
    ]
    assert len(buckets) == 2
    assert len(merged) == 1


def test_partition_rollup_aggregates_share_bucket():

    items = [
        _item(
            "local.total_sum",
            derivation=Derivation.AGGREGATE,
            grain={"local.category", "local.class"},
            grouping_mode=AggregateGroupingMode.ROLLUP,
            aggregate_input_grain={
                "local.category",
                "local.class",
                "local.item_id",
                "local.ticket_number",
            },
        ),
        _item(
            "local.g_class",
            derivation=Derivation.AGGREGATE,
            grain={"local.category", "local.class"},
            grouping_mode=AggregateGroupingMode.ROLLUP,
            aggregate_input_grain={"local.category", "local.class", "local.item_id"},
        ),
    ]
    cg, ce, ca = _cg({node: {} for node, _ in items})
    buckets = partition_aggregates(items, cg, ce, ca, {}, _noop_ensure)

    assert len(buckets) == 1
    assert set(buckets[0].primary_members) == {"local.total_sum", "local.g_class"}
    assert buckets[0].aggregate_input_grain == frozenset(
        {"local.category", "local.class", "local.item_id", "local.ticket_number"}
    )


def test_partition_rollup_aggregates_split_by_source_signature():

    items = [
        _item(
            "local.store_total",
            derivation=Derivation.AGGREGATE,
            grain={"local.category", "local.class"},
            grouping_mode=AggregateGroupingMode.ROLLUP,
            aggregate_input_grain={"local.category", "local.class", "store.line_id"},
        ),
        _item(
            "local.web_total",
            derivation=Derivation.AGGREGATE,
            grain={"local.category", "local.class"},
            grouping_mode=AggregateGroupingMode.ROLLUP,
            aggregate_input_grain={"local.category", "local.class", "web.line_id"},
        ),
    ]
    cg, ce, ca = _cg(
        {
            "store.line_id": {"derivation": Derivation.ROOT},
            "web.line_id": {"derivation": Derivation.ROOT},
            "local.store_total": {
                "derivation": Derivation.AGGREGATE,
                "parents": ["store.line_id"],
            },
            "local.web_total": {
                "derivation": Derivation.AGGREGATE,
                "parents": ["web.line_id"],
            },
        }
    )
    root_items = [
        ("store.line_id", ca["store.line_id"]),
        ("web.line_id", ca["web.line_id"]),
    ]
    primary_group: dict[str, str] = {}

    def ensure_assigned(derivation: Derivation) -> None:
        if derivation != Derivation.ROOT or primary_group:
            return
        for bucket in partition_roots(
            root_items, cg, ce, ca, primary_group, _noop_ensure
        ):
            gid = f"root:{'|'.join(bucket.primary_members)}"
            for nid in bucket.primary_node_ids:
                primary_group[nid] = gid

    buckets = partition_aggregates(items, cg, ce, ca, primary_group, ensure_assigned)

    assert len(buckets) == 2
    assert {tuple(bucket.primary_members) for bucket in buckets} == {
        ("local.store_total",),
        ("local.web_total",),
    }


def test_pre_merge_without_a_plan_widens_no_parent():

    env = BuildEnvironment()
    part_name = _build_concept(
        "part.name",
        Purpose.PROPERTY,
        datatype=DataType.STRING,
        grain={"local.part.id"},
        keys={"local.part.id"},
    )
    order_id = _build_concept("order.id", Purpose.KEY)
    charge_price = _build_concept("charge_price", Purpose.METRIC)
    charge_percent = _build_concept(
        "charge_percent",
        Purpose.METRIC,
        derivation=Derivation.BASIC,
    )
    row_source = StrategyNode(
        input_concepts=[],
        output_concepts=[part_name, order_id, charge_price],
        environment=env,
    )
    row_projection = SelectNode(
        input_concepts=[charge_price],
        output_concepts=[charge_price],
        parents=[row_source],
        environment=env,
    )
    ratio_source = StrategyNode(
        input_concepts=[],
        output_concepts=[part_name, charge_percent],
        environment=env,
    )
    ratio_projection = SelectNode(
        input_concepts=[part_name, charge_percent],
        output_concepts=[part_name, charge_percent],
        parents=[ratio_source],
        environment=env,
    )

    merged = _pre_merge_parents([row_projection, ratio_projection], env, _NO_READS)

    assert len(merged) == 1
    assert isinstance(merged[0], MergeNode)
    row_outputs = {concept.address for concept in row_projection.output_concepts}
    assert "local.part.name" not in row_outputs
    assert "local.charge_percent" not in row_outputs

    merged = _pre_merge_parents(
        [row_projection, ratio_projection],
        env,
        _NO_READS,
        carry_demands={"ratio": frozenset({part_name.address})},
    )

    assert len(merged) == 1
    row_outputs = {concept.address for concept in row_projection.output_concepts}
    assert "local.part.name" not in row_outputs


def test_fold_passthrough_only_drops_row_preserving_redundant_parent():

    env = BuildEnvironment()
    key = _build_concept("item.id", Purpose.KEY)
    name = _build_concept(
        "item.name",
        Purpose.PROPERTY,
        datatype=DataType.STRING,
        grain={key.address},
        keys={key.address},
    )
    metric = _build_concept("metric", Purpose.METRIC)
    source = StrategyNode(
        input_concepts=[],
        output_concepts=[key, name, metric],
        environment=env,
    )
    redundant = SelectNode(
        input_concepts=[name],
        output_concepts=[name],
        parents=[source],
        environment=env,
    )
    carrier = SelectNode(
        input_concepts=[metric],
        output_concepts=[metric],
        parents=[source],
        environment=env,
    )

    folded = _fold_passthrough_parents([redundant, carrier], _NO_READS)

    assert len(folded) == 1
    assert {concept.address for concept in folded[0].output_concepts} == {
        name.address,
        metric.address,
    }


def _redundant_beside_carrier() -> tuple[SelectNode, SelectNode]:
    env = BuildEnvironment()
    key = _build_concept("item.id", Purpose.KEY)
    name = _build_concept(
        "item.name",
        Purpose.PROPERTY,
        datatype=DataType.STRING,
        grain={key.address},
        keys={key.address},
    )
    metric = _build_concept("metric", Purpose.METRIC)
    source = StrategyNode(
        input_concepts=[], output_concepts=[key, name, metric], environment=env
    )
    redundant = SelectNode(
        input_concepts=[name], output_concepts=[name], parents=[source], environment=env
    )
    carrier = SelectNode(
        input_concepts=[metric],
        output_concepts=[metric],
        parents=[source],
        environment=env,
    )
    return redundant, carrier


def test_fold_passthrough_keeps_a_parent_whose_group_reads_another_region():
    redundant, carrier = _redundant_beside_carrier()
    reads = {id(redundant): frozenset({"item.id"}), id(carrier): frozenset()}

    assert _fold_passthrough_parents([redundant, carrier], reads) == [
        redundant,
        carrier,
    ]
    assert redundant.region_spans == carrier.region_spans == frozenset()


def test_a_sides_region_reads_are_its_groups():
    redundant, carrier = _redundant_beside_carrier()
    graph = nx.DiGraph()
    graph.add_edge("domain", "reader")
    graph.add_node("rows")
    attrs = {
        "domain": GroupAttrs(
            depth_label=DepthLabel.ROOT,
            derivation=Derivation.ROOT,
            extent_spans=frozenset({"item.id"}),
        ),
        "reader": GroupAttrs(depth_label=DepthLabel.STAR, derivation=Derivation.BASIC),
        "rows": GroupAttrs(depth_label=DepthLabel.ROOT, derivation=Derivation.ROOT),
    }
    origin = {id(redundant): "reader", id(carrier): "rows"}

    assert _region_reads_by_side(graph, attrs, [redundant, carrier], origin) == {
        id(redundant): frozenset({"item.id"}),
        id(carrier): frozenset(),
    }
    with pytest.raises(ValueError, match="no planned group"):
        _region_reads_by_side(graph, attrs, [redundant, carrier], {})
    merged = MergeNode(
        input_concepts=[],
        output_concepts=[],
        parents=[redundant, carrier],
        environment=redundant.environment,
    )
    assert _region_reads_by_side(graph, attrs, [merged], origin) == {
        id(merged): frozenset({"item.id"})
    }


def test_fold_passthrough_keeps_shape_barrier_parent():

    env = BuildEnvironment()
    key = _build_concept("item.id", Purpose.KEY)
    total = _build_concept(
        "total",
        Purpose.METRIC,
        derivation=Derivation.AGGREGATE,
        grain={key.address},
        is_aggregate=True,
    )
    source = StrategyNode(
        input_concepts=[],
        output_concepts=[key, total],
        environment=env,
    )
    barrier = SelectNode(
        input_concepts=[key, total],
        output_concepts=[key, total],
        parents=[source],
        environment=env,
    )
    barrier.force_group = True
    carrier = SelectNode(
        input_concepts=[key],
        output_concepts=[key],
        parents=[source],
        environment=env,
    )

    folded = _fold_passthrough_parents([barrier, carrier], _NO_READS)

    assert folded == [barrier, carrier]


def _scan_under_own_where(
    env: BuildEnvironment, key: BuildConcept, cluster: BuildConcept
) -> tuple[SelectNode, BuildComparison]:
    own_where = BuildComparison(left=key, right=cluster, operator=ComparisonOperator.EQ)
    trees = BuildDatasource(
        name="trees",
        address="trees",
        columns=[
            BuildColumnAssignment(alias=c.name, concept=c) for c in (key, cluster)
        ],
        grain=BuildGrain(components={key.address}),
        where=BuildWhereClause(conditional=own_where),
    )
    scan = SelectNode(
        input_concepts=[key, cluster],
        output_concepts=[key],
        datasource=trees,
        environment=env,
        conditions=own_where,
    )
    return scan, own_where


def test_fold_passthrough_absorbs_scan_reading_under_its_own_where():
    """A direct scan's conditions are its datasource's declared `where`: the
    relation's definition, not a filter on the sibling's rows, so a sibling
    that renders its column takes it."""
    env = BuildEnvironment()
    key = _build_concept("tree.id", Purpose.KEY)
    cluster = _build_concept("tree.cluster", Purpose.PROPERTY, keys={key.address})
    bucket = _build_concept("bucket", Purpose.PROPERTY, derivation=Derivation.BASIC)
    scan, _ = _scan_under_own_where(env, key, cluster)
    source = StrategyNode(
        input_concepts=[], output_concepts=[key, cluster, bucket], environment=env
    )
    carrier = SelectNode(
        input_concepts=[bucket],
        output_concepts=[bucket],
        parents=[source],
        environment=env,
    )

    folded = _fold_passthrough_parents([scan, carrier], _NO_READS)

    assert folded == [carrier]
    assert {c.address for c in carrier.output_concepts} == {key.address, bucket.address}


def test_fold_passthrough_keeps_scan_with_a_filter_beyond_its_where():
    env = BuildEnvironment()
    key = _build_concept("tree.id", Purpose.KEY)
    cluster = _build_concept("tree.cluster", Purpose.PROPERTY, keys={key.address})
    bucket = _build_concept("bucket", Purpose.PROPERTY, derivation=Derivation.BASIC)
    scan, own_where = _scan_under_own_where(env, key, cluster)
    scan.conditions = BuildConditional(
        left=own_where,
        right=BuildComparison(left=cluster, right="a", operator=ComparisonOperator.EQ),
        operator=BooleanOperator.AND,
    )
    source = StrategyNode(
        input_concepts=[], output_concepts=[key, cluster, bucket], environment=env
    )
    carrier = SelectNode(
        input_concepts=[bucket],
        output_concepts=[bucket],
        parents=[source],
        environment=env,
    )

    assert _fold_passthrough_parents([scan, carrier], _NO_READS) == [scan, carrier]


def _scan(
    env: BuildEnvironment, name: str, columns: list[BuildConcept], key: BuildConcept
) -> SelectNode:
    datasource = BuildDatasource(
        name=name,
        address=name,
        columns=[BuildColumnAssignment(alias=c.name, concept=c) for c in columns],
        grain=BuildGrain(components={key.address}),
    )
    return SelectNode(
        input_concepts=list(columns),
        output_concepts=list(columns),
        datasource=datasource,
        environment=env,
    )


def test_an_elected_bridge_joins_once_whatever_the_built_sides_share():
    env = BuildEnvironment()
    a = _build_concept("a.id", Purpose.KEY)
    b = _build_concept("b.id", Purpose.KEY)
    c = _build_concept("c.id", Purpose.KEY)
    left, right = _scan(env, "left", [a], a), _scan(env, "right", [b], b)
    joined = _scan(env, "joined", [a], a)
    one_sided = _scan(env, "one_sided", [a, c], a)

    merged = _join_elected_bridges(
        [left, right, joined],
        [(joined, frozenset()), (one_sided, frozenset())],
        env,
    )

    assert merged == [left, right, joined, one_sided]


def test_elide_passthrough_tree_collapses_linear_identity_projection():
    env = BuildEnvironment()
    key = _build_concept("item.id", Purpose.KEY)
    name = _build_concept(
        "item.name",
        Purpose.PROPERTY,
        datatype=DataType.STRING,
        grain={key.address},
        keys={key.address},
    )
    metric = _build_concept("metric", Purpose.METRIC)
    source = SelectNode(
        input_concepts=[key, name, metric],
        output_concepts=[key, name, metric],
        environment=env,
    )
    first = SelectNode(
        input_concepts=[key, name],
        output_concepts=[key, name],
        parents=[source],
        environment=env,
    )
    second = SelectNode(
        input_concepts=[name],
        output_concepts=[name],
        parents=[first],
        environment=env,
    )

    collapsed = _elide_passthrough_tree(second)

    assert isinstance(collapsed, SelectNode)
    assert collapsed.parents == []
    assert [concept.address for concept in collapsed.output_concepts] == [name.address]


def test_parent_projection_uses_declared_contract_not_shape_barrier():

    env = BuildEnvironment()
    store_id = _build_concept("store.id", Purpose.KEY)
    station_name = _build_concept(
        "station.name",
        Purpose.PROPERTY,
        datatype=DataType.STRING,
        grain={store_id.address},
        keys={store_id.address},
    )
    daily_rides = _build_concept(
        "daily_rides",
        Purpose.METRIC,
        derivation=Derivation.AGGREGATE,
        grain={store_id.address},
        is_aggregate=True,
    )
    for concept in (store_id, station_name, daily_rides):
        env.concepts[concept.address] = concept
        env.canonical_concepts[concept.canonical_address] = concept
    dim_source = StrategyNode(
        input_concepts=[],
        output_concepts=[store_id, station_name],
        environment=env,
    )
    dim_parent = SelectNode(
        input_concepts=[store_id, station_name],
        output_concepts=[store_id, station_name],
        parents=[dim_source],
        environment=env,
    )
    aggregate_parent = StrategyNode(
        input_concepts=[],
        output_concepts=[store_id, daily_rides],
        environment=env,
    )
    parent_builds = [
        ParentBuild("dim", dim_parent),
        ParentBuild("agg", aggregate_parent),
    ]
    attrs = {
        "dim": GroupAttrs(
            depth_label=DepthLabel.D0,
            derivation=Derivation.ROOT,
            grain_components=frozenset({store_id.address}),
        ),
        "agg": GroupAttrs(
            depth_label=DepthLabel.D1,
            derivation=Derivation.AGGREGATE,
            grain_components=frozenset({store_id.address}),
            shapes_rows=True,
        ),
    }
    no_contract_attrs = GroupAttrs(
        depth_label=DepthLabel.D0,
        derivation=Derivation.BASIC,
        grain_components=frozenset({store_id.address}),
    )

    rendered = {
        "dim": frozenset({store_id.address, station_name.address}),
        "agg": frozenset({store_id.address, daily_rides.address}),
    }
    projected = _apply_input_contracts(
        parent_builds,
        attrs,
        no_contract_attrs,
        needed={station_name.address},
        rendered=rendered,
        environment=env,
    )

    assert projected[0] is dim_parent

    contracted_attrs = GroupAttrs(
        depth_label=DepthLabel.D0,
        derivation=Derivation.BASIC,
        grain_components=frozenset({store_id.address}),
        input_grain=frozenset({store_id.address}),
        input_contracts=(
            GroupInputContract(
                parent_group_id="dim",
                consumer_group_id="consumer",
                required_grain=frozenset({store_id.address}),
                channel=InputChannel.ROW_STREAM,
                may_project_dimension=True,
            ),
        ),
    )

    projected = _apply_input_contracts(
        parent_builds,
        attrs,
        contracted_attrs,
        needed={station_name.address},
        rendered=rendered,
        environment=env,
    )

    assert isinstance(projected[0], GroupNode)
    assert {concept.address for concept in projected[0].output_concepts} == {
        store_id.address,
        station_name.address,
    }

    # the aggregate's node outputs `store.id`, but its group is not stated to
    # render it: the dimension is not grouped to keep a bridge key for it
    unkeyed = rendered | {"agg": frozenset({daily_rides.address})}
    projected = _apply_input_contracts(
        parent_builds,
        attrs,
        contracted_attrs,
        needed={station_name.address},
        rendered=unkeyed,
        environment=env,
    )

    assert not isinstance(projected[0], GroupNode)


def test_a_parent_whose_stage_two_rows_are_shaped_is_never_projected():

    env = BuildEnvironment()
    store_id = _build_concept("store.id", Purpose.KEY)
    station_name = _build_concept(
        "station.name",
        Purpose.PROPERTY,
        datatype=DataType.STRING,
        grain={store_id.address},
        keys={store_id.address},
    )
    for concept in (store_id, station_name):
        env.concepts[concept.address] = concept
        env.canonical_concepts[concept.canonical_address] = concept
    dim_parent = SelectNode(
        input_concepts=[store_id, station_name],
        output_concepts=[store_id, station_name],
        parents=[
            StrategyNode(
                input_concepts=[],
                output_concepts=[store_id, station_name],
                environment=env,
            )
        ],
        environment=env,
    )
    rowset_read = StrategyNode(
        input_concepts=[], output_concepts=[store_id], environment=env
    )
    attrs = {
        gid: GroupAttrs(
            depth_label=DepthLabel.D0,
            derivation=Derivation.BASIC,
            grain_components=frozenset({store_id.address}),
            shapes_rows=gid == "over_rowset",
        )
        for gid in ("dim", "over_rowset")
    }
    consumer = GroupAttrs(
        depth_label=DepthLabel.D1,
        derivation=Derivation.BASIC,
        grain_components=frozenset({store_id.address}),
        input_grain=frozenset({store_id.address}),
        input_contracts=tuple(
            GroupInputContract(
                parent_group_id=gid,
                consumer_group_id="consumer",
                required_grain=frozenset({store_id.address}),
                may_project_dimension=True,
            )
            for gid in attrs
        ),
    )

    projected = _apply_input_contracts(
        [ParentBuild("dim", dim_parent), ParentBuild("over_rowset", rowset_read)],
        attrs,
        consumer,
        needed={station_name.address},
        rendered={
            "dim": frozenset({store_id.address, station_name.address}),
            "over_rowset": frozenset({store_id.address}),
        },
        environment=env,
    )

    assert isinstance(projected[0], GroupNode)
    assert projected[1] is rowset_read


def _dim_beside_a_forced_group(
    source_grouped: bool,
) -> tuple[list[StrategyNode], StrategyNode]:
    env = BuildEnvironment()
    store_id = _build_concept("store.id", Purpose.KEY)
    station_name = _build_concept(
        "station.name",
        Purpose.PROPERTY,
        datatype=DataType.STRING,
        grain={store_id.address},
        keys={store_id.address},
    )
    for concept in (store_id, station_name):
        env.concepts[concept.address] = concept
        env.canonical_concepts[concept.canonical_address] = concept
    dim_parent = SelectNode(
        input_concepts=[store_id, station_name],
        output_concepts=[store_id, station_name],
        parents=[
            StrategyNode(
                input_concepts=[],
                output_concepts=[store_id, station_name],
                environment=env,
            )
        ],
        environment=env,
    )
    scan = StrategyNode(input_concepts=[], output_concepts=[store_id], environment=env)
    scan.grouped_at_source = source_grouped
    deduplicated = GroupNode(
        input_concepts=[store_id],
        output_concepts=[store_id],
        parents=[scan.copy()],
        environment=env,
        force_group=True,
    )
    attrs = {
        gid: GroupAttrs(
            depth_label=DepthLabel.D0,
            derivation=Derivation.BASIC,
            grain_components=frozenset({store_id.address}),
        )
        for gid in ("dim", "deduplicated")
    }
    consumer = GroupAttrs(
        depth_label=DepthLabel.D1,
        derivation=Derivation.BASIC,
        grain_components=frozenset({store_id.address}),
        input_grain=frozenset({store_id.address}),
        input_contracts=tuple(
            GroupInputContract(
                parent_group_id=gid,
                consumer_group_id="consumer",
                required_grain=frozenset({store_id.address}),
                may_project_dimension=True,
            )
            for gid in attrs
        ),
    )
    projected = _apply_input_contracts(
        [ParentBuild("dim", dim_parent), ParentBuild("deduplicated", deduplicated)],
        attrs,
        consumer,
        needed={station_name.address},
        rendered={
            "dim": frozenset({store_id.address, station_name.address}),
            "deduplicated": frozenset({store_id.address}),
        },
        environment=env,
    )
    return projected, dim_parent


def test_only_a_source_plans_grouping_shapes_a_parent_built_grouped():
    projected, dim_parent = _dim_beside_a_forced_group(source_grouped=False)
    assert projected[0] is dim_parent

    projected, dim_parent = _dim_beside_a_forced_group(source_grouped=True)
    assert isinstance(projected[0], GroupNode)


def test_final_hides_only_non_mandatory_grain_keys():

    env = BuildEnvironment()
    category = _build_concept("category", Purpose.KEY)
    class_key = _build_concept("class", Purpose.KEY)
    display_category = _build_concept(
        "display_category",
        Purpose.PROPERTY,
        datatype=DataType.STRING,
        grain={category.address},
        keys={category.address},
    )
    node = StrategyNode(
        input_concepts=[],
        output_concepts=[category, class_key, display_category],
        environment=env,
    )
    group_graph = nx.DiGraph()
    group_graph.add_nodes_from(["rollup", "basic", FINAL_NODE_ID])
    add_edge(group_graph, {}, "rollup", "basic", EdgeKind.LINEAGE)
    add_edge(group_graph, {}, "basic", FINAL_NODE_ID, EdgeKind.MERGE)
    attrs = {
        "rollup": GroupAttrs(
            depth_label=DepthLabel.D0,
            derivation=Derivation.AGGREGATE,
            grain_components=frozenset({category.address, class_key.address}),
        ),
        "basic": GroupAttrs(
            depth_label=DepthLabel.D0,
            derivation=Derivation.BASIC,
            grain_components=frozenset({category.address}),
        ),
        FINAL_NODE_ID: GroupAttrs(depth_label=DepthLabel.FINAL),
    }

    _hide_final_only_grain_keys(
        group_graph,
        attrs,
        "basic",
        node,
        mandatory_addresses={display_category.address},
    )

    assert node.hidden_concepts == {category.address, class_key.address}
    assert display_category.address not in node.hidden_concepts


def test_group_to_grain_is_controlled_by_final_contract():

    env = BuildEnvironment()
    customer_id = _build_concept("customer.id", Purpose.KEY)
    customer_name = _build_concept(
        "customer.name",
        Purpose.PROPERTY,
        datatype=DataType.STRING,
        grain={customer_id.address},
        keys={customer_id.address},
    )
    source = StrategyNode(
        input_concepts=[],
        output_concepts=[customer_id, customer_name],
        environment=env,
    )
    contract = FinalAssemblyContract(
        output_addresses=frozenset({customer_name.address}),
        deduplicate_to_grain=False,
    )

    result = _group_to_grain_if_required(
        source,
        [customer_name],
        contract,
        env,
    )

    assert result is source

    contract = FinalAssemblyContract(
        output_addresses=frozenset({customer_name.address}),
        deduplicate_to_grain=True,
    )
    grouped_input = GroupNode(
        input_concepts=[customer_id, customer_name],
        output_concepts=[customer_name],
        parents=[source],
        environment=env,
    )

    result = _group_to_grain_if_required(
        grouped_input,
        [customer_name],
        contract,
        env,
    )

    assert result is grouped_input


def test_conditioned_filter_does_not_cover_unfiltered_parent_outputs():

    env = BuildEnvironment()
    supplier_id = _build_concept("supplier.id", Purpose.KEY)
    order_id = _build_concept("order.id", Purpose.KEY)
    filtered_supplier = _build_concept("late_supplier_id", Purpose.KEY)
    root_node = StrategyNode(
        input_concepts=[],
        output_concepts=[supplier_id, order_id],
        environment=env,
    )
    filter_node = FilterNode(
        input_concepts=[supplier_id, order_id],
        output_concepts=[filtered_supplier, supplier_id, order_id],
        parents=[root_node],
        environment=env,
    )
    filter_node.conditions = object()
    group_graph = nx.DiGraph()
    group_edges: EdgeMap = {}
    add_edge(group_graph, group_edges, "root", "filter", EdgeKind.LINEAGE)
    add_edge(group_graph, group_edges, "root", "agg", EdgeKind.LINEAGE)
    add_edge(group_graph, group_edges, "filter", "agg", EdgeKind.LINEAGE)
    attrs = {
        "root": GroupAttrs(
            depth_label=DepthLabel.ROOT,
            derivation=Derivation.ROOT,
            primary_members=(supplier_id.address, order_id.address),
        ),
        "filter": GroupAttrs(
            depth_label=DepthLabel.D1,
            derivation=Derivation.FILTER,
            primary_members=(filtered_supplier.address,),
        ),
        "agg": GroupAttrs(
            depth_label=DepthLabel.D1,
            derivation=Derivation.AGGREGATE,
            primary_members=("local.supplier_counts",),
        ),
    }

    parents = _parent_nodes_for(
        group_graph,
        group_edges,
        attrs,
        {"root": root_node, "filter": filter_node},
        "agg",
        env,
        ReferenceGraph(),
        V4History(base_environment=Environment()),
        needed={supplier_id.address, order_id.address, filtered_supplier.address},
        root_requests={},
        mandatory_list=[],
        aggregate_inputs=("root", "filter"),
    )

    assert {parent.group_id for parent in parents} == {"root", "filter"}
    assert {type(parent.node) for parent in parents} == {StrategyNode, FilterNode}


def _sole_filter_output() -> tuple[list[BuildConcept], BuildEnvironment]:
    env = Environment()
    env.parse("key id int; property id.v int; auto f <- filter v where id > 1;")
    build_env = env.materialize_for_select()
    return [build_env.concepts["local.f"]], build_env


def test_filter_intrinsic_pushdown_blocks_shared_unfiltered_ancestor():
    graph = nx.DiGraph()
    graph.add_edge("root", "filter")
    graph.add_edge("root", "aggregate")
    graph.add_edge("filter", "aggregate")
    graph.add_edge("root", FINAL_NODE_ID)
    graph.add_edge("filter", FINAL_NODE_ID)
    outputs, env = _sole_filter_output()
    attrs = {
        "root": GroupAttrs(
            depth_label=DepthLabel.ROOT,
            derivation=Derivation.ROOT,
            primary_members=["local.id", "local.v"],
        ),
        "aggregate": GroupAttrs(
            depth_label=DepthLabel.STAR,
            derivation=Derivation.AGGREGATE,
            grain_components=frozenset({"local.id"}),
        ),
    }

    assert (
        _filter_intrinsic_pushdown_safe(graph, attrs, "filter", outputs, outputs, env)
        is False
    )


def test_filter_intrinsic_pushdown_ignores_final_sink():
    graph = nx.DiGraph()
    graph.add_edge("root", "filter")
    graph.add_edge("root", FINAL_NODE_ID)
    graph.add_edge("filter", FINAL_NODE_ID)
    outputs, env = _sole_filter_output()

    assert (
        _filter_intrinsic_pushdown_safe(graph, {}, "filter", outputs, outputs, env)
        is True
    )
    assert (
        _filter_intrinsic_pushdown_safe(graph, {}, "filter", outputs, [], env) is False
    )


def test_partition_roots_buckets_per_label():
    """Each sub-graph (outer + each rowset) gets its own ROOT bucket
    because their scans are independent."""

    items = [
        _item("sales.item.id", derivation=Derivation.ROOT, depth_label=DepthLabel.ROOT),
        _item(
            "[q5_results]sales.item.id",
            derivation=Derivation.ROOT,
            depth_label=DepthLabel.ROOT,
            label="q5_results",
        ),
    ]
    cg, ce, ca = _cg({"sales.item.id": {}, "[q5_results]sales.item.id": {}})
    buckets = partition_roots(items, cg, ce, ca, {}, _noop_ensure)
    assert len(buckets) == 2
    assert {b.label for b in buckets} == {"", "q5_results"}


def test_virtual_filter_scoped_columns_collects_condition_args():
    # root_d1 feeds a FILTER group whose virt-filter output derives from the
    # `?` condition's columns (q21's `count(supplier ? receipt > commit)`).
    cg, ce, ca = _cg(
        {
            "local.supplier_id": {},
            "local.receipt": {},
            "local.commit": {},
            "local._virt_filter": {
                "parents": ["local.supplier_id", "local.receipt", "local.commit"]
            },
        }
    )
    gg: nx.DiGraph = nx.DiGraph()
    gg.add_edge("root_d1", "filt")
    attrs = {
        "root_d1": GroupAttrs(
            depth_label=DepthLabel.ROOT_D1,
            derivation=Derivation.ROOT,
            primary_members=("local.receipt", "local.commit", "local.supplier_id"),
        ),
        "filt": GroupAttrs(
            depth_label=DepthLabel.D1,
            derivation=Derivation.FILTER,
            primary_members=("local._virt_filter",),
        ),
    }
    scoped = _virtual_filter_scoped_columns(gg, attrs, cg, ce, ca, "root_d1")
    assert scoped == {"local.supplier_id", "local.receipt", "local.commit"}


def test_virtual_filter_scoped_columns_empty_without_filter_group():
    cg, ce, ca = _cg({"local.x": {}, "local.cnt": {"parents": ["local.x"]}})
    gg: nx.DiGraph = nx.DiGraph()
    gg.add_edge("root_d1", "agg")
    attrs = {
        "root_d1": GroupAttrs(
            depth_label=DepthLabel.ROOT_D1,
            derivation=Derivation.ROOT,
            primary_members=("local.x",),
        ),
        "agg": GroupAttrs(
            depth_label=DepthLabel.D0,
            derivation=Derivation.AGGREGATE,
            primary_members=("local.cnt",),
        ),
    }
    assert _virtual_filter_scoped_columns(gg, attrs, cg, ce, ca, "root_d1") == set()


def test_partition_constants_merges_select_and_condition_phases():
    """A constant referenced in both the SELECT (d*) and a constant-only WHERE
    (d1) is one population: `partition_constants` must merge the two phase nodes
    into a single STAR bucket so the WHERE rides on the SELECT output instead of
    stranding on a discarded upstream condition-feeder (the date_diff render
    regression)."""
    select_item = (
        "local.today",
        _attrs("local.today", {"derivation": Derivation.CONSTANT}),
    )
    cond_item = (
        "local.today@condition",
        _attrs(
            "local.today",
            {
                "derivation": Derivation.CONSTANT,
                "label": "@condition",
                "depth_label": DepthLabel.D1,
            },
        ),
    )
    buckets = partition_constants(
        [select_item, cond_item], nx.DiGraph(), {}, {}, {}, lambda d: None
    )
    assert len(buckets) == 1
    bucket = buckets[0]
    assert bucket.depth_label == DepthLabel.STAR
    assert list(bucket.primary_members) == ["local.today", "local.today"]


def test_partition_constants_splits_distinct_grain():
    """Distinct grains still split: a constant is grain-agnostic but the key
    must keep different-grain populations apart (mirrors the default rule)."""
    a = (
        "local.a",
        _attrs("local.a", {"derivation": Derivation.CONSTANT, "grain": {"x"}}),
    )
    b = (
        "local.b",
        _attrs("local.b", {"derivation": Derivation.CONSTANT, "grain": {"y"}}),
    )
    buckets = partition_constants([a, b], nx.DiGraph(), {}, {}, {}, lambda d: None)
    assert len(buckets) == 2


def test_side_members_reads_the_groups_a_merge_below_joins():
    env = BuildEnvironment()
    key = _build_concept("item.id", Purpose.KEY)

    def scan() -> StrategyNode:
        return StrategyNode(input_concepts=[], output_concepts=[key], environment=env)

    def wrap(node: StrategyNode) -> SelectNode:
        return SelectNode(
            input_concepts=[key], output_concepts=[key], parents=[node], environment=env
        )

    def merge(*parents: StrategyNode) -> MergeNode:
        return MergeNode(
            input_concepts=[key],
            output_concepts=[key],
            parents=list(parents),
            environment=env,
        )

    a, b, stray = scan(), scan(), scan()
    origin = {id(a): "a", id(b): "b"}
    assert side_members(wrap(a), origin) == {"a"}
    assert side_members(merge(a, wrap(b)), origin) == {"a", "b"}
    assert side_members(merge(a, stray), origin) is None


def test_a_condition_aggregate_does_not_shape_the_rows_it_filters():
    group_graph = nx.DiGraph()
    group_edges: EdgeMap = {}
    add_edge(group_graph, group_edges, "agg", "filtered", EdgeKind.CONSTRAINT)
    add_edge(group_graph, group_edges, "agg", "derived", EdgeKind.LINEAGE)
    attrs = {
        "agg": GroupAttrs(depth_label=DepthLabel.D1, derivation=Derivation.AGGREGATE),
        "filtered": GroupAttrs(depth_label=DepthLabel.D0, derivation=Derivation.ROOT),
        "derived": GroupAttrs(depth_label=DepthLabel.STAR, derivation=Derivation.BASIC),
    }

    _refresh_shapes_rows(group_graph, group_edges, attrs, BuildEnvironment())

    assert attrs["agg"].shapes_rows
    assert attrs["derived"].shapes_rows
    assert not attrs["filtered"].shapes_rows


def test_a_final_contributor_is_shaped_by_its_group_or_its_final_projection():
    env = BuildEnvironment()
    key = _build_concept("item.id", Purpose.KEY)

    def scan() -> StrategyNode:
        return StrategyNode(input_concepts=[], output_concepts=[key], environment=env)

    aggregate, root, projected_root = scan(), scan(), scan()
    wrap = GroupNode(
        input_concepts=[key],
        output_concepts=[key],
        parents=[projected_root],
        environment=env,
    )
    origin = {id(aggregate): "agg", id(root): "root", id(wrap): "root"}
    attrs = {
        "agg": GroupAttrs(
            depth_label=DepthLabel.D1,
            derivation=Derivation.AGGREGATE,
            shapes_rows=True,
        ),
        "root": GroupAttrs(depth_label=DepthLabel.D0, derivation=Derivation.ROOT),
    }

    assert _final_parent_shaped(aggregate, origin, attrs, set())
    assert not _final_parent_shaped(root, origin, attrs, set())
    assert not _final_parent_shaped(wrap, origin, attrs, set())
    assert _final_parent_shaped(wrap, origin, attrs, {id(wrap)})


def test_a_shaped_bridge_shapes_its_consumer_and_the_consumers_readers():
    group_graph = nx.DiGraph()
    group_edges: EdgeMap = {}
    add_edge(group_graph, group_edges, "dim", "basic", EdgeKind.LINEAGE)
    add_edge(group_graph, group_edges, "basic", "reader", EdgeKind.LINEAGE)
    add_edge(group_graph, group_edges, "dim", "other", EdgeKind.LINEAGE)
    group_graph.add_node("rowset")
    attrs = {
        "rowset": GroupAttrs(
            depth_label=DepthLabel.D1, derivation=Derivation.ROWSET, shapes_rows=True
        ),
        "dim": GroupAttrs(depth_label=DepthLabel.D0, derivation=Derivation.ROOT),
        "basic": GroupAttrs(
            depth_label=DepthLabel.STAR,
            derivation=Derivation.BASIC,
            bridges=("rowset",),
        ),
        "reader": GroupAttrs(depth_label=DepthLabel.STAR, derivation=Derivation.BASIC),
        "other": GroupAttrs(depth_label=DepthLabel.STAR, derivation=Derivation.BASIC),
    }
    order = ["rowset", "dim", "basic", "reader", "other"]

    shape_through_bridges(group_graph, group_edges, attrs, order)

    assert attrs["basic"].shapes_rows
    assert attrs["reader"].shapes_rows
    assert not attrs["dim"].shapes_rows
    assert not attrs["other"].shapes_rows


def test_an_unshaped_bridge_shapes_nothing():
    group_graph = nx.DiGraph()
    group_edges: EdgeMap = {}
    add_edge(group_graph, group_edges, "dim", "basic", EdgeKind.LINEAGE)
    group_graph.add_node("bridge")
    attrs = {
        "bridge": GroupAttrs(depth_label=DepthLabel.STAR, derivation=Derivation.BASIC),
        "dim": GroupAttrs(depth_label=DepthLabel.D0, derivation=Derivation.ROOT),
        "basic": GroupAttrs(
            depth_label=DepthLabel.STAR,
            derivation=Derivation.BASIC,
            bridges=("bridge",),
        ),
    }

    shape_through_bridges(group_graph, group_edges, attrs, ["bridge", "dim", "basic"])

    assert not attrs["basic"].shapes_rows


def test_a_merge_side_covered_by_its_descendant_is_not_a_side(monkeypatch):
    group_graph = nx.DiGraph()
    group_edges: EdgeMap = {}
    add_edge(group_graph, group_edges, "root", "agg", EdgeKind.LINEAGE)
    add_edge(group_graph, group_edges, "root", "basic", EdgeKind.LINEAGE)
    add_edge(group_graph, group_edges, "agg", "basic", EdgeKind.LINEAGE)
    attrs = {
        "root": GroupAttrs(
            depth_label=DepthLabel.D0,
            derivation=Derivation.ROOT,
            output_concepts=("local.id", "local.zone"),
        ),
        "agg": GroupAttrs(
            depth_label=DepthLabel.D1,
            derivation=Derivation.AGGREGATE,
            output_concepts=("local.id", "local.total"),
        ),
        "basic": GroupAttrs(
            depth_label=DepthLabel.STAR,
            derivation=Derivation.BASIC,
        ),
    }
    demand = {"local.id", "local.total"}
    monkeypatch.setattr(build_cover, "_group_demand", lambda *_: demand)

    def sides() -> list[str]:
        return _merge_sides(
            group_graph, group_edges, attrs, "basic", (), BuildEnvironment()
        )

    assert sides() == ["agg"]
    demand.add("local.zone")
    assert sides() == ["root", "agg"]


def _leaf(env: BuildEnvironment, *concepts: BuildConcept) -> StrategyNode:
    return StrategyNode(
        input_concepts=[], output_concepts=list(concepts), environment=env
    )


def test_a_side_emits_its_groups_outputs_not_what_they_could_render():
    env = BuildEnvironment()
    order_id = _build_concept("order_id", Purpose.KEY)
    amount = _build_concept("amount", Purpose.PROPERTY)
    dim = _leaf(env, order_id, amount)
    projected = _leaf(env, order_id)
    origin = {id(dim): "dim", id(projected): "agg"}
    attrs = {
        "dim": GroupAttrs(
            depth_label=DepthLabel.D0,
            derivation=Derivation.ROOT,
            output_concepts=(order_id.address,),
        ),
        "agg": GroupAttrs(depth_label=DepthLabel.D1, derivation=Derivation.AGGREGATE),
    }

    assert group_merge._emitted_columns(dim, origin, attrs, {}) == {order_id.address}
    narrowed = {id(projected): frozenset({order_id.address, amount.address})}
    assert group_merge._emitted_columns(projected, origin, attrs, narrowed) == {
        order_id.address,
        amount.address,
    }


def test_a_gate_host_joins_for_each_key_the_plan_has_no_side_carry():
    env = BuildEnvironment()
    genus = _build_concept("genus", Purpose.KEY)
    tree_id = _build_concept("tree_id", Purpose.KEY)
    side = _leaf(env, tree_id, genus)
    host = _leaf(env, tree_id, genus)
    extras = final_parts._FinalExtras({}, {genus.address: "host"})
    built = {"side": side, "host": host}

    # the side's node outputs `genus`, but the plan did not have it carry it
    joined = final_merge._join_gate_hosts(
        [side], frozenset({genus.address}), extras, built
    )
    assert joined == [side, host]
    assert final_merge._join_gate_hosts([side], frozenset(), extras, built) == [side]


def test_a_side_carries_what_the_bridge_its_merge_joins_carries(monkeypatch):
    attrs = {
        "value": GroupAttrs(
            depth_label=DepthLabel.D1,
            derivation=Derivation.BASIC,
            bridges=("trees", "flags"),
            joined_bridges=("trees",),
        ),
        "trees": GroupAttrs(depth_label=DepthLabel.D0, derivation=Derivation.ROOT),
    }
    rows = {
        "value": frozenset({"city"}),
        "trees": frozenset({"city", "species"}),
        "flags": frozenset({"genus"}),
    }
    monkeypatch.setattr(
        final_parts,
        "carryable",
        lambda graph, attrs, gid, keys, env: keys & rows[gid],
    )
    keys = frozenset({"city", "species", "genus"})

    assert final_parts._bridged_carryable(
        nx.DiGraph(), attrs, "value", keys, BuildEnvironment()
    ) == {"city", "species"}
    assert final_parts._bridged_carryable(
        nx.DiGraph(), attrs, "trees", keys, BuildEnvironment()
    ) == {"city", "species"}
    attrs["value"].joined_bridges = ()
    assert final_parts._bridged_carryable(
        nx.DiGraph(), attrs, "value", keys, BuildEnvironment()
    ) == {"city"}


# ----- AttrClosures ----------------------------------------------------


@pytest.mark.parametrize("can_preserve", GROUP_PRESERVERS)
@pytest.mark.parametrize(
    "grain,address",
    [
        (frozenset({"customer.id"}), "text_id"),
        (frozenset({"customer.id"}), "customer.id"),
        (frozenset({"week_seq"}), "text_id"),
        (frozenset({"week_seq"}), "constant"),
        (frozenset(), "phantom"),
    ],
)
def test_stored_closures_preserve_what_a_fresh_closure_does(
    can_preserve, grain: frozenset[str], address: str
):
    cg, ce, ca = _cg(
        {
            "text_id": {"grain": {"customer.id"}},
            "customer.id": {"grain": {"customer.id"}},
            "week_seq": {"grain": {"date.id"}},
            "constant": {"derivation": Derivation.CONSTANT},
        }
    )
    closures = AttrClosures(ca)
    assert can_preserve(cg, ce, ca, grain, address, closures) is can_preserve(
        cg, ce, ca, grain, address
    )


def test_a_closure_is_computed_once_per_grain(monkeypatch):
    cg, ce, ca = _cg(
        {
            "text_id": {"grain": {"customer.id"}},
            "customer.id": {"grain": {"customer.id"}},
        }
    )
    computed: list[frozenset[str]] = []
    closure = functional_dependency.concept_attr_fd_closure

    def counted(concept_attrs, determinants, *, include_empty_grain=True):
        computed.append(frozenset(determinants))
        return closure(
            concept_attrs, determinants, include_empty_grain=include_empty_grain
        )

    monkeypatch.setattr(functional_dependency, "concept_attr_fd_closure", counted)
    closures = AttrClosures(ca)
    grain = frozenset({"customer.id"})
    for address in ("text_id", "customer.id", "text_id", "missing"):
        can_preserve_grouping(cg, ce, ca, grain, address, closures)
        can_preserve_grain_subset(cg, ce, ca, grain, address, closures)
    assert len(computed) == 2
