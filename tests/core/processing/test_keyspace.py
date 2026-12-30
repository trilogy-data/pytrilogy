"""The keyspace: a plan's row universe.

Asserts the REGIONS, never a rendered shape. The row-level consequences are
pinned by tests/engine/test_derived_key_domain.py.
"""

from collections.abc import Callable
from dataclasses import dataclass
from types import ModuleType
from typing import Any
from unittest.mock import Mock

import pytest

from tests.engine.test_duckdb_partial_fk_field_report import MODEL as FIELD_REPORT
from tests.engine.test_duckdb_rowset_null_group_rejoin import (
    KEYLESS_CASES,
    NESTED_ROWSET_QUERY,
    ROWSET_QUERY,
    UNSOLD_MODEL,
)
from tests.helpers.models import (
    CUSTOMER_ACTIVITY,
    CUSTOMERS_DERIVED,
    NULLABLE_FK,
    PARTIAL_PROPERTY_SOURCE,
    TWO_FAMILIES,
)
from tests.helpers.planning import Spy, plan
from trilogy import Dialects
from trilogy.core import query_node
from trilogy.core.models.keyspace import Keyspace, Region
from trilogy.core.processing import partial_bridging
from trilogy.core.processing.v4_helper.constants import FINAL_NODE_ID
from trilogy.core.processing.v4_helper.keyspace import build_keyspace
from trilogy.core.processing.v4_helper.models import BuildInfo
from trilogy.core.processing.v4_node_generators import rowset_witness

CUSTOMER = "local.customer_id"
ORDER = "local.order_id"
USER = "local.user_id"
PRODUCT = "local.product_id"
ITEM = "local.item_id"


# NULL on a customer with no order
_BIG = """
auto big <- amount > 15;
auto big_customer <- filter name where big;
"""


def _keyspace(model: str, query: str, arm: bool = False) -> Keyspace:
    info, _ = plan(model, query, arm)
    return info.keyspace


def _spied(
    monkeypatch,
    model: str,
    query: str,
    module: ModuleType = rowset_witness,
    name: str = "build_keyspace",
    wrapped: Callable[..., Any] = build_keyspace,
) -> list[Any]:
    """What `module.name` returned planning `query` through the full statement
    path, so the WHERE reaches the plan."""
    spy = Spy(wrapped)
    monkeypatch.setattr(module, name, spy)
    executor = Dialects.DUCK_DB.default_executor()
    executor.parse_text(model)
    executor.generate_sql(query)
    return spy.seen


@dataclass
class _EagerAuthoredKeyspace(partial_bridging._AuthoredKeyspace):
    def __post_init__(self) -> None:
        _ = self.keyspace


def _heal_keyspace(monkeypatch, model: str, query: str) -> Keyspace:
    """What pin-heal asks: the statement's bindings as authored, built even
    when the heal's own guards settle the binding before reading it."""
    monkeypatch.setattr(partial_bridging, "_AuthoredKeyspace", _EagerAuthoredKeyspace)
    return _spied(monkeypatch, model, query, partial_bridging)[0]


def _extensions(keyspace: Keyspace) -> list[Region]:
    return [r for r in keyspace.regions if r.spans]


def _cells(keyspace: Keyspace) -> set[frozenset[str]]:
    return {r.present for r in keyspace.regions}


def _absent(keyspace: Keyspace, address: str) -> list[frozenset[str]]:
    return [
        r.present for r in keyspace.live_regions if not keyspace.defined_on(address, r)
    ]


def test_demanded_partial_key_adds_its_extension_region():
    keyspace = _keyspace(CUSTOMERS_DERIVED, "select customer_id, status;")
    assert _cells(keyspace) == {frozenset({CUSTOMER, ORDER}), frozenset({CUSTOMER})}
    (extension,) = _extensions(keyspace)
    assert extension.spans == frozenset({CUSTOMER})
    assert extension.has_own_rows
    assert extension.witnesses == frozenset({"customers"})


def test_concept_is_defined_only_where_its_keys_are_present():
    keyspace = _keyspace(
        CUSTOMERS_DERIVED + _BIG,
        "select customer_id, name, big,"
        " concat(name, '-', cast(big as string)) -> tag;",
    )
    (extension,) = _extensions(keyspace)
    assert keyspace.defined_on("local.name", extension)
    assert not keyspace.defined_on("local.big", extension)
    assert not keyspace.defined_on("local.tag", extension)
    assert _absent(keyspace, "local.big") == [frozenset({CUSTOMER})]


def test_aggregate_by_the_span_is_defined_on_the_extension_region():
    keyspace = _keyspace(
        CUSTOMERS_DERIVED + CUSTOMER_ACTIVITY + _BIG,
        "select customer_id, big, undelivered, activity;",
    )
    (extension,) = _extensions(keyspace)
    assert keyspace.defined_on("local.activity", extension)
    assert not keyspace.defined_on("local.big", extension)
    # a null test is pinned to the select's rows: true where no order is
    assert keyspace.defined_on("local.undelivered", extension)


def test_join_axis_only_key_adds_no_region():
    keyspace = _keyspace(CUSTOMERS_DERIVED, "select status, count(order_id) as n;")
    assert _cells(keyspace) == {frozenset({ORDER})}


def test_span_demanded_through_a_member_it_determines():
    keyspace = _keyspace(CUSTOMERS_DERIVED, "select name, status;")
    assert _cells(keyspace) == {frozenset({CUSTOMER, ORDER}), frozenset({CUSTOMER})}
    assert keyspace.output_demanded_spans == frozenset({CUSTOMER})


def test_span_demanded_only_as_an_aggregate_argument():
    keyspace = _keyspace(
        CUSTOMERS_DERIVED, "select status, count(customer_id) as customers;"
    )
    assert keyspace.families == (frozenset({CUSTOMER}),)
    assert keyspace.output_demanded_spans == frozenset()


def test_extension_families_never_cross_pair():
    keyspace = _keyspace(TWO_FAMILIES, "select state, brand;")
    assert _cells(keyspace) == {
        frozenset({USER, PRODUCT}),
        frozenset({USER}),
        frozenset({PRODUCT}),
    }
    assert set(keyspace.families) == {frozenset({USER}), frozenset({PRODUCT})}


def test_completely_bound_key_is_absorbed_by_the_finer_source():
    keyspace = _keyspace(TWO_FAMILIES, "select order_id, total_qty;")
    assert _cells(keyspace) == {frozenset({ORDER, ITEM})}


def test_source_binding_its_own_grain_partially_is_the_same_region():
    keyspace = _keyspace(PARTIAL_PROPERTY_SOURCE, "select order_id, is_returned;")
    assert _cells(keyspace) == {frozenset({ORDER, ITEM})}
    assert _absent(keyspace, "local.is_returned") == []


def test_nullable_key_is_a_value_on_one_region():
    keyspace = _keyspace(NULLABLE_FK, "select order_id, customer_label;")
    assert _cells(keyspace) == {frozenset({ORDER, CUSTOMER})}


def test_rollup_subtotal_is_not_a_region():
    flat = _keyspace(CUSTOMERS_DERIVED, "select customer_id, sum(amount) as total;")
    rolled = _keyspace(
        CUSTOMERS_DERIVED,
        "select *rollup((select customer_id, sum(amount) as total), customer_id);",
        arm=True,
    )
    assert _cells(rolled) == _cells(flat)


def test_where_null_rejecting_an_absent_concept_empties_the_region(monkeypatch):
    keyspace = _heal_keyspace(
        monkeypatch,
        CUSTOMERS_DERIVED,
        "select customer_id, undelivered where undelivered = false;",
    )
    (extension,) = _extensions(keyspace)
    assert extension.emptied_by == frozenset(
        {"local.undelivered", "local.delivery_date"}
    )
    assert keyspace.families == ()
    # a merge below the WHERE still sees the dead region's padding
    assert keyspace.in_play_spans == frozenset({CUSTOMER})


_MERGED_ORDER = """
key oid int;
property oid.order_amount int;
merge oid into order_id;
merge order_amount into amount;
"""


@pytest.mark.parametrize(
    "where",
    ["amount > 15", "order_amount > 15", "order_id is not null", "oid is not null"],
)
def test_where_naming_a_pseudonym_empties_the_region(monkeypatch, where: str):
    keyspace = _heal_keyspace(
        monkeypatch,
        CUSTOMERS_DERIVED + _MERGED_ORDER,
        f"select customer_id, status where {where};",
    )
    (extension,) = _extensions(keyspace)
    assert extension.is_empty


def test_where_between_on_an_absent_concept_empties_the_region(monkeypatch):
    keyspace = _heal_keyspace(
        monkeypatch,
        CUSTOMERS_DERIVED,
        "select customer_id, status where amount between 1 and 9;",
    )
    (extension,) = _extensions(keyspace)
    assert extension.emptied_by == frozenset({"local.amount"})
    assert keyspace.binding_is_complete("orders", CUSTOMER)


_EITHER_ORDER_VALUE = "amount > 15 or undelivered = false"
_ORDER_OR_CUSTOMER_VALUE = "amount > 15 or name = 'cat'"


def test_an_or_absent_on_every_side_empties_the_region(monkeypatch):
    keyspace = _heal_keyspace(
        monkeypatch,
        CUSTOMERS_DERIVED,
        f"select customer_id, status where {_EITHER_ORDER_VALUE};",
    )
    (extension,) = _extensions(keyspace)
    assert extension.emptied_by == frozenset({"local.amount", "local.delivery_date"})
    assert keyspace.binding_is_complete("orders", CUSTOMER)


def test_an_or_present_on_one_side_leaves_the_region_live(monkeypatch):
    keyspace = _heal_keyspace(
        monkeypatch,
        CUSTOMERS_DERIVED,
        f"select customer_id, status where {_ORDER_OR_CUSTOMER_VALUE};",
    )
    assert keyspace.families == (frozenset({CUSTOMER}),)
    assert not keyspace.binding_is_complete("orders", CUSTOMER)


@pytest.mark.parametrize(
    "where,families",
    [
        (_EITHER_ORDER_VALUE, ()),
        (_ORDER_OR_CUSTOMER_VALUE, (frozenset({CUSTOMER}),)),
    ],
)
def test_an_or_heals_a_binding_only_when_no_side_keeps_its_padding(
    monkeypatch, where: str, families: tuple[frozenset[str], ...]
):
    planned = _spied(
        monkeypatch, CUSTOMERS_DERIVED, f"select customer_id, status where {where};"
    )[0]
    assert planned.families == families
    assert planned.in_play_spans == frozenset().union(*families)


def test_where_over_a_present_concept_leaves_the_region_live(monkeypatch):
    keyspace = _spied(
        monkeypatch, CUSTOMERS_DERIVED, "select customer_id, status where name = 'cat';"
    )[0]
    assert keyspace.families == (frozenset({CUSTOMER}),)


def test_field_report_has_one_region_per_family():
    keyspace = _keyspace(
        FIELD_REPORT,
        "select order_id, item_id, user_id, product_id, total_revenue,"
        " total_quantity, total_cost;",
    )
    assert set(keyspace.families) == {frozenset({USER}), frozenset({PRODUCT})}
    assert {r.present for r in _extensions(keyspace)} == {
        frozenset({USER}),
        frozenset({PRODUCT}),
    }


def test_needed_partial_source_beside_a_complete_one_is_a_completion():
    keyspace = _keyspace(PARTIAL_PROPERTY_SOURCE, "select order_id, is_returned;")
    (base,) = keyspace.regions
    assert base.completes == frozenset({ORDER, ITEM})
    # the election's question: whose unmatched members carry an output
    assert keyspace.output_demanded_spans == frozenset({ORDER})


def test_unneeded_partial_source_demands_nothing():
    keyspace = _keyspace(PARTIAL_PROPERTY_SOURCE, "select order_id, qty;")
    (base,) = keyspace.regions
    assert base.completes == frozenset()
    assert keyspace.output_demanded_spans == frozenset()


_MERGED_PARTIAL = """
key customer_id int;
property customer_id.name string;
key order_id int;
key order_customer_id int;

datasource customers (customer_id: customer_id, name: name)
grain (customer_id) address customers;

datasource orders (order_id: order_id, customer_id: ~order_customer_id)
grain (order_id) address orders;

merge order_customer_id into customer_id;
"""


def test_partial_binding_survives_a_merge_onto_its_target():
    keyspace = _keyspace(_MERGED_PARTIAL, "select name, order_id;")
    (extension,) = _extensions(keyspace)
    assert extension.present == frozenset({CUSTOMER})
    assert extension.spans == frozenset({"local.order_customer_id"})


def test_election_routes_the_spans_the_keyspace_demands():
    info, _ = plan(
        FIELD_REPORT,
        "select order_id, item_id, user_id, product_id, total_revenue,"
        " total_quantity, total_cost;",
    )
    ownership = info.group_attrs[FINAL_NODE_ID].extent_ownership
    assert ownership.held_spans == info.keyspace.output_demanded_spans


def test_span_no_read_source_binds_is_not_routed():
    """`select user_id, state` reads `users` alone. `orders` binding `~user_id`
    somewhere in the model demands nothing of this statement."""
    info, _ = plan(TWO_FAMILIES, "select user_id, state;")
    assert len(info.keyspace.regions) == 1
    assert info.group_attrs[FINAL_NODE_ID].extent_ownership.held_spans == frozenset()


_GRAINLESS_DIMENSION = """
key customer_id int;
key nation_id int;
property nation_id.nation_name string;
key order_id int;

datasource nations (nation_id: nation_id, nation_name: nation_name)
address nations;

datasource customers (customer_id: customer_id, nation_id: nation_id)
{grain} address customers;

datasource orders (order_id: order_id, customer_id: ~customer_id)
grain (order_id) address orders;
"""


def test_source_without_a_grain_is_identified_by_every_key():
    """`customers` declares no grain: it is one row per (customer, nation),
    since nothing says a customer has ONE nation, and no lookup from an order
    enters it. `nation_id` identifying `nations` on its own does not make it a
    foreign key here (it is half the grain of an ungrained `lines (order_id,
    line_no, product_id)`). Declaring the grain is what makes it one."""
    keyspace = _keyspace(
        _GRAINLESS_DIMENSION.format(grain=""), "select order_id, nation_name;"
    )
    assert _extensions(keyspace) == []
    keyspace = _keyspace(
        _GRAINLESS_DIMENSION.format(grain="grain (customer_id)"),
        "select order_id, nation_name;",
    )
    (extension,) = _extensions(keyspace)
    assert extension.present == frozenset({"local.nation_id"})
    assert extension.spans == frozenset({CUSTOMER})


_PROPERTY_AS_GRAIN = """
key id int;
property id.region string;
property id.amount int;

datasource fact (id: id, region: ~?region, amount: amount)
grain (id) address fact;

datasource region_dim (region: region)
grain (region) address region_dim;
"""


def test_property_identifying_a_source_is_an_entity():
    keyspace = _keyspace(_PROPERTY_AS_GRAIN, "select region, sum(amount) as total;")
    (extension,) = _extensions(keyspace)
    assert extension.present == frozenset({"local.region"})
    assert keyspace.output_demanded_spans == frozenset({"local.region"})


def test_row_computed_key_lives_on_its_arguments_entity():
    keyspace = _keyspace(
        CUSTOMERS_DERIVED + "auto name_key <- upper(name);",
        "select name_key, count(order_id) as n;",
    )
    assert keyspace.keys_by_address["local.name_key"] == frozenset({CUSTOMER})
    assert keyspace.output_demanded_spans == frozenset({CUSTOMER})


_GENERATED_DOMAIN = """
key orid int;
auto orid_2 <- unnest([1, 2, 3, 4, 5]);
property orid.val int;

datasource orders (orid: ~orid, val: val)
grain (orid) address orders;

merge orid into ~orid_2;
"""


def test_generated_key_is_the_complete_side_of_a_partial_merge():
    keyspace = _keyspace(_GENERATED_DOMAIN, "select orid_2, val;")
    (base,) = keyspace.regions
    assert base.completes == frozenset({"local.orid"})
    assert keyspace.output_demanded_spans == frozenset({"local.orid"})


_BRIDGED = """
key engine_id int;
property engine_id.engine_group string;
key stage_id int;
key vehicle_id int;
key launch_id int;

datasource engines (engine_id: engine_id, engine_group: engine_group)
grain (engine_id) address engines;

datasource stages (stage_id: stage_id, vehicle_id: vehicle_id, engine_id: ~engine_id)
grain (stage_id) address stages;

datasource launches (launch_id: launch_id, vehicle_id: vehicle_id)
grain (launch_id) address launches;
"""


def test_fan_out_bridge_keeps_the_unmatched_members_a_region():
    """No lookup leads from a launch to its engines (a vehicle has many
    stages), so no single source carries both; `stages` is the bridge."""
    keyspace = _keyspace(_BRIDGED, "select engine_group, count(launch_id) as n;")
    (extension,) = _extensions(keyspace)
    assert extension.present == frozenset({"local.engine_id"})
    assert extension.spans == frozenset({"local.engine_id"})


_PEER_PARTIALS = """
key order_id int;
property order_id.web_id int;
property order_id.store_id int;

datasource web_orders (order_id: ~order_id, web_id: web_id)
grain (order_id) address web_orders;

datasource store_orders (order_id: ~order_id, store_id: store_id)
grain (order_id) address store_orders;
"""


def test_partial_sources_with_no_complete_one_do_not_complete_each_other():
    """Two partial bindings have no defined relationship: the full set of a
    key is a complete source, never the partial ones completing each other."""
    keyspace = _keyspace(_PEER_PARTIALS, "select order_id, web_id, store_id;")
    (base,) = keyspace.regions
    assert base.completes == frozenset()
    assert keyspace.in_play_spans == frozenset()


_ROWSET = CUSTOMERS_DERIVED + """
rowset delivered <- select customer_id, order_id where delivery_date is not null;
"""


def test_rowset_key_is_its_own_entity():
    """A customer no order references is not a row of the rowset."""
    keyspace = _keyspace(_ROWSET, "select delivered.customer_id, delivered.order_id;")
    assert keyspace.output_demanded_spans == frozenset()


def test_rowset_witness_spells_the_body_padding_by_the_handle(monkeypatch):
    """The body of `s` pads for `local.item_sk`; the plan reading `s.sk` names
    that padding by the handle, so a merge above the boundary attributes it to
    the region it holds rather than to a span of another plan."""
    seen = _spied(monkeypatch, UNSOLD_MODEL, ROWSET_QUERY)
    outer = next(k for k in seen if "s.d" in k.outputs)
    assert outer.in_play_spans == frozenset({"s.sk"})
    assert outer.witnessed == {"local.item_sk": "s.sk"}


def test_key_no_handle_spells_is_spelled_by_what_carries_it(monkeypatch):
    """`select order_number as o, item_desc as d, quantity as q` exposes no
    item key; the reader identifies the item's rows by `s.d` alone, so the
    region and its padding are spelled by it."""
    seen = _spied(monkeypatch, UNSOLD_MODEL, KEYLESS_CASES[0][0])
    outer = next(k for k in seen if "s.d" in k.outputs)
    assert outer.describe() == "{s.d, s.o} | {s.d} ~['s.d']"
    assert outer.keys_by_address["s.d"] == frozenset({"s.d"})
    assert outer.witnessed == {"local.item_sk": "s.d"}


def test_rowset_over_a_rowset_is_a_region_of_the_reader(monkeypatch):
    """`s` reads `t.sk` as `sk2`, and the alias is the canonical spelling of
    that entity in `s`'s body, so `t`'s witness is read through it; spelled in
    `t`'s handles alone it matched no entity, `s` had one region, and the
    count ran over the padding. The plan above names every spelling below by
    `s.sk2`."""
    seen = _spied(monkeypatch, UNSOLD_MODEL, NESTED_ROWSET_QUERY)
    body = next(k for k in seen if "local._s_o2" in k.outputs)
    assert body.describe() == "{local._s_o2, local._s_sk2} | {local._s_sk2} ~['t.sk']"
    outer = next(k for k in seen if "s.d2" in k.outputs)
    assert outer.in_play_spans == frozenset({"s.sk2"})
    assert outer.witnessed == {
        "t.sk": "s.sk2",
        "local._s_sk2": "s.sk2",
        "local.item_sk": "s.sk2",
    }


def test_binding_is_complete_once_the_where_empties_the_rows_it_lacks(monkeypatch):
    dead = _heal_keyspace(
        monkeypatch,
        CUSTOMERS_DERIVED,
        "select customer_id, undelivered where undelivered = false;",
    )
    assert dead.binding_is_complete("orders", CUSTOMER)


def test_a_healed_binding_leaves_the_plan_no_region(monkeypatch):
    planned = _spied(
        monkeypatch,
        CUSTOMERS_DERIVED,
        "select customer_id, undelivered where undelivered = false;",
    )[0]
    assert _extensions(planned) == []
    assert planned.in_play_spans == frozenset()


def test_binding_stays_partial_while_the_rows_it_lacks_are_live(monkeypatch):
    live = _spied(
        monkeypatch, CUSTOMERS_DERIVED, "select customer_id, status where name = 'cat';"
    )[0]
    assert not live.binding_is_complete("orders", CUSTOMER)


def test_binding_out_of_play_is_not_called_complete(monkeypatch):
    keyspace = _spied(
        monkeypatch,
        CUSTOMERS_DERIVED,
        "select order_id, status where status = 'delivered';",
    )[0]
    assert CUSTOMER not in keyspace.in_play_spans
    assert not keyspace.binding_is_complete("orders", CUSTOMER)


def test_completion_is_emptied_by_a_column_only_the_partial_source_binds(monkeypatch):
    """No entity is absent on a line with no return, so no region dies; the
    rows `returns` lacks are still gone once `ret_order` must be non-null."""
    pinned = _heal_keyspace(
        monkeypatch,
        PARTIAL_PROPERTY_SOURCE,
        "select order_id, item_id, ret_order where ret_order is not null;",
    )
    (base,) = pinned.regions
    (completion,) = base.completions
    assert completion.source == "returns"
    assert completion.emptied_by == frozenset({"local.ret_order"})
    assert pinned.binding_is_complete("returns", ORDER)


def test_completion_stays_live_under_a_column_both_sources_reach(monkeypatch):
    unpinned = _heal_keyspace(
        monkeypatch,
        PARTIAL_PROPERTY_SOURCE,
        "select order_id, item_id, ret_order where qty > 1;",
    )
    assert not unpinned.binding_is_complete("returns", ORDER)


def test_pin_heal_reads_a_derived_null_rejection(monkeypatch):
    """`undelivered` is derived and absent on an orderless customer: a WHERE
    that rejects NULL `undelivered` empties the customer region, and orders' `~` on the
    customer key is complete for the statement."""
    keyspace = _heal_keyspace(
        monkeypatch,
        CUSTOMERS_DERIVED,
        "select customer_id, undelivered"
        " where undelivered = false and name = 'cat';",
    )
    assert keyspace.binding_is_complete("orders", CUSTOMER)


def test_partial_sources_with_no_complete_one_never_heal():
    """With no complete source the key is not in play: nothing says which
    members either partial source lacks, so neither binding is complete."""
    pinned = _keyspace(
        _PEER_PARTIALS, "select order_id, web_id where web_id is not null;"
    )
    assert not pinned.binding_is_complete("web_orders", ORDER)
    assert not pinned.binding_is_complete("store_orders", ORDER)


def _domains(info) -> dict[str, frozenset[str]]:
    return {
        gid: attrs.extent_spans
        for gid, attrs in info.group_attrs.items()
        if attrs.extent_spans
    }


def test_basic_over_an_aggregate_is_keyed_on_what_it_reads():
    keyspace = _keyspace(
        CUSTOMERS_DERIVED, "select customer_id, coalesce(sum(amount), 0) as total;"
    )
    (extension,) = _extensions(keyspace)
    assert keyspace.defined_on("local.total", extension)


def test_extension_row_carries_what_its_span_reaches():
    keyspace = _keyspace(CUSTOMERS_DERIVED + _BIG, "select customer_id, name, big;")
    (extension,) = _extensions(keyspace)
    assert keyspace.carried_on("local.name", extension)
    assert not keyspace.carried_on("local.big", extension)
    assert keyspace.region_of(extension.spans) is extension


def test_region_with_an_absent_derivation_gets_a_domain():
    info, _ = plan(CUSTOMERS_DERIVED, "select customer_id, status;")
    assert set(_domains(info).values()) == {frozenset({CUSTOMER})}


def test_demanded_region_gets_a_domain_whatever_the_outputs():
    """The region's rows come from its domain even when nothing absent would
    take a value on a padded row: one ownership mechanism, not two."""
    info, _ = plan(CUSTOMERS_DERIVED, "select customer_id, amount;")
    assert set(_domains(info).values()) == {frozenset({CUSTOMER})}


def test_unnamed_span_rides_the_domain_as_a_hidden_member():
    info, _ = plan(CUSTOMERS_DERIVED + _BIG, "select name, big;")
    ((gid, spans),) = _domains(info).items()
    assert spans == frozenset({CUSTOMER})
    assert CUSTOMER in info.group_attrs[gid].carried_keys
    assert CUSTOMER in info.group_attrs[gid].output_concepts


def test_each_extension_family_gets_its_own_domain():
    info, _ = plan(
        FIELD_REPORT,
        "auto big <- case when price > 1 then 'big' else 'small' end;"
        " select order_id, item_id, user_id, product_id, big;",
    )
    assert len(_domains(info)) == len(_extensions(info.keyspace)) == 2


def test_aggregate_over_a_region_reads_its_domain():
    info, _ = plan(CUSTOMERS_DERIVED, "select status, count(customer_id) as customers;")
    ((domain, _),) = _domains(info).items()
    readers = {
        info.group_attrs[gid].derivation.value
        for gid in info.group_graph.successors(domain)
        if gid != FINAL_NODE_ID
    }
    assert "aggregate" in readers


def _planned_info(monkeypatch, model: str, query: str) -> BuildInfo:
    wrapped = query_node.search_select
    return _spied(monkeypatch, model, query, query_node, "search_select", wrapped)[0]


def test_where_over_a_carried_scalar_keeps_the_domain(monkeypatch):
    """`activity` is keyed on the span, so the region's rows hold it: the
    atom is hosted at FINAL over the united rows, where a customer with no
    order counts none and is dormant."""
    info = _planned_info(
        monkeypatch,
        CUSTOMERS_DERIVED + CUSTOMER_ACTIVITY,
        "select customer_id, status where activity = 'dormant';",
    )
    ((domain, spans),) = _domains(info).items()
    assert spans == frozenset({CUSTOMER})
    assert info.group_graph.has_edge(domain, FINAL_NODE_ID)
    (atom,) = info.group_attrs[FINAL_NODE_ID].condition_atoms
    assert str(atom).endswith("= dormant")
    assert not any(
        info.group_attrs[gid].condition_atoms
        for gid in info.group_graph.nodes
        if gid != FINAL_NODE_ID
    )
    executor = Dialects.DUCK_DB.default_executor()
    executor.parse_text(CUSTOMERS_DERIVED + CUSTOMER_ACTIVITY)
    rows = executor.execute_text(
        "select customer_id, status where activity = 'dormant';"
    )[-1].fetchall()
    assert [tuple(r) for r in rows] == [(3, "in-transit")]


def test_where_over_an_absent_null_rejecting_value_empties_the_region(monkeypatch):
    """Healed before the plan: the region is gone, not merely empty."""
    info = _planned_info(
        monkeypatch,
        CUSTOMERS_DERIVED,
        "select customer_id, undelivered where undelivered = false;",
    )
    assert not _domains(info)
    assert _extensions(info.keyspace) == []


# The keyspace over the bindings as authored and the one over the rewritten
# bindings answer the same reader-visible questions: heal is a STATEMENT fact
# every plan inherits.


def test_emptied_completion_demands_nothing(monkeypatch):
    """Authored view: `returns` completes the base region but every row it
    holds is gone, so it is in play (a merge below the WHERE still sees its
    padding) and demanded by no output."""
    keyspace = _heal_keyspace(
        monkeypatch,
        PARTIAL_PROPERTY_SOURCE,
        "select order_id, item_id, ret_order where ret_order is not null;",
    )
    (base,) = keyspace.regions
    assert base.completes == frozenset({ORDER, ITEM})
    assert base.live_completes == frozenset()
    assert keyspace.in_play_spans == frozenset({ORDER, ITEM})
    assert keyspace.output_demanded_spans == frozenset()


def test_entity_is_spelled_the_same_with_and_without_a_license(monkeypatch):
    """`customer_id as c2` earlier in the session adds a spelling of the
    customer, which stays `customer_id`'s: healing the last `~` must not change
    that, so the plan keyspace (no license left) and heal's (as authored) key
    `big_customer` alike."""
    healed, planned = Spy(build_keyspace), Spy(build_keyspace)
    monkeypatch.setattr(partial_bridging, "build_keyspace", healed)
    monkeypatch.setattr(rowset_witness, "build_keyspace", planned)
    executor = Dialects.DUCK_DB.default_executor()
    executor.parse_text(CUSTOMERS_DERIVED + _BIG)
    executor.generate_sql("select customer_id as c2, status;")
    healed.seen.clear()
    planned.seen.clear()
    executor.generate_sql("select big_customer;")
    assert _extensions(planned.seen[0]) == []
    spelled = healed.seen[0].keys_by_address["local.big_customer"]
    assert spelled == frozenset({"local.customer_id"})
    assert planned.seen[0].keys_by_address["local.big_customer"] == spelled


def test_sub_plan_without_the_where_inherits_the_statement_heal(monkeypatch):
    """The window feeder plans `order_seq` with no WHERE of its own. Were it
    to read the authored bindings it would pad the orderless customer and
    number the padding row: `order_seq = 1` for a customer with no order.
    Heal is decided once per statement and every plan under it is complete."""
    seen = _spied(
        monkeypatch, CUSTOMERS_DERIVED, "select customer_id, name where order_seq = 1;"
    )
    assert any("_virt_window" in a for k in seen for a in k.keys_by_address)
    assert all(k.families == () for k in seen)


_CHAIN_MODEL = """
key id int;
property id.v int;
datasource t (id: id, v: v) grain (id) query '''select 1 id, 2 v''';
rowset r0 <- select id, v where v > 0;
rowset r1 <- select r0.id, r0.v where r0.v > 0;
""" + "".join(
    f"rowset r{i} <- select r{i - 1}.id, r{i - 1}.v where r{i - 1}.id in r{i - 2}.id;\n"
    for i in range(2, 7)
)


def test_nested_rowset_witness_is_computed_once(monkeypatch):
    """Each rowset reads the two before it; a nested witness that read no
    placeholder is cached, so every rowset is witnessed once, not once per
    path."""
    witness = Mock(wraps=rowset_witness._witness)
    monkeypatch.setattr(rowset_witness, "_witness", witness)
    executor = Dialects.DUCK_DB.default_executor()
    executor.parse_text(_CHAIN_MODEL)
    executor.generate_sql("select r6.id, r6.v;")
    calls = [call.args[0].name for call in witness.call_args_list]
    assert sorted(calls) == sorted(set(calls))


PEER_MODELS = """
key model_code string;
property model_code.model_maker string;
property model_code.seats int;
datasource aircraft_model (model_code: ~model_code, model_maker, seats)
grain (model_code) address aircraft_model;
key aircraft_id int;
unique property aircraft_id.tail_num string;
key id int;
datasource flight (id, tail_num) grain (id) address flight;
datasource aircraft (aircraft_id, tail_num, model_code: ~model_code)
grain (aircraft_id) address aircraft;
"""


def test_a_peer_bound_key_is_a_region_where_a_grouping_is_absent_on_it():
    """Every binding of `model_code` is `~`: a model only the model table
    names is a member no flight reaches, and the per-flight value is absent
    on it."""
    keyspace = _keyspace(
        PEER_MODELS, "select model_maker, sum(group(seats) by id) as s;"
    )
    (extension,) = _extensions(keyspace)
    assert extension.present == frozenset({"local.model_code"})
    assert extension.spans == frozenset({"local.model_code"})
    assert "aircraft_model" in extension.witnesses


def test_a_peer_bound_key_is_no_region_without_a_grouping():
    """With no per-row grouping the join's own padding shows the model's
    members: no region, and the plan keeps its shape."""
    keyspace = _keyspace(PEER_MODELS, "select model_maker, count(id) as n;")
    assert not _extensions(keyspace)


def test_a_peer_bound_key_is_a_region_beside_split_aggregates():
    """`max(seats)` reads the model's row and `count(id)` does not, and the
    two pair on `tail_num`, absent there: without a region each aggregate's
    input pads its own copy of the model's row, and the NULL tails never
    pair."""
    keyspace = _keyspace(
        PEER_MODELS, "select tail_num, count(id) as n, max(seats) as mx;"
    )
    (extension,) = _extensions(keyspace)
    assert extension.spans == frozenset({"local.model_code"})


def test_split_aggregates_paired_on_the_models_own_value_need_no_region():
    """Paired on `model_maker`, the padded copies meet on the model's own
    value: the plan keeps its shape."""
    keyspace = _keyspace(
        PEER_MODELS, "select model_maker, count(id) as n, max(seats) as mx;"
    )
    assert not _extensions(keyspace)


def test_a_model_no_aircraft_flies_is_a_region_beside_flights_holding_tails_whole():
    """The flights hold `tail_num` whole and the model table binds `model_code`
    whole: only the aircraft's `~model_code` keeps a model apart, and only
    the lookup from a flight's tail carries that `~` onto the flights. Not
    entered, no source's rows were larger than the model's, and the model no
    aircraft flies had no region of its own: the joins dropped its row."""
    model = PEER_MODELS.replace(
        "(model_code: ~model_code, model_maker", "(model_code: model_code, model_maker"
    )
    keyspace = _keyspace(model, "select model_maker, count(id) as n;")
    (extension,) = _extensions(keyspace)
    assert extension.present == frozenset({"local.model_code"})
    assert extension.spans == frozenset({"local.model_code"})
    assert extension.has_own_rows


UNFLOWN_TAILS = """
key model_code string;
property model_code.seats int;
datasource aircraft_model (model_code, seats) grain (model_code) address aircraft_model;
key aircraft_id int;
unique property aircraft_id.tail_num string;
key id int;
datasource flight (id, tail_num: ~tail_num) grain (id) address flight;
datasource aircraft (aircraft_id, tail_num, model_code)
grain (aircraft_id) address aircraft;
"""


def test_a_span_spelled_by_a_unique_property_reaches_its_key():
    """The flights bind `tail_num` `~` and the aircraft are sourced at
    `aircraft_id`: the span is a unique property of the aircraft's grain, and
    the lookup through it reaches the aircraft and its model, so the tail no
    flight names is a row the select showing `tail_num` asks for."""
    keyspace = _keyspace(
        UNFLOWN_TAILS, "select tail_num, sum(group(seats) by id) as s;"
    )
    (extension,) = _extensions(keyspace)
    assert extension.spans == frozenset({"local.tail_num"})
    assert extension.own_reach == frozenset({"local.aircraft_id", "local.model_code"})
    assert keyspace.output_demanded_spans == frozenset({"local.tail_num"})
