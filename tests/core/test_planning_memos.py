from trilogy import Environment, parse
from trilogy.core.domain_edges import BindingEdge
from trilogy.core.domain_graph import DomainGraph
from trilogy.core.env_processor import _rolls_from, _stored_partials, generate_graph
from trilogy.core.grain_pin import _entity_keys
from trilogy.core.models.build.environment import BuildEnvironment

MODEL = """
key order_id int;
key store_id int;
property order_id.amount float;
property store_id.city string;
auto total <- sum(amount) by store_id;
auto one <- sum(1) by *;

datasource orders (order_id, store_id, amount) grain (order_id) address orders;
datasource stores (store_id, city) grain (store_id) address stores;
datasource store_totals (store_id, total) grain (store_id) address store_totals;
"""


def _environment() -> Environment:
    return parse(MODEL)[0]


def _built() -> BuildEnvironment:
    return _environment().materialize_for_select()


def _binding(concept: str, datasource: str, condition: str | None = None):
    return BindingEdge(
        concept=concept,
        datasource=datasource,
        safe_identifier=datasource,
        condition=condition,
    )


def _conditioned() -> DomainGraph:
    return DomainGraph(
        binding_edges=[
            _binding("local.a", "x", "a = 1"),
            _binding("local.a", "y", "a = 2"),
        ]
    )


def test_statements_meeting_the_same_bindings_share_a_graph():
    graph = _conditioned()
    met = graph.with_conditions_met(lambda b: b.datasource == "x")
    assert met is graph.with_conditions_met(lambda b: b.datasource == "x")
    assert met is not graph.with_conditions_met(lambda b: b.datasource == "y")
    assert graph.with_conditions_met(lambda b: False) is graph
    assert met.whole_domain_holders("local.a") == ["x"]
    assert graph.whole_domain_holders("local.a") == []


def test_a_new_binding_drops_what_was_read_off_the_graph():
    graph = _conditioned()
    met = graph.with_conditions_met(lambda b: b.datasource == "x")
    graph.entity_keys["local.a"] = frozenset({"local.a"})
    graph.add_binding(_binding("local.b", "x"))
    assert not graph.entity_keys
    assert graph.with_conditions_met(lambda b: b.datasource == "x") is not met


def test_entity_keys_are_remembered_only_without_statement_locals():
    env = _environment()
    amount = env.concepts["amount"]
    graph = DomainGraph()
    own = _entity_keys(amount, {}, env, graph)
    assert own == {"local.order_id"}
    assert graph.entity_keys["local.amount"] == own

    fresh = DomainGraph()
    assert _entity_keys(amount, {"local.amount": amount}, env, fresh) == own
    assert not fresh.entity_keys


def test_only_a_stored_aggregate_rolls_from_a_summary():
    build = _built()
    stored = _stored_partials(build.datasources["store_totals"])
    assert _rolls_from(build.concepts["total"], stored)
    assert not _rolls_from(build.concepts["amount"], stored)
    assert not _rolls_from(
        build.concepts["total"], _stored_partials(build.datasources["orders"])
    )


def test_graph_generation_is_repeatable_over_one_environment():
    build = _built()
    first, second = generate_graph(build), generate_graph(build)
    assert list(first.nodes) == list(second.nodes)
    assert list(first.edges) == list(second.edges)


def test_concept_lookup_reads_either_spelling_of_a_local_name():
    concepts = _built().concepts
    assert concepts.get("local.city") is concepts.get("city")
    assert concepts.get("local.missing") is None
    assert concepts.get("other.city") is None


def test_literal_derived_reads_through_the_lineage():
    concepts = _built().concepts
    assert concepts["one"].literal_derived
    assert not concepts["total"].literal_derived
