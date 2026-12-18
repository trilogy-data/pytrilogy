from pathlib import Path

from pydantic import TypeAdapter, ValidationError
from pytest import raises

from trilogy import Dialects
from trilogy.core.enums import JoinType, Purpose
from trilogy.core.exceptions import (
    FrozenEnvironmentException,
    UndefinedConceptException,
)
from trilogy.core.models.author.concept import Concept
from trilogy.core.models.core import DataType
from trilogy.core.models.environment.environment import Environment
from trilogy.core.models.environment.lazy import LazyEnvironment


def test_concept_rehydration():
    test = {
        "name": "order_timestamp.month_start",
        "datatype": "date",
        "purpose": "property",
        "derivation": "root",
        "granularity": "multi_row",
        "metadata": {
            "description": "Auto-derived from a local.order_timestamp. The date truncated to the month.",
            "line_number": None,
            "concept_source": "auto_derived",
        },
        "lineage": {
            "operator": "date_truncate",
            "arg_count": 2,
            "output_datatype": "date",
            "output_purpose": "property",
            "valid_inputs": [
                ["datetime", "string", "timestamp", "date"],
                ["date_part"],
            ],
            "arguments": [
                {
                    "address": "local.order_timestamp",
                    "datatype": "timestamp",
                    "metadata": {
                        "description": None,
                        "line_number": None,
                        "concept_source": "manual",
                    },
                },
                "month",
            ],
        },
        "namespace": "local",
        "keys": ["local.order_timestamp"],
        "grain": {"components": ["local.order_id"], "where_clause": None},
        "modifiers": [],
        "pseudonyms": [],
    }
    _ta = TypeAdapter(Concept)
    _ta.validate_python(test)
    test["lineage"]["arguments"] = [
        {
            "address": "local.order_timestamp",
            "datatype": "timestamp",
            "metadata": {
                "description": None,
                "line_number": None,
                "concept_source": "manual",
            },
        },
        "monthz",
    ]
    with raises((TypeError, ValidationError)):
        _ta.validate_python(test)


def test_environment_serialization(test_environment: Environment):

    path = test_environment.to_cache()
    test_environment2 = Environment.from_cache(path)
    assert test_environment2

    assert test_environment.concepts == test_environment2.concepts
    assert test_environment.datasources == test_environment2.datasources
    for k, v in test_environment.concepts.items():
        assert v == test_environment2.concepts[k]


def test_environment_from_path():
    env = Environment.from_file(Path(__file__).parent / "test_env.preql")

    assert "local.id" in env.concepts


def test_lazy_environment_from_path():
    env = LazyEnvironment(load_path=Path(__file__).parent / "test_env.preql")

    assert not env.loaded

    _ = len(env.concepts)

    assert env.loaded

    env2 = Environment.from_file(Path(__file__).parent / "test_env.preql")

    assert env.concepts == env2.concepts


def test_frozen_environment():
    env = Environment.from_file(Path(__file__).parent / "test_env.preql")

    exec = Dialects.DUCK_DB.default_executor(environment=env)

    run = exec.execute_query(
        """select id+5 ->id_plus_5 order by id_plus_5 asc;"""
    ).fetchall()
    assert run[0].id_plus_5 == 6
    env.freeze()
    with raises(FrozenEnvironmentException):
        env.add_concept(
            Concept(name="test", datatype=DataType.INTEGER, purpose=Purpose.KEY)
        )


def test_environment_invalid():
    env = Environment()
    env.concepts.fail_on_missing = False
    x = env.concepts["abc"]
    assert x.name == "abc"

    env.concepts.fail_on_missing = True
    with raises(UndefinedConceptException):
        env.concepts["abc"]


def test_environment_merge():
    env1: Environment
    env1, _ = Environment().parse("""
key  order_id int;   
                                
                                datasource orders
                                (order_id:order_id)
                                grain (order_id)
                                address orders;
""")

    env2, _ = Environment().parse("""
                                key order_id int;
                                                                
                                datasource replacements
                                (order_id:order_id)
                                grain (order_id)
                                address replacements;

                                
""")

    env1.add_import("replacements", env2)

    merged = env1.add_merge_join(
        env1.concepts["replacements.order_id"],
        env1.concepts["order_id"],
        modifiers=[],
    )

    assert merged is True
    assert (
        "replacements.order_id",
        "local.order_id",
        JoinType.EQUAL,
    ) in env1.merges
    assert env1.concepts["order_id"] != env1.concepts["replacements.order_id"]
    assert env1.alias_origin_lookup == {}


def test_environment_select_promotion():
    x = Dialects.DUCK_DB.default_executor()

    results = x.execute_query("""
const x <- 6;

select x+2 as y;

select y;            
                    """).fetchall()

    assert results[0].y == 8


def test_user_concepts():
    """Test that user_concepts filters out internal concepts."""
    env, _ = Environment().parse("""
key user_id int;
property user_id.name string;
""")
    user_concepts = env.user_concepts()
    addresses = [c.address for c in user_concepts]

    # Should include user-defined concepts
    assert "local.user_id" in addresses
    assert "local.name" in addresses

    # Should not include internal concepts
    for c in user_concepts:
        assert not c.namespace.startswith("__preql_internal")
        assert not c.name.startswith("_")


def test_concepts_at_line():
    """Test finding concepts at a specific line number."""
    env, _ = Environment().parse("""key user_id int;
property user_id.name string;
key order_id int;
""")
    # Line 1 should have user_id
    concepts_line_1 = env.concepts_at_line(1)
    assert len(concepts_line_1) >= 1
    assert any(c.name == "user_id" for c in concepts_line_1)

    # Line 2 should have name
    concepts_line_2 = env.concepts_at_line(2)
    assert len(concepts_line_2) >= 1
    assert any(c.name == "name" for c in concepts_line_2)


def test_metadata_column_positions():
    """Test that metadata captures column position information."""
    env, _ = Environment().parse("""key user_id int;
property user_id.name string;
""")
    user_id = env.concepts.get("local.user_id")
    assert user_id is not None
    assert user_id.metadata is not None
    assert user_id.metadata.line_number == 1
    # Column positions should be captured
    assert user_id.metadata.column is not None


def test_redefined_rowset_retires_the_prior_outputs():
    env = Environment()
    env.parse("""key order_id int;
property order_id.amount int;
datasource orders (order_id: order_id, amount: amount) grain (order_id) address orders;
rowset s <- select order_id as o, amount as a;
""")
    assert {"s.o", "s.a", "local._s_o", "local._s_a"} <= set(env.concepts.data)
    env.parse("rowset s <- select order_id as o2;")
    assert {"s.o2", "local._s_o2"} <= set(env.concepts.data)
    assert not {"s.o", "s.a", "local._s_o", "local._s_a"} & set(env.concepts.data)
    assert env.concepts.rowset_alias_outputs == {"s.o2"}
    with raises(UndefinedConceptException):
        env.parse("select s.a;")
    env.parse("select s.o2;")


def test_redefined_rowset_retires_what_reads_it():
    env = Environment()
    env.parse("""key order_id int;
property order_id.amount int;
datasource orders (order_id: order_id, amount: amount) grain (order_id) address orders;
rowset s <- select order_id, amount * 2 as a;
auto top <- max(s.a) by *;
rowset t <- select s.order_id, s.a + top as b;
""")
    env.parse("rowset s <- select order_id, amount * 3 as a;")
    assert "t" not in env.named_statements
    assert not {"local.top", "t.b"} & set(env.concepts.data)
    for stale in ("select top;", "select t.b;"):
        with raises(UndefinedConceptException):
            env.parse(stale)
    env.parse("select s.a;")
