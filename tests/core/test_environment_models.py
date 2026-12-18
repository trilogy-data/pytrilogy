import pytest

from trilogy import Environment
from trilogy.constants import DEFAULT_NAMESPACE
from trilogy.core.constants import WORKING_PATH_CONCEPT
from trilogy.core.enums import FunctionType, Purpose
from trilogy.core.exceptions import FrozenEnvironmentException
from trilogy.core.functions.factory import (
    FunctionFactory,
    argument_to_purpose,
    create_function_derived_concept,
    function_args_to_output_purpose,
    try_create_auto_derived,
)
from trilogy.core.models.author.concept import Concept, Grain, UndefinedConcept
from trilogy.core.models.author.conditions import Parenthetical
from trilogy.core.models.core import DataType
from trilogy.core.models.datasource.columns import ColumnAssignment
from trilogy.core.models.datasource.datasource import (
    Datasource,
    resolves_from,
    safe_grain,
)
from trilogy.core.models.datasource.template import DatasourceTemplate
from trilogy.core.models.environment.cache import validate_concepts
from trilogy.core.models.environment.concepts import EnvironmentConceptDict
from trilogy.core.models.environment.lazy import LazyEnvironment


def _key(name: str = "id") -> Concept:
    return Concept(name=name, datatype=DataType.INTEGER, purpose=Purpose.KEY)


def _source(key: Concept, name: str = "ids") -> Datasource:
    return Datasource(
        name=name,
        columns=[ColumnAssignment(alias="id", concept=key.reference)],
        address=name,
        grain=Grain(components={key.address}),
    )


def test_a_new_environment_holds_its_working_path(tmp_path):
    address = f"{DEFAULT_NAMESPACE}.{WORKING_PATH_CONCEPT}"
    assert address in Environment().concepts
    env = Environment(working_path=tmp_path)
    assert env.concepts[address].lineage.arguments == [str(tmp_path)]
    assert address in env.duplicate().concepts


def test_a_frozen_environment_refuses_every_definition():
    env = Environment()
    key = env.add_concept(_key())
    source = _source(key)
    env.add_datasource(source)
    env.freeze()
    with pytest.raises(FrozenEnvironmentException):
        env.add_concept(_key("other"))
    with pytest.raises(FrozenEnvironmentException):
        env.remove_concept(key)
    with pytest.raises(FrozenEnvironmentException):
        env.add_datasource(_source(key, "more"))
    with pytest.raises(FrozenEnvironmentException):
        env.add_datasource_template(DatasourceTemplate(name="base", columns=[]))
    with pytest.raises(ValueError, match="frozen"):
        env.delete_datasource(source.identifier)
    with pytest.raises(ValueError, match="frozen"):
        env.add_import("other", Environment())
    with pytest.raises(ValueError, match="frozen"):
        env.add_file_import("missing", "other")
    env.thaw()
    assert env.delete_datasource(source.identifier)
    assert not env.delete_datasource(source.identifier)
    assert env.remove_concept(key.address)
    assert not env.remove_concept("local.never_declared")


def test_datasource_reads_as_its_identifier():
    key = _key()
    source = _source(key)
    assert str(source) == repr(source)
    assert source.identifier in repr(source)
    assert hash(source) == hash(source.identifier)
    with pytest.raises(ValueError, match="safe_grain"):
        safe_grain(3)
    assert safe_grain({"components": {key.address}}).components == {key.address}


def test_concepts_validate_from_a_dictionary():
    held = EnvironmentConceptDict()
    assert validate_concepts(held) is held
    with pytest.raises(ValueError):
        validate_concepts([])


def test_a_lazy_environment_needs_a_path():
    with pytest.raises(ValueError, match="load_path"):
        LazyEnvironment()


def test_a_function_with_arguments_needs_an_environment():
    with pytest.raises(ValueError, match="Environment required"):
        FunctionFactory().create_function([_key()], FunctionType.SUM)


def test_datasource_columns_and_identity():
    key, name = _key(), _key("name")
    source = _source(key)
    assert source != "ids"
    assert source + _source(key) is source
    with pytest.raises(ValueError, match="not identical"):
        source + _source(key, "other")
    source.add_column(name, "name")
    assert [c.address for c in source.output_lcl.concepts] == [
        key.address,
        name.address,
    ]
    assert source.hidden_concepts == []
    assert safe_grain({"components": [key.address]}).components == {key.address}


def test_environment_reads_a_file_and_refuses_a_stale_cache(tmp_path):
    model = tmp_path / "model.preql"
    model.write_text("key id int;\n")
    env = Environment.from_file(str(model))
    assert "local.id" in env.concepts
    assert env.remove_concept(env.concepts["local.id"])

    cache = tmp_path / "cache.json"
    cache.write_text('{"version": "never-released"}')
    assert Environment.from_cache(cache) is None


def test_a_lazy_environment_loads_its_setup_once(tmp_path):
    model = tmp_path / "model.preql"
    model.write_text("key id int;\n")
    (tmp_path / "setup.preql").write_text("select 1 as one;\n")
    env = LazyEnvironment(load_path=model)
    env._load()
    assert "local.id" in env.concepts
    assert len(env.setup_queries) == 1
    env._load()
    assert len(env.setup_queries) == 1


def test_a_derived_concept_takes_its_arguments_purpose():
    env = Environment()
    key = env.add_concept(_key())
    derived = create_function_derived_concept(
        "upper_id", "local", FunctionType.UPPER, [key], env
    )
    assert derived.purpose == Purpose.PROPERTY
    assert derived.datatype == DataType.INTEGER
    assert function_args_to_output_purpose([], env) == Purpose.CONSTANT
    assert function_args_to_output_purpose([key.reference], env) == Purpose.PROPERTY
    assert argument_to_purpose(Parenthetical(content=1)) == Purpose.CONSTANT
    undefined = UndefinedConcept(address="local.missing")
    assert argument_to_purpose(undefined) == Purpose.UNKNOWN
    with pytest.raises(ValueError, match="arg purpose"):
        argument_to_purpose(object())


def test_a_dotted_name_derives_only_a_function_its_type_takes():
    env = Environment()
    key = env.add_concept(_key())
    assert try_create_auto_derived(key, "not_a_function", env) is None
    assert try_create_auto_derived(key, "coalesce", env) is None
    assert try_create_auto_derived(key, "upper", env) is None
    assert env.concepts.get("local.id.not_a_function") is None


def test_a_concept_declared_twice_is_refused_unless_configured():
    env = Environment()
    env.add_concept(_key())
    assert env.add_concept(_key()).address == "local.id"
    env.config.allow_duplicate_declaration = False
    with pytest.raises(ValueError, match="duplicate declaration"):
        env.add_concept(_key())


def test_datasource_reads_and_lookups():
    env = Environment()
    key = env.add_concept(_key())
    source = _source(key)
    env.add_datasource(source)
    assert not source.group_required
    assert source.partial_concepts == []
    assert env.datasources["ids"] is source
    assert resolves_from(key.address, {key.address}, env.concepts.get)
    template = DatasourceTemplate(name="base", columns=[])
    env.add_datasource_template(template)
    assert env.datasource_base("local.base") is template
    assert env.datasource_base("local.never_declared") is None
