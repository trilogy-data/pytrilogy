import pytest

from trilogy import Environment
from trilogy.constants import DEFAULT_NAMESPACE
from trilogy.core.constants import WORKING_PATH_CONCEPT
from trilogy.core.enums import FunctionType, Purpose
from trilogy.core.exceptions import FrozenEnvironmentException
from trilogy.core.functions.factory import FunctionFactory
from trilogy.core.models.author.concept import Concept, Grain
from trilogy.core.models.core import DataType
from trilogy.core.models.datasource.columns import ColumnAssignment
from trilogy.core.models.datasource.datasource import Datasource, safe_grain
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
