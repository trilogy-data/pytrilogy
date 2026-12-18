"""Reading an environment's models back from a cache: the type adapters
and the version a cache is good for."""

from __future__ import annotations

from pydantic import TypeAdapter as _TypeAdapter

from trilogy.core.models.datasource.datasource import Datasource
from trilogy.core.models.environment.concepts import EnvironmentConceptDict

_concept_ta: _TypeAdapter | None = None


_custom_type_ta: _TypeAdapter | None = None


_datasource_ta: _TypeAdapter | None = None


def _concept_adapter():
    global _concept_ta
    if _concept_ta is None:
        from trilogy.core.models.author.concept import Concept

        _concept_ta = _TypeAdapter(Concept)
    return _concept_ta


def _datasource_adapter():
    global _datasource_ta
    if _datasource_ta is None:
        _datasource_ta = _TypeAdapter(Datasource)
    return _datasource_ta


def _custom_type_adapter():
    global _custom_type_ta
    if _custom_type_ta is None:
        from trilogy.core.models.author.custom import CustomType

        _custom_type_ta = _TypeAdapter(CustomType)
    return _custom_type_ta


def validate_concepts(v) -> EnvironmentConceptDict:
    if isinstance(v, EnvironmentConceptDict):
        return v
    elif isinstance(v, dict):
        return EnvironmentConceptDict(
            **{x: _concept_adapter().validate_python(y) for x, y in v.items()}
        )
    raise ValueError


def get_version():
    from trilogy import __version__

    return __version__
