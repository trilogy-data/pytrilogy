"""The names derived concepts are generated under."""

from __future__ import annotations

from collections.abc import Callable, Iterable
from typing import Any

from trilogy.constants import VIRTUAL_CONCEPT_PREFIX
from trilogy.core.enums import FunctionType
from trilogy.core.models.build.concept import canonical_str_for_hash
from trilogy.core.models.build.conditions import BuildComparison, BuildParenthetical
from trilogy.core.models.build.functions import (
    BuildAggregateWrapper,
    BuildFilterItem,
    BuildFunction,
    BuildNavigationWindowItem,
    BuildNumberingWindowItem,
    BuildWindowItem,
)
from trilogy.core.models.build.lineage import BuildMultiSelectLineage
from trilogy.utility import string_to_hash


def _gen_agg_name(parent: BuildAggregateWrapper) -> str:
    target = parent.with_abstract_by() if parent.is_abstract else parent
    return f"{VIRTUAL_CONCEPT_PREFIX}_agg_{parent.function.operator.value}_{string_to_hash(canonical_str_for_hash(target))}"


def _gen_window_name(parent: BuildWindowItem) -> str:
    return f"{VIRTUAL_CONCEPT_PREFIX}_window_{parent.type.value}_{string_to_hash(canonical_str_for_hash(parent))}"


def _gen_filter_name(parent: BuildFilterItem) -> str:
    return f"{VIRTUAL_CONCEPT_PREFIX}_filter_{string_to_hash(canonical_str_for_hash(parent))}"


def _gen_function_name(parent: BuildFunction) -> str:
    if parent.operator == FunctionType.GROUP:
        return f"{VIRTUAL_CONCEPT_PREFIX}_group_to_{string_to_hash(canonical_str_for_hash(parent))}"
    return f"{VIRTUAL_CONCEPT_PREFIX}_func_{parent.operator.value}_{string_to_hash(canonical_str_for_hash(parent))}"


def _gen_paren_name(parent: BuildParenthetical) -> str:
    return f"{VIRTUAL_CONCEPT_PREFIX}_paren_{string_to_hash(canonical_str_for_hash(parent))}"


def _gen_comp_name(parent: BuildComparison) -> str:
    return f"{VIRTUAL_CONCEPT_PREFIX}_comp_{string_to_hash(canonical_str_for_hash(parent))}"


def _gen_msl_name(parent: BuildMultiSelectLineage, output: str | None = None) -> str:
    """Named by the construct's authored outputs and which one this is. The
    lineage's repr is not an identity: it embeds build-local state (its
    `local_concepts`, the arms' author scopes) that grows as columns build,
    and every output of one construct shares it."""
    identity = "|".join(
        [type(parent).__name__, *sorted(parent.derived_concepts), f">{output}"]
    )
    return f"{VIRTUAL_CONCEPT_PREFIX}_msl_{string_to_hash(identity)}"


def _gen_default_name(parent: Any) -> str:
    return f"{VIRTUAL_CONCEPT_PREFIX}_{string_to_hash(canonical_str_for_hash(parent))}"


_CONCEPT_NAME_GENERATORS: dict[type, Callable[[Any], str]] = {
    BuildAggregateWrapper: _gen_agg_name,
    BuildNumberingWindowItem: _gen_window_name,
    BuildNavigationWindowItem: _gen_window_name,
    BuildFilterItem: _gen_filter_name,
    BuildFunction: _gen_function_name,
    BuildParenthetical: _gen_paren_name,
    BuildComparison: _gen_comp_name,
}


def generate_concept_name(
    parent: Any,
    merge_concepts: Iterable[str] | None = None,
    output: str | None = None,
) -> str:
    """`output`: the address of the concept named, for a lineage several
    outputs share (a multiselect / union)."""
    generator = _CONCEPT_NAME_GENERATORS.get(type(parent))
    if isinstance(parent, BuildMultiSelectLineage):
        canonical_name = _gen_msl_name(parent, output)
    elif generator:
        canonical_name = generator(parent)
    else:
        canonical_name = _gen_default_name(parent)
    if not merge_concepts:
        return canonical_name
    parts = sorted({canonical_name, *merge_concepts})
    return f"{VIRTUAL_CONCEPT_PREFIX}_merge_{string_to_hash('|'.join(parts))}"
