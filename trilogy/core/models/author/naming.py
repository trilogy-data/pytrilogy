"""The name a virtual concept is given, from the expression it derives."""

from __future__ import annotations

from trilogy.constants import VIRTUAL_CONCEPT_PREFIX
from trilogy.core.enums import FunctionType
from trilogy.core.models.author.concept import ConceptRef
from trilogy.core.models.author.conditions import Comparison, Parenthetical
from trilogy.core.models.author.expressions import FuncArgs
from trilogy.core.models.author.functions import (
    AggregateWrapper,
    FilterItem,
    Function,
    FunctionCallWrapper,
    WindowItem,
)
from trilogy.core.models.author.lineage import SubqueryItem, SubselectItem
from trilogy.utility import string_to_hash

# what the concept builders accept: their fallthrough wraps any constant
ArbitraryInput = FuncArgs | SubselectItem | SubqueryItem


def generate_concept_name(
    parent: ArbitraryInput,
) -> str:
    """Generate a name for a concept based on its parent type and content."""
    if isinstance(parent, AggregateWrapper):
        return f"{VIRTUAL_CONCEPT_PREFIX}_agg_{parent.function.operator.value}_{string_to_hash(str(parent))}"
    elif isinstance(parent, WindowItem):
        return f"{VIRTUAL_CONCEPT_PREFIX}_window_{parent.type.value}_{string_to_hash(str(parent))}"
    elif isinstance(parent, FilterItem):
        if isinstance(parent.content, ConceptRef):
            return f"{VIRTUAL_CONCEPT_PREFIX}_filter_{parent.content.name}_{string_to_hash(str(parent))}"
        else:
            return f"{VIRTUAL_CONCEPT_PREFIX}_filter_{string_to_hash(str(parent))}"
    elif isinstance(parent, Function):
        if parent.operator == FunctionType.GROUP:
            return f"{VIRTUAL_CONCEPT_PREFIX}_group_to_{string_to_hash(str(parent))}"
        else:
            return f"{VIRTUAL_CONCEPT_PREFIX}_func_{parent.operator.value}_{string_to_hash(str(parent))}"
    elif isinstance(parent, Parenthetical):
        return f"{VIRTUAL_CONCEPT_PREFIX}_paren_{string_to_hash(str(parent))}"
    elif isinstance(parent, FunctionCallWrapper):
        return f"{VIRTUAL_CONCEPT_PREFIX}_{parent.name}_{string_to_hash(str(parent))}"
    elif isinstance(parent, SubselectItem):
        return f"{VIRTUAL_CONCEPT_PREFIX}_subselect_{parent.content.name}_{string_to_hash(str(parent))}"
    elif isinstance(parent, Comparison):
        return f"{VIRTUAL_CONCEPT_PREFIX}_comp_{string_to_hash(str(parent))}"
    else:  # ListWrapper, MapWrapper, or primitive types
        return f"{VIRTUAL_CONCEPT_PREFIX}_{string_to_hash(str(parent))}"
