"""The select's output aliases as a rename map from source to output."""

from __future__ import annotations

from trilogy.core.enums import FunctionType
from trilogy.core.models.author.concept import ConceptRef
from trilogy.core.models.author.functions import Function
from trilogy.core.statements.author import ConceptTransform, SelectStatement


def _alias_rename_map(select: SelectStatement) -> dict[str, ConceptRef]:
    """For pure-rename SELECT items (`X as Y` where the source side is just a
    ConceptRef), return a `source_address -> ConceptRef(output)` map.

    Downstream CTEs only carry the alias output address in their `source_map`,
    so any HAVING/ORDER BY reference to the bare source name would miss the
    lookup and fall through to a re-rendering path. Rewriting source refs
    to alias refs here keeps the rendering layer's source_map lookup honest.

    We intentionally only handle pure renames — for compound aliases like
    `f(x, y) as z`, references to `x` in HAVING/ORDER BY are not synonyms
    of `z` and must not be rewritten.
    """
    rename_map: dict[str, ConceptRef] = {}
    for item in select.selection:
        if not isinstance(item.content, ConceptTransform):
            continue
        fn = item.content.function
        if (
            isinstance(fn, Function)
            and fn.operator == FunctionType.ALIAS
            and len(fn.arguments) == 1
            and isinstance(fn.arguments[0], ConceptRef)
        ):
            rename_map[fn.arguments[0].address] = item.content.output.reference
    return rename_map
