"""Undefined references in a select's clauses: collected, then raised as one
error that names each."""

from __future__ import annotations

from collections.abc import Iterable
from typing import NamedTuple

from trilogy.core.exceptions import UndefinedConceptException
from trilogy.core.models.author.concept import (
    Concept,
    ConceptRef,
    UndefinedConcept,
    UndefinedConceptFull,
)
from trilogy.parsing.v2.rules_context import RuleContext


def _staged_addresses(context: RuleContext) -> list[str]:
    """Addresses of all concepts visible to the parse, INCLUDING ones staged this
    parse but not yet committed to ``environment.concepts`` (e.g. a `rowset`
    output referenced before commit). Lets the undefined-suggestion point at them
    — `context.concepts.values()` already merges pending + committed."""
    try:
        return [c.address for c in context.concepts.values()]
    except Exception:
        return []


def _raise_undefined(
    context: RuleContext, address: str, line_no: int | None = None
) -> None:
    existing = context.concepts.get(address)
    if existing is not None and not isinstance(
        existing, (UndefinedConcept, UndefinedConceptFull)
    ):
        return
    matches: list[str] = []
    try:
        matches = context.environment.concepts._find_similar_concepts(
            address, extra_keys=_staged_addresses(context)
        )
    except Exception:
        matches = []
    message = f"Undefined concept: {address}."
    if matches:
        message += f" Suggestions: {matches}"
    if line_no:
        raise UndefinedConceptException(f"line: {line_no}: " + message, matches)
    raise UndefinedConceptException(message, matches)


class _UndefinedRef(NamedTuple):
    address: str
    clause: str
    line: int | None
    column: int | None


def _is_unresolved(context: RuleContext, address: str) -> bool:
    resolved = context.concepts.get(address)
    return resolved is None or isinstance(
        resolved, (UndefinedConcept, UndefinedConceptFull)
    )


def _undefined_ref(
    ref: ConceptRef | Concept, clause: str, fallback_line: int | None
) -> _UndefinedRef:
    meta = ref.metadata
    line = meta.line_number if meta and meta.line_number else fallback_line
    column = meta.column if meta else None
    return _UndefinedRef(ref.address, clause, line, column)


def collect_clause_undefined(
    context: RuleContext,
    clause: str,
    refs: Iterable[ConceptRef],
    fallback_line: int | None,
) -> list[_UndefinedRef]:
    out: list[_UndefinedRef] = []
    for ref in refs:
        if _is_unresolved(context, ref.address):
            out.append(_undefined_ref(ref, clause, fallback_line))
    return out


def _format_location(rec: _UndefinedRef) -> str:
    parts: list[str] = []
    if rec.line is not None:
        loc = f"line {rec.line}"
        if rec.column is not None:
            loc += f", col {rec.column}"
        parts.append(loc)
    parts.append(f"in {rec.clause}")
    return f" ({', '.join(parts)})"


def raise_collected_undefined(
    context: RuleContext, records: list[_UndefinedRef]
) -> None:
    """Raise a single ``UndefinedConceptException`` describing every undefined
    reference in a statement, each with its position and suggestions. Reporting
    them all at once collapses the fix-rerun-hit-the-next-one loop."""
    seen: set[tuple[str, str, int | None]] = set()
    deduped: list[_UndefinedRef] = []
    for rec in records:
        key = (rec.address, rec.clause, rec.line)
        if key in seen:
            continue
        seen.add(key)
        deduped.append(rec)

    staged = _staged_addresses(context)

    def suggest(address: str) -> list[str]:
        try:
            return context.environment.concepts._find_similar_concepts(
                address, extra_keys=staged
            )
        except Exception:
            return []

    if len(deduped) == 1:
        rec = deduped[0]
        matches = suggest(rec.address)
        message = f"Undefined concept: {rec.address}{_format_location(rec)}."
        if matches:
            message += f" Suggestions: {matches}"
        raise UndefinedConceptException(message, matches)

    all_matches: list[str] = []
    lines: list[str] = []
    for rec in deduped:
        matches = suggest(rec.address)
        all_matches.extend(matches)
        hint = f"; did you mean: {', '.join(matches)}?" if matches else ""
        lines.append(f"  - {rec.address}{_format_location(rec)}{hint}")
    message = (
        f"{len(deduped)} undefined concept references; fix all before "
        f"re-running:\n" + "\n".join(lines)
    )
    raise UndefinedConceptException(message, all_matches)
