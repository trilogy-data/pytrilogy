from __future__ import annotations

from collections.abc import Iterable

from .models import ConceptAttrs


def _attrs_for_address(
    concept_attrs: dict[str, ConceptAttrs], address: str
) -> Iterable[ConceptAttrs]:
    for attrs in concept_attrs.values():
        if attrs.address == address:
            yield attrs


def concept_attr_fd_closure(
    concept_attrs: dict[str, ConceptAttrs],
    determinants: Iterable[str],
    *,
    include_empty_grain: bool = True,
) -> frozenset[str]:
    closure = set(determinants)
    changed = True
    while changed:
        changed = False
        for attrs in concept_attrs.values():
            if attrs.address in closure:
                continue
            if not attrs.grain_components and include_empty_grain:
                closure.add(attrs.address)
                changed = True
                continue
            # Declared keys are an FD even when the concept carries no grain,
            # mirroring build_fd_closure, unless they only determine the value
            # conditionally, which is not an FD at all (see
            # `ConceptAttrs.keys_are_conditional_fd`).
            if (
                (attrs.grain_components and attrs.grain_components <= closure)
                or (
                    bool(attrs.keys)
                    and not attrs.keys_are_conditional_fd
                    and attrs.keys <= closure
                )
                or any(d <= closure for d in attrs.binding_determinants)
            ):
                closure.add(attrs.address)
                changed = True
    return frozenset(closure)


def concept_attr_fd_determines(
    concept_attrs: dict[str, ConceptAttrs],
    determinants: Iterable[str],
    address: str,
    *,
    include_empty_grain: bool = True,
) -> bool:
    if address in determinants:
        return True
    if not any(_attrs_for_address(concept_attrs, address)):
        return False
    return address in concept_attr_fd_closure(
        concept_attrs,
        determinants,
        include_empty_grain=include_empty_grain,
    )
