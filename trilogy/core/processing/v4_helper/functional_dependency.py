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


class AttrClosures:
    """FD closures over one statement's concept attributes, each computed
    once. For the passes that run after the concept graph is built, which
    read the attributes and no longer change them."""

    def __init__(self, concept_attrs: dict[str, ConceptAttrs]):
        self.concept_attrs = concept_attrs
        self._closures: dict[tuple[frozenset[str], bool], frozenset[str]] = {}
        self._addresses: frozenset[str] | None = None

    def closure(
        self, determinants: frozenset[str], *, include_empty_grain: bool = True
    ) -> frozenset[str]:
        key = (determinants, include_empty_grain)
        known = self._closures.get(key)
        if known is None:
            known = self._closures[key] = concept_attr_fd_closure(
                self.concept_attrs,
                determinants,
                include_empty_grain=include_empty_grain,
            )
        return known

    def determines(self, determinants: frozenset[str], address: str) -> bool:
        """`concept_attr_fd_determines`, off the stored closure."""
        if address in determinants:
            return True
        if self._addresses is None:
            self._addresses = frozenset(
                attrs.address for attrs in self.concept_attrs.values()
            )
        return address in self._addresses and address in self.closure(determinants)
