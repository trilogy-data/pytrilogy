"""A rowset's witness: its key handles, regions and span spellings."""

from __future__ import annotations

from dataclasses import dataclass, field

from trilogy.core.graph_models import ScopeDatasources
from trilogy.core.models.build_concept import BuildConcept
from trilogy.core.models.build_environment import BuildEnvironment
from trilogy.core.models.build_rowsets import handle_content
from trilogy.core.models.keyspace import Keyspace

from .keyspace_entities import entity_keys
from .keyspace_facts import scope_facts


@dataclass(frozen=True)
class RowsetRegion:
    """One live region of a rowset body, in the handles that expose it:
    `present` the key handles on it, `bound` every handle defined on it,
    `spans` the handles spelling the body region's spans (`body_spans`)."""

    present: frozenset[str]
    bound: frozenset[str]
    spans: frozenset[str]
    body_spans: frozenset[str]


@dataclass(frozen=True)
class RowsetWitness:
    """A rowset the plan reads, as a source of it (`rowset_witness`)."""

    name: str
    regions: tuple[RowsetRegion, ...]
    # handle -> the key handles it is a function of, within this rowset
    entity_handles: dict[str, frozenset[str]] = field(default_factory=dict)
    # every spelling a join inside the body pads one of its spans under (the
    # body's own, and those of the rowsets it reads) -> the handle spelling it
    spellings: dict[str, str] = field(default_factory=dict)

    @property
    def licensed(self) -> bool:
        return any(r.spans for r in self.regions)

    def regions_within(self, spans: frozenset[str]) -> list[RowsetRegion]:
        """The extension regions `spans` covers."""
        return [r for r in self.regions if r.spans and r.spans <= spans]


def rowset_witness(
    name: str,
    handles: list[BuildConcept],
    body: Keyspace,
    body_environment: BuildEnvironment,
    body_scope: ScopeDatasources,
) -> RowsetWitness:
    """The body's live regions respelled in the rowset's handles. A body key
    no handle spells is spelled by a handle keyed on it alone (`item_desc`
    for the item the rowset exposes no key of): the reader identifies those
    rows by what they carry, as a property identifying a source is an entity
    (`_row_identities`). A region whose span nothing spells is one the reader
    cannot name, so it is not a region of the reader's plan (its rows are
    read as the base region's)."""
    canonical = scope_facts(body_scope, body_environment).canonical
    # the body keys what it DECLARED (`local._t_st`, the pinned alias); its
    # canonical spelling may be another pseudonym of the same value that the
    # body never read (an earlier rowset's `local._a_st`, keyed on the order)
    declared = {
        h.address: content.address
        for h in handles
        if (content := handle_content(h)) is not None
    }
    contents = {h: canonical.get(a, a) for h, a in declared.items()}
    keys = {
        handle: body.keys_by_address.get(address)
        or frozenset(
            canonical.get(k, k)
            for k in entity_keys(address, body_environment, body_scope)
        )
        for handle, address in declared.items()
    }
    handles_of = _key_handles(handles, contents, keys)
    entity_handles = {
        handle: frozenset().union(
            *(handles_of.get(k, frozenset()) for k in keys[handle])
        )
        for handle in contents
    }
    spellings = _span_spellings(body, canonical, handles_of)
    return RowsetWitness(
        name=name,
        regions=_rowset_regions(body, canonical, handles_of, keys),
        entity_handles=entity_handles,
        spellings=spellings,
    )


def _key_handles(
    handles: list[BuildConcept],
    contents: dict[str, str],
    keys: dict[str, frozenset[str]],
) -> dict[str, frozenset[str]]:
    """Body key -> the handles spelling it: those exposing it, else one
    keyed on it alone."""
    handles_of: dict[str, frozenset[str]] = {
        c: frozenset(h for h, hc in contents.items() if hc == c)
        for c in contents.values()
    }
    # a value-nullable stand-in (`item_desc string?`) pairs its NULL member
    # with a NULL-keyed guest's row and vetoes the join into a FULL, so a
    # handle that cannot be NULL spells the key first
    nullable = {
        h.address
        for h in handles
        if (content := handle_content(h)) is not None and content.is_nullable
    }
    for key in sorted(frozenset().union(*keys.values()) - handles_of.keys()):
        carriers = sorted(
            (h for h, k in keys.items() if k == {key}), key=lambda h: (h in nullable, h)
        )
        if carriers:
            handles_of[key] = frozenset(carriers[:1])
    return handles_of


def _span_spellings(
    body: Keyspace, canonical: dict[str, str], handles_of: dict[str, frozenset[str]]
) -> dict[str, str]:
    """The body pads for a span under its own spelling and, for a rowset it
    reads in turn, under that body's; the reader names all of them by the
    handle. A span nothing spells stays unnamed here."""
    spellings: dict[str, str] = {}
    for span in body.in_play_spans:
        spelled_by = handles_of.get(canonical.get(span, span))
        if not spelled_by:
            continue
        handle = min(spelled_by)
        spellings[span] = spellings[canonical.get(span, span)] = handle
        spellings.update(
            (below, handle)
            for below, spelled in body.witnessed.items()
            if canonical.get(spelled, spelled) == canonical.get(span, span)
        )
    return spellings


def _rowset_regions(
    body: Keyspace,
    canonical: dict[str, str],
    handles_of: dict[str, frozenset[str]],
    keys: dict[str, frozenset[str]],
) -> tuple[RowsetRegion, ...]:
    """The body's live regions whose spans some handle spells."""
    regions: list[RowsetRegion] = []
    for region in body.live_regions:
        body_spans = {canonical.get(s, s) for s in region.spans}
        if not body_spans <= handles_of.keys():
            continue
        regions.append(
            RowsetRegion(
                present=frozenset().union(
                    *(handles_of.get(k, frozenset()) for k in region.present)
                ),
                bound=frozenset(h for h, k in keys.items() if k <= region.present),
                spans=frozenset().union(*(handles_of[s] for s in body_spans)),
                body_spans=region.spans,
            )
        )
    return tuple(regions)
