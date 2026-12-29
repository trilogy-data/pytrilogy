"""The model facts a scope reads: sources, row identities, generated domains
and carried columns."""

from __future__ import annotations

import dataclasses
from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass, field
from functools import cached_property
from weakref import WeakKeyDictionary

from trilogy.core.enums import Derivation, Purpose
from trilogy.core.graph_models import ScopeDatasources
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.datasource import BuildDatasource
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.build.functional_dependency import minimize_build_grain

from .group_rule_base import overlap_components

# derivations that GENERATE their key's values, so the concept is that key's
# whole domain rather than a function or a subset of some source's rows
_DOMAIN_GENERATORS = frozenset({Derivation.UNNEST, Derivation.CONSTANT})


# key -> the `~` bindings between a source's rows and that key's whole domain
Carried = dict[str, frozenset[str]]


@dataclass(frozen=True)
class _SourceFacts:
    identifier: str
    grain: frozenset[str]
    grain_is_partial: bool
    # bound address -> ({address} when bound `~`, else empty)
    bound: Carried
    # every address a row has a value for by keyed lookup, with its cause
    # (`_carried`); stamped once every source of the model is known
    carried: Carried = field(default_factory=dict)
    # the grain with a grain key spelled by a property of it the source
    # binds (`tail_num` for `aircraft_id`): a lookup enters the rows by either
    alternates: tuple[frozenset[str], ...] = ()
    # each entry spelled by a property not declared unique -> the names a `~`
    # on that property is authored under
    held_by: dict[frozenset[str], frozenset[str]] = field(default_factory=dict)
    # bound address -> the `~` on it the WHERE completed: it pads nothing, and
    # still enters the dimension it spells
    healed: Carried = field(default_factory=dict)

    @property
    def entries(self) -> tuple[frozenset[str], ...]:
        return (self.grain, *self.alternates)


@dataclass
class ModelFacts:
    """Binding facts of one scope, canonicalized over pseudonyms."""

    canonical: dict[str, str]
    sources: tuple[_SourceFacts, ...]
    # every spelling of an address that is part of some source's row identity
    identifying: frozenset[str] = frozenset()
    reach: dict[frozenset[str], frozenset[str]] = field(default_factory=dict)

    @cached_property
    def peer_bound(self) -> frozenset[str]:
        return _peer_bound(self.sources)

    def lookup_supply(
        self,
        identifier: str,
        without: str | Collection[str] | None = None,
        matched: bool = False,
    ) -> frozenset[str]:
        """What a row of source `identifier` has a value for by keyed lookup,
        with the `without` source left out of the model. The FD closure is the
        wrong tool for this: a same-grain sibling binding its keys `~` is in
        the closure yet may hold no row for the key. The lookup over-
        approximates (a nullable FK may miss), the safe direction for the
        pin-heal: a killer counted as suppliable only blocks healing.
        `matched`: what SOME row has a value for, through `~` lookups too
        (an order with a return has its quantity)."""
        source = next(s for s in self.sources if s.identifier == identifier)
        if without is None and not matched:
            return frozenset(source.carried)
        left_out = {without} if isinstance(without, str) else set(without or ())
        rest = tuple(s for s in self.sources if s.identifier not in left_out)
        return frozenset(_carried(source, rest, matched))

    def component_of(self, identifier: str) -> frozenset[str]:
        """Every address bound by a source connected to `identifier` through
        shared bindings: its model component."""
        bound = [source.bound.keys() for source in self.sources]
        index = next(
            i for i, s in enumerate(self.sources) if s.identifier == identifier
        )
        component = next(c for c in overlap_components(bound) if index in c)
        return frozenset().union(*(bound[i] for i in component))

    def reach_of(self, keys: frozenset[str]) -> frozenset[str]:
        """Addresses a keyed lookup arrives at from `keys` together: a
        composite-key dimension (`grain (name, variant)`) is entered only
        with its whole grain, so no span alone reaches its properties. Each
        key is a span, the `~` its own lookup carries: one spelled by a
        property enters the source whose grain it spells (`tail_num` reaches
        the aircraft sourced at `aircraft_id`, `_entry`)."""
        cached = self.reach.get(keys)
        if cached is None:
            seed = _SourceFacts(
                "", frozenset(), False, {k: frozenset({k}) for k in keys}
            )
            cached = self.reach[keys] = frozenset(_carried(seed, self.sources))
        return cached


# per scope, for the life of its graph; see `ScopeDatasources`
_FACTS_CACHE: WeakKeyDictionary[ScopeDatasources, ModelFacts] = WeakKeyDictionary()


def scope_facts(scope: ScopeDatasources, environment: BuildEnvironment) -> ModelFacts:
    """The binding facts of one scope, computed on first read."""
    facts = _FACTS_CACHE.get(scope)
    if facts is None:
        facts = _FACTS_CACHE[scope] = _compute_facts(environment, scope.datasources)
    return facts


def _better(new: frozenset[str], old: frozenset[str] | None) -> bool:
    return old is None or len(new) < len(old)


def _row_identities(
    environment: BuildEnvironment, datasources: Sequence[BuildDatasource]
) -> dict[str, frozenset[str]]:
    """What identifies a row of each source: its declared grain, else every
    KEY column it binds, less those the others determine by FD. A key that
    identifies another source on its own is NOT dropped for that alone: it is
    a foreign key on `customers (id, nation.id)` but half the grain of
    `lines (order_id, line_no, product_id)`, and reading the latter as one row
    per `line_no` let a return reach every order's first line."""
    return {
        ds.identifier: (
            frozenset(ds.grain.components)
            if not ds.grain.abstract
            else minimize_build_grain(
                environment,
                [
                    c.concept.address
                    for c in ds.columns
                    if c.concept.purpose == Purpose.KEY
                ],
            )
        )
        for ds in datasources
    }


def _source_facts(
    ds: BuildDatasource,
    canonical: dict[str, str],
    identity: frozenset[str],
    classes: Mapping[str, Sequence[str]],
) -> _SourceFacts:
    bound: Carried = {}
    healed: Carried = {}
    for column in ds.columns:
        address = column.concept.address
        key = canonical.get(address, address)
        if spelled := ds.healed_spellings(column):
            healed[key] = spelled
        cause = ds.partial_spellings(column)
        if _better(cause, bound.get(key)):
            bound[key] = cause
    grain = frozenset(canonical.get(g, g) for g in identity)
    alternates = _property_alternates(ds, canonical, grain, bound)
    return _SourceFacts(
        identifier=ds.identifier,
        grain=grain,
        grain_is_partial=any(bound.get(g) for g in grain),
        bound=bound,
        alternates=tuple(sorted(alternates, key=sorted)),
        held_by={
            entry: frozenset(classes.get(c.address, ())) | {c.address}
            for entry, c in alternates.items()
            if c.purpose != Purpose.UNIQUE_PROPERTY
        },
        healed=healed,
    )


def _property_alternates(
    ds: BuildDatasource,
    canonical: dict[str, str],
    grain: frozenset[str],
    bound: Carried,
) -> dict[frozenset[str], BuildConcept]:
    """`grain` with one key swapped for a property of it `ds` binds whole: a
    row holding the property joins the source's row by it."""
    out: dict[frozenset[str], BuildConcept] = {}
    for column in ds.columns:
        concept = column.concept
        key = canonical.get(concept.address, concept.address)
        if (
            concept.purpose not in (Purpose.UNIQUE_PROPERTY, Purpose.PROPERTY)
            or key in grain
            or bound[key]
        ):
            continue
        owners = {canonical.get(k, k) for k in concept.keys or ()}
        if len(owners) == 1 and owners <= grain:
            out[(grain - owners) | {key}] = concept
    return out


def _generated_domains(
    environment: BuildEnvironment,
    canonical: dict[str, str],
    bound: tuple[_SourceFacts, ...],
) -> tuple[_SourceFacts, ...]:
    """A key some source binds `~` whose complete side is a derivation, not a
    table: `merge orid into ~orid_2` with `orid_2 <- unnest([1, 2, 3])`."""
    partial_keys = {key for s in bound for key, cause in s.bound.items() if cause}
    out: dict[str, _SourceFacts] = {}
    for concept in environment.concepts.values():
        key = canonical.get(concept.address, concept.address)
        if (
            concept.purpose == Purpose.KEY
            and concept.derivation in _DOMAIN_GENERATORS
            and key in partial_keys
        ):
            out[concept.address] = _SourceFacts(
                identifier=f"generated:{concept.address}",
                grain=frozenset({key}),
                grain_is_partial=False,
                bound={key: frozenset()},
            )
    return tuple(out[address] for address in sorted(out))


def _carried(
    anchor: _SourceFacts,
    sources: tuple[_SourceFacts, ...],
    matched: bool = False,
) -> Carried:
    """Every address a row of `anchor` has a value for, by keyed lookup.

    A lookup enters a source only through its whole grain, and never one whose
    grain is bound `~` unless `matched`: that source may hold no row for the
    anchor's key, so only the rows it matches have its values.
    A source is re-entered only once a grain address it reads has improved:
    re-entering on the same paths improves nothing."""
    carried = dict(anchor.bound)
    healed = dict(anchor.healed)
    # tick of each address's last improvement; a source's last entry tick
    changed_at = dict.fromkeys(carried, 0)
    entered_at: dict[int, int] = {}
    tick = 0
    changed = True
    while changed:
        changed = False
        for i, other in enumerate(sources):
            if other is anchor or not other.grain:
                continue
            if other.grain_is_partial and not matched:
                continue
            entry = _entry(other, carried, healed)
            if entry is None:
                continue
            last = entered_at.get(i)
            if last is not None and all(changed_at[g] < last for g in entry):
                continue
            tick += 1
            entered_at[i] = tick
            healed.update(other.healed)
            path: frozenset[str] = frozenset().union(*(carried[g] for g in entry))
            for address, cause in other.bound.items():
                if _better(path | cause, carried.get(address)):
                    carried[address] = path | cause
                    changed_at[address] = tick
                    changed = True
    return carried


def _entry(
    source: _SourceFacts, carried: Carried, healed: Carried
) -> frozenset[str] | None:
    """The identity of `source` a row carrying `carried` looks it up by, with
    the fewest `~` on its path. A property enters only where the row
    holds it `~`, or where the source binds a key `~`: held whole and binding
    every key whole, it keeps none of the source's rows out and carries no
    `~` on, so entering would only re-key regions no extension row needs.
    Binding a key `~`, the lookup is what carries that key onto the row with
    the `~` that keeps the key's unmatched members apart (`flight.tail_num`
    held whole, the aircraft binding `~model_code` beside a complete model
    table: the model no aircraft flies is a row of its own). A property not
    declared unique enters only under a `~` of its own (`flight.code: ~code`):
    one the row reaches through another key's (the `year` of a `~date_id`)
    describes the row, and entering another date table by it is many to many.
    A `~` the WHERE completed (`healed`) enters as the authored one does: the
    rows still look the dimension up by it."""
    binds_partially = any(source.bound.values())
    best: frozenset[str] | None = None
    best_cause: frozenset[str] | None = None
    for entry in source.entries:
        if not entry <= carried.keys():
            continue
        marks = {k: carried[k] | healed.get(k, frozenset()) for k in entry}
        names = source.held_by.get(entry)
        if names is not None and not any(marks[k] & names for k in entry):
            continue
        if (
            entry is not source.grain
            and not binds_partially
            and not any(marks[k] for k in entry - source.grain)
        ):
            continue
        cause = frozenset().union(*(carried[g] for g in entry))
        if _better(cause, best_cause):
            best, best_cause = entry, cause
    return best


# Stamping is a pure function of the sources' content; plan seams rebuild
# identical scopes (a fresh holder each), so memo on content, bounded FIFO.
_STAMPED: dict[tuple, tuple[_SourceFacts, ...]] = {}


_STAMPED_SIZE = 256


def _stamped(sources: tuple[_SourceFacts, ...]) -> tuple[_SourceFacts, ...]:
    key = tuple(
        (
            s.identifier,
            s.grain,
            s.grain_is_partial,
            tuple(s.bound.items()),
            s.alternates,
            tuple(s.held_by.items()),
            tuple(s.healed.items()),
        )
        for s in sources
    )
    cached = _STAMPED.get(key)
    if cached is not None:
        return cached
    if len(_STAMPED) >= _STAMPED_SIZE:
        del _STAMPED[next(iter(_STAMPED))]
    result = _STAMPED[key] = _stamp(sources)
    return result


def _stamp(sources: tuple[_SourceFacts, ...]) -> tuple[_SourceFacts, ...]:
    return tuple(dataclasses.replace(s, carried=_carried(s, sources)) for s in sources)


def _identifying(
    canonical: dict[str, str], sources: tuple[_SourceFacts, ...]
) -> frozenset[str]:
    grains: frozenset[str] = frozenset().union(*(s.grain for s in sources))
    return frozenset(address for address, key in canonical.items() if key in grains)


def _compute_facts(
    environment: BuildEnvironment, datasources: Sequence[BuildDatasource]
) -> ModelFacts:
    canonical = environment.address_roots()
    classes = environment.value_classes
    identities = _row_identities(environment, datasources)
    bound = tuple(
        _source_facts(ds, canonical, identities[ds.identifier], classes)
        for ds in datasources
    )
    sources = _stamped(bound + _generated_domains(environment, canonical, bound))
    return ModelFacts(
        canonical=canonical,
        sources=sources,
        identifying=_identifying(canonical, sources),
    )


def _peer_bound(sources: tuple[_SourceFacts, ...]) -> frozenset[str]:
    """Keys every source binding them binds `~`: no source holds the whole
    domain, which is the bindings' rows together."""
    bound = {k for s in sources for k in s.bound}
    whole = {k for s in sources for k, cause in s.bound.items() if not cause}
    return frozenset(bound - whole)
