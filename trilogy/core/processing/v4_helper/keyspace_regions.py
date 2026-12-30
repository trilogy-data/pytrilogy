"""A keyspace's extension regions: each region's peers, what empties it, its
own reach and spans."""

from __future__ import annotations

from trilogy.core.enums import Derivation
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.build.functions import BuildAggregateWrapper
from trilogy.core.models.keyspace import Completion, Region

from .group_rule_base import overlap_components
from .keyspace_entities import _Declared, _entity_keys
from .keyspace_facts import ModelFacts, _SourceFacts
from .keyspace_region_reads import _RegionReads
from .region_reads import arguments_within


def _identifying_keys(source: _SourceFacts, present: frozenset[str]) -> frozenset[str]:
    """What identifies `source`'s rows once projected onto `present`: its grain
    when the projection keeps it, else every projected key."""
    if source.grain and source.grain <= present:
        return source.grain
    return present


def _identity_cause(source: _SourceFacts, identity: frozenset[str]) -> frozenset[str]:
    return frozenset().union(*(source.carried[k] for k in identity))


def _extension_spans(
    present: frozenset[str],
    witness: _SourceFacts,
    witnesses: dict[frozenset[str], list[_SourceFacts]],
    peers: frozenset[str] = frozenset(),
) -> frozenset[str]:
    """The `~` keys that keep `witness`'s rows out of every larger region;
    empty when it holds only some of its own, or a larger source holds them
    all. A `~` on a `peers` key (one no source binds whole) is no such
    shortfall: the key's domain is its bindings' rows together."""
    identity = _identifying_keys(witness, present)
    if _identity_cause(witness, identity) - peers:
        return frozenset()
    blocking = [
        _identity_cause(larger, identity)
        for cell, sources in witnesses.items()
        if cell > present
        for larger in sources
    ]
    if not blocking or not all(blocking):
        return frozenset()
    return frozenset().union(*blocking)


def _bridges(
    source: _SourceFacts,
    present: frozenset[str],
    entities: frozenset[str],
    facts: ModelFacts,
) -> bool:
    """`source` shares a column with a source carrying an entity outside
    `present`: the fan-out join that relates this region to the rest of the
    statement (`stages` between `engines` and the launches)."""
    return any(
        other is not source
        and source.bound.keys() & other.bound.keys()
        and (other.carried.keys() & entities) - present
        for other in facts.sources
    )


def _completions(
    present: frozenset[str],
    sources: list[_SourceFacts],
    requested_roots: frozenset[str],
    entities: frozenset[str],
    rejected: frozenset[str],
    facts: ModelFacts,
) -> tuple[Completion, ...]:
    """The sources the plan needs that hold only some of this region's rows,
    beside a source holding all of them: `returns` beside `lines`. Needed
    means it alone binds something requested, or it is what joins the region
    to the rest of the statement."""
    causes = {
        s.identifier: _identity_cause(s, _identifying_keys(s, present)) for s in sources
    }
    complete = [s for s in sources if not causes[s.identifier]]
    if not complete:
        # two partial sources have no defined relationship: the full set is a
        # complete source (or a `complete where` slice the union machinery
        # stacks), never the partial ones completing each other
        return ()
    held: frozenset[str] = frozenset().union(*(s.carried.keys() for s in complete))
    out: list[Completion] = []
    for s in sources:
        supplies = (s.bound.keys() & requested_roots) - held
        if causes[s.identifier] and (supplies or _bridges(s, present, entities, facts)):
            out.append(
                Completion(
                    source=s.identifier,
                    spans=causes[s.identifier],
                    # NULL on every row of the region this source has no match for
                    emptied_by=rejected & (s.carried.keys() - held),
                )
            )
    return tuple(out)


def _entity_reach(
    facts: ModelFacts,
    canonical: dict[str, str],
    entities: frozenset[str],
    spans: frozenset[str],
) -> frozenset[str]:
    return facts.reach_of(frozenset(canonical.get(s, s) for s in spans)) & entities


def _region_peers(reads: _RegionReads, full: frozenset[str]) -> frozenset[str]:
    """A peer-bound region is a row of this plan only where a per-row
    grouping's values are absent on it: elsewhere the join's own padding
    already shows its members (`select model.name, count`)."""
    if _absent_grouping(full, reads.declared, reads.keys_by_address) or (
        _split_aggregates(
            full,
            reads.declared,
            reads.keys_by_address,
            reads.paired,
            reads.facts,
            reads.environment,
        )
    ):
        return reads.peer_bound
    return frozenset()


def _region_emptied_by(
    reads: _RegionReads, full: frozenset[str], reach: frozenset[str]
) -> frozenset[str]:
    """A NULL the WHERE rejects, or one on every side of an `or` of it."""
    emptied = _absent_on(reads.rejected, reads, full, reach)
    for sides in reads.sides_rejected:
        absent = [_absent_on(side, reads, full, reach) for side in sides]
        if all(absent):
            emptied = emptied.union(*absent)
    return emptied


def _absent_on(
    addresses: set[str],
    reads: _RegionReads,
    full: frozenset[str],
    reach: frozenset[str],
) -> frozenset[str]:
    facts = reads.facts
    return frozenset(
        a
        for a in addresses
        if not _arm_keys(
            reads.keys_by_address.get(a, frozenset()), full, reads.axis_arms
        )
        <= full
        and not _counts_the_rows(
            a,
            reach,
            reads.declared,
            facts.identifying,
            facts.canonical,
            reads.environment,
        )
    )


def _region_own_reach(
    reads: _RegionReads, full: frozenset[str], spans: frozenset[str]
) -> frozenset[str]:
    canonical = reads.facts.canonical
    return _entity_reach(
        reads.facts,
        canonical,
        reads.entities,
        frozenset(
            s
            for s in spans
            if canonical.get(s, s) in full
            or s in reads.coalesced
            or _spells_present_keys(s, full, reads)
        ),
    )


def _region_filtered(reads: _RegionReads, reach: frozenset[str]) -> bool:
    return any(
        not (keys := reads.keys_by_address.get(c.address)) or not keys <= reach
        for clause in reads.conditions
        for c in clause.row_arguments
    )


def _extension_region(
    reads: _RegionReads, present: frozenset[str], sources: list[_SourceFacts]
) -> Region | None:
    """The smaller region `sources` witness, or None when nothing keeps its
    rows out of the larger regions (a lookup's `~`, or a bridge's)."""
    entities, facts = reads.entities, reads.facts
    # an entity no source relates to this region's rows is cross-joined
    # onto every row, so it is present here too
    related: frozenset[str] = frozenset().union(*(reads.connected[e] for e in present))
    full = present | (entities - related)
    peers = _region_peers(reads, full)
    spans_by_witness = {
        s.identifier: _extension_spans(present, s, reads.witnesses, peers)
        for s in sources
    }
    completions = _completions(
        present, sources, reads.requested_roots, entities, reads.rejected_roots, facts
    )
    spans: frozenset[str] = frozenset().union(
        *(c.spans for c in completions), *spans_by_witness.values()
    )
    if not spans:
        return None
    reach = _entity_reach(facts, facts.canonical, entities, spans)
    return Region(
        present=full,
        spans=spans,
        has_own_rows=any(spans_by_witness.values()),
        witnesses=frozenset(s.identifier for s in sources),
        completions=completions,
        emptied_by=_region_emptied_by(reads, full, reach),
        reach=reach,
        own_reach=_region_own_reach(reads, full, spans),
        filtered=_region_filtered(reads, reach),
        witness_spans=frozenset().union(
            *(s.bound[k] for s in sources for k in present & s.bound.keys())
        ),
    )


def _spells_present_keys(
    span: str, present: frozenset[str], reads: _RegionReads
) -> bool:
    """A span spelled by a property of keys present on the row (`tail_num` of
    `aircraft_id`) is the row's own, as a present key is, whether or not the
    statement names it."""
    facts = reads.facts
    keys = _entity_keys(span, reads.declared, facts.identifying, reads.environment)
    return bool(keys) and {facts.canonical.get(k, k) for k in keys} <= present


def _absent_grouping(
    present: frozenset[str],
    declared: dict[str, _Declared],
    keys_by_address: dict[str, frozenset[str]],
) -> bool:
    """Some `group ... by` value is absent on a row holding only `present`."""
    return any(
        derivation == Derivation.GROUP_TO
        and not keys_by_address.get(address, frozenset()) <= present
        for address, (_, derivation, _) in declared.items()
    )


def _split_aggregates(
    present: frozenset[str],
    declared: dict[str, _Declared],
    keys_by_address: dict[str, frozenset[str]],
    paired: frozenset[str],
    facts: ModelFacts,
    environment: BuildEnvironment,
) -> bool:
    """One aggregate's arguments are all held on a row holding only `present`
    (`max(seats)` on a model no aircraft flies) and another's are not
    (`count(id)`), and the first reaches a key the statement pairs them on,
    absent there, without the other's rows (`tail_num`, off the aircraft):
    each aggregate's input then pads its own copy of the row, and the
    copies' NULL keys never pair. A key only the other's rows reach
    (`carrier_name`, through the flights) puts both on one padded stream,
    and a key the row holds (`model_name`) pairs the copies itself."""
    held: frozenset[str] = frozenset()
    absent: frozenset[str] = frozenset()
    for address, (_, derivation, _) in declared.items():
        concept = environment.concepts.get(address)
        if derivation != Derivation.AGGREGATE or not (
            concept and isinstance(concept.lineage, BuildAggregateWrapper)
        ):
            continue
        keys = frozenset().union(
            *(
                keys_by_address.get(a.address, frozenset())
                for a in concept.lineage.function.concept_arguments
            )
        )
        if keys and keys <= present:
            held |= keys
        elif keys:
            absent |= keys - present
    if not (held and absent):
        return False
    reached = _reached_without(present, absent, facts)
    return any(
        (keys := keys_by_address.get(a, frozenset()))
        and not keys <= present
        and keys <= reached
        for a in paired
    )


def _reached_without(
    present: frozenset[str], excluded: frozenset[str], facts: ModelFacts
) -> frozenset[str]:
    """What rows holding `present` reach through sources carrying none of
    `excluded`."""
    columns = [
        frozenset(s.carried) for s in facts.sources if not excluded & s.carried.keys()
    ]
    reached = set(present)
    for component in overlap_components(columns):
        members = frozenset().union(*(columns[i] for i in component))
        if members & present:
            reached |= members
    return frozenset(reached)


def _arm_keys(
    keys: frozenset[str],
    held: frozenset[str],
    axis_arms: tuple[frozenset[str], ...],
) -> frozenset[str]:
    """`keys` read through the arm of each merged attribute `held` holds:
    on a row of one arm the attribute is that arm's value."""
    for arms in axis_arms:
        if arms & held:
            keys = keys - (arms - held)
    return keys


def _counts_the_rows(
    address: str,
    reach: frozenset[str],
    declared: dict[str, _Declared],
    identifying: frozenset[str],
    canonical: dict[str, str],
    environment: BuildEnvironment,
) -> bool:
    """An aggregate evaluated over the region's rows takes a value there
    whatever its `by`: a WHERE rejecting its NULL leaves those rows in."""
    return arguments_within(
        environment.concepts.get(address),
        lambda a: frozenset(
            canonical.get(k, k)
            for k in _entity_keys(a, declared, identifying, environment)
        ),
        reach,
    )
