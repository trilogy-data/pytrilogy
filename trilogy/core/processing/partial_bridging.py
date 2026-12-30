"""Per-query treatment of ``~`` (partial) key bindings before discovery.

A ``~`` binding licenses domain extension: unmatched members of that key's
dimension enter the result once, carrying their own attributes, with every
concept outside the key's functional closure NULL.

``decide_heal``: when the statement WHERE empties every kind of row a ``~``
binding's source has no match for, the binding is complete for this query.
WHICH rows those are is the keyspace's answer (``Keyspace.binding_is_complete``,
over the statement's bindings as authored and the WHERE's non-null proofs);
whether dropping the ``~`` is also safe for every other merge it would license
is decided here (the anchor guards). Dropping the modifier up front lets the
fact anchor the plan with INNER star joins instead of extension scaffolding
that is then filtered away. It is decided once per PLAN, on the plan's own
outputs, WHERE and references (``statement_scope.generate_scope_graph``): the
statement at ``get_query_node`` and every nested select (a rowset body, a union
arm), so every downstream consumer of that plan reads one judgment.

``decide_exclusion``: a ``complete where`` source whose partition predicate is
mutually exclusive with the statement's row gate cannot contribute a row, so
it is hidden from discovery. Left visible it still counts as a binding: a bare
key it binds is planned as a scan instead of through its ``merge`` origin, and
a union over the sibling partition is deemed complete and then filtered to
nothing. The values the gate rules out (``gate_excluded_values``: enum
values, and NULL for a discriminator it proves non-null) are recorded on the
environment so the surviving arms are still proven complete over the domain
that remains.

Both are pure over the datasource list they are given; applying them is the
caller's.
"""

from __future__ import annotations

import dataclasses
from collections.abc import Iterable, Sequence
from functools import cached_property

from trilogy.core.enums import Derivation, Modifier
from trilogy.core.graph_models import ScopeDatasources
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.condition_domains import NULL_MEMBER, gate_allowed_values
from trilogy.core.models.build.condition_implication import (
    conditions_mutually_exclusive,
)
from trilogy.core.models.build.condition_null_proofs import condition_proves_non_null
from trilogy.core.models.build.conditions import BuildWhereClause
from trilogy.core.models.build.datasource import BuildColumnAssignment, BuildDatasource
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.build.functions import BuildAggregateWrapper
from trilogy.core.models.core import EnumType
from trilogy.core.models.keyspace import Keyspace
from trilogy.core.processing.v4_helper.concept_graph import build_concept_graph
from trilogy.core.processing.v4_helper.keyspace import build_keyspace
from trilogy.core.processing.v4_helper.keyspace_facts import ModelFacts, scope_facts
from trilogy.core.processing.v4_helper.keyspace_region_reads import (
    null_rejected,
    rejected_by_sides,
)


def _bound_spellings(datasources: Iterable[BuildDatasource]) -> set[str]:
    return {
        a
        for ds in datasources
        for column in ds.columns
        for a in column.concept.all_spellings
    }


def _partial_spelling(ds: BuildDatasource, column: BuildColumnAssignment) -> str | None:
    """The address a column-level ``~`` was authored on, the only mark that
    licenses extension. A merge respells the column onto its target while the
    ``~`` stays recorded under the authored address.

    A table-level partial stamp (``partial datasource ... complete where``) is
    a row-subset contract the union machinery completes across siblings, and
    still relates its keys; treating it as an extension license breaks that
    assembly.
    """
    spelled = ds.partial_spellings(column)
    for address in (column.concept.address, column.origin_concept_address):
        if address in spelled:
            return address
    return None


def _structural_partial(ds: BuildDatasource, column: BuildColumnAssignment) -> bool:
    return _partial_spelling(ds, column) is not None


def _proven_bound(
    proven: set[str],
    bound: set[str],
    environment: BuildEnvironment,
    authored: _AuthoredKeyspace,
) -> set[str]:
    """The bound spellings the WHERE's non-null proofs stand for.

    A derived concept is NULL wherever one of its entity keys is absent, so a
    null-rejection over it (``status = 'delivered'``, ``coalesce(amount, 0) is
    not null``) rejects the rows its keys are absent on, exactly as a proof
    over the keys' own bindings would; the keyspace names those keys
    (``keys_by_address``, what the derivation READS).
    """
    out = proven & bound
    for address in proven - bound:
        for key in authored.keyspace.keys_by_address.get(address, ()):
            concept = environment.concepts.get(key)
            out |= (concept.all_spellings if concept is not None else {key}) & bound
    return out


def _partition_disjoint(a: BuildDatasource, b: BuildDatasource) -> bool:
    """``complete where`` partitions whose predicates exclude each other never
    share a row, so neither can anchor the other's keys."""
    return (
        a.non_partial_for is not None
        and b.non_partial_for is not None
        and conditions_mutually_exclusive(
            a.non_partial_for.conditional, b.non_partial_for.conditional
        )
    )


def _summarizes(summary: BuildDatasource, fact: BuildDatasource) -> bool:
    """`summary` stores aggregates of `fact`'s rows at keys `fact` binds, so it
    holds every member `fact` does."""
    aggregates = [
        c.concept.lineage
        for c in summary.columns
        if isinstance(c.concept.lineage, BuildAggregateWrapper)
    ]
    read = {a.address for agg in aggregates for a in agg.concept_arguments}
    return (
        bool(aggregates)
        and summary.non_partial_for is None
        and summary.grain.components | read <= _bound_spellings([fact])
    )


def _pair_siblings(
    key_spellings: set[str], ds: BuildDatasource, datasources: Sequence[BuildDatasource]
) -> tuple[list[BuildDatasource], list[BuildDatasource]]:
    """Sibling row-sources carrying this key inside a LARGER grain, split into
    (anchors, siblings themselves ``~`` on the key).

    An anchor supplies key combinations beyond ``ds``'s subset, so a pin that
    kills dimension extensions does not by itself shrink the population to
    ``ds``'s own rows. The heal holds only when the WHERE kills the anchor's
    rows too: they carry values only for what the anchor binds or can look up
    and are NULL elsewhere, so a proven-non-null concept outside that supply
    kills them exactly as it kills a dimension extension. A statement reading
    the anchor beside the heal is fine: the anchor is complete, so every row
    of ``ds`` has its anchor row and the merge with it may be INNER.

    A ``~`` sibling holds no full set of anything: two partial bindings have
    no defined relationship, so it never anchors (a pair-grain rollup beside
    its fact). Its rows are still rows, though: see ``_read_partials``.
    """
    anchors: list[BuildDatasource] = []
    partials: list[BuildDatasource] = []
    for other in datasources:
        if other.identifier == ds.identifier or _partition_disjoint(ds, other):
            continue
        grain = set(other.grain.components)
        if not grain - key_spellings:
            continue
        partial = any(
            _structural_partial(other, c) and c.concept.address in key_spellings
            for c in other.columns
        )
        # a fact binding the key as a column (an order's customer) holds its
        # members as surely as one keyed by it
        if grain & key_spellings or (
            key_spellings & {c.concept.address for c in other.columns}
            and not (partial and _summarizes(ds, other))
        ):
            (partials if partial else anchors).append(other)
    return anchors, partials


def _any_supplies_killers(
    siblings: list[BuildDatasource],
    killers: list[list[set[str]]],
    facts: ModelFacts,
    span_binders: set[str],
    datasources: Sequence[BuildDatasource],
) -> bool:
    """Whether some sibling's rows carry a value for every killer, one side of
    each `or` enough, so the WHERE keeps them. A row reaching a killer through a
    `~` table on another key (an order's return quantity, beside a `~` notes
    table) is kept wherever that table matches; one reaching it only through a
    `~` binder of this span (the healed table, or a peer channel's returns) is a
    row of that binder, and a partition disjoint from the sibling never matches
    it."""
    wanted = [
        [{facts.canonical.get(k, k) for k in side} for side in sides]
        for sides in killers
    ]
    supplies = (
        facts.lookup_supply(
            s.identifier,
            without=span_binders
            | {d.identifier for d in datasources if _partition_disjoint(s, d)},
            matched=True,
        )
        for s in siblings
    )
    return any(
        all(any(side <= supply for side in sides) for sides in wanted)
        for supply in supplies
    )


def _read_partials(
    ds: BuildDatasource,
    partials: list[BuildDatasource],
    referenced_bound: set[str],
    facts: ModelFacts,
    environment: BuildEnvironment,
) -> list[BuildDatasource]:
    """The ``~`` siblings the statement may read: each supplies a ROOT
    concept it references that ``ds`` cannot reach without it, or binds one
    ``ds`` does not. A lookup elsewhere reaching that concept does not stop
    the plan sourcing it off the sibling (`customer` bound on sales beside a
    complete orders table). A sibling serving only derived values (a rollup's
    ``revenue``) is a materialization the plan may skip, so its rows decide
    nothing."""
    roots = {
        addr
        for addr in referenced_bound
        if (c := environment.concepts.get(addr)) is not None
        and c.derivation == Derivation.ROOT
    }
    own = _bound_spellings([ds])
    canonical_roots = {facts.canonical.get(r, r) for r in roots}
    read: list[BuildDatasource] = []
    for p in partials:
        unreached = canonical_roots - facts.lookup_supply(
            ds.identifier, without=p.identifier
        )
        if unreached & facts.lookup_supply(p.identifier) or (
            (roots - own) & _bound_spellings([p])
        ):
            read.append(p)
    return read


@dataclasses.dataclass
class _AuthoredKeyspace:
    """The statement's row universe over its bindings as authored. Healing
    runs before the reference graph exists (the graph holds the datasource
    objects, so they have to be final by then); the keyspace needs neither.
    Built on first read: most heals settle without it. Its binding facts are
    cached on ``scope``, which a plan the heal leaves unchanged reads too."""

    environment: BuildEnvironment
    scope: ScopeDatasources
    outputs: list[BuildConcept]
    conditions: list[BuildWhereClause]

    @cached_property
    def keyspace(self) -> Keyspace:
        _, attrs, _ = build_concept_graph(
            self.outputs,
            self.environment,
            self.conditions,
            datasources=self.scope.datasources,
        )
        return build_keyspace(
            attrs, self.outputs, self.environment, self.conditions, self.scope
        )


def _healed_spans(
    ds: BuildDatasource,
    killers: list[list[set[str]]],
    component_refs: set[str],
    facts: ModelFacts,
    environment: BuildEnvironment,
    datasources: Sequence[BuildDatasource],
    authored: _AuthoredKeyspace,
) -> set[str]:
    """The ``~`` spellings of ``ds`` this WHERE completes: no sibling the
    statement reads supplies a killer, and the keyspace proves it complete."""
    healed: set[str] = set()
    for column in ds.columns:
        span = _partial_spelling(ds, column)
        if span is None:
            continue
        key = column.concept
        anchors, partials = _pair_siblings(key.all_spellings, ds, datasources)
        # A sibling's rows the WHERE keeps hold members ``ds`` may lack: an
        # anchor's always, a `~` sibling's only when the statement reads it.
        read = anchors + _read_partials(
            ds, partials, component_refs, facts, environment
        )
        span_binders = {ds.identifier} | {p.identifier for p in partials}
        if _any_supplies_killers(read, killers, facts, span_binders, datasources):
            continue
        if authored.keyspace.binding_is_complete(ds.identifier, span):
            healed.add(span)
    return healed


def _healed_binding(ds: BuildDatasource, healed: set[str]) -> BuildDatasource:
    """``ds`` with the ``~`` dropped from its ``healed`` spellings."""
    new_columns = [
        (
            BuildColumnAssignment(
                alias=c.alias,
                concept=c.concept,
                modifiers=c.modifiers - {Modifier.PARTIAL},
                origin_address=c.origin_address,
            )
            if _partial_spelling(ds, c) in healed
            else c
        )
        for c in ds.columns
    ]
    return dataclasses.replace(
        ds,
        columns=new_columns,
        column_level_partial_addresses=set(ds.column_level_partial_addresses) - healed,
        subset_merge_addresses=ds.subset_merge_addresses - healed,
        healed_addresses=ds.healed_addresses
        | (healed & ds.column_level_partial_addresses),
    )


def decide_heal(
    environment: BuildEnvironment,
    scope: ScopeDatasources,
    outputs: list[BuildConcept],
    conditions: list[BuildWhereClause],
) -> dict[str, BuildDatasource]:
    """Identifier -> its binding with every ``~`` this WHERE kills the
    licensed extensions of dropped, for the bindings it changes.

    Pure over ``scope`` (the statement's bindings as authored): the
    replacements are fresh objects, and neither the environment nor the shared
    build-cache objects are written.
    """
    datasources = scope.datasources
    partial_hosts = [
        ds for ds in datasources if any(_structural_partial(ds, c) for c in ds.columns)
    ]
    if not partial_hosts:
        return {}
    proven = [[null_rejected(conditions)], *rejected_by_sides(conditions)]
    if not any(all(sides) for sides in proven):
        return {}
    authored = _AuthoredKeyspace(environment, scope, outputs, conditions)
    bound = _bound_spellings(datasources)
    proven_bound = [
        [_proven_bound(side, bound, environment, authored) for side in sides]
        for sides in proven
    ]
    referenced_bound = (environment.statement_authored_addresses or set()) & bound
    facts = scope_facts(scope, environment)
    replacements: dict[str, BuildDatasource] = {}
    for ds in partial_hosts:
        # A killer must be related to the key's own model component: a concept
        # from a disconnected subgraph attaches via a cross-join gate and is
        # non-null on extension rows too, so it proves nothing.
        reach = facts.component_of(ds.identifier)
        related = [
            [{a for a in side if facts.canonical.get(a, a) in reach} for side in sides]
            for sides in proven_bound
        ]
        killers = [sides for sides in related if all(sides)]
        if not killers:
            continue
        # References outside the component (a membership set built from a
        # separately imported dimension) are sourced by their own subquery,
        # never through an anchor.
        component_refs = {
            a for a in referenced_bound if facts.canonical.get(a, a) in reach
        }
        healed = _healed_spans(
            ds, killers, component_refs, facts, environment, datasources, authored
        )
        if not healed:
            continue
        replacements[ds.identifier] = _healed_binding(ds, healed)
    return replacements


def gate_excluded_values(
    environment: BuildEnvironment, stage: BuildWhereClause
) -> dict[str, frozenset[str]]:
    """Discriminator values the gate rules out, keyed by address and canonical
    address: enum values its literal atoms exclude, and ``NULL_MEMBER`` for a
    nullable concept it proves non-null."""
    out: dict[str, set[str]] = {}
    for address, allowed in gate_allowed_values(stage.conditional).items():
        concept = environment.concepts.get(address)
        if concept is None or not isinstance(concept.datatype, EnumType):
            continue
        gone = {str(v) for v in concept.datatype.values} - {str(v) for v in allowed}
        if gone:
            out.setdefault(concept.address, set()).update(gone)
    for address in condition_proves_non_null(stage.conditional):
        concept = environment.concepts.get(address)
        if concept is not None and concept.is_nullable:
            out.setdefault(concept.address, set()).add(NULL_MEMBER)
    result: dict[str, frozenset[str]] = {}
    for address, gone in out.items():
        concept = environment.concepts[address]
        result[concept.address] = result[concept.canonical_address] = frozenset(gone)
    return result


def decide_exclusion(
    datasources: Iterable[BuildDatasource], stage: BuildWhereClause
) -> set[str]:
    """Identifiers of every ``complete where`` source the statement's row
    bound rules out.

    ``stage`` is ``universal_row_bound``: the predicate every row the statement
    reads satisfies, so a source whose partition predicate contradicts it holds
    no usable row. Deciding which stages that bound may draw on belongs to the
    staging rules, not here.
    """
    return {
        ds.identifier
        for ds in datasources
        if ds.non_partial_for is not None
        and conditions_mutually_exclusive(
            stage.conditional, ds.non_partial_for.conditional
        )
    }
