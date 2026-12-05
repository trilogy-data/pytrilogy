"""Graph-time election of who owns each ``~``-licensed extension span.

A ``~`` binding licenses domain extension: unmatched members of that key's
dimension enter the result once, with everything outside the key's closure
NULL. Nothing in the plan says WHERE those rows come from, so the election
decides it before any node is built: one group per span carries the extension
members, that group's ancestors may pad on the way to it, and every other group
is extent-free, so its joins pair on solid keys and its rows reach the output
through the owner. Without a single owner each branch touching the key pads
its own copy, and the FINAL assembly must either reunite copies null-safely or
discard one through a plain equality.

A region with a domain group of its own is owned by that domain
(`DomainKind.OWN`), which holds every region its spans keep apart: twins
(`{model_code}` and `{model_code, tail_num}`, both `~[model_code]`) are one
dimension's rows, read off one domain. One whose domain has no bucket is owned
by the group holding its rows: the row stream (ROW_STREAM) or the rowset
boundary (BOUNDARY), whose readers extend as a domain's do (`_region_leaves`).
A region kept only by a completion (a partial source beside the one holding
all its rows) is owned where the partial source meets rows holding every
member (`_completion_owner`): the exposer reading every other, or, where none
does, the one reading a column only that source binds, else the one reading
the span off a source binding it. Its owner keeps the other branches' joins on
solid keys. A lookup (a ROOT group only FINAL reads) never owns a
completion-kept span, and a span only lookups expose is padded nowhere
(`ExtentOwnership.unpadded`): FINAL joins the partial source onto rows that
already hold every member. A span one exposer reads every other of is owned by
that sink (`_sink`): its rows reach it once, and every exposer is an ancestor
that may pad on the way. A partial order (`_ExposerOrder`: most downstream in
the exposers' own order, then the statement's own row stream; a group exposing
every span takes them all) elects an owner for every other demanded span: a
region whose domain names no such group (RELATION, PADDED), and a
completion-kept span none of those rules names. A base-region completion alone
(`Keyspace.base_only_completes`: returns beside lines) has no owner: its
padding keeps rows every branch already holds, so each branch pads it. It is
the same judgment ``_cover_groups_for_mandatory`` applies to already-built
nodes. The cover consumes this result rather than re-deriving it, since a
predicted election that diverges from the actual one leaves a contributor
dangling at render time.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass

from trilogy.core import graph as nx
from trilogy.core.enums import Derivation
from trilogy.core.models.build import (
    BuildConcept,
    BuildFilterItem,
    BuildFunction,
    is_grain_pinned,
)
from trilogy.core.models.build_environment import BuildEnvironment
from trilogy.core.models.keyspace import Keyspace, Region
from trilogy.core.processing.condition_utility import concepts_implied_non_null

from .constants import (
    FINAL_NODE_ID,
    NESTED_DEPTHS,
    ROW_STREAM_DERIVATIONS,
)
from .models import DomainKind, ExtentOwnership, GroupAttrs, RootReason


def elect_extent_owners(
    group_graph: nx.DiGraph,
    attrs: dict[str, GroupAttrs],
    keyspace: Keyspace,
    relation_only: frozenset[str] = frozenset(),
    bucketless: Mapping[Region, DomainKind] | None = None,
) -> ExtentOwnership:
    """Elect an owner for each span the statement asks extension rows of
    (`Keyspace.output_demanded_spans`). A `~` FK that only shows up as a join
    axis is not among them, and with none the whole mechanism is inert. Nor
    does a key a group carries only to pair with a rowset handle
    (`relation_only`) make it a candidate."""
    # a region with a domain group of its own is demanded by that alone: a
    # derivation absent on it is an output no lookup from the span reaches.
    # The domain is the spans' dimension, so it holds every twin they keep
    # apart.
    domains = {
        gid: twins
        for gid, a in attrs.items()
        if a.extent_spans and (twins := keyspace.regions_of(a.extent_spans))
    }
    held = {r for twins in domains.values() for r in twins}
    spans = keyspace.output_demanded_spans.union(*(r.spans for r in held))
    if not spans:
        return ExtentOwnership()
    exposes: dict[str, frozenset[str]] = {}
    for gid, attr in attrs.items():
        if gid == FINAL_NODE_ID:
            continue
        # a member counts as well as an output: a stream joining on a span
        # the statement never names (`select name, status`) still pads for it
        owned = spans & (set(attr.output_concepts) | set(attr.members)) - relation_only
        if owned:
            exposes[gid] = frozenset(owned)
    if not exposes:
        return ExtentOwnership()
    leaves = _region_leaves(
        attrs,
        exposes,
        {r: k for r, k in (bucketless or {}).items() if r not in held},
    )
    row_holders = [
        *((gid, r) for gid, twins in domains.items() for r in twins),
        *leaves,
    ]

    order = _ExposerOrder.of(group_graph, attrs, exposes)

    # Only a span some group actually delivers can be routed. One nobody
    # exposes (a transitive dimension's key reached purely through a join)
    # stays unmanaged and keeps per-branch padding, because suppressing what
    # has no owner deletes the extension rows outright.
    ownable: frozenset[str] = frozenset().union(*exposes.values())
    # A region whose rows one group holds (its domain, or the group a
    # bucketless domain names) is sourced there and nowhere else.
    domain_of_span = {
        span: gid for gid, region in row_holders for span in region.spans & ownable
    }
    # A domain's span also pads elsewhere when a region without a domain
    # needs it (`returns` completing `lines` on the key a dimension's
    # extension is kept out by): that padding is elected like any other.
    padded_elsewhere: frozenset[str] = frozenset().union(
        *(
            r.spans | r.live_completes
            for r in keyspace.live_regions
            if r not in {region for _, region in row_holders}
        )
    )
    # A base-region completion needs no owner (`Keyspace.base_only_completes`),
    # though a group holding its span still exposes it.
    elected = (
        ownable
        - (domain_of_span.keys() - padded_elsewhere)
        - keyspace.base_only_completes
    )
    # A lookup does not own a completion-kept span: its rows are the
    # complete source's, which the groups it is looked up from already hold.
    exposes = _without_completion_lookups(
        exposes, group_graph, attrs, keyspace.completion_kept_spans
    )
    unpadded = elected - frozenset().union(*exposes.values())
    elected -= unpadded
    owner_by_span = {
        span: owner
        for span in sorted(elected & keyspace.completion_kept_spans)
        if (owner := _completion_owner(span, exposes, order, attrs, keyspace))
    }
    joined = frozenset(owner_by_span)
    # Where one exposer reads every other, the rows reach it once and every
    # exposer is an ancestor that may pad on the way: a fact of the graph, not
    # a rank. A domain's span padded elsewhere is sunk among the others: the
    # domain holds its own region's rows already.
    sunk = {
        span: owner
        for span in sorted(elected - joined)
        if (owner := _sink(span, exposes, order, domain_of_span.get(span)))
    }
    owner_by_span.update(sunk)
    ranked = elected - joined - sunk.keys()
    # A group exposing every elected span keeps the families together: split
    # ownership manufactures the same extension member in two branches, which
    # the FINAL merge can only reunite by pairing padding null-safely.
    joint = [gid for gid, owned in exposes.items() if ranked <= owned]
    if joint and ranked:
        winner = order.elect(joint)
        owner_by_span.update({span: winner for span in ranked})
    else:
        for span in sorted(ranked):
            candidates = [gid for gid, owned in exposes.items() if span in owned]
            owner_by_span[span] = order.elect(candidates)

    permitted: dict[str, frozenset[str]] = {}
    for span, owner in owner_by_span.items():
        _permit(permitted, span, {owner} | nx.ancestors(group_graph, owner))
    # The domain holds the members; whatever reads it extends. A row stream
    # that must never see an extension row is never wired to read the domain
    # (`region_domains.feed_region_domains_to_present_scalars`), so it is not
    # among the descendants.
    for span, owner in domain_of_span.items():
        _permit(permitted, span, {owner} | nx.descendants(group_graph, owner))
    owner_by_span.update(domain_of_span)
    carried = {
        address: gid for gid in domains for address in attrs[gid].primary_members
    }
    return ExtentOwnership(
        owner_by_span=owner_by_span,
        permitted=permitted,
        carried=carried,
        unpadded=unpadded,
        leaves=frozenset(gid for gid, _ in leaves),
        joined=joined,
        sunk=frozenset(sunk),
    )


def _completion_owner(
    span: str,
    exposes: dict[str, frozenset[str]],
    order: _ExposerOrder,
    attrs: dict[str, GroupAttrs],
    keyspace: Keyspace,
) -> str | None:
    """Where a completion-kept span's partial source meets rows holding every
    member: the exposer reading every other, whose ancestors join the source
    and may pad. Where none reads them all, the one reading a column only that
    source binds (`Completion.supplies`), else the one reading the span off a
    source binding it (a member, not a column carried to join on). None when
    that names no one group, and the span is elected."""
    tops = _maximal([g for g, owned in exposes.items() if span in owned], order.reads)
    for read in (keyspace.completion_supplies(span), frozenset({span})):
        if len(tops) > 1:
            tops = _prefer(
                tops, frozenset(g for g in tops if read & set(attrs[g].members))
            )
    return tops[0] if len(tops) == 1 else None


def _sink(
    span: str,
    exposes: dict[str, frozenset[str]],
    order: _ExposerOrder,
    domain: str | None,
) -> str | None:
    """The one exposer of `span` (other than its domain) reading every other."""
    exposers = {g for g, owned in exposes.items() if span in owned} - {domain}
    sinks = [g for g in exposers if exposers - {g} <= order.reads[g]]
    return sinks[0] if len(sinks) == 1 else None


def _region_leaves(
    attrs: dict[str, GroupAttrs],
    exposes: dict[str, frozenset[str]],
    bucketless: Mapping[Region, DomainKind],
) -> list[tuple[str, Region]]:
    """The group holding each bucketless region domain's rows, which owns the
    region's spans as a domain group does: the scope's row stream
    (ROW_STREAM) or the rowset boundary whose body padded the region
    (BOUNDARY). A region whose kind names no one exposer keeps the election,
    and so does a RELATION's: the union machinery builds its rows, and a leaf
    there grows the plan by the union's sides.
    """
    out: list[tuple[str, Region]] = []
    for region, kind in bucketless.items():
        leaf = [
            gid
            for gid, spans in exposes.items()
            if region.spans & spans and _holds_rows(attrs[gid], kind)
        ]
        if len(leaf) == 1:
            out.append((leaf[0], region))
    return out


def _holds_rows(group: GroupAttrs, kind: DomainKind) -> bool:
    if kind == DomainKind.ROW_STREAM:
        return group.reason == RootReason.ROW_STREAM
    return kind == DomainKind.BOUNDARY and group.derivation == Derivation.ROWSET


@dataclass(frozen=True)
class _ExposerOrder:
    """The partial order an owner is elected by. Most downstream wins: its rows
    have already absorbed everything upstream, so routing extent there keeps
    one copy rather than one per branch. Downstream is the exposers' own order:
    one group is below another when the exposers it reads are a strict subset
    of the other's, so two exposers neither reads are compared by what they
    read, never by how much. Among the candidates that order leaves, each step
    keeps the ones it prefers (`ELECTION_STEPS`), and the id only makes the
    order total: reversing it moves no plan."""

    # gid -> the other exposers it reads
    reads: dict[str, frozenset[str]]
    # groups on the statement's own row stream, not a scan the WHERE reads for
    # itself (its rows reach the output only as a test)
    row_stream: frozenset[str]

    @classmethod
    def of(
        cls,
        group_graph: nx.DiGraph,
        attrs: dict[str, GroupAttrs],
        exposes: dict[str, frozenset[str]],
    ) -> _ExposerOrder:
        upstream = {gid: nx.ancestors(group_graph, gid) for gid in exposes}
        return cls(
            reads={gid: frozenset(upstream[gid] & exposes.keys()) for gid in exposes},
            row_stream=frozenset(
                gid for gid in exposes if attrs[gid].depth_label not in NESTED_DEPTHS
            ),
        )

    def elect(self, candidates: list[str]) -> str:
        for _, step in ELECTION_STEPS:
            candidates = step(self, candidates)
        return max(candidates)


def _maximal(candidates: list[str], sets: dict[str, frozenset[str]]) -> list[str]:
    return [g for g in candidates if not any(sets[g] < sets[o] for o in candidates)]


def _prefer(candidates: list[str], preferred: frozenset[str]) -> list[str]:
    return [gid for gid in candidates if gid in preferred] or candidates


ElectionStep = Callable[[_ExposerOrder, list[str]], list[str]]

# Each step decides some plan; `election_census_plugin` ablates them by name.
ELECTION_STEPS: tuple[tuple[str, ElectionStep], ...] = (
    ("downstream", lambda o, c: _maximal(c, o.reads)),
    ("row_stream", lambda o, c: _prefer(c, o.row_stream)),
)


def _without_completion_lookups(
    exposes: dict[str, frozenset[str]],
    group_graph: nx.DiGraph,
    attrs: dict[str, GroupAttrs],
    kept: frozenset[str],
) -> dict[str, frozenset[str]]:
    """`exposes`, less the completion-kept spans of each lookup: a ROOT group
    only FINAL reads. Owning one would complete the lookup's partial source
    against the complete one (`customers LEFT JOIN notes`) where FINAL joins
    the partial source onto rows that already hold every member."""
    out: dict[str, frozenset[str]] = {}
    for gid, owned in exposes.items():
        if (
            kept & owned
            and attrs[gid].derivation == Derivation.ROOT
            and set(group_graph.successors(gid)) <= {FINAL_NODE_ID}
        ):
            owned = owned - kept
        if owned:
            out[gid] = owned
    return out


def _permit(permitted: dict[str, frozenset[str]], span: str, groups: set[str]) -> None:
    for gid in groups - {FINAL_NODE_ID}:
        permitted[gid] = permitted.get(gid, frozenset()) | {span}


def null_on_padding(
    value: object, region: Region, keyspace: Keyspace, environment: BuildEnvironment
) -> bool:
    """Whether `value` is NULL on a row of `region` however it is planned: it
    cannot be non-null unless something absent there is (`sale_price - cost`).
    Padding already gives the rule's answer, so only a null-opaque derivation
    (CASE, COALESCE, IS NULL, a window) needs the region kept off its row
    stream. CONCAT skips NULL arguments."""
    if not isinstance(value, BuildConcept):
        return _null_on_padding(value, region, keyspace, environment)
    key = (value.address, region, id(environment))
    known = keyspace.padding_nulls.get(key)
    if known is None:
        known = _null_on_padding(value, region, keyspace, environment)
        keyspace.padding_nulls[key] = known
    return known


def _null_on_padding(
    value: object, region: Region, keyspace: Keyspace, environment: BuildEnvironment
) -> bool:
    if isinstance(value, BuildConcept):
        if keyspace.defined_on(value.address, region):
            return False
        # a rowset handle is a column of its boundary, NULL on a padded row
        # as a ROOT column is: the body's own keyspace made it so
        if value.derivation in (Derivation.ROOT, Derivation.ROWSET):
            return True
        value = value.lineage
    # `content ? condition` is NULL wherever its content is.
    if isinstance(value, BuildFilterItem):
        return null_on_padding(value.content, region, keyspace, environment)
    # a pinned value is evaluated on the select's rows (`grain_pin`): it reads
    # a region its anchors are padded on, as they do
    if isinstance(value, BuildFunction) and is_grain_pinned(value):
        return any(
            null_on_padding(anchor, region, keyspace, environment)
            for anchor in value.arguments[1:]
        )
    return any(
        null_on_padding(environment.concepts[address], region, keyspace, environment)
        for address in concepts_implied_non_null(value, per_group=True)
        if address in environment.concepts
    )


def takes_a_value_on_padding(
    address: str, region: Region, keyspace: Keyspace, environment: BuildEnvironment
) -> bool:
    concept = environment.concepts.get(address)
    return (
        concept is not None
        and not keyspace.defined_on(address, region)
        and not null_on_padding(concept, region, keyspace, environment)
    )


def solid_groups(
    group_graph: nx.DiGraph,
    attrs: dict[str, GroupAttrs],
    region: Region,
    keyspace: Keyspace,
    environment: BuildEnvironment,
) -> set[str]:
    """Groups that must not see `region`'s rows: each row-stream derivation
    absent there that would take a value on a padded row, and the row stream
    feeding it. A derived concept is NULL where its key's entity is absent,
    which it can only be if it never reads a row padded to stand in for that
    entity; one NULL on the padding however it is planned (`null_on_padding`)
    may read the region's rows. An aggregate above one is not part of its row
    stream, and may extend."""
    solid: set[str] = set()
    stack = [
        gid
        for gid, a in attrs.items()
        if a.derivation in ROW_STREAM_DERIVATIONS
        and any(
            takes_a_value_on_padding(m, region, keyspace, environment)
            for m in a.primary_members
        )
    ]
    while stack:
        gid = stack.pop()
        if gid in solid:
            continue
        solid.add(gid)
        stack.extend(
            parent
            for parent in group_graph.predecessors(gid)
            if attrs[parent].derivation in ROW_STREAM_DERIVATIONS
            or (
                attrs[parent].derivation == Derivation.ROOT
                and not attrs[parent].extent_spans
            )
        )
    return solid
