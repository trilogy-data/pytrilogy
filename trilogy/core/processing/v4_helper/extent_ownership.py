"""Graph-time election of who owns each ``~``-licensed extension span.

A ``~`` binding licenses domain extension: unmatched members of that key's
dimension enter the result once, with everything outside the key's closure
NULL. Nothing in the plan says WHERE those rows come from, so the election
decides it before any node is built: one group per span owns the extension
members, and every group off its line is extent-free, so its joins pair on
solid keys and its rows reach the output through the owner. An owner is one
of two kinds (`ExtentOwnership`): a holder has the region's rows, and its
readers extend with them; a sink gathers the copies its feeders pad. Without a single owner each branch touching the key pads
its own copy, and the FINAL assembly must either reunite copies null-safely or
discard one through a plain equality.

A region with a domain group of its own is owned by that domain
(`DomainKind.OWN`), which holds every region its spans keep apart: twins
(`{model_code}` and `{model_code, tail_num}`, both `~[model_code]`) are one
dimension's rows, read off one domain, and so is a region without a domain
the same span keeps apart. Any other demanded span is owned where its
sources meet (`_meet`): the first exposer that is or reads every ROOT
exposer of the span, each of which pads its own copy of the region's rows.
A meet that reads no other exposer is the one group padding the span: for a
region with rows of its own (the row stream that pads it, the rowset
boundary whose body did) it is a leaf, holding the region's rows as a domain
holds its own. Both are holders: they and their readers extend the span,
and every group off their line holds it. Every other meet (a completion-kept
span, a base-region completion, copies two sources pad) is a sink: it and
its feeders pad. A lookup (a ROOT group only FINAL reads) is not a source of
a completion-kept span (a partial source beside the one holding all its
rows), and a span only lookups expose is not elected: FINAL joins the
partial source onto rows that already hold every member. Where no one
exposer is that meet (two row streams nothing reads together), the span has
no owner and each branch pads it, as for a span no group exposes. Nothing is
ranked.
The cover consumes this result rather than re-deriving it, since a predicted
election that diverges from the actual one leaves a contributor dangling at
render time.
"""

from __future__ import annotations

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
    ROW_STREAM_DERIVATIONS,
)
from .models import ExtentOwnership, GroupAttrs


def elect_extent_owners(
    group_graph: nx.DiGraph,
    attrs: dict[str, GroupAttrs],
    keyspace: Keyspace,
    relation_only: frozenset[str] = frozenset(),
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
    reads = _exposer_reads(group_graph, exposes)

    # Only a span some group actually delivers can be routed. One nobody
    # exposes (a transitive dimension's key reached purely through a join)
    # stays unmanaged and keeps per-branch padding, because suppressing what
    # has no owner deletes the extension rows outright.
    ownable: frozenset[str] = frozenset().union(*exposes.values())
    # A region with a domain is sourced there and nowhere else: the domain
    # holds its rows, and only what reads it extends them.
    holders = {
        span: gid
        for gid, twins in domains.items()
        for region in twins
        for span in region.spans & ownable
    }
    elected = ownable - holders.keys()
    # A lookup does not own a completion-kept span: its rows are the
    # complete source's, which the groups it is looked up from already hold.
    # A span only lookups expose is not elected: FINAL joins the partial
    # source onto rows that already hold every member.
    exposes = _without_completion_lookups(
        exposes, group_graph, attrs, keyspace.completion_kept_spans
    )
    elected &= frozenset().union(*exposes.values())
    # Every other span is owned where the copies its sources pad meet. A
    # lone source (a meet reading no other exposer) of a region with rows of
    # its own holds them, as a domain does: it and its readers extend. Any
    # other meet is a sink: its sources are its ancestors and pad on the way,
    # and every reader past it pairs on solid keys. A completion-kept span's
    # copies are the complete source's rows each source joins its partial
    # one onto, so it is always sunk. One whose sources no exposer reads
    # together has no owner.
    met = {
        span: owner
        for span in sorted(elected)
        if (owner := _meet(span, exposes, reads, attrs))
    }
    leaves = {
        span: owner
        for span, owner in met.items()
        if not reads[owner] and _has_own_rows(span, keyspace)
    }
    return ExtentOwnership(
        holders=holders | leaves,
        sinks={span: owner for span, owner in met.items() if span not in leaves},
        unowned=elected - met.keys(),
    )


def _has_own_rows(span: str, keyspace: Keyspace) -> bool:
    """A region `span` keeps apart has rows no complete source holds."""
    return span not in keyspace.completion_kept_spans and any(
        span in r.spans for r in keyspace.live_regions
    )


def _meet(
    span: str,
    exposes: dict[str, frozenset[str]],
    reads: dict[str, frozenset[str]],
    attrs: dict[str, GroupAttrs],
) -> str | None:
    """The one exposer of `span` where its sources'
    copies meet: it is or reads every ROOT exposer, and no other such exposer
    is upstream of it. Each source joining the span pads its own copy of the
    region's rows; they reach the meet once, and every reader past it is
    extent-free. A lone source is its own meet."""
    exposers = {g for g, owned in exposes.items() if span in owned}
    sources = {g for g in exposers if attrs[g].derivation == Derivation.ROOT}
    meets = {g for g in exposers if sources <= reads[g] | {g}}
    first = [g for g in meets if not meets & reads[g]]
    return first[0] if len(first) == 1 else None


def _exposer_reads(
    group_graph: nx.DiGraph, exposes: dict[str, frozenset[str]]
) -> dict[str, frozenset[str]]:
    """gid -> the other exposers it reads."""
    return {
        gid: frozenset(nx.ancestors(group_graph, gid) & exposes.keys())
        for gid in exposes
    }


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
