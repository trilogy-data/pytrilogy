"""Graph-time election of who owns each ``~``-licensed extension span.

A ``~`` binding licenses domain extension: unmatched members of that key's
dimension enter the result once, with everything outside the key's closure
NULL. Nothing in the plan says WHERE those rows come from, so the election
decides it before any node is built, and every group it does not let pad a
span is extent-free for it: its joins pair on solid keys and its rows reach
the output through the groups that do. Without that each branch touching the
key pads its own copy, and the FINAL assembly must either reunite copies
null-safely or discard one through a plain equality.

A span of a region with rows of its own has one holder, and the holder and
its readers extend it (`ExtentOwnership.holders`). The holder is the
region's domain group (`DomainKind.OWN`), which holds every region its spans
keep apart: twins (`{model_code}` and `{model_code, tail_num}`, both
`~[model_code]`) are one dimension's rows. A region without a domain is held
by the source padding it (`_region_source`): its lone source, or among
several the statement's row stream. A span kept only by a completion (a
partial source beside one holding every member) or a base-region completion
has no rows of its own: every source joins the complete source and pads its
own copy, alone (`ExtentOwnership.completions`), and the groups reading the
copies pair on solid keys. A lookup (a ROOT group only FINAL reads) is not a
source of a completion-kept span, and a span only lookups expose is not
elected: FINAL joins the partial source onto rows that already hold every
member. A region span no rule names a holder for has no owner, and each
branch pads it. Nothing is ranked.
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
from .models import ExtentOwnership, GroupAttrs, RootReason

_ROW_SOURCES = (Derivation.ROOT, Derivation.ROWSET)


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
    # A region with a domain is sourced there and nowhere else: the domain is
    # a leaf, and only what reads it extends its rows (`SpanScope.holds`).
    # Twin domains sharing a span: one of them, the later, holds it.
    holder = {
        span: gid
        for gid, twins in domains.items()
        for region in twins
        for span in region.spans & ownable
    }
    elected = ownable - holder.keys()
    # A lookup does not own a completion-kept span: its rows are the
    # complete source's, which the groups it is looked up from already hold.
    # A span only lookups expose is not elected: FINAL joins the partial
    # source onto rows that already hold every member.
    exposes = _without_completion_lookups(
        exposes, group_graph, attrs, keyspace.completion_kept_spans
    )
    elected &= frozenset().union(*exposes.values())
    # A region with rows of its own and no domain is held by the source
    # padding them: its lone source, or among several the statement's row
    # stream. It and its readers extend, as a domain's do, and every other
    # group holds the span. A completion's rows are the complete source's,
    # which every source joins its partial one onto: each source pads its
    # own copy, every copy holds every member, and the groups reading them
    # pair on solid keys. A region span no rule names one holder for has
    # none, and each branch pads it.
    own = frozenset(span for span in elected if _has_own_rows(span, keyspace))
    for span in sorted(own):
        if leaf := _region_source(span, exposes, reads, attrs):
            holder[span] = leaf
    completions = {
        span: sources
        for span in sorted(elected - own)
        if (sources := _row_sources(span, exposes, attrs))
    }
    return ExtentOwnership(
        holders={
            gid: frozenset(s for s, g in holder.items() if g == gid)
            for gid in dict.fromkeys(holder.values())
        },
        completions=completions,
    )


def _has_own_rows(span: str, keyspace: Keyspace) -> bool:
    """A region `span` keeps apart has rows no complete source holds."""
    return span not in keyspace.completion_kept_spans and any(
        span in r.spans for r in keyspace.live_regions
    )


def _region_source(
    span: str,
    exposes: dict[str, frozenset[str]],
    reads: dict[str, frozenset[str]],
    attrs: dict[str, GroupAttrs],
) -> str | None:
    """The one exposer of `span` padding its region's rows: the exposer no
    other exposer of it is upstream of, or among several the statement's row
    stream."""
    exposers = {g for g, owned in exposes.items() if span in owned}
    sources = [g for g in exposers if not reads[g] & exposers]
    if len(sources) > 1:
        sources = [g for g in sources if attrs[g].reason == RootReason.ROW_STREAM]
    return sources[0] if len(sources) == 1 else None


def _row_sources(
    span: str, exposes: dict[str, frozenset[str]], attrs: dict[str, GroupAttrs]
) -> frozenset[str]:
    """The scans and rowset boundaries exposing `span`: each joins the
    complete source and pads its own copy."""
    return frozenset(
        g
        for g, owned in exposes.items()
        if span in owned and attrs[g].derivation in _ROW_SOURCES
    )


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
