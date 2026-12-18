from collections.abc import Mapping
from typing import NamedTuple

from trilogy.core.domain_edges import DomainRelation, EdgeProvenance
from trilogy.core.enums import Derivation
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.build.functional_dependency import (
    row_keys,
)


def axis_member_keys(address: str, environment: BuildEnvironment) -> frozenset[str]:
    """The keys of every member of the join key group `address` is the
    canonical of (`union join`, `subset join` or `merge` of two dimensions'
    attributes): each arm reaches the shared value through its own key."""
    members = environment.scoped_join_key_groups.get(address)
    if not members:
        return frozenset()
    out: set[str] = set()
    for member in members:
        concept = environment.alias_origin_lookup.get(
            member
        ) or environment.concepts.get(member)
        if concept is not None:
            out |= row_keys(concept, environment)
    return frozenset(out)


def is_join_key_group(address: str, environment: BuildEnvironment) -> bool:
    """`address` canonicalizes attributes of two dimensions an authored
    relation merges: its value is the group's, not a property of one arm's
    key, so it is its own grain wherever that key is not read."""
    return len(axis_member_keys(address, environment)) > 1


def authored_edges(environment: BuildEnvironment) -> dict[frozenset[str], str | None]:
    """Each declared `subset`/`union` relation's two members, with the member
    holding the other's every value (a `subset` anchor; none for `union`)."""
    out: dict[frozenset[str], str | None] = {}
    for edge in environment.domain_graph.edges:
        if edge.provenance is not EdgeProvenance.DECLARED:
            continue
        if edge.relation is DomainRelation.SUBSET:
            out[frozenset({edge.source, edge.target})] = edge.target
        elif edge.relation is DomainRelation.INCOMPARABLE:
            out[frozenset({edge.source, edge.target})] = None
    return out


_Edges = Mapping[frozenset[str], str | None]


def _linked(edges: _Edges, a: frozenset[str], b: frozenset[str]) -> bool:
    return any(frozenset({x, y}) in edges for x in a for y in b)


def _anchors(edges: _Edges, via: frozenset[str], other: frozenset[str]) -> bool:
    """Some member of `via` is the anchor of a relation to one of `other`."""
    return any(edges.get(frozenset({x, y}), "") == x for x in via for y in other)


def without_transits(
    keys: Mapping[frozenset[str], frozenset[str]],
    datasources: Mapping[str, str],
    environment: BuildEnvironment,
) -> dict[frozenset[str], frozenset[str]]:
    """`keys` (side pair -> what it pairs on) less each authored key group two
    sides share only through a third that lacks values: `ss ⋈ sr` and
    `ss ⋈ cs` on customer say nothing of `cs ⋈ sr`, whose outer join pads
    before `ss` arrives. Through an anchor of both (`ss ⊑ customer`,
    `cs ⊑ customer`) the pairing is implied: the anchor holds every value.
    `datasources` names the datasource each side scans."""
    edges = authored_edges(environment)
    if not edges:
        return dict(keys)
    graph = environment.domain_graph
    members = frozenset().union(*edges)
    bound = {
        side: frozenset(m for m in members if ds in graph.binding_sources(m))
        for side, ds in datasources.items()
    }

    out = dict(keys)
    for pair in keys:
        if len(pair) != 2 or not pair <= bound.keys():
            continue
        left, right = sorted(pair)
        for group in environment.scoped_join_relations():
            mine, theirs = bound[left] & group, bound[right] & group
            if not mine or not theirs or _linked(edges, mine, theirs):
                continue
            vias = [
                via
                for other in bound.keys() - pair
                if _linked(edges, mine, via := bound[other] & group)
                and _linked(edges, theirs, via)
            ]
            if vias and not any(
                _anchors(edges, via, mine) and _anchors(edges, via, theirs)
                for via in vias
            ):
                out[pair] = out[pair] - group
    return out


class AuthoredJoinPair(NamedTuple):
    """A declared relation's endpoints in AUTHOR address space (each retaining
    its own `keys` for FK-carrier checks) plus the single BUILD concept the
    merged key resolves to: ROOT members substitute onto one canonical, so
    injection targets the canonical exactly like a physically shared key."""

    left: BuildConcept
    right: BuildConcept
    canonical: BuildConcept


def _member_origin(environment: BuildEnvironment, address: str) -> BuildConcept | None:
    """The author-space concept for a relation endpoint: a substituted member's
    original survives in alias_origin_lookup; an unsubstituted endpoint is its
    own build concept."""
    origin = environment.alias_origin_lookup.get(address)
    if origin is not None:
        return origin
    concept = environment.concepts.get(address)
    if concept is not None and concept.address == address:
        return concept
    return None


def _canonical_key_addresses(
    environment: BuildEnvironment, member: BuildConcept
) -> set[str]:
    out: set[str] = set()
    for key_addr in member.keys or ():
        key_concept = environment.concepts.get(key_addr)
        out.add(key_concept.address if key_concept is not None else key_addr)
    return out


def authored_join_pair_candidates(
    environment: BuildEnvironment,
) -> list[AuthoredJoinPair]:
    """Declared SUBSET/INCOMPARABLE relation endpoint pairs on ROOT members,
    scope-blind (global merge and query join are the same declaration at
    different scopes). EQUAL relations are excluded (either side authoritative;
    enforcement rides the canonical machinery); derived (BASIC/ROWSET) members
    stay with the rowset key-exposure and merge-node exposure machinery.

    A pair of properties keyed by the SAME canonical entity key is excluded:
    the relation is a functional consequence of that key's own merge, which
    discovery already enforces as a shared canonical. A pair whose keys stay
    distinct (per-side surrogates) is the load-bearing bridge and stays."""
    out: list[AuthoredJoinPair] = []
    for edge in environment.domain_graph.edges:
        if edge.provenance is not EdgeProvenance.DECLARED:
            continue
        if edge.relation not in (DomainRelation.SUBSET, DomainRelation.INCOMPARABLE):
            continue
        left = _member_origin(environment, edge.source)
        right = _member_origin(environment, edge.target)
        if left is None or right is None:
            continue
        if (
            left.derivation is not Derivation.ROOT
            or right.derivation is not Derivation.ROOT
        ):
            continue
        canonical = environment.concepts.get(edge.source)
        mate = environment.concepts.get(edge.target)
        if canonical is None or mate is None or canonical.address != mate.address:
            continue
        left_keys = _canonical_key_addresses(environment, left)
        if left_keys and left_keys == _canonical_key_addresses(environment, right):
            continue
        out.append(AuthoredJoinPair(left=left, right=right, canonical=canonical))
    return out


def coalescing_axis_group(
    address: str, environment: BuildEnvironment
) -> tuple[str, set[str]] | None:
    """``(canonical, group)`` when `address` participates in a coalescing
    (`full`/`union`) key group, as its canonical or any member, else None.
    Under a coalescing declaration the unified axis is the union of the
    members' domains, so no single member's source can satisfy it. Member
    addresses matter for ROWSET members, which keep their own identity
    (requests for them are not canonicalized)."""
    groups = environment.scoped_join_key_groups
    if not groups:
        return None
    coalescing = environment.domain_graph.coalescing_relation_members()
    if not coalescing:
        return None
    group = groups.get(address)
    if group is not None:
        return (address, group) if group & coalescing else None
    for canonical, members in groups.items():
        if address in members and members & coalescing:
            return canonical, members
    return None


def is_coalescing_axis(address: str, environment: BuildEnvironment) -> bool:
    """`address` is the canonical of a coalescing key group: the unified axis,
    whose domain is no single member's."""
    found = coalescing_axis_group(address, environment)
    return found is not None and found[0] == address


def axis_scalar_reads(
    concept: BuildConcept, environment: BuildEnvironment
) -> frozenset[str]:
    """The merged attributes a BASIC reads when it reads nothing else
    (`coalesce(a.year, b.year)` under `union join a.year = b.year`), else
    empty. Such a scalar is a value of the merged attribute, so that is its
    grain."""
    if concept.derivation != Derivation.BASIC or concept.lineage is None:
        return frozenset()
    axes: set[str] = set()
    for argument in concept.lineage.concept_arguments:
        if is_join_key_group(argument.address, environment):
            axes.add(argument.address)
            continue
        nested = axis_scalar_reads(argument, environment)
        if not nested:
            return frozenset()
        axes |= nested
    return frozenset(axes)
