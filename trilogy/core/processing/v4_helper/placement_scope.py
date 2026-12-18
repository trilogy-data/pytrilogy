"""The scope one placement reads: the WHERE's atoms, the groups each atom
may land on and what FINAL already decides."""

from collections.abc import Collection

from trilogy.core import graph as nx
from trilogy.core.enums import (
    Derivation,
)
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.condition_atoms import decompose_condition
from trilogy.core.models.build.conditions import BuildWhereClause
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.keyspace import Keyspace

from .concept_graph_relations import computed_origin_relation_members
from .constants import (
    FINAL_NODE_ID,
    GROUPING_DERIVATIONS,
    NESTED_DEPTHS,
    DepthLabel,
    EdgeKind,
)
from .edges import (
    EdgeMap,
    edges_of_kind,
    lineage_subgraph,
    subgraph_of_kinds,
)
from .models import (
    ConceptAttrs,
    ConceptSets,
    GroupBucket,
)
from .placement_base import (
    _PlacementScope,
    _producer_groups,
)


def main_lineage_groups(
    lineage_only: nx.DiGraph,
    buckets: dict[str, GroupBucket],
    mandatory_list: list[BuildConcept],
) -> set[str]:
    """Groups in the user-facing pipeline.

    These are the groups whose primary members produce a mandatory concept,
    plus all their lineage-edge ancestors. Used to bias condition placement
    away from existence-only side channels. A merged key is produced under its
    origin's name (`merge m into label` computes `label` as `m`).
    """
    mandatory_addrs = {a for c in mandatory_list for a in (c.address, *c.pseudonyms)}
    seeds = {
        gid for gid, b in buckets.items() if mandatory_addrs & set(b.primary_members)
    }
    if not seeds:
        return set(buckets.keys())
    main: set[str] = set(seeds)
    for seed in seeds:
        main |= nx.ancestors(lineage_only, seed)
    return main


def _merged_elements(
    bucket: GroupBucket, concept_attrs: dict[str, ConceptAttrs] | None
) -> set[str]:
    """The key an unnested element is merged into: the expansion emits it
    under that spelling too (`merge tree_eco_region into ecoregion_id`)."""
    if bucket.derivation != Derivation.UNNEST or not concept_attrs:
        return set()
    pseudonyms = {
        p
        for ca in concept_attrs.values()
        if ca.address in bucket.primary_members
        for p in ca.pseudonyms
    }
    return set(bucket.grain_components) & pseudonyms


def _host_election_graph(
    lineage_ancestors_graph: nx.DiGraph,
    group_edges: EdgeMap,
    buckets: dict[str, GroupBucket],
) -> nx.DiGraph:
    """The ancestry an atom's host is elected over. A ROOT re-plans its rows
    from the datasources and never reads a constraint feeder's node, so the
    feeder is not upstream of it: an atom elected onto the feeder in its place
    is never applied."""
    host_graph = lineage_ancestors_graph.copy()
    host_graph.remove_edges_from(
        (u, v)
        for u, v in edges_of_kind(group_edges, EdgeKind.CONSTRAINT)
        if v in buckets and buckets[v].derivation == Derivation.ROOT
    )
    return host_graph


def _condition_producers(
    conditions: list[BuildWhereClause],
    buckets: dict[str, GroupBucket],
    group_outputs: dict[str, set[str]],
) -> set[str]:
    return {
        gid
        for clause in conditions
        for atom in decompose_condition(clause.conditional)
        for gid in _producer_groups(
            {c.address for c in atom.row_arguments}, buckets, group_outputs
        )
    }


def _pin_sealed_relatable(
    buckets: dict[str, GroupBucket],
    group_members: dict[str, set[str]],
    attrs_by_address: dict[str, ConceptAttrs],
    lineage_ancestors_graph: nx.DiGraph,
) -> dict[str, set[str]]:
    """A pinned value's group and the groups feeding only it complete their
    relations inside the pin and meet the select's rows on its anchors alone
    (`grain_pin`), so those anchors are all such a group relates on."""
    anchors: dict[str, set[str]] = {}
    for gid, members in group_members.items():
        pins = {
            a
            for m in members
            if (ca := attrs_by_address.get(m)) is not None
            for a in ca.grain_pin_anchors
        }
        if pins:
            anchors[gid] = pins
    changed = bool(anchors)
    while changed:
        changed = False
        for gid in buckets:
            if gid in anchors or gid not in lineage_ancestors_graph:
                continue
            succs = set(lineage_ancestors_graph.successors(gid))
            if succs and succs <= anchors.keys():
                anchors[gid] = set().union(*(anchors[s] for s in succs))
                changed = True
    return anchors


def _statement_relations(
    buckets: dict[str, GroupBucket],
    environment: BuildEnvironment,
    statement_relation_addresses: frozenset[str],
) -> frozenset[str]:
    # A GLOBAL merge whose collapsed member keeps a row-shape computed origin
    # (`merge recursive_parent into root_parent.id`) null-extends exactly like
    # a statement relation, so a side's WHERE defers past the completion merge
    # (pre-filtering the side re-admits the filtered rows null-extended
    # through the coalesce). ONLY in a row-level statement: with a grouping
    # contributor in the graph the completion merge sits BELOW the aggregate,
    # and a FINAL-deferred side WHERE would filter aggregated rows instead of
    # input rows.
    if any(b.derivation in GROUPING_DERIVATIONS for b in buckets.values()):
        return statement_relation_addresses
    return statement_relation_addresses | computed_origin_relation_members(environment)


def _groups_at_depths(
    buckets: dict[str, GroupBucket], depths: Collection[DepthLabel]
) -> set[str]:
    return {gid for gid, b in buckets.items() if b.depth_label in depths}


def _first_attrs_by_address(
    concept_attrs: dict[str, ConceptAttrs] | None,
) -> dict[str, ConceptAttrs]:
    attrs_by_address: dict[str, ConceptAttrs] = {}
    for ca in (concept_attrs or {}).values():
        attrs_by_address.setdefault(ca.address, ca)
    return attrs_by_address


def _group_keys(
    group_members: dict[str, set[str]],
    attrs_by_address: dict[str, ConceptAttrs],
    buckets: dict[str, GroupBucket],
    environment: BuildEnvironment,
) -> tuple[dict[str, set[str]], dict[str, set[str]]]:
    """Each group's own keys and the addresses it can relate on.

    Addresses a group can pair a relation on beyond its listed members: the
    KEYS of its members (a group hosting only `a.aw` still joins on a.aw's
    key `a.aid`; assembly carries it). `group_relatable` additionally folds
    in member pseudonyms (a collapsed scoped-join mate answers under the
    canonical address), safe for LOCATING a relation mate, but NOT for a
    group's own relation-side identity: a boundary key's pseudonym IS the
    other side, and counting it would swallow the whole relation (empty
    mates) and misclassify the boundary as self-contained."""
    group_own_keys: dict[str, set[str]] = {}
    group_relatable: dict[str, set[str]] = {}
    for gid, members in group_members.items():
        own = set(members)
        relatable = set(members)
        for member in members:
            member_attrs = attrs_by_address.get(member)
            if member_attrs is not None:
                own |= set(member_attrs.keys)
                relatable |= set(member_attrs.keys) | set(member_attrs.pseudonyms)
        group_own_keys[gid] = own
        # a boundary pairs on its rowset's relation keys whatever columns it
        # lists: `r`'s boundary of `r.tree_id` joins `t` on `r.species`
        group_relatable[gid] = relatable | environment.rowset_relation_keys(
            {buckets[gid].boundary}
        )
    return group_own_keys, group_relatable


def _existence_set_producers(
    conditions: list[BuildWhereClause], buckets: dict[str, GroupBucket]
) -> set[str]:
    """The groups producing the RHS set of some membership (`x in <set>`).

    A membership must never be injected on a group that produces a set: the
    set is a side-channel subselect that must stay unfiltered, and filtering
    its producer by `x in set` is self-referential (the set defines the rows
    it's filtered against -> the IN-RHS renders against a dangling CTE)."""
    all_existence_addrs: set[str] = set()
    for clause in conditions:
        for atom in decompose_condition(clause.conditional):
            all_existence_addrs |= {
                c.address for group in atom.existence_arguments for c in group
            }
    return {
        gid
        for gid, b in buckets.items()
        if all_existence_addrs & set(b.primary_members)
    }


def _rowset_final_groups(
    group_graph: nx.DiGraph, buckets: dict[str, GroupBucket]
) -> set[str]:
    """Rowset boundaries whose rows flow STRAIGHT to the FINAL merge.

    When two or more such boundaries merge there, that merge is a cross-rowset
    completion join that can null-extend a side. A derived-key subset join
    (`subset join b.oid + 1 = a.oid`) registers no scoped-join axis, so
    `_group_in_active_relation` cannot see it, yet a WHERE over such a
    boundary's output is a post-merge predicate the same way (hosting `b.amt
    is not null` inside b's boundary filters nothing pre-join, then the LEFT
    completion re-admits the row null-extended). Route it to FINAL: always
    correct, a no-op when the merge is INNER."""
    return {
        gid
        for gid, b in buckets.items()
        if b.derivation == Derivation.ROWSET
        and set(group_graph.successors(gid)) == {FINAL_NODE_ID}
    }


def _group_contents(
    buckets: dict[str, GroupBucket],
    concept_attrs: dict[str, ConceptAttrs] | None,
    sets: ConceptSets | None,
) -> tuple[dict[str, set[str]], dict[str, frozenset[str]], dict[str, set[str]]]:
    """Each group's outputs, what it carries, and both together."""
    group_outputs = {
        gid: set(b.primary_members) | _merged_elements(b, concept_attrs)
        for gid, b in buckets.items()
    }
    stated = sets or ConceptSets()
    carried = {gid: stated.carried_by(gid, b) for gid, b in buckets.items()}
    group_members: dict[str, set[str]] = {
        gid: group_outputs[gid] | carried[gid] for gid in buckets
    }
    return group_outputs, carried, group_members


def _scoped_join_members(
    scoped_join_key_groups: dict[str, set[str]],
) -> frozenset[str]:
    return frozenset(
        addr
        for canonical, members in scoped_join_key_groups.items()
        for addr in (canonical, *members)
    )


def _main_lineage(
    lineage_only: nx.DiGraph,
    buckets: dict[str, GroupBucket],
    mandatory_list: list[BuildConcept],
) -> set[str]:
    if not mandatory_list:
        return set(buckets.keys())
    return main_lineage_groups(lineage_only, buckets, mandatory_list)


def _placement_scope(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    buckets: dict[str, GroupBucket],
    conditions: list[BuildWhereClause],
    mandatory_list: list[BuildConcept],
    environment: BuildEnvironment,
    keyspace: Keyspace,
    scoped_join_key_groups: dict[str, set[str]],
    concept_attrs: dict[str, ConceptAttrs] | None,
    statement_relation_addresses: frozenset[str],
    sets: ConceptSets | None,
) -> _PlacementScope:
    lineage_only = lineage_subgraph(group_graph, group_edges)
    lineage_ancestors_graph = subgraph_of_kinds(
        group_graph, group_edges, EdgeKind.LINEAGE, EdgeKind.CONSTRAINT
    )
    group_outputs, carried, group_members = _group_contents(
        buckets, concept_attrs, sets
    )
    attrs_by_address = _first_attrs_by_address(concept_attrs)
    group_own_keys, group_relatable = _group_keys(
        group_members, attrs_by_address, buckets, environment
    )
    return _PlacementScope(
        group_graph=group_graph,
        group_edges=group_edges,
        buckets=buckets,
        mandatory_list=mandatory_list,
        environment=environment,
        keyspace=keyspace,
        scoped_join_key_groups=scoped_join_key_groups,
        statement_relation_addresses=_statement_relations(
            buckets, environment, statement_relation_addresses
        ),
        scoped_join_member_addresses=_scoped_join_members(scoped_join_key_groups),
        d0_group_ids=_groups_at_depths(buckets, (DepthLabel.D0,)),
        d1_root_ids=_groups_at_depths(buckets, (DepthLabel.ROOT_D1,)),
        nested_ids=_groups_at_depths(buckets, NESTED_DEPTHS),
        main_lineage=_main_lineage(lineage_only, buckets, mandatory_list),
        lineage_only=lineage_only,
        lineage_ancestors_graph=lineage_ancestors_graph,
        host_graph=_host_election_graph(lineage_ancestors_graph, group_edges, buckets),
        carried=carried,
        group_members=group_members,
        group_outputs=group_outputs,
        attrs_by_address=attrs_by_address,
        group_own_keys=group_own_keys,
        group_relatable=group_relatable,
        pin_sealed_relatable=_pin_sealed_relatable(
            buckets, group_members, attrs_by_address, lineage_ancestors_graph
        ),
        existence_set_producers=_existence_set_producers(conditions, buckets),
        subset_sources=environment.domain_graph.subset_sources(),
        kept_side_keys=environment.domain_graph.statement_kept_side_keys(),
        rowset_final_groups=_rowset_final_groups(group_graph, buckets),
        condition_producers=_condition_producers(conditions, buckets, group_outputs),
    )
