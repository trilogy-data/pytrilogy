"""The hints a disconnected-query error carries: rowset relations, membership
spans and connected equivalents."""

from collections.abc import Sequence
from typing import TYPE_CHECKING

from trilogy.constants import DEFAULT_NAMESPACE, VIRTUAL_CONCEPT_PREFIX
from trilogy.core.constants import SUBQUERY_NAMESPACE_PREFIX
from trilogy.core.enums import Derivation, Purpose
from trilogy.core.models.build.concept import (
    BuildConcept,
    get_concept_arguments,
    get_concept_row_arguments,
)
from trilogy.core.models.build.conditions import (
    BuildConditional,
    BuildParenthetical,
    BuildSubselectComparison,
    BuildWhereClause,
)
from trilogy.core.models.build.datasource import BuildDatasource
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.build.lineage import BuildRowsetItem, BuildRowsetLineage
from trilogy.core.models.build.rowsets import rowsets_read_by
from trilogy.core.models.datasource.address import Address
from trilogy.core.processing.disconnected_components import (
    _component_map,
    _crossjoinable,
    _first_component,
)
from trilogy.core.processing.discovery_utility import (
    _alias_source,
    _anchor_nodes,
    _strip_default_namespace,
    body_minted,
)

if TYPE_CHECKING:
    from trilogy.core.graph_models import ReferenceGraph


def _ranked_pairs(
    pairs: list[tuple[BuildConcept, BuildConcept]],
    determining: frozenset[str] | set[str] = frozenset(),
) -> list[tuple[BuildConcept, BuildConcept]]:
    """Keys before other outputs, and among keys the ones in ``determining``
    (the other side's addresses and the keys they hang off) first: a key that
    determines `state` is the join, not a sibling key of its fact."""
    keyed = [p for p in pairs if p[1].purpose == Purpose.KEY]
    direct = [p for p in keyed if p[1].address in determining]
    return sorted(direct or keyed or pairs, key=lambda p: p[1].address)


def _spell_subset_join(left: BuildConcept, right: BuildConcept) -> str:
    # a renamed body column (`oid as k`) is spelled at its source, not the
    # mangled alias the body minted for it
    return (
        f"`subset join {_strip_default_namespace(_alias_source(left).address)} = "
        f"{_strip_default_namespace(_alias_source(right).address)}`"
    )


def rowset_relation_hints(
    subgraphs: list[list[BuildConcept]],
    environment: BuildEnvironment,
    g: "ReferenceGraph",
    excluded_addresses: frozenset[str] = frozenset(),
) -> list[str]:
    """The declared relations that would connect a rowset read in one subgraph
    to another subgraph: `subset join <handle> = <content>` for each output
    of the rowset whose body content lands in the other subgraph's component,
    or `subset join <their handle> = <our handle>` where a rowset read there
    wraps the same body concept. The islanding the split was judged under
    severs exactly these, so a hit is the join the author left implicit. Keys
    are listed before other outputs."""
    comp_of, _ = _component_map(environment, g, excluded_addresses)
    outputs_by_rowset = _joinable_rowset_outputs(environment)
    hints: list[str] = []
    sibling_hints: list[str] = []
    read_by_group = [rowsets_read_by(group) for group in subgraphs]
    for index, group in enumerate(subgraphs):
        if not read_by_group[index]:
            continue
        for other_index, other in enumerate(subgraphs):
            if other is group:
                continue
            others = {
                comp
                for comp in (_first_component(c, comp_of) for c in other)
                if comp is not None
            }
            determining = {c.address for c in other} | {
                key for c in other for key in (c.keys or ())
            }
            for name in sorted(read_by_group[index]):
                outputs = outputs_by_rowset.get(name, [])
                to_base = [
                    (output, content)
                    for output, content in outputs
                    if _first_component(content, comp_of) in others
                ]
                for output, content in _ranked_pairs(to_base, determining):
                    if (hint := _spell_subset_join(output, content)) not in hints:
                        hints.append(hint)
                if other_index < index:
                    continue
                for sibling in sorted(read_by_group[other_index] - {name}):
                    for hint in _sibling_hints(
                        outputs, outputs_by_rowset.get(sibling, [])
                    ):
                        if hint not in sibling_hints:
                            sibling_hints.append(hint)
    return hints + sibling_hints


def _joinable_rowset_outputs(
    environment: BuildEnvironment,
) -> dict[str, list[tuple[BuildConcept, BuildConcept]]]:
    """Rowset name -> (handle, body content) for each output a join can name:
    a body-minted derivation (`avg(price) as avg_price`) has no name outside
    the body."""
    out: dict[str, list[tuple[BuildConcept, BuildConcept]]] = {}
    for concept in environment.concepts.values():
        lineage = concept.lineage
        if (
            isinstance(lineage, BuildRowsetItem)
            and isinstance(lineage.content, BuildConcept)
            and not _crossjoinable(lineage.content)
            and not body_minted(_alias_source(lineage.content), lineage.rowset.name)
        ):
            out.setdefault(lineage.rowset.name, []).append((concept, lineage.content))
    return out


def _sibling_hints(
    ours: list[tuple[BuildConcept, BuildConcept]],
    theirs: list[tuple[BuildConcept, BuildConcept]],
) -> list[str]:
    """`subset join` spellings pairing a sibling rowset's handles with ours
    where both wrap the same body concept."""
    by_content = {content.address: output for output, content in theirs}
    shared = [
        (by_content[content.address], output)
        for output, content in ours
        if content.address in by_content
    ]
    return [_spell_subset_join(their, our) for their, our in _ranked_pairs(shared)]


def _collect_subselect_comparisons(node: object) -> list[BuildSubselectComparison]:
    if isinstance(node, BuildSubselectComparison):
        return [node]
    if isinstance(node, BuildConditional):
        return _collect_subselect_comparisons(
            node.left
        ) + _collect_subselect_comparisons(node.right)
    if isinstance(node, BuildParenthetical):
        return _collect_subselect_comparisons(node.content)
    return []


def membership_span_note(
    conditions: "BuildWhereClause | None",
    subgraphs: list[list[BuildConcept]],
    environment: BuildEnvironment,
    g: "ReferenceGraph",
) -> str | None:
    """Name membership/existence predicates in the WHERE whose left side sits in
    one reported subgraph while the right side derives from another. A
    membership semi-join only filters its left side and never relates the two
    sides for outputs or grouping; its right-side concepts plan as a separate
    island and would otherwise be absent from the reported components."""
    if conditions is None or len(subgraphs) < 2:
        return None
    comparisons = _collect_subselect_comparisons(conditions.conditional)
    if not comparisons:
        return None
    comp_of, _ = _component_map(environment, g)

    # mirror disconnected_components: a subgraph member's component is its FIRST
    # mapped anchor (an aggregate's later anchors reach into its `by` keys'
    # components and would over-claim)
    subgraph_of_component: dict[int, int] = {}
    for idx, group in enumerate(subgraphs):
        for concept in group:
            comp = _first_component(concept, comp_of)
            if comp is not None:
                subgraph_of_component.setdefault(comp, idx)

    def subgraph_ids(concepts: list[BuildConcept]) -> set[int]:
        # operands consider ALL anchors: an islanded rowset concept's own node
        # sits in its island, but its source args tie back to a real model
        ids = set()
        for concept in concepts:
            for node in _anchor_nodes(concept):
                cid = comp_of.get(node)
                if cid is not None and cid in subgraph_of_component:
                    ids.add(subgraph_of_component[cid])
        return ids

    notes = []
    for comparison in comparisons:
        left = get_concept_row_arguments(comparison.left)
        right = get_concept_arguments(comparison.right)
        spans = subgraph_ids(left) | subgraph_ids(right)
        if len(spans) < 2:
            continue
        render_left = ", ".join(_strip_default_namespace(c.address) for c in left)
        render_right = ", ".join(_strip_default_namespace(c.address) for c in right)
        notes.append(f"`({render_left}) {comparison.operator.value} ({render_right})`")
    if not notes:
        return None
    rendered = "; ".join(notes)
    return (
        f"Note: the membership predicate(s) {rendered} span these subgraphs, but "
        "membership only filters rows on its left side, it does not join the two "
        "sides, so it cannot relate them for outputs or grouping. To combine "
        "values from both sides, author a query-scoped join or a merge on shared "
        "keys."
    )


def _rowset_join_advice(
    hints: list[str],
    scope: "BuildRowsetLineage | None",
    conditions: "BuildWhereClause | None",
    subgraphs: list[list[BuildConcept]],
) -> str:
    """Where the declared join goes: on this select when it is the statement,
    inside the body when the select is a rowset's or a membership subquery's.
    An inline `(select ...)` is one row by construct, so a base concept its
    WHERE reads is a correlation, which no join inside it expresses."""
    joins = ", ".join(hints)
    if scope is not None and scope.scalar and conditions is not None:
        read = {c.address for c in conditions.row_arguments}
        correlated = sorted(
            _strip_default_namespace(c.address)
            for group in subgraphs
            if not rowsets_read_by(group)
            for c in group
            if c.address in read
        )
        if correlated:
            named = ", ".join(f"`{a}`" for a in correlated)
            return (
                f"\nAn inline `(select ...)` is a single row and cannot read {named} "
                "from the enclosing query (a correlated subquery is not supported). "
                "Read the rowset's outputs in the enclosing select instead and "
                f"relate them there with a declared join (e.g. {joins})."
            )
    if scope is None:
        where = "declare it on this select"
    elif scope.name.startswith(SUBQUERY_NAMESPACE_PREFIX):
        where = "declare it inside the subquery, right after its select list"
    else:
        where = (
            f"declare it inside the body of `{scope.name}`, right after its select list"
        )
    return (
        "\nA rowset's outputs relate to other concepts only through a declared "
        f"join; to pair them on the rowset's key, {where} (e.g. {joins}), or "
        "project the concept inside the rowset and reference it through the handle."
    )


def _physical_tables_by_concept(
    datasources: Sequence[BuildDatasource],
) -> dict[str, frozenset[str]]:
    """Concept address -> the physical locations of the datasources binding it.
    Two imports of one model under different aliases bind the same table."""
    out: dict[str, set[str]] = {}
    for ds in datasources:
        location = (
            ds.address.location if isinstance(ds.address, Address) else ds.address
        )
        for column in ds.columns:
            out.setdefault(column.concept.address, set()).add(location)
    return {k: frozenset(v) for k, v in out.items()}


def connected_equivalent_suggestions(
    environment: BuildEnvironment,
    subgraphs: list[list[BuildConcept]],
    g: "ReferenceGraph",
    excluded_addresses: frozenset[str] = frozenset(),
) -> list[tuple[str, str]]:
    """Detect the separate-import mistake: a model imported a second time as a
    disconnected copy, so concepts like ``date.year`` split off from a measure that
    already reaches them via a chainable import (``all_sales.date.year``).

    Steer toward the largest subgraph (the connected target). For each concept in a
    smaller, stranded subgraph, look for an environment concept whose address is the
    stranded path under one extra namespace prefix AND that lands in the target's
    connected component; shortest such prefix wins. Returns
    ``(stranded_address, connected_address)`` pairs, or ``[]`` when no twin exists
    (the caller then falls back to the generic join/merge hint). Reachability is
    judged with ``_component_map`` under the same ``excluded_addresses`` as
    the split, so it matches ``disconnected_components``."""
    comp_of, g = _component_map(environment, g, excluded_addresses)

    tables = _physical_tables_by_concept(g.scope.datasources)

    def twin_of(concept: BuildConcept, target_comps: set[int]) -> str | None:
        # A select alias (`claim.claim_number as company_claim_number`) is
        # its own concept; the twin is searched for the concept it names.
        source = _alias_source(concept)
        stranded = source.address
        if VIRTUAL_CONCEPT_PREFIX in stranded:
            return None
        suffix = "." + stranded.removeprefix(f"{DEFAULT_NAMESPACE}.")
        stranded_tables = tables.get(stranded, frozenset())
        depth = stranded.count(".")
        best: str | None = None
        for candidate in environment.concepts.values():
            addr = candidate.address
            if addr == stranded or addr in excluded_addresses:
                continue
            if VIRTUAL_CONCEPT_PREFIX in addr:
                continue
            # a rowset handle names a materialized result, not an import path
            if candidate.derivation == Derivation.ROWSET:
                continue
            # The twin is the same path one namespace deeper (same alias
            # both times), or - when the aliases differ (`import policy as
            # p` vs the fact's nested `Policy`) - the same column of the
            # same physical table, still reached through another import
            # (deeper). A second top-level import of the same fact
            # (`import store_sales as store_returns`) is a deliberate
            # self-pair, not a copy to chain through.
            if not addr.endswith(suffix) and not (
                candidate.name == source.name
                and addr.count(".") > depth
                and stranded_tables & tables.get(addr, frozenset())
            ):
                continue
            if _first_component(candidate, comp_of) not in target_comps:
                continue
            if best is None or len(addr) < len(best):
                best = addr
        return best

    # Largest subgraph first, but a tie (two singletons) says nothing about
    # which side is the connected one: try each until a twin turns up.
    for target in sorted(subgraphs, key=len, reverse=True):
        target_comps = {
            comp
            for comp in (_first_component(c, comp_of) for c in target)
            if comp is not None
        }
        if not target_comps:
            continue
        suggestions: list[tuple[str, str]] = []
        for group in subgraphs:
            if group is target:
                continue
            for concept in group:
                best = twin_of(concept, target_comps)
                if best is not None:
                    suggestions.append((_describe_stranded(concept), best))
        if suggestions:
            return suggestions
    return []


def _describe_stranded(concept: BuildConcept) -> str:
    source = _alias_source(concept)
    shown = f"`{_strip_default_namespace(source.address)}`"
    if source is concept:
        return shown
    return f"{shown} (as `{_strip_default_namespace(concept.address)}`)"
