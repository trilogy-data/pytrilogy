from collections.abc import Iterable
from enum import Enum
from logging import Logger
from typing import cast

from trilogy.core.enums import Derivation, FunctionType, Granularity, Purpose
from trilogy.core.graph import DiGraph
from trilogy.core.models.build.concept import BuildConcept, BuildGrain
from trilogy.core.models.build.condition_atoms import decompose_condition
from trilogy.core.models.build.condition_domains import ExcludedEnumValues
from trilogy.core.models.build.condition_implication import (
    condition_implies,
    condition_implies_with_extras,
)
from trilogy.core.models.build.condition_utility import (
    condition_required_addresses,
    is_scalar_condition,
)
from trilogy.core.models.build.conditions import BuildWhereClause
from trilogy.core.models.build.datasource import BuildDatasource, BuildUnionDatasource
from trilogy.core.models.build.rollups import ROLLUP_REAGGREGATES


def _aggregate_signature(
    concept: BuildConcept,
) -> tuple[FunctionType, tuple[str, ...]] | None:
    from trilogy.core.models.build.functions import BuildAggregateWrapper
    from trilogy.core.models.build.rollups import rollup_operator

    if not isinstance(concept.lineage, BuildAggregateWrapper):
        return None
    function = concept.lineage.function
    return (
        # a distinct count of a key is a count of it
        rollup_operator(function) or function.operator,
        tuple(
            sorted(
                arg.canonical_address
                for arg in concept.lineage.function.concept_arguments
            )
        ),
    )


def _datasource_materializes_aggregate(
    datasource: BuildDatasource, concept: BuildConcept
) -> bool:
    signature = _aggregate_signature(concept)
    if signature is not None:
        for output in datasource.output_concepts:
            if _aggregate_signature(output) == signature:
                return True
        return datasource.filtered_column_for(concept) is not None
    # An aggregate without lineage has no signature, so fall back to
    # canonical-address match. The canonical address is derived from the
    # original lineage, so equivalent aggregates share it.
    if not concept.is_aggregate:
        return False
    canonical = concept.canonical_address
    for output in datasource.output_concepts:
        if output.is_aggregate and output.canonical_address == canonical:
            return True
    return False


def _datasource_has_aggregate_output(datasource: BuildDatasource) -> bool:
    return any(
        _aggregate_signature(output) is not None
        for output in datasource.output_concepts
    )


class SearchCriteria(Enum):
    FULL_ONLY = "full_only"
    PARTIAL_UNSCOPED = "partial_unscoped"
    PARTIAL_INCLUDING_SCOPED = "partial_scoped"


def _union_is_exact_match(
    ds: BuildUnionDatasource,
    conditions: BuildWhereClause | None,
) -> bool:
    if not conditions:
        return True
    # When a child's partition is fully satisfied by conditions, prefer that child
    # over the union so the union gets pruned.
    if any(
        child.non_partial_for
        and condition_implies(conditions.conditional, child.non_partial_for.conditional)
        for child in ds.children
    ):
        return False
    return bool(
        ds.non_partial_for
        and condition_implies(conditions.conditional, ds.non_partial_for.conditional)
    )


def datasource_has_filter_sensitive_aggregate(
    ds: BuildDatasource,
    conditions: BuildWhereClause | None,
    canonical_to_concept: "dict[str, BuildConcept] | None" = None,
) -> bool:
    if not conditions or not any(c.is_aggregate for c in ds.output_concepts):
        return False
    condition_addresses = condition_required_addresses(conditions.conditional)
    output_addresses = {c.canonical_address for c in ds.output_concepts}
    if condition_addresses.issubset(output_addresses):
        return False
    # A condition concept reachable via the DS's grain key (e.g. a property
    # of customer_id when the DS is at customer_id grain) doesn't affect the
    # aggregate's per-grain computation: the filter is applied at the joined
    # dim, not here. So treat the WHERE as non-sensitive for this DS.
    return canonical_to_concept is None or not _reached_through_grain(
        ds, condition_addresses - output_addresses, canonical_to_concept
    )


def _reads_subselect(groups: Iterable[tuple[BuildConcept, ...]]) -> bool:
    """A literal `in (...)` list reports one empty existence group."""
    return any(group for group in groups)


def _reached_through_grain(
    ds: BuildDatasource,
    unreached: set[str],
    canonical_to_concept: dict[str, BuildConcept],
) -> bool:
    """Every unreached address is a property whose keys are in ``ds``'s grain."""
    ds_grain_components = set(ds.grain.components)
    return bool(unreached) and all(
        (concept := canonical_to_concept.get(ca)) is not None
        and concept.purpose == Purpose.PROPERTY
        and concept.keys
        and set(concept.keys).issubset(ds_grain_components)
        for ca in unreached
    )


def _aggregate_filter_applies(
    ds: BuildDatasource,
    condition_addresses: set[str],
    ds_output_addresses: set[str],
    partial_addresses: set[str],
    canonical_to_concept: "dict[str, BuildConcept] | None",
) -> bool:
    if not any(c.is_aggregate for c in ds.output_concepts) or not condition_addresses:
        return False
    # Preserve partial-aggregate datasources (e.g. `count` non-partial,
    # `~origin.code` partial) whose condition columns are themselves
    # non-partial: the partial join keys get upgraded by a non-matching-grain
    # source via prune_sources_for_aggregates. Without this branch, condition
    # pruning strips the aggregate before the partial-upgrade step can run.
    if partial_addresses and condition_addresses.issubset(
        ds_output_addresses - partial_addresses
    ):
        return True
    # Property-of-key reachability: a condition concept (e.g. `region`)
    # not in this datasource's outputs is still applicable when its key
    # (e.g. `customer_id`) is in the datasource's grain. The planner
    # joins the dim that owns the property and applies the WHERE there.
    # Only applies to aggregate datasources; granular tables don't
    # benefit from the dim-join path here.
    return canonical_to_concept is not None and _reached_through_grain(
        ds, condition_addresses - ds_output_addresses, canonical_to_concept
    )


def _conditions_handled_elsewhere(
    conditions: BuildWhereClause, ds_output_addresses: set[str]
) -> bool:
    # When conditions are "covered" by another datasource's non_partial_for,
    # a datasource with no overlap is still an exact match (condition handled elsewhere).
    cond_concept_addresses = {
        c.canonical_address
        for atom in decompose_condition(conditions.conditional)
        for c in atom.concept_arguments
    }
    return not cond_concept_addresses.intersection(ds_output_addresses)


def _unscoped_is_exact_match(
    ds: BuildDatasource,
    conditions: BuildWhereClause,
    allow_intersection: bool,
    allow_filter_application: bool,
    relevant_concepts: set[str] | None,
    canonical_to_concept: "dict[str, BuildConcept] | None",
) -> bool:
    # Row filters still affect aggregates unless the datasource can apply them.
    if datasource_has_filter_sensitive_aggregate(
        ds, conditions, canonical_to_concept=canonical_to_concept
    ):
        return False
    condition_addresses = condition_required_addresses(conditions.conditional)
    ds_output_addresses = {c.canonical_address for c in ds.output_concepts}
    partial_addresses = {c.canonical_address for c in ds.partial_concepts}
    requested_addresses = relevant_concepts or ds_output_addresses
    can_apply = allow_filter_application and not _reads_subselect(
        conditions.existence_arguments
    )
    if (
        can_apply
        and condition_addresses.issubset(ds_output_addresses)
        and condition_addresses.issubset(requested_addresses)
        and requested_addresses.isdisjoint(partial_addresses)
    ):
        return True
    if can_apply and _aggregate_filter_applies(
        ds,
        condition_addresses,
        ds_output_addresses,
        partial_addresses,
        canonical_to_concept,
    ):
        return True
    if allow_intersection and _conditions_handled_elsewhere(
        conditions, ds_output_addresses
    ):
        return True
    return all(c.granularity == Granularity.SINGLE_ROW for c in ds.output_concepts)


def _scoped_is_exact_match(
    ds: BuildDatasource, conditions: BuildWhereClause, non_partial_for: BuildWhereClause
) -> bool:
    implied, extras = condition_implies_with_extras(
        conditions.conditional, non_partial_for.conditional
    )
    if not implied:
        return False
    ds_output_addresses = {c.address for c in ds.output_concepts}
    # Only gate on extras whose concepts are local to this datasource; foreign
    # extras (e.g. native_status IS NOT NULL against sf_tree_info) are handled
    # by a joined datasource and must not disqualify this one.
    required = {
        c.address
        for x in extras
        if any(c.address in ds_output_addresses for c in x.concept_arguments)
        for c in x.concept_arguments
    }
    return all(addr in ds_output_addresses for addr in required)


def _datasource_is_exact_match(
    ds: BuildDatasource,
    criteria: SearchCriteria,
    conditions: BuildWhereClause | None,
    allow_intersection: bool = False,
    allow_filter_application: bool = True,
    relevant_concepts: set[str] | None = None,
    canonical_to_concept: "dict[str, BuildConcept] | None" = None,
) -> bool:
    if not conditions:
        return (
            not ds.non_partial_for
            or criteria == SearchCriteria.PARTIAL_INCLUDING_SCOPED
        )
    if not ds.non_partial_for:
        return _unscoped_is_exact_match(
            ds,
            conditions,
            allow_intersection,
            allow_filter_application,
            relevant_concepts,
            canonical_to_concept,
        )
    return _scoped_is_exact_match(ds, conditions, ds.non_partial_for)


def get_graph_exact_match(
    g: "ReferenceGraph",
    criteria: SearchCriteria,
    conditions: BuildWhereClause | None,
    allow_intersection: bool = False,
    allow_filter_application: bool = True,
    relevant_concepts: set[str] | None = None,
) -> set[str]:
    exact: set[str] = set()
    canonical_to_concept = {bc.canonical_address: bc for bc in g.concepts.values()}
    for node, ds in g.datasources.items():
        if isinstance(ds, BuildUnionDatasource):
            if _union_is_exact_match(ds, conditions):
                exact.add(node)
        elif _datasource_is_exact_match(
            ds,
            criteria,
            conditions,
            allow_intersection,
            allow_filter_application,
            relevant_concepts,
            canonical_to_concept=canonical_to_concept,
        ):
            exact.add(node)
    if exact or not conditions or relevant_concepts is None:
        return exact
    return _get_collective_condition_matches(g, conditions, relevant_concepts)


def _get_collective_condition_matches(
    g: "ReferenceGraph",
    conditions: BuildWhereClause,
    relevant_concepts: set[str],
) -> set[str]:
    keep: set[str] = set()
    datasources = {
        node: ds
        for node, ds in g.datasources.items()
        if isinstance(ds, BuildDatasource)
        and not ds.non_partial_for
        and not any(c.is_aggregate for c in ds.output_concepts)
    }
    if not datasources:
        return keep
    for atom in decompose_condition(conditions.conditional):
        if _reads_subselect(atom.existence_arguments):
            return set()
        if not is_scalar_condition(atom):
            return set()
        atom_addresses = {
            c.canonical_address
            for c in atom.row_arguments
            if c.derivation != Derivation.CONSTANT
        }
        if not atom_addresses:
            continue
        atom_matches = set()
        for node, ds in datasources.items():
            outputs = {c.canonical_address for c in ds.output_concepts}
            partials = {c.canonical_address for c in ds.partial_concepts}
            if atom_addresses.issubset(outputs) and atom_addresses.isdisjoint(partials):
                atom_matches.add(node)
        if not atom_matches:
            return set()
        keep.update(atom_matches)
    for node, ds in datasources.items():
        outputs = {c.canonical_address for c in ds.output_concepts}
        partials = {c.canonical_address for c in ds.partial_concepts}
        if (outputs & relevant_concepts) - partials:
            keep.add(node)
    return keep


def prune_sources_for_conditions(
    g: "ReferenceGraph",
    criteria: SearchCriteria,
    conditions: BuildWhereClause | None,
    allow_intersection: bool = False,
    relevant_concepts: set[str] | None = None,
):
    complete = get_graph_exact_match(
        g, criteria, conditions, allow_intersection, True, relevant_concepts
    )
    to_remove = []
    for node in g.datasources:
        if node not in complete:
            to_remove.append(node)

    for node in to_remove:
        g.remove_node(node)


def prune_sources_for_aggregates(
    g: "ReferenceGraph",
    all_concepts: list[BuildConcept],
    logger: Logger,
    orig_g: "ReferenceGraph | None" = None,
) -> None:
    aggregate_concepts: list[BuildConcept] = []
    required_grains = []
    for x in all_concepts:
        logger.debug(
            f"Checking concept {x.address} at grain {x.grain}, is_aggregate={x.is_aggregate}"
        )
        if x.is_aggregate:
            logger.debug(f"Aggregate found: {x.address} at grain {x.grain}")
            aggregate_concepts.append(x)
            required_grains.append(x.grain)
    # if no aggregates, exit
    logger.debug(f"Required grains for aggregates: {required_grains}")
    if not required_grains:

        return
    # Compare grains by canonical address so canonically-equivalent components
    # (e.g. `x_date.year` and `year_via_func` sharing the same lineage hash)
    # don't disqualify a precomputed datasource that binds the named form.
    canonical = {
        bc.address: bc.canonical_address for bc in [*g.concepts.values(), *all_concepts]
    }
    required_keys = {_grain_key(rg, canonical) for rg in required_grains}
    if len(required_keys) > 1:
        logger.debug("Multiple required grains found, cannot prune datasources.")
        return
    target = next(iter(required_keys))
    keep = _aggregate_sources(g, aggregate_concepts, target, canonical)
    keep.update(
        node
        for node, ds in g.datasources.items()
        if isinstance(ds, BuildDatasource) and not _datasource_has_aggregate_output(ds)
    )
    keep.update(_stacked_families(g, aggregate_concepts))
    # Partial concepts on kept aggregate datasources that fall on the target
    # grain — candidates for an upgrade from a non-matching-grain dimension
    # source. (Computed before pruning `keep` so the re-inject below can see
    # what was lost to condition pruning earlier.)
    partials_to_upgrade: set[str] = set()
    for kept_node in keep:
        kept_ds = g.datasources.get(kept_node)
        if not isinstance(kept_ds, BuildDatasource):
            continue
        partials_to_upgrade.update(
            {c.canonical_address for c in kept_ds.partial_concepts} & target
        )

    to_remove = []
    for node, ds in g.datasources.items():
        if node not in keep:
            logger.debug(f"Removing datasource {node} at grain {ds.grain}")
            to_remove.append(node)
    for node in to_remove:
        g.remove_node(node)
    if orig_g is not None and partials_to_upgrade:
        _reinject_upgrades(g, orig_g, partials_to_upgrade, canonical)


def _grain_key(grain: BuildGrain, canonical: dict[str, str]) -> frozenset[str]:
    if grain.abstract:
        return frozenset()
    return frozenset(canonical.get(c, c) for c in grain.components)


def _aggregate_sources(
    g: "ReferenceGraph",
    aggregate_concepts: list[BuildConcept],
    target: frozenset[str],
    canonical: dict[str, str],
) -> set[str]:
    """The datasources at the target grain storing every aggregate, else the
    finer ones every aggregate rolls up from."""
    exact_matches = [
        node
        for node, ds in g.datasources.items()
        if isinstance(ds, BuildDatasource)
        and _grain_key(ds.grain, canonical) == target
        and all(_datasource_materializes_aggregate(ds, c) for c in aggregate_concepts)
    ]
    if exact_matches:
        return set(exact_matches)
    keep: set[str] = set()
    rollable = [
        c
        for c in aggregate_concepts
        if (signature := _aggregate_signature(c))
        and signature[0] in ROLLUP_REAGGREGATES
    ]
    if len(rollable) != len(aggregate_concepts):
        return keep
    canonical_to_concept = {bc.canonical_address: bc for bc in g.concepts.values()}
    for node, ds in g.datasources.items():
        if not isinstance(ds, BuildDatasource):
            continue
        ds_grain = _grain_key(ds.grain, canonical)
        if ds_grain == target:
            continue
        if not _target_reachable(target, ds_grain, canonical_to_concept, canonical):
            continue
        # The DS must bind a column the renderer can actually emit for
        # this aggregate: its exact address, or — for an agent-authored
        # alias that shares no address with anything — a rollable
        # column of the same lineage signature, which
        # `BuildDatasource.rollup_column_for` resolves and the grouping
        # CTE re-aggregates.
        ds_output_addresses = {c.address for c in ds.output_concepts}
        if all(
            (c.address in ds_output_addresses or ds.rollup_column_for(c) is not None)
            and _datasource_materializes_aggregate(ds, c)
            for c in rollable
        ):
            keep.add(node)
    return keep


def _target_reachable(
    target: frozenset[str],
    ds_grain: frozenset[str],
    canonical_to_concept: dict[str, BuildConcept],
    canonical: dict[str, str],
) -> bool:
    """A target component is "reachable" from a datasource's grain either
    directly (it IS a grain component) or via property-of-key (it's a Property
    concept whose key is in the grain). The latter lets an aggregate at
    customer_id grain serve a region-grain query — `region` is a property of
    `customer_id`, and the merge will join to a `customers` dim and roll counts
    up to region."""
    for tc in target:
        if tc in ds_grain:
            continue
        concept = canonical_to_concept.get(tc)
        if concept is None or concept.purpose != Purpose.PROPERTY:
            return False
        if not concept.keys:
            return False
        canonical_keys = {canonical.get(k, k) for k in concept.keys}
        if not canonical_keys.issubset(ds_grain):
            return False
    return True


def _stacked_families(
    g: "ReferenceGraph", aggregate_concepts: list[BuildConcept]
) -> set[str]:
    """A stacked family the rollup search offered stays when every arm stores a
    column each aggregate re-aggregates from; which rollups hold was decided
    by `source_rollup_concepts` when the edges were drawn."""
    return {
        node
        for node, ds in g.datasources.items()
        if isinstance(ds, BuildUnionDatasource)
        and all(
            (
                c.address in {o.address for o in arm.output_concepts}
                or arm.rollup_column_for(c) is not None
            )
            and _datasource_materializes_aggregate(arm, c)
            for arm in ds.children
            for c in aggregate_concepts
        )
    }


def _reinject_upgrades(
    g: "ReferenceGraph",
    orig_g: "ReferenceGraph",
    partials_to_upgrade: set[str],
    canonical: dict[str, str],
) -> None:
    """Re-inject upgrade-eligible datasources that condition-pruning removed:
    a non-partial source for a partial join key in a kept aggregate is still
    useful even if it can't apply the WHERE itself (the aggregate applies it).
    Only consider datasources whose grain *is* the partial concept being
    upgraded — i.e. dimension tables that enumerate that key. A datasource
    that merely references the key as a foreign column (e.g. an `orders` table
    with `customer_id`) isn't a full enumerating source."""
    for node, ds in orig_g.datasources.items():
        if node in g.datasources or isinstance(ds, BuildUnionDatasource):
            continue
        # Only re-inject single-grain dimension tables whose grain key
        # *enumerates* the partial concept being upgraded — either
        # directly (the grain key IS the partial concept) or as a 1:1
        # PROPERTY of the grain key. Foreign-key references (e.g. an
        # `orders` table that mentions `customer_id` at order_id grain)
        # are not full enumerators and must not be re-injected.
        ds_grain_components = _grain_key(ds.grain, canonical) or frozenset()
        if len(ds_grain_components) != 1:
            continue
        sole_key = next(iter(ds_grain_components))
        if not _enumerates(orig_g, ds, sole_key, partials_to_upgrade):
            continue
        _copy_datasource(g, orig_g, node, ds)


def _enumerates(
    orig_g: "ReferenceGraph",
    ds: BuildDatasource,
    sole_key: str,
    partials_to_upgrade: set[str],
) -> bool:
    ds_partial = {c.canonical_address for c in ds.partial_concepts}
    for upgrade_addr in partials_to_upgrade:
        if upgrade_addr in ds_partial:
            continue
        if upgrade_addr == sole_key:
            return True
        concept = orig_g.concepts.get(address_node(upgrade_addr)) or next(
            (c for c in ds.output_concepts if c.canonical_address == upgrade_addr),
            None,
        )
        if (
            concept is not None
            and concept.purpose == Purpose.PROPERTY
            and concept.keys
            and {k for k in concept.keys} == {sole_key}
        ):
            return True
    return False


def _copy_datasource(
    g: "ReferenceGraph", orig_g: "ReferenceGraph", node: str, ds: BuildDatasource
) -> None:
    g.add_node(node)
    g.datasources[node] = ds
    for edge in orig_g.edges:
        if edge[0] != node and edge[1] != node:
            continue
        other = edge[1] if edge[0] == node else edge[0]
        if other not in g:
            g.add_node(other)
            if other in orig_g.concepts:
                g.concepts[other] = orig_g.concepts[other]
        g.add_edge(*edge)


CONCEPT_NODE_PREFIX = "c~"
DATASOURCE_NODE_PREFIX = "ds~"


def address_node(address: str) -> str:
    """A concept node named by its address alone (a join graph's)."""
    return f"{CONCEPT_NODE_PREFIX}{address}"


def datasource_node(identifier: str) -> str:
    return f"{DATASOURCE_NODE_PREFIX}{identifier}"


def is_concept_node(node: str) -> bool:
    return node.startswith(CONCEPT_NODE_PREFIX)


def is_datasource_node(node: str) -> bool:
    return node.startswith(DATASOURCE_NODE_PREFIX)


def node_address(node: str) -> str:
    """The address a concept node names, without its grain."""
    return node.split("~", maxsplit=1)[1].split("@", maxsplit=1)[0]


def concept_to_node(input: BuildConcept, stash: dict[str, str] | None = None) -> str:
    lookup = input.canonical_address_grain
    if stash and lookup in stash:
        return stash[lookup]
    r = f"{address_node(input.canonical_address)}@{input.grain.str_no_condition}"
    if stash is not None:
        stash[lookup] = r
    return r


def datasource_to_node(input: BuildDatasource) -> str:
    return datasource_node(input.identifier)


def union_to_node(input: BuildUnionDatasource) -> str:
    # identifiers, not names: one model imported under two aliases has a
    # partition family per namespace, and the two unions are distinct nodes
    return datasource_node("-".join(child.identifier for child in input.children))


class ScopeDatasources:
    """The bindings a scope's graph was generated over: pin-healed and
    partition-excluded for its statement (`statement_scope`), or the
    environment's as authored. One object per scope, shared by every copy and
    subgraph of its graph, where `ReferenceGraph.datasources` (node -> source)
    follows the nodes kept, including the covering unions minted when the
    graph is generated (`union_sources`). The
    binding facts a plan's keyspace reads are cached per object
    (`keyspace_facts.scope_facts`), so a heal that changes nothing hands its
    authored bindings, facts and all, to the plan. ``excluded_enum_values``
    is the discriminator domain the statement's row gate rules out
    (`partial_bridging.gate_excluded_values`): partition-family proofs
    (union coverage, `merge_conditions`) run over what remains, so hiding a
    contradicted arm never breaks the proof the other arms need."""

    __slots__ = ("__weakref__", "datasources", "excluded_enum_values")

    def __init__(self, datasources: Iterable[BuildDatasource]) -> None:
        self.datasources: tuple[BuildDatasource, ...] = tuple(datasources)
        self.excluded_enum_values: ExcludedEnumValues = {}


class ReferenceGraph(DiGraph):
    def __init__(self, *args, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self.concepts: dict[str, BuildConcept] = {}
        self.datasources: dict[str, BuildDatasource | BuildUnionDatasource] = {}
        self.pseudonyms: set[tuple[str, str]] = set()
        self._scope: ScopeDatasources | None = None

    @property
    def scope(self) -> ScopeDatasources:
        # unset reads as "no datasources" to every reader; refuse it instead
        if self._scope is None:
            raise ValueError("ReferenceGraph has no scope; generate it with one")
        return self._scope

    @scope.setter
    def scope(self, scope: ScopeDatasources) -> None:
        self._scope = scope

    def copy(self) -> "ReferenceGraph":
        g = ReferenceGraph()
        g._copy_from(self)
        g.concepts = self.concepts.copy()
        g.datasources = self.datasources.copy()
        g.pseudonyms = self.pseudonyms.copy()
        g._scope = self._scope
        return g

    def subgraph(self, nodes) -> "ReferenceGraph":
        keep = set(nodes)
        g = cast(ReferenceGraph, super().subgraph(keep))
        g.concepts = {
            node: concept for node, concept in self.concepts.items() if node in keep
        }
        g.datasources = {
            node: datasource
            for node, datasource in self.datasources.items()
            if node in keep
        }
        g.pseudonyms = {
            edge for edge in self.pseudonyms if edge[0] in keep and edge[1] in keep
        }
        g._scope = self._scope
        return g

    def remove_node(self, n) -> None:
        if n in self.concepts:
            del self.concepts[n]
        if n in self.datasources:
            del self.datasources[n]
        super().remove_node(n)

    def remove_reference_nodes(self, nodes) -> None:
        """`remove_node` for a batch, in one core crossing — pruning a graph to
        a chosen cover drops hundreds of nodes at once.

        NOT an override of `remove_nodes_from`: that inherited spelling leaves
        `concepts`/`datasources` alone, and callers (select_merge_node,
        node_merge_node) read those maps for nodes they have already dropped.
        """
        batch = list(nodes)
        for n in batch:
            self.concepts.pop(n, None)
            self.datasources.pop(n, None)
        super().remove_nodes_from(batch)

    def add_node(self, node_for_adding, **attr):
        return super().add_node(node_for_adding, **attr)

    def add_datasource_node(self, node_name, datasource) -> None:
        super().add_node(node_name, datasource=datasource)

    def add_edge(self, u_of_edge, v_of_edge, **attr):
        return super().add_edge(u_of_edge, v_of_edge, **attr)
