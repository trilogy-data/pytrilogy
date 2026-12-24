"""Whether a node must group to reach its target grain: the parents' effective
grain and the checks that decide it."""

from collections.abc import Sequence
from dataclasses import dataclass

from trilogy.constants import logger
from trilogy.core.constants import ALL_ROWS_ADDRESS
from trilogy.core.enums import Purpose
from trilogy.core.models.build.concept import BuildConcept, BuildGrain
from trilogy.core.models.build.datasource import BuildDatasource
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.build.functions import BuildAggregateWrapper
from trilogy.core.models.execute.datasource import QueryDatasource
from trilogy.core.models.execute.sources import UnnestJoin
from trilogy.core.processing.discovery_utility import LOGGER_PREFIX
from trilogy.core.processing.grain_utility import (
    _grain_coverage_addresses,
    concept_source_address,
    determined_past_nulls,
    padded_filters,
)
from trilogy.core.processing.utility import (
    PADS_LEFT_JOIN_TYPES,
    GroupRequiredResponse,
    equivalent_addresses,
)


def _feeds_only_existence(
    source: QueryDatasource | BuildDatasource, qds: QueryDatasource
) -> bool:
    """Whether `source` is a set the condition reads in a subselect (the check
    on its outputs is a proxy for that), or one a filtered column's own
    condition reads (`x ? k in (set)`): it supplies no column."""
    condition = qds.condition
    if condition is not None and any(
        c.address in block
        for c in source.output_concepts
        for block in condition.existence_arguments
    ):
        return True
    existence = qds.existence_source_map
    return any(source in sources for sources in existence.values()) and not any(
        source in sources
        for address, sources in qds.source_map.items()
        if address not in existence
    )


def calculate_effective_parent_grain(
    node: QueryDatasource | BuildDatasource,
) -> BuildGrain:
    # the union of all parent grains, minus joins that do not change grain
    if isinstance(node, QueryDatasource):
        if node.group_required:
            return node.grain
        grain = BuildGrain()
        qds = node
        if not qds.joins:
            base = qds.base_datasource
            if base is not None:
                return base.grain
            if not qds.datasources:
                # sourceless literal aggregate (count(1)/by *) = single global-scalar row
                return BuildGrain()
            # a set read only by a membership subselect is not the row stream
            rows = [x for x in qds.datasources if not _feeds_only_existence(x, qds)]
            return (rows or qds.datasources)[0].grain
        seen = set()
        for join in qds.joins:
            if isinstance(join, UnnestJoin):
                grain += BuildGrain(components={x.address for x in join.concepts})
                continue
            pairs = join.pairs or []
            for key in pairs:
                left = key.node
                logger.debug(f"adding left grain {left.grain} for join key {key.left}")
                grain += left.grain
                seen.add(left.name)
            keys = [key.right for key in pairs]
            join_grain = BuildGrain.from_concepts(keys)
            # a FULL/RIGHT keeps the right side's unmatched rows, so its grain
            # is part of the stream's even when the join is keyed on it
            if (
                join_grain == join.right.grain
                and join.join_type not in PADS_LEFT_JOIN_TYPES
            ):
                logger.debug(f"irrelevant right join {join}, does not change grain")
            else:
                logger.debug(
                    f"join changes grain, adding {join.right.grain} to {grain}"
                )
                grain += join.right.grain
            seen.add(join.right.name)
        for x in qds.datasources:
            # an unjoined source still contributes grain unless it is used only
            # in a subselect; the existence check is a proxy for that
            if x.name not in seen and not _feeds_only_existence(x, qds):
                logger.debug(f"adding unjoined grain {x.grain} for datasource {x.name}")
                grain += x.grain
        return grain
    else:
        return node.grain or BuildGrain()


@dataclass(frozen=True)
class _GroupCheck:
    """The grains one group-requirement check compares."""

    downstream_concepts: list[BuildConcept]
    parents: Sequence[QueryDatasource | BuildDatasource]
    environment: BuildEnvironment
    target_grain: BuildGrain
    comp_grain: BuildGrain
    padding: str

    @classmethod
    def of(
        cls,
        downstream_concepts: list[BuildConcept],
        parents: Sequence[QueryDatasource | BuildDatasource],
        environment: BuildEnvironment,
        depth: int,
    ) -> "_GroupCheck":
        comp_grain = BuildGrain()
        for source in parents:
            comp_grain += calculate_effective_parent_grain(source)
        return cls(
            downstream_concepts,
            parents,
            environment,
            BuildGrain.from_concepts(downstream_concepts, environment=environment),
            comp_grain,
            "\t" * depth,
        )

    def log(self, message: str) -> None:
        logger.info(f"{self.padding}{LOGGER_PREFIX} {message}")

    def unneeded(self, target: BuildGrain | None = None) -> GroupRequiredResponse:
        return GroupRequiredResponse(
            self.target_grain if target is None else target, self.comp_grain, False
        )


def _computes_total(
    concept: BuildConcept, parents: Sequence[QueryDatasource | BuildDatasource]
) -> bool:
    return (
        isinstance(concept.lineage, BuildAggregateWrapper)
        and all(b.address == ALL_ROWS_ADDRESS for b in concept.lineage.by)
        and not any(
            concept.address == o.address for p in parents for o in p.output_concepts
        )
    )


def _surely_one_row(source: QueryDatasource | BuildDatasource) -> bool:
    """A total nothing filters. Any other source of one row at most may hold
    none."""
    return (
        isinstance(source, QueryDatasource)
        and source.group_required
        and source.condition is None
        and not source.grain.components
    )


def _totals_no_rows(check: _GroupCheck) -> bool:
    """A total is one row over none: at its grain or not, an input that may be
    empty is aggregated."""
    return (
        bool(check.downstream_concepts)
        and all(_computes_total(c, check.parents) for c in check.downstream_concepts)
        and not all(_surely_one_row(p) for p in check.parents)
    )


def _decided_by_grain(check: _GroupCheck) -> GroupRequiredResponse | None:
    target_grain, comp_grain = check.target_grain, check.comp_grain
    if comp_grain.abstract and not target_grain.abstract:
        check.log(
            "Group requirement check: upstream grain is abstract, cannot determine grouping requirement, assuming group required"
        )
        return GroupRequiredResponse(target_grain, comp_grain, True)
    if _totals_no_rows(check):
        check.log("Group requirement check: a total over what may be no rows")
        return GroupRequiredResponse(target_grain, comp_grain, True)
    if comp_grain.issubset(target_grain):
        check.log(
            f"Group requirement check:  {comp_grain}, target: {target_grain}, grain is subset of target, no group node required"
        )
        return check.unneeded()
    return None


def _target_coverage(check: _GroupCheck, padded: frozenset[str]) -> set[str]:
    # Expand target via concept-coverage so a MULTISELECT align identity
    # covers its source keys and a comp_grain carrying them does not look like
    # extra grain. An aggregate's by-keys are not covered: nothing anchors a
    # value of them to them, so an upstream at the by-grain is finer and a
    # regroup is required, whatever else the target holds
    # (`SelectGrain.by_keys_split_tuple`).
    target_coverage = _grain_coverage_addresses(
        check.target_grain,
        check.environment,
        include_aggregate_by_keys=False,
        padded=padded,
    )
    # A projected column is constant within its own output row, so it covers
    # itself and determines what it determines, whatever the target grain's
    # key-hierarchy fold dropped it for: `user.id` beside `id` after `users
    # LEFT items FULL products` folds under `id`, which the FULL pads.
    target_coverage.update(
        equivalent
        for concept in check.downstream_concepts
        for equivalent in concept.equivalent_addresses
    )
    return target_coverage


def _decided_by_coverage(
    check: _GroupCheck, padded: frozenset[str]
) -> GroupRequiredResponse | None:
    comp_grain = check.comp_grain
    target_coverage = _target_coverage(check, padded)
    if comp_grain.components.issubset(target_coverage):
        check.log(
            f"Group requirement check:  {comp_grain} covered by target coverage {target_coverage}, no group node required"
        )
        return check.unneeded()
    # FD closure: an upstream grain component the target functionally
    # determines is constant within each output row, so the rows are already
    # unique at the target grain, however many key hops away (cluster_id keyed
    # on tree_id AND the grid cells tree_id determines). Declared keys, grains
    # and datasource bindings only, never the domain graph: an authored scoped-join
    # equality (`subset join fut.period + 53 = agg.period`) merges its ends
    # into one ≡-class there, but it holds only on matched rows, and treating
    # it as an FD elides the re-aggregation and flips the join preserving.
    # A key the parent holds NULL on some row determines nothing there: after
    # `lines FULL JOIN returns`, `return_id` names the line on the returned
    # rows alone, and the unreturned lines under one NULL are not one row
    # (`select return_id, reason, pname` gave the product's two lines twice).
    nullable = equivalent_addresses(
        c for parent in check.parents for c in parent.nullable_concepts
    )
    if determined_past_nulls(
        check.environment, target_coverage, nullable, comp_grain.components
    ):
        check.log(
            f"Group requirement check: {comp_grain} functionally determined by target {check.target_grain}, no group node required"
        )
        return check.unneeded()
    return None


def _decided_by_unique_properties(
    check: _GroupCheck,
) -> GroupRequiredResponse | None:
    target_grain, comp_grain, environment = (
        check.target_grain,
        check.comp_grain,
        check.environment,
    )
    difference = [
        environment.concepts[c] for c in (comp_grain - target_grain).components
    ]
    check.log(
        f"Group requirement check: upstream grain: {comp_grain}, desired grain: {target_grain} from, difference {[x.address for x in difference]}"
    )
    for x in difference:
        check.log(f"Difference concept {x.address} purpose {x.purpose} keys {x.keys}")
    if not difference or not all(x.purpose == Purpose.KEY for x in difference):
        return None
    check.log("checking if downstream is unique properties of key")
    replaced_grain_raw: list[set[str]] = [
        (x.keys or set() if x.purpose == Purpose.UNIQUE_PROPERTY else {x.address})
        for x in check.downstream_concepts
        if x.address in target_grain.components
    ]
    replaced_grain = [item for sublist in replaced_grain_raw for item in sublist]
    unique_grain_comp = BuildGrain.from_concepts(
        replaced_grain, environment=environment
    )
    if comp_grain.issubset(unique_grain_comp):
        check.log("Group requirement check: skipped due to unique property validation")
        return check.unneeded()
    return None


def _decided_by_source_grain(
    check: _GroupCheck, padded: frozenset[str]
) -> GroupRequiredResponse | None:
    check.log("Checking for grain equivalence for filters and rowsets")
    environment = check.environment
    ngrain = []
    for con in check.target_grain.components:
        full = environment.concepts[con]
        ngrain.append(con if con in padded else concept_source_address(full))
    target_grain2 = BuildGrain.from_concepts(ngrain, environment=environment)
    if check.comp_grain.issubset(target_grain2):
        check.log(
            f"Group requirement check: {check.comp_grain}, {target_grain2}, pre rowset grain is subset of target, no group node required"
        )
        return check.unneeded(target_grain2)
    return None


def check_if_group_required(
    downstream_concepts: list[BuildConcept],
    parents: Sequence[QueryDatasource | BuildDatasource],
    environment: BuildEnvironment,
    depth: int = 0,
) -> GroupRequiredResponse:
    check = _GroupCheck.of(downstream_concepts, parents, environment, depth)
    decided = _decided_by_grain(check)
    if decided is not None:
        return decided
    padded = padded_filters(check.target_grain, parents, environment)
    decided = (
        _decided_by_coverage(check, padded)
        or _decided_by_unique_properties(check)
        or _decided_by_source_grain(check, padded)
    )
    if decided is not None:
        return decided
    check.log("Group requirement check: group required")
    return GroupRequiredResponse(
        target=check.target_grain, upstream=check.comp_grain, required=True
    )
