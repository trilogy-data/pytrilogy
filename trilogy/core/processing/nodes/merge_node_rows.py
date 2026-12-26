"""A merge's joined rows: the joins, whether they group, and the counts
they zero-fill (`MergeNodeRows`)."""

from collections.abc import Iterable

from trilogy.constants import logger
from trilogy.core.enums import JoinType
from trilogy.core.models.build.concept import BuildConcept, BuildConceptArgs, BuildGrain
from trilogy.core.models.build.condition_null_proofs import zero_unmatched
from trilogy.core.models.build.datasource import BuildDatasource
from trilogy.core.models.execute.datasource import QueryDatasource, SourceJoin
from trilogy.core.models.execute.sources import UnnestJoin
from trilogy.core.processing.grain_utility import (
    anti_join_preserved_grain,
    calculate_joined_pregrain,
    condition_key_grain,
    grain_satisfied_by_pregrain,
    has_condition_key_outside_grain,
    is_identity_group,
)
from trilogy.core.processing.join_rows import compute_outer_null_status
from trilogy.core.processing.nodes.base_node import StrategyNode, region_reads
from trilogy.core.processing.nodes.merge_node_records import (
    LOGGER_PREFIX,
    _JoinedRows,
    _MergeSides,
)
from trilogy.core.processing.nodes.merge_node_sides import MergeNodeSides
from trilogy.core.processing.utility import left_deep_joins


def _full_join_concepts(
    joins: list[SourceJoin | UnnestJoin],
    sources: list[QueryDatasource],
) -> list[BuildConcept]:
    """What a FULL join's rows read off every source supplying it: its keys,
    and each column its right shares with a source joined before. A FULL pads
    either side, so one provider's column is NULL on the rows only the other
    holds (a product no filtered aggregate kept), whichever the walk joined
    first."""
    by_id = {source.identifier: source for source in sources}
    out: list[BuildConcept] = []
    for join, left in left_deep_joins(joins):
        if join.join_type != JoinType.FULL:
            continue
        out += join.input_concepts
        held = {
            c.address
            for identifier in left
            if identifier in by_id
            for c in _visible_outputs(by_id[identifier])
        }
        out += [c for c in _visible_outputs(join.right) if c.address in held]
    return out


def _visible_outputs(
    source: QueryDatasource | BuildDatasource,
) -> list[BuildConcept]:
    hidden = source.hidden_concepts if isinstance(source, QueryDatasource) else set()
    return [c for c in source.output_concepts if c.address not in hidden]


class MergeNodeRows(MergeNodeSides):
    """A merge's joined rows: the joins, whether they group, and the counts
    they zero-fill."""

    def _zero_filled_counts(self) -> frozenset[str]:
        """COUNTs evaluated off a region's rows and padded here onto them:
        they count an empty group there, 0. A count reading one region is
        still padded onto another's (a customer's orders beside a bucket no
        order has). The dialect coalesces them
        (`QueryDatasource.region_zero_filled`), so a WHERE over one
        (`count(order_id) by customer_id = 0`) accepts the padded row and
        proves nothing about the side that padded it. The
        WHERE's own inputs count: such a count need not be an output. A parent
        partial on a key another parent holds completely (`~order_id`) is
        padded the same way, and so is a side a stated join pads
        (`_stated_counts`)."""
        stated = self._stated_counts()
        reads = [region_reads(p) for p in self.parents]
        regions = frozenset().union(*reads)
        complete = [
            {o.address for o in p.output_concepts}
            - {c.address for c in p.partial_concepts}
            for p in self.parents
        ]
        short = [
            p
            for idx, (p, read) in enumerate(zip(self.parents, reads))
            if regions - read
            or any(
                c.address in other
                for c in p.partial_concepts
                for o_idx, other in enumerate(complete)
                if o_idx != idx
            )
        ]
        if not short:
            return stated
        solid_outputs = {o.address for p in short for o in p.output_concepts}
        read = list(self.output_concepts)
        if isinstance(self.conditions, BuildConceptArgs):
            read.extend(self.conditions.row_arguments)
        return stated | {
            c.address for c in read if c.address in solid_outputs and c.zero_on_empty
        }

    def _stated_counts(self) -> frozenset[str]:
        """The counts a `Join.keeps_row` pads: of no rows on the row it keeps."""
        padded: list[StrategyNode] = []
        for join in self.node_joins or []:
            if join.keeps_row:
                padded.append(join.right)
                if join.join_type == JoinType.FULL and join.left is not None:
                    padded.append(join.left)
        return frozenset(
            c.address for p in padded for c in p.usable_outputs if zero_unmatched(c)
        )

    def _group_decision(
        self,
        pregrain: BuildGrain,
        grain: BuildGrain,
        join_candidates: list[QueryDatasource],
        joins: list[SourceJoin | UnnestJoin],
        final_datasets: list[QueryDatasource],
    ) -> tuple[bool | None, bool]:
        """Whether the joined rows regroup to `grain` (None: the parents'
        grain decides), and whether that was forced by no parent carrying
        the full grain."""
        condition_key_requires_group = has_condition_key_outside_grain(
            self.conditions, grain, self.environment
        )
        grain_forced = False

        if self.force_group is True:
            force_group = True
        elif self.whole_grain:
            force_group = False
        elif condition_key_requires_group:
            force_group = True
        elif self.force_group is False:
            force_group = not grain_satisfied_by_pregrain(
                pregrain, grain, self.environment
            )
        elif not grain_satisfied_by_pregrain(pregrain, grain, self.environment):
            logger.info(
                f"{self.logging_prefix}{LOGGER_PREFIX} no parents include full grain {grain} and pregrain {pregrain} does not match, assume must group to grain. Have {[str(d.grain) for d in final_datasets]}"
            )
            force_group = True
            grain_forced = True
        else:
            force_group = None
        # A regroup is an identity when the joined rows are already unique at
        # the output grain: nothing to collapse (a row filter on keys outside
        # the grain cannot create duplicates), so render a plain projection.
        if force_group and is_identity_group(
            join_candidates,
            joins,
            BuildGrain.from_concepts(
                self.output_concepts, environment=self.environment
            ),
            self.conditions,
            self.output_concepts,
            self.rollup_concepts,
        ):
            force_group = False
        # Rows passed through from a ROLLUP/CUBE/GROUPING SETS parent are already
        # final-shape: a regroup would re-aggregate the subtotal rows away.
        if force_group and any(d.grouping_sets for d in final_datasets):
            force_group = False
        return force_group, grain_forced

    def _joined_rows(self, sides: _MergeSides) -> _JoinedRows:
        """The joins, the grain they leave and whether that regroups."""
        final_datasets = sides.final_datasets
        raw_pregrain_components = self._pregrain_components(final_datasets)
        raw_pregrain = BuildGrain.from_concepts(
            raw_pregrain_components, environment=self.environment
        )

        grain = self.grain if self.grain else raw_pregrain
        # what the claim was reduced from, re-reduced below once padding is known
        grain_basis: Iterable[BuildConcept | str] | None = (
            None if self.grain else raw_pregrain_components
        )
        logger.info(
            f"{self.logging_prefix}{LOGGER_PREFIX} has pre grain {raw_pregrain} and final merge node grain {grain}"
        )
        join_candidates = [x for x in final_datasets if x not in sides.existence_final]
        zero_filled = self._zero_filled_counts()
        joins = self._settled_joins(
            sides, join_candidates, zero_filled, raw_pregrain, grain
        )
        # Per-datasource NULL-ability from the final join types: orders
        # ``final_datasets`` so the preserved side wins ``resolve_concept_map``'s
        # first pass, which reduces redundant ``coalesce``. Taken after every
        # narrowing, so a FULL narrowed to RIGHT reads no key off its left.
        null_status = compute_outer_null_status(joins)
        # FULL JOINs only: both sides may be NULL, so source_map needs every
        # input supplying the address. For LEFT/RIGHT the preserved-side
        # ordering above suffices.
        full_join_concepts = _full_join_concepts(joins, final_datasets)
        joined = calculate_joined_pregrain(
            join_candidates, joins, grain, self.environment
        )
        pregrain = BuildGrain.from_concepts(
            joined.components, environment=self.environment
        )
        pregrain += condition_key_grain(self.conditions, self.environment)
        anti_grain = anti_join_preserved_grain(final_datasets, joins, self.conditions)
        if anti_grain is not None:
            grain = anti_grain
            pregrain = anti_grain
            grain_basis = None
        logger.debug(
            f"{self.logging_prefix}{LOGGER_PREFIX} effective joined pregrain is {pregrain}"
        )
        force_group, grain_forced = self._group_decision(
            pregrain, grain, join_candidates, joins, final_datasets
        )
        return _JoinedRows(
            joins,
            zero_filled,
            null_status,
            full_join_concepts,
            joined,
            grain,
            grain_basis,
            force_group,
            grain_forced,
        )

    def _pregrain_components(self, final_datasets: list[QueryDatasource]) -> set[str]:
        """Grain components of the non-existence sources; rebuilt via
        from_concepts, which drops where_clauses anyway."""
        raw_pregrain_components: set[str] = set()
        for source in final_datasets:
            if all(
                x.address in self.existence_concepts for x in source.output_concepts
            ):
                logger.debug(
                    f"{self.logging_prefix}{LOGGER_PREFIX} skipping existence-only source {source.identifier}"
                )
                continue
            raw_pregrain_components.update(source.grain.components)
            logger.debug(
                f"{self.logging_prefix}{LOGGER_PREFIX} added grain {source.grain} from {source.identifier}; pregrain components now {raw_pregrain_components}"
            )
        return raw_pregrain_components
