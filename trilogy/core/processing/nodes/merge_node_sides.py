"""A merge's sides: its parents deduplicated, existence-only parents set
aside, and a merge of one side dropped (`MergeNodeSides`)."""

from collections.abc import Iterable

from trilogy.constants import logger
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.datasource import BuildDatasource
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.build.functions import BuildFilterItem
from trilogy.core.models.execute.datasource import QueryDatasource
from trilogy.core.processing.group_required import feeds_only_existence
from trilogy.core.processing.join_resolution import PlannedPairs
from trilogy.core.processing.join_sides import held_region_spans
from trilogy.core.processing.nodes.base_node import NodeJoin, StrategyNode
from trilogy.core.processing.nodes.merge_node_joins import MergeNodeJoins
from trilogy.core.processing.nodes.merge_node_records import (
    LOGGER_PREFIX,
    _MergeSides,
    _SourceKeys,
)


def _limited(source: QueryDatasource) -> bool:
    return source.limit is not None


def _has_applied_condition(source: QueryDatasource | BuildDatasource) -> bool:
    """Whether a condition dropped some of its rows. One under a set it only
    tests membership in restricts the set, and is not wired until late."""
    if isinstance(source, QueryDatasource):
        return bool(source.condition) or any(
            _has_applied_condition(parent)
            for parent in source.datasources
            if not feeds_only_existence(parent, source)
        )
    # a `complete where` binding holds only the rows its clause selects
    return bool(source.where or source.non_partial_for)


def deduplicate_nodes(
    merged: dict[str, QueryDatasource],
    logging_prefix: str,
    environment: BuildEnvironment,
) -> tuple[bool, dict[str, QueryDatasource], dict[str, str]]:
    """Drop one parent another binds completely; `removed` maps it to the
    parent that subsumes it."""
    duplicates = False
    removed: dict[str, str] = {}
    set_map: dict[str, set[str]] = {}
    all_map: dict[str, set[str]] = {}
    for k, v in merged.items():
        # A parent that hides a concept does not supply it downstream, so it
        # must not shadow another parent that exposes the same concept.
        hidden = set(v.hidden_concepts)
        # a rowset's concept may live in a different environment
        exposed = [
            (
                (environment.concepts.get(x.address) or x).address,
                x in v.partial_concepts,
            )
            for x in v.output_concepts
            if x.address not in hidden
        ]
        set_map[k] = {address for address, partial in exposed if not partial}
        all_map[k] = {address for address, _ in exposed}
    for k1, v1 in set_map.items():
        found = False
        for k2, v2 in set_map.items():
            if k1 == k2:
                continue
            # k1 is redundant when k2 binds everything it exposes, its complete
            # bindings complete; a partial binding k2 lacks is a side k1 supplies.
            if (
                v1.issubset(v2)
                and all_map[k1].issubset(all_map[k2])
                and merged[k1].grain.issubset(merged[k2].grain)
                and not _has_applied_condition(merged[k2])
                and not _has_applied_condition(merged[k1])
                # a region domain's rows are the region's, whatever it projects
                and held_region_spans(merged[k1]) <= held_region_spans(merged[k2])
                # a row-limited source is a proper row subset, never
                # interchangeable with a superset source
                and not _limited(merged[k1])
                and not _limited(merged[k2])
            ):
                og = merged[k1]
                subset_to = merged[k2]
                logger.info(
                    f"{logging_prefix}{LOGGER_PREFIX} extraneous parent node that is subset of another parent node {og.grain.issubset(subset_to.grain)} {og.grain.components} {subset_to.grain.components}"
                )
                merged = {k: v for k, v in merged.items() if k != k1}
                removed[k1] = k2
                duplicates = True
                found = True
                break
        if found:
            break

    return duplicates, merged, removed


def deduplicate_nodes_and_joins(
    joins: list[NodeJoin] | None,
    merged: dict[str, QueryDatasource],
    logging_prefix: str,
    environment: BuildEnvironment,
) -> tuple[
    list[NodeJoin] | None,
    dict[str, QueryDatasource],
    dict[str, str],
]:
    """Also returns each folded parent's survivor, followed through later folds."""
    folded: dict[str, str] = {}
    duplicates = True
    while duplicates:
        duplicates, merged, removed = deduplicate_nodes(
            merged, logging_prefix, environment=environment
        )
        folded = {k: removed.get(v, v) for k, v in folded.items()} | removed
        if joins is not None:
            joins = [
                j
                for j in joins
                if all(
                    side.resolve().identifier not in removed
                    for side in (j.left, j.right)
                    if side is not None
                )
            ]
    return joins, merged, folded


def _held_groups(
    held: frozenset[str] | None,
    parent: StrategyNode,
    planned: PlannedPairs | None,
    existence_only: bool,
) -> frozenset[str] | None:
    """What a merged source holds once `parent` is merged into it. A set read
    only as a subselect holds no rows of the merge, so it adds no group."""
    if existence_only:
        return held
    side = planned.sides.get(id(parent)) if planned is not None else None
    return None if held is None or side is None else held | side


def _credit_folded(
    held: dict[str, frozenset[str] | None], folded: dict[str, str]
) -> dict[str, frozenset[str] | None]:
    """A parent folded away as redundant is bound completely by its survivor,
    so the survivor stands for its groups too."""
    out = {key: groups for key, groups in held.items() if key not in folded}
    for gone, survivor in folded.items():
        mine, theirs = out[survivor], held[gone]
        out[survivor] = None if mine is None or theirs is None else mine | theirs
    return out


def _planned_source_pairs(
    merged: dict[str, QueryDatasource],
    held: dict[str, frozenset[str] | None],
    planned: PlannedPairs | None,
) -> dict[frozenset[str], frozenset[str]] | None:
    """What each two joined sources may pair on, by identifier. Every joined
    source holds planned groups: one the plan does not name is a planner bug.
    An existence-only source is no side: it is read as a subselect, never
    paired."""
    if planned is None:
        return None
    unattributed = sorted(key for key in merged if not held[key])
    if len(merged) > 1 and unattributed:
        raise ValueError(
            f"Merge sources {unattributed} hold no planned group, so their "
            "join keys are unplanned. This is a planner bug."
        )
    grains = {
        key: (
            frozenset(source.grain.components)
            if (held[key] or frozenset()) & planned.grain_paired
            else frozenset()
        )
        for key, source in merged.items()
    }
    out: dict[frozenset[str], frozenset[str]] = {}
    keys = sorted(merged)
    for i, left in enumerate(keys):
        for right in keys[i + 1 :]:
            out[frozenset({merged[left].identifier, merged[right].identifier})] = (
                planned.between(held[left] or frozenset(), held[right] or frozenset())
                | grains[left]
                | grains[right]
            )
    return out


def _supplied_elsewhere(
    source: QueryDatasource,
    sources: Iterable[QueryDatasource],
) -> set[str]:
    return {
        c.address
        for other in sources
        if other is not source
        for c in other.output_concepts
    }


def _planned_source_ranks(
    merged: Iterable[str],
    held: dict[str, frozenset[str] | None],
    planned: PlannedPairs | None,
) -> dict[str, int]:
    """Where each merged source comes in the plan's order, by identifier."""
    if planned is None:
        return {}
    return {key: planned.rank(held[key] or frozenset()) for key in merged}


class MergeNodeSides(MergeNodeJoins):
    """A merge's sides: its parents deduplicated, existence-only parents set
    aside, and a merge of one side dropped."""

    def _existence_only(
        self,
        source: QueryDatasource,
        merge_outputs: set[str],
        elsewhere: set[str],
    ) -> bool:
        """`source` only feeds this merge's memberships: every row output it
        provides is an existence concept. Incidental extra columns must not
        promote it to a joined row source: it has no join key, only a
        subselect, and would dangle in the FROM.

        A coalescing (union/full) key the feeder exposes only as the KEY of
        its own semijoin probe is likewise incidental: the feeder reaches its
        rows through the EXISTS subselect, not a row join. A feeder exposing
        OTHER coalescing keys is a real bridge row source and stays a join
        candidate. So is the column a filtered set is drawn from (`city` of
        `city ? c`): a feeder grouped on it holds the set, not rows. And a
        column the set's own condition reads, when another source of the
        merge supplies it: the feeder's copy holds only the kept rows."""
        existence = {c.address for c in self.existence_concepts}
        out_addrs = {y.address for y in source.output_concepts}
        provided = out_addrs & existence
        if not provided:
            return False
        sets = [
            c.lineage
            for c in self.existence_concepts
            if c.address in provided and isinstance(c.lineage, BuildFilterItem)
        ]
        existence |= {
            s.content.address for s in sets if isinstance(s.content, BuildConcept)
        }
        existence |= {
            a.address for s in sets for a in s.where.concept_arguments
        } & elsewhere
        coalescing = self.environment.domain_graph.coalescing_relation_members()
        probe_keys = {
            k
            for c in self.existence_concepts
            if c.address in provided
            for k in (c.keys or set())
            if k in coalescing
        }
        return all(
            a in existence or a in probe_keys for a in out_addrs if a in merge_outputs
        )

    def _merge_sides(self) -> _MergeSides | QueryDatasource:
        """The deduplicated sources and how they pair, or the parent that
        already answers this merge."""
        parent_sources: list[QueryDatasource] = [p.resolve() for p in self.parents]
        final_joins: list[NodeJoin] | None = self.node_joins
        # a condition's row argument is read by the row stream like an output
        merge_output_addresses = {c.address for c in self.output_concepts} | (
            {c.address for c in self.conditions.row_arguments}
            if self.conditions
            else set()
        )
        merged, held, keys = self._merged_sources(
            parent_sources, merge_output_addresses
        )

        # drop redundant sources, unless every parent is a deliberate side of a
        # coalescing relation
        if not self.preserve_parents:
            final_joins, merged, folded = deduplicate_nodes_and_joins(
                final_joins, merged, self.logging_prefix, self.environment
            )
            held = _credit_folded(held, folded)
        final_datasets: list[QueryDatasource] = sorted(
            merged.values(), key=lambda source: source.identifier
        )
        existence_final = [
            x
            for x in final_datasets
            if self._existence_only(
                x, merge_output_addresses, _supplied_elsewhere(x, final_datasets)
            )
        ]
        joined_sources = {
            k: v for k, v in merged.items() if all(v is not x for x in existence_final)
        }
        planned_pairs = _planned_source_pairs(joined_sources, held, self.planned_pairs)
        side_ranks = {
            merged[k].identifier: rank
            for k, rank in _planned_source_ranks(
                joined_sources, held, self.planned_pairs
            ).items()
        }
        # ``force_group is True`` means this merge exists to regroup its finer
        # parent to the output grain; returning a parent that merely covers the
        # output columns would drop that group. ``preserve_parents`` marks a
        # multi-side assembly where a covering parent is one side's domain,
        # never good enough for the unified axis. Both skip the short-circuits.
        can_drop_merge = self.force_group is not True and not self.preserve_parents
        dropped = (
            self._dropped_merge(merged, list(joined_sources.values()))
            if can_drop_merge
            else None
        )
        if dropped is not None:
            return dropped
        return _MergeSides(
            final_joins,
            keys,
            final_datasets,
            existence_final,
            planned_pairs,
            side_ranks,
        )

    def _merged_sources(
        self, parent_sources: list[QueryDatasource], output_addresses: set[str]
    ) -> tuple[
        dict[str, QueryDatasource], dict[str, frozenset[str] | None], _SourceKeys
    ]:
        """Parents by source identifier, the planned groups each holds (None
        for rows no planned group's) and which are lookups, rows or gates. A
        source read for its own rows too (`sum(sum(x) by k) by *` under a WHERE
        testing `sum(x) by k`) is no gate."""
        merged: dict[str, QueryDatasource] = {}
        held: dict[str, frozenset[str] | None] = {}
        keys = _SourceKeys()
        read_for_rows: set[str] = set()
        for parent, source in zip(self.parents, parent_sources):
            elsewhere = _supplied_elsewhere(source, parent_sources)
            key = source.identifier
            (keys.lookups if id(parent) in self.lookups else keys.rows).add(key)
            (keys.gates if id(parent) in self.gates else read_for_rows).add(key)
            held[key] = _held_groups(
                held.get(key, frozenset()),
                parent,
                self.planned_pairs,
                self._existence_only(source, output_addresses, elsewhere),
            )
            if key in merged:
                logger.info(
                    f"{self.logging_prefix}{LOGGER_PREFIX} merging parent node with {source.identifier} into existing"
                )
                merged[key] = merged[key] + source
            else:
                merged[key] = source
        keys.gates -= read_for_rows
        return merged, held, keys

    def _dropped_merge(
        self,
        merged: dict[str, QueryDatasource],
        row_sources: list[QueryDatasource],
    ) -> QueryDatasource | None:
        """A parent that already answers this merge, which then drops. A set's
        filter restricts none of its rows."""
        if len(merged.keys()) == 1:
            final: QueryDatasource = next(iter(merged.values()))
            if (
                {c.address for c in final.output_concepts}
                == {c.address for c in self.output_concepts}
                and not self.conditions
                and not self.force_group
            ):
                logger.info(
                    f"{self.logging_prefix}{LOGGER_PREFIX} Merge node has only one parent with the same"
                    " outputs as this merge node, dropping merge node "
                )
                final.ordering = self.ordering
                return final

        for dataset in sorted(row_sources, key=lambda source: source.identifier):
            if any(
                other.identifier != dataset.identifier and _has_applied_condition(other)
                for other in row_sources
            ):
                continue
            withheld = {x.address for x in dataset.partial_concepts}
            output_set = {
                c.address for c in dataset.output_concepts if c.address not in withheld
            }
            if (
                all(c.address in output_set for c in self.all_concepts)
                and not self.conditions
                and not self.force_group
            ):
                logger.info(
                    f"{self.logging_prefix}{LOGGER_PREFIX} Merge node not required as parent node {dataset.source_type}"
                    f" has all required output properties with partial {[c.address for c in dataset.partial_concepts]}"
                    f" and self has no conditions ({self.conditions})"
                )
                dataset.ordering = self.ordering
                return dataset
        return None
