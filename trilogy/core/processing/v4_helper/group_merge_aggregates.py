"""Region aggregate parents of a merge, and the inline arguments they name."""

from dataclasses import dataclass
from dataclasses import replace as dc_replace

from trilogy.core.constants import ALL_ROWS_ADDRESS
from trilogy.core.enums import Derivation, JoinType, Purpose
from trilogy.core.models.build.concept import BuildConcept, BuildGrain
from trilogy.core.models.build.conditions import BoolExpr
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.build.functions import BuildAggregateWrapper, BuildFunction
from trilogy.core.models.build.naming import generate_concept_name
from trilogy.core.models.keyspace import Keyspace
from trilogy.core.processing.nodes import StrategyNode

from .constants import EdgeKind
from .edges import edge_kind
from .group_parts import ParentBuild, _GroupBuild, _project_basic_aggregate_inputs
from .group_premerge import _pre_merge_parents
from .models import GroupAttrs
from .planned_key_sides import _origin_group, _region_reads_by_side
from .region_reads import inline_arguments_taking_a_value, nameable


def _named_argument(argument: BuildFunction) -> BuildConcept:
    """A concept standing in for an inline aggregate argument, so the solid
    rows can carry its value through the join that pads them."""
    name = generate_concept_name(argument)
    return BuildConcept(
        name=name,
        canonical_name=name,
        datatype=argument.output_datatype,
        purpose=Purpose.PROPERTY,
        build_is_aggregate=False,
        derivation=Derivation.BASIC,
        lineage=argument,
        grain=BuildGrain(
            components={
                component
                for read in argument.concept_arguments
                if read.grain is not None
                for component in read.grain.components
            }
        ),
    )


def _name_inline_arguments(
    outputs: list[BuildConcept],
    primary_addrs: set[str],
    region_spans: frozenset[str],
    environment: BuildEnvironment,
) -> tuple[list[BuildConcept], frozenset[str]]:
    """Stand a concept in for each inline aggregate argument that takes a
    value on a padded row of a region joined on `region_spans` (`sum(coalesce(
    amount, 0))` under a ROLLUP the region's rows enter below), and return the
    rewritten outputs with the addresses named. `_project_basic_aggregate_inputs`
    then computes them on the solid rows, as it does a named argument."""
    keyspace = environment.span_scope.keyspace
    regions = keyspace.live_regions_within(region_spans)
    named: dict[int, BuildConcept] = {}
    rewritten: list[BuildConcept] = []
    for concept in outputs:
        if concept.address not in primary_addrs or not isinstance(
            concept.lineage, BuildAggregateWrapper
        ):
            rewritten.append(concept)
            continue
        taking = [
            argument
            for region in regions
            for argument in inline_arguments_taking_a_value(
                concept, region, keyspace, environment
            )
            if nameable(argument)
        ]
        if taking:
            for argument in taking:
                named.setdefault(id(argument), _named_argument(argument))
            function = dc_replace(
                concept.lineage.function,
                arguments=[
                    named.get(id(argument), argument)
                    for argument in concept.lineage.function.arguments
                ],
            )
            concept = dc_replace(
                concept, lineage=dc_replace(concept.lineage, function=function)
            )
        rewritten.append(concept)
    return rewritten, frozenset(c.address for c in named.values())


@dataclass(frozen=True)
class _ParentMerge:
    """What merging one group's parents reads: the node each parent came
    from (`origin`, grown as a region's projection is built), the outputs an
    input contract narrowed a parent to, and the request atoms its parents
    already applied."""

    gid: str
    ctx: _GroupBuild
    needed: set[str]
    carry_demands: dict[str, frozenset[str]]
    candidates: list[str]
    origin: dict[int, str]
    narrowed: dict[int, frozenset[str]]
    applied: BoolExpr | None


def _consumed(group: GroupAttrs) -> frozenset[str] | None:
    """What an aggregate reads of its parents: its inputs and outputs, its grain
    and what its own atoms test."""
    if group.derivation != Derivation.AGGREGATE:
        return None
    tested = {c.address for atom in group.condition_atoms for c in atom.row_arguments}
    return frozenset(
        {
            *group.input_concepts,
            *group.output_concepts,
            *group.grain_components,
            *tested,
        }
    )


def _pre_merge_group_parents(
    m: _ParentMerge,
    parents: list[StrategyNode],
    force_join_type: JoinType | None = None,
) -> list[StrategyNode]:
    """`_pre_merge_parents` over parents of the group `m` merges."""
    ctx = m.ctx
    a = ctx.attrs[m.gid]
    return _pre_merge_parents(
        parents,
        ctx.environment,
        _region_reads_by_side(ctx.group_graph, ctx.attrs, parents, m.origin),
        carry_demands=m.carry_demands,
        needed=m.needed,
        group_graph=ctx.group_graph,
        built=ctx.built,
        force_join_type=force_join_type,
        preexisting_conditions=m.applied,
        attrs=ctx.attrs,
        origin=m.origin,
        candidates=m.candidates,
        bridges=a.bridges,
        joined=a.joined_bridges,
        keying=a.keying_bridges,
        rendered=ctx.folds.rendered,
        narrowed=m.narrowed,
        consumed=_consumed(a),
    )


def _keyed_on_regions(
    grain: frozenset[str], spans: frozenset[str], keyspace: Keyspace
) -> bool:
    """A value by `grain` is one per row of the regions `spans` keep apart:
    each carries the keys, or it is one value for the whole statement."""
    keys = grain - {ALL_ROWS_ADDRESS}
    return bool(grain) and (
        keys <= spans
        or all(
            keyspace.carried_on(key, region)
            for region in keyspace.live_regions_within(spans)
            for key in keys
        )
    )


def _region_aggregate_parents(
    m: _ParentMerge,
    parent_builds: list[ParentBuild],
    parents: list[StrategyNode],
    reads: list[frozenset[str]],
    domains: list[StrategyNode],
    outputs: list[BuildConcept],
) -> tuple[list[StrategyNode], list[BuildConcept]]:
    """The parents of an aggregate evaluated OVER a region: its row-stream
    arguments are computed on the solid rows first, then the region's rows
    (`domains`) pad them. Returns them with the outputs, inline arguments
    named."""
    gid, ctx, origin = m.gid, m.ctx, m.origin
    group_edges, attrs, environment = ctx.group_edges, ctx.attrs, ctx.environment
    primary_addrs = set(attrs[gid].primary_members)

    # an aggregate evaluated OVER a region: its row-stream
    # arguments are computed on the solid rows first, then the
    # region's rows pad them.
    domain_spans: frozenset[str] = frozenset().union(*reads)
    # a condition feeder keyed on what the region carries (`count(return_id)
    # by item_sk = 0`, or `by brand`) is a value per member of the region: it
    # joins the united rows, not the solid stream, or a member the solid
    # stream lacks (an item with returns and no sale) is padded
    # past it and reads its count as 0. So does one value for the
    # whole statement (`avg(bal) by *`), NULL on a padded row when
    # it rides the solid stream
    feeders = [
        p
        for p, build in zip(parents, parent_builds)
        if p not in domains
        and edge_kind(group_edges, build.group_id, gid) == EdgeKind.CONSTRAINT
        and _keyed_on_regions(
            attrs[build.group_id].grain_components,
            domain_spans,
            environment.span_scope.keyspace,
        )
    ]
    solid_parents = [p for p in parents if p not in domains and p not in feeders]
    solid = _pre_merge_group_parents(m, solid_parents)
    outputs, named_arguments = _name_inline_arguments(
        outputs, primary_addrs, domain_spans, environment
    )
    projected = _project_basic_aggregate_inputs(
        outputs,
        primary_addrs,
        solid,
        ctx.folds.render(
            build.group_id
            for p, build in zip(parents, parent_builds)
            if p not in domains and p not in feeders
        ),
        environment,
        region_spans=domain_spans,
        named=named_arguments,
    )
    # the projection is a copy of one planned group's rows: it is
    # that group's side of the merge with the domain
    if len(solid) == 1 and (solid_gid := _origin_group(solid[0], origin)) is not None:
        origin.update((id(p), solid_gid) for p in projected)
    parents = projected + domains + feeders
    return parents, outputs
