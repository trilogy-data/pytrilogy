"""An aggregate's argument computed on the rows that name what it is a value
of. A line naming no supplier has no weight for `coalesce(weight, 1)` to
default, so the value is computed where every row holds the key, below the join
that pads it (`docs/grain_pin.md`)."""

from trilogy.constants import MagicConstants
from trilogy.core.constants import ALL_ROWS_ADDRESS
from trilogy.core.enums import ComparisonOperator, Derivation, JoinType
from trilogy.core.models.build.concept import BuildConcept, get_concept_arguments
from trilogy.core.models.build.condition_utility import where_of
from trilogy.core.models.build.conditions import BoolExpr, BuildComparison
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.build.functional_dependency import (
    strict_fd_determines_all,
)
from trilogy.core.models.build.functions import BuildFilterItem
from trilogy.core.models.build.null_reads import null_sensitive
from trilogy.core.processing.aggregate_rollup import sourced_function_arguments
from trilogy.core.processing.nodes import (
    GroupNode,
    MergeNode,
    SelectNode,
    StrategyNode,
)
from trilogy.core.processing.nodes.base_node import NodeJoin
from trilogy.utility import assume_unique

from .grain_contract import _filtered_rows
from .models import GroupAttrs
from .planned_key_widening import _widen_scan_chain, computes_for_every_member
from .projection import (
    iter_row_lineage,
    parent_output_addresses,
    row_lineage_arguments,
    shows_value,
    widen_projection,
)
from .strategy_common import _aggregate_row_preserving_inputs


def _null_keys(node: StrategyNode) -> dict[str, BuildConcept]:
    """The keys some row of `node` names no member of. A key declared nullable
    has NULL among its members."""
    return {
        c.address: c
        for c in node.copy().resolve().nullable_concepts
        if not c.is_nullable
    }


def _is_of(value: BuildConcept, key: str, environment: BuildEnvironment) -> bool:
    """`key`'s member fixes `value`. One that reads the row's own columns too
    (`coalesce(weight, qty)`), or whose other keys look `key` up (a tree's
    prediction, read by genus), has a value on a row naming no member."""
    keys = value.keys or set()
    return key in keys and strict_fd_determines_all(environment, {key}, keys)


def _groups_members(a: GroupAttrs, key: str, environment: BuildEnvironment) -> bool:
    """The group is `key`'s own, or all rows. One of another key (`by qty`)
    reads the default on its own rows."""
    grain = set(a.grain_components) - {ALL_ROWS_ADDRESS}
    return not grain or (
        key in grain and strict_fd_determines_all(environment, {key}, grain)
    )


def _content(value: BuildConcept) -> BuildConcept:
    """What a filter keeps rows of, NULL wherever its content is."""
    lineage = value.lineage
    if isinstance(lineage, BuildFilterItem) and isinstance(
        lineage.content, BuildConcept
    ):
        return lineage.content
    return value


def _defaulting_values(
    aggregate: BuildConcept, environment: BuildEnvironment
) -> list[BuildConcept]:
    """The row values `aggregate` reads that a join's padding would give a
    default: its arguments, or what one of them filters."""
    values = [
        _content(arg)
        for arg in _aggregate_row_preserving_inputs(
            aggregate, environment.partial_sources
        )
    ]
    return [v for v in values if v.derivation == Derivation.BASIC and null_sensitive(v)]


def _member_values(
    a: GroupAttrs,
    outputs: list[BuildConcept],
    primary_addrs: set[str],
    parent: StrategyNode,
    environment: BuildEnvironment,
) -> dict[str, tuple[BuildConcept, list[BuildConcept]]]:
    """Each defaulting value -> its keys NULL on some row of `parent`. A group
    keyed on the value shows its default, and reads what it shows."""
    grouped = [
        concept
        for key in a.grain_components
        if (concept := environment.concepts.get(key)) is not None
    ]
    values = {
        value.address: value
        for c in outputs
        if c.address in primary_addrs
        for value in _defaulting_values(c, environment)
        if not any(shows_value(key, value) for key in grouped)
    }
    if not values:
        return {}
    nullable = _null_keys(parent)
    out: dict[str, tuple[BuildConcept, list[BuildConcept]]] = {}
    for address, value in values.items():
        keys = [
            key
            for name, key in sorted(nullable.items())
            if _is_of(value, name, environment)
            and _groups_members(a, name, environment)
        ]
        if keys:
            out[address] = value, keys
    return out


def _keeps_rows(
    node: StrategyNode, value: BuildConcept, environment: BuildEnvironment
) -> bool:
    """`node`'s rows are its parents', joined, projected or deduplicated on what
    determines `value`, so `value` read off a parent changes none. A filter on
    `value` reads its default, which a parent's column would hide."""
    if node.conditions is not None and any(
        read.address == value.address
        for arg in node.conditions.row_arguments
        for read in iter_row_lineage(arg)
    ):
        return False
    if isinstance(node, GroupNode):
        outputs = {o.address for o in node.output_concepts}
        return outputs <= parent_output_addresses(node) and strict_fd_determines_all(
            environment, outputs, {value.address}
        )
    return isinstance(node, (MergeNode, SelectNode)) and not node.force_group


def _member_source(
    node: StrategyNode,
    value: BuildConcept,
    keys: set[str],
    environment: BuildEnvironment,
) -> tuple[int, ...] | None:
    """The path of parents from `node` to the source its rows read the members
    of `keys` off, where that computes `value` for every one of them."""
    if not _keeps_rows(node, value, environment):
        return None
    for i, arm in enumerate(node.parents):
        if computes_for_every_member(arm, value, keys):
            return (i,)
        below = _member_source(arm, value, keys, environment)
        if below is not None:
            return (i, *below)
    return None


def _read_from(
    node: StrategyNode, path: tuple[int, ...], value: BuildConcept
) -> StrategyNode:
    """`node` reading `value` off the source `path` leads to."""
    if not path:
        source = node.copy()
        widened = _widen_scan_chain(source, value)
        assert widened, f"{source} does not compute {value.address}"
        return source
    step, *rest = path
    parents = [
        _read_from(arm, tuple(rest), value) if i == step else _without(arm, value)
        for i, arm in enumerate(node.parents)
    ]
    read = node.copy()
    if isinstance(read, MergeNode):
        read.replace_parents(parents)
    else:
        read.parents = parents
    if not widen_projection(read, [value], input_candidates=[value]):
        read.rebuild_cache()
    return read


def _without(node: StrategyNode, *values: BuildConcept) -> StrategyNode:
    dropped = {value.address for value in values}
    kept = [o for o in node.output_concepts if o.address not in dropped]
    if len(kept) == len(node.output_concepts):
        return node
    node = node.copy()
    node.set_output_concepts(assume_unique(kept))
    return node


def _member_rows(
    parent: StrategyNode, keys: list[BuildConcept], environment: BuildEnvironment
) -> StrategyNode:
    """`parent`'s rows that name `keys`."""
    tests: list[BoolExpr] = [
        BuildComparison(
            left=key, right=MagicConstants.NULL, operator=ComparisonOperator.IS_NOT
        )
        for key in keys
    ]
    where = where_of(tests)
    assert where is not None
    return _filtered_rows([parent], where, environment)


def _filters_of(node: StrategyNode, value: BuildConcept) -> list[BuildConcept]:
    """What `node` already filtered `value` to, its default included."""
    return [
        o
        for o in node.output_concepts
        if o.address != value.address and _content(o).address == value.address
    ]


def _joined_to_members(
    parent: StrategyNode,
    named: StrategyNode,
    value: BuildConcept,
    keys: list[BuildConcept],
    environment: BuildEnvironment,
) -> StrategyNode:
    """`parent`'s rows, each joined to the `value` of the member it names, read
    off its `named` rows."""
    _widen_scan_chain(named, value)
    members = GroupNode(
        input_concepts=[*keys, value],
        output_concepts=[*keys, value],
        environment=environment,
        parents=[named],
        force_group=True,
    )
    filtered = _filters_of(parent, value)
    rows = _without(parent, value, *filtered)
    for read in (r for f in filtered for r in row_lineage_arguments(f)):
        if read.address != value.address:
            _widen_scan_chain(rows, read)
    return MergeNode(
        input_concepts=[*rows.output_concepts, value],
        output_concepts=[*rows.output_concepts, value, *filtered],
        environment=environment,
        parents=[rows, members],
        # stated, not inferred: a filter `members` applied (`value > 0`) held of
        # the default on a row naming none, which finds no match here
        node_joins=[
            NodeJoin(
                left=rows, right=members, join_type=JoinType.LEFT_OUTER, concepts=keys
            )
        ],
        # both sides hold the keys; only `rows` holds their NULL group
        preserve_parents=True,
    )


def _reads_absent_rows(
    a: GroupAttrs,
    outputs: list[BuildConcept],
    primary_addrs: set[str],
    keys: list[BuildConcept],
    environment: BuildEnvironment,
) -> bool:
    """The group needs the rows naming no member of `keys` too: it shows their
    NULL group, or counts something else on them."""
    return not set(a.grain_components) <= {ALL_ROWS_ADDRESS} or not all(
        _is_of(_content(read), key.address, environment)
        for c in outputs
        if c.address in primary_addrs
        for read in _aggregate_reads(c, environment)
        for key in keys
    )


def _on_member_rows(
    a: GroupAttrs,
    outputs: list[BuildConcept],
    primary_addrs: set[str],
    parents: list[StrategyNode],
    environment: BuildEnvironment,
) -> list[StrategyNode]:
    """An aggregate's parent with each value it reads computed where its key is
    not NULL. A source the plan joins that holds every member is those rows
    already; else they are the parent's own, under that test, and join back to
    the rest only where the group reads the rest."""
    if a.derivation != Derivation.AGGREGATE or len(parents) != 1:
        return parents
    parent = parents[0]
    for value, keys in _member_values(
        a, outputs, primary_addrs, parent, environment
    ).values():
        source = (
            None
            if _filters_of(parent, value)
            else _member_source(parent, value, {k.address for k in keys}, environment)
        )
        if source is not None:
            parent = _read_from(parent, source, value)
            continue
        named = _member_rows(parent, keys, environment)
        if _reads_absent_rows(a, outputs, primary_addrs, keys, environment):
            parent = _joined_to_members(parent, named, value, keys, environment)
        else:
            parent = named
    return [parent]


def _aggregate_reads(
    aggregate: BuildConcept, environment: BuildEnvironment
) -> list[BuildConcept]:
    return [
        read
        for arg in sourced_function_arguments(aggregate, environment.partial_sources)
        for read in get_concept_arguments(arg)
    ]
