"""Folds of one parent into another: a passthrough absorbed into a
row-preserving sibling that renders it, a constant-only parent folded
into a sibling, and a pure projection elided into its parent."""

from collections.abc import (
    Iterable,
    Mapping,
    Sequence,
)
from dataclasses import dataclass

from trilogy.core.enums import (
    Derivation,
)
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.condition_atoms import decompose_condition
from trilogy.core.models.build.conditions import BoolExpr
from trilogy.core.models.build.null_reads import null_sensitive
from trilogy.core.processing.nodes import (
    FilterNode,
    GroupNode,
    MergeNode,
    SelectNode,
    StrategyNode,
    WindowNode,
)
from trilogy.core.processing.nodes.base_node import (
    get_all_parent_partial,
)
from trilogy.utility import UniqueList

from .planned_key_widening import _widen_scan_chain
from .projection import (
    parent_output_addresses,
    renders_at,
    row_lineage_arguments,
    widen_projection,
)


def _fold_constant_parents(
    parents: list[StrategyNode],
    needed: set[str],
    folded: dict[int, set[str]] | None = None,
) -> list[StrategyNode]:
    """Fold a constant-only parent into a non-constant sibling instead of
    cross-joining it ON 1=1. A constant is a literal rendered inline, valid in
    any projection, so its needed constants are appended to a sibling's outputs
    and the constant scan is dropped. Constants not in `needed` (the `by
    all_rows` grand-total marker) are just dropped. `folded` records what each
    sibling took on: a column it holds that no group of its own states."""
    if len(parents) <= 1:
        return parents
    targets = [p for p in parents if not _is_constant_only(p)]
    if not targets:
        return parents
    target = targets[0]
    dropped: set[int] = set()
    for p in parents:
        if not _is_constant_only(p):
            continue
        keep = [c for c in p.output_concepts if c.address in needed]
        if keep:
            widen_projection(target, keep)
            if folded is not None:
                folded.setdefault(id(target), set()).update(c.address for c in keep)
        dropped.add(id(p))
    return [p for p in parents if id(p) not in dropped]


def _literals_only(node: StrategyNode) -> bool:
    return bool(node.output_concepts) and all(
        c.derivation == Derivation.CONSTANT for c in node.output_concepts
    )


def _is_constant_only(node: StrategyNode) -> bool:
    """Literals alone, on a row no WHERE decides."""
    return _literals_only(node) and not _filtered(node)


def _is_gate(node: StrategyNode) -> bool:
    """Literals on a row a WHERE keeps or not: all it gives is that row."""
    return _literals_only(node) and _filtered(node)


def _filtered(node: StrategyNode) -> bool:
    return node.conditions is not None or any(_filtered(p) for p in node.parents)


def _same_relation(left: StrategyNode, right: StrategyNode) -> bool:
    """Both nodes resolve to the same QueryDatasource, i.e. they render as one
    CTE. Resolution is cached on the node and happens anyway downstream."""
    return left.resolve().identifier == right.resolve().identifier


def _derives_from(node: StrategyNode, other: StrategyNode) -> bool:
    """True when `other` is the relation `node` was built on top of."""
    stack = list(node.parents)
    seen: set[int] = set()
    while stack:
        current = stack.pop()
        if id(current) in seen:
            continue
        seen.add(id(current))
        if current is other or _same_relation(current, other):
            return True
        stack.extend(current.parents)
    return False


def _is_row_preserving_filter(node: StrategyNode) -> bool:
    """A virt-filter projection: CASE-WHEN columns over its parents with no
    row-reducing WHERE or semijoin, so it emits exactly its parents' rows."""
    return (
        isinstance(node, FilterNode)
        and node.conditions is None
        and not node.existence_concepts
    )


def _merges_coalesced_sides(node: StrategyNode) -> bool:
    """A merge pairing the sides of a `union`/`full` relation holds every side's
    rows: no single sibling's rows render it (`union join ticket = rs.t` keeps
    the tickets the rowset never saw)."""
    if not isinstance(node, MergeNode) or len(node.parents) < 2:
        return False
    coalescing = node.environment.domain_graph.coalescing_relation_members()
    return any(o.address in coalescing for o in node.output_concepts)


def _relation_atoms(node: StrategyNode) -> list[BoolExpr]:
    """The atoms a scan applies as its datasource's own declared `where`: the
    relation's definition, which every scan of that datasource reads under,
    not a filter the scan imposes on a consumer's rows."""
    if (
        not isinstance(node, SelectNode)
        or node.datasource is None
        or node.datasource.where is None
    ):
        return []
    return list(decompose_condition(node.datasource.where.conditional))


def _rows_passed(
    node: StrategyNode,
    condition: BoolExpr | None,
    relation: list[BoolExpr] | None = None,
) -> bool:
    """Every atom of `condition` is one `node` applies or already holds, or an
    atom of `relation` (a scan's own declared `where`, see `_relation_atoms`)."""
    if condition is None:
        return True
    applied = [
        atom
        for clause in (node.conditions, node.preexisting_conditions)
        if clause is not None
        for atom in decompose_condition(clause)
    ] + (relation or [])
    return all(atom in applied for atom in decompose_condition(condition))


def _renders_no_less_completely(b: StrategyNode, a: StrategyNode) -> bool:
    """`b` may stand in for `a` only where every column `a` holds complete stays
    complete read off `b`'s parents. Read off a member declared a subset of it
    (`subset join buyers.id = id` renders `id` from `buyers.id`) a column is
    only as complete as the subset, and a sibling holding it partial cannot
    stand in for a complete binding."""
    would_be_partial = {
        c.address
        for c in get_all_parent_partial(a.output_concepts, b.parents, b.environment)
    }
    return not any(
        o.address in would_be_partial and o.address not in a.partial_lcl
        for o in a.output_concepts
    )


def _crosses_unsourced_barrier(
    concept: BuildConcept, available: set[str], seen: set[str] | None = None
) -> bool:
    """Deriving `concept` off `available` would recompute an aggregate's
    inner expression per row (the bare CASE, silently dropping the `avg()`),
    or a window over the deriving node's rows instead of its own."""
    if concept.address in available:
        return False
    seen = seen or set()
    if concept.address in seen:
        return False
    seen.add(concept.address)
    if concept.derivation in (Derivation.AGGREGATE, Derivation.WINDOW):
        return True
    return any(
        _crosses_unsourced_barrier(arg, available, seen)
        for arg in row_lineage_arguments(concept)
    )


def _hosts_folds(b: StrategyNode) -> bool:
    return isinstance(b, SelectNode) and not b.force_group and b.limit is None


@dataclass(frozen=True)
class _FoldHost:
    """A plain projection other parents may fold into: what its parents make
    available, the `union join` members and the regions it reads."""

    node: StrategyNode
    available: set[str]
    coalescing: set[str]
    regions: frozenset[str]


def _fold_host(b: StrategyNode, reads: Mapping[int, frozenset[str]]) -> _FoldHost:
    available = parent_output_addresses(b)
    coalescing = b.environment.domain_graph.coalescing_relation_members()
    return _FoldHost(b, available, coalescing, reads[id(b)])


def _is_row_shape_barrier(a: StrategyNode, b: StrategyNode) -> bool:
    """Never dissolve a row-shape barrier into a row sibling. Foldable: a
    SelectNode or non-grouping MergeNode whose WHERE, if any, `b`'s rows
    already passed, or a row-preserving FilterNode (a CASE-WHEN virt-filter
    with no row-reducing WHERE or semijoin)."""
    return (
        a.force_group
        or a.limit is not None
        or _is_gate(a)
        or not _rows_passed(b, a.conditions, _relation_atoms(a))
        or not (isinstance(a, (SelectNode, MergeNode)) or _is_row_preserving_filter(a))
    )


def _host_renders(host: _FoldHost, a: StrategyNode) -> bool:
    # A `union join` mate answers for the member only on its own side's rows:
    # the other side's keys are what `a` contributes.
    if any(
        o.address in host.coalescing and o.address not in host.available
        for o in a.output_concepts
    ):
        return False
    if any(_crosses_unsourced_barrier(o, host.available) for o in a.output_concepts):
        return False
    if not all(renders_at(host.node, o, host.available) for o in a.output_concepts):
        return False
    return _renders_no_less_completely(host.node, a)


def _folds_into(
    a: StrategyNode,
    host: _FoldHost,
    reads: Mapping[int, frozenset[str]],
    coalesced_merges: set[int],
    dropped: set[int],
) -> bool:
    if a is host.node or id(a) in dropped or not a.output_concepts:
        return False
    if reads[id(a)] != host.regions or _is_row_shape_barrier(a, host.node):
        return False
    if any(
        o.derivation == Derivation.ROWSET for o in host.node.output_concepts
    ) and any(o.derivation != Derivation.ROWSET for o in a.output_concepts):
        return False
    return id(a) not in coalesced_merges and _host_renders(host, a)


def _projects_every_row(b: StrategyNode) -> bool:
    """A step over one parent holding each of its rows: a projection, a window,
    or a grouping by the key its rows already stand at."""
    if (
        len(b.parents) != 1
        or b.conditions is not None
        or b.limit is not None
        or b.existence_concepts
    ):
        return False
    if isinstance(b, GroupNode):
        grain = b.parents[0].resolve().grain.components
        return bool(grain) and grain <= {o.address for o in b.output_concepts}
    return isinstance(b, (SelectNode, WindowNode)) and not b.force_group


def _carries(node: StrategyNode, concepts: Iterable[BuildConcept]) -> bool:
    held = {o.address for o in node.usable_outputs}
    return all(
        c.address in held
        or c.derivation == Derivation.CONSTANT
        or _widen_scan_chain(node, c)
        for c in concepts
    )


def _reads_own_rows(b: StrategyNode, a: StrategyNode) -> bool:
    """`b` is moved onto `a`, the relation it already reads, and takes its
    columns."""
    if not _same_relation(b.parents[0], a) or not _carries(a, b.input_concepts):
        return False
    b.parents = [a]
    widen_projection(
        b,
        a.usable_outputs,
        input_candidates=a.usable_outputs,
        available_addresses={o.address for o in a.usable_outputs},
    )
    return True


def _computed_on(b: StrategyNode, a: StrategyNode) -> bool:
    """`a` joins the relation the plain projection `b` reads, at its grain, and
    takes `b`'s columns: read off a padded row they could take a value there
    `b` never gave."""
    return (
        isinstance(b, SelectNode)
        and _derives_from(a, b.parents[0])
        and a.resolve().grain == b.resolve().grain
        and not any(null_sensitive(o) for o in b.output_concepts)
        and _carries(a, b.output_concepts)
    )


def _fold_into_own_projection(
    parents: list[StrategyNode],
    reads: Sequence[frozenset[str]],
    absorbed: dict[int, list[StrategyNode]],
) -> list[StrategyNode]:
    """Keep one of two parents reading the same rows: a projection or window
    takes the columns of the relation it reads (`height` beside
    `lag(height)`, both off one join), and a relation the columns a projection
    of its own scan holds (`tag as label` beside `tree_form`). Run once each
    parent carries its planned keys: the survivor pairs on both's."""
    regions = {id(p): read for p, read in zip(parents, reads, strict=True)}
    dropped: set[int] = set()
    # a relation gathers its projections before a window takes it over
    for keeps_relation in (True, False):
        for b in parents:
            if id(b) in dropped or not _projects_every_row(b):
                continue
            for a in parents:
                if a is b or id(a) in dropped or regions[id(a)] != regions[id(b)]:
                    continue
                if not (
                    _computed_on(b, a) if keeps_relation else _reads_own_rows(b, a)
                ):
                    continue
                kept, gone = (a, b) if keeps_relation else (b, a)
                dropped.add(id(gone))
                absorbed.setdefault(id(kept), []).extend(
                    [gone, *absorbed.get(id(gone), [])]
                )
                break
    return [p for p in parents if id(p) not in dropped]


def _fold_passthrough_parents(
    parents: list[StrategyNode],
    reads: Mapping[int, frozenset[str]],
    absorbed: dict[int, list[StrategyNode]] | None = None,
) -> list[StrategyNode]:
    """Absorb a parent into a row-preserving sibling that can render it;
    `absorbed` takes each survivor's absorbed parents, by the survivor's id.
    Only parents reading the same regions fold, as `reads` states them off
    their groups (`_region_reads_by_side`).

    When a plain projection B (a non-grouping SelectNode) can render every one
    of another parent A's outputs from B's own source (each output is either
    directly available off B's parents or derivable from columns that are), B
    takes A's columns and A is dropped, instead of cross-joining two views of
    the same scan on `1=1`.

    A real row-shape barrier A is never dissolved: its rows are an aggregate,
    window, or row-reducing semijoin, not a row-wise re-derivable projection. A
    finer-grain sibling can spuriously look able to "render" a global
    aggregate's output by recomputing the aggregate's inner expression (the
    bare CASE, silently dropping the `avg()`). Only a row-preserving
    contributor is foldable: a SelectNode or plain (non-grouping) MergeNode
    such as a multi-table root scan, whose WHERE B's rows already passed, or a
    virt-filter FilterNode (a CASE-WHEN projection with no row-reducing
    WHERE/semijoin).

    Widen B's OUTPUT with A's outputs and B's INPUT with A's inputs (the source
    columns A consumed). `resolve_concept_map` then sources a passthrough from
    the parent (it's an input) and derives the rest inline from those inputs."""

    dropped: set[int] = set()
    coalesced_merges = {id(a) for a in parents if _merges_coalesced_sides(a)}
    for b in parents:
        if id(b) in dropped or not _hosts_folds(b):
            continue
        host = _fold_host(b, reads)
        for a in parents:
            if not _folds_into(a, host, reads, coalesced_merges, dropped):
                continue
            widen_projection(
                b,
                a.output_concepts,
                input_candidates=[*a.input_concepts, *a.output_concepts],
                available_addresses=host.available,
            )
            dropped.add(id(a))
            if absorbed is not None:
                absorbed.setdefault(id(b), []).append(a)
    return [p for p in parents if id(p) not in dropped]


def _elide_single_parent_passthrough(node: StrategyNode) -> StrategyNode:
    """Collapse one level of pure projection into its parent. Called both as a
    group's node is published (consumers copy from `built`, so the shape they
    see is the shape they plan against) and bottom-up over the assembled tree
    by `_elide_passthrough_tree` for the passthroughs post-publication mutation
    creates. Neither call site subsumes the other."""
    if not isinstance(node, SelectNode):
        return node
    if (
        node.datasource is not None
        or len(node.parents) != 1
        or node.conditions is not None
        or node.preexisting_conditions is not None
        or node.ordering is not None
        or node.limit is not None
        or node.existence_concepts
        or node.force_group
    ):
        return node
    parent = node.parents[0]
    # A UNION output is rendered by member-substitution from sibling columns of
    # the parent scan; collapsing the projection into the scan drops those
    # member columns (set_output_concepts keeps only the union outputs) and the
    # union concept then renders as a bare, undefined column.
    if any(c.derivation == Derivation.UNION for c in node.output_concepts):
        return node
    visible = {concept.address for concept in parent.usable_outputs}
    if not node.output_concepts:
        return node
    if any(concept.address not in visible for concept in node.output_concepts):
        return node
    if any(concept.address not in visible for concept in node.input_concepts):
        return node
    collapsed = parent.copy()
    collapsed.set_output_concepts(UniqueList(node.output_concepts), rebuild=False)
    collapsed.hidden_concepts = set(node.hidden_concepts)
    collapsed.partial_concepts = collapsed.derive_partials(list(node.partial_concepts))
    collapsed.nullable_concepts = list(node.nullable_concepts)
    collapsed.rollup_concepts = list(node.rollup_concepts)
    # the region contract is the projection's (a rowset boundary that is a
    # region's domain), not what it projects from
    collapsed.region_spans = node.region_spans
    # so does the group tag: the collapsed node is published as the group's
    if collapsed.origin_group is None:
        collapsed.origin_group = node.origin_group
    collapsed.resolution_cache = None
    return collapsed
