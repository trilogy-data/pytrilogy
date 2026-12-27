"""Hoist predicate-only inner joins from a child CTE to its shared parent CTE.

When several siblings read from a shared parent CTE and each applies the same
dim joins purely to filter rows via the same WHERE predicate, the dim joins and
predicate are evaluated once per sibling. Pushing the join and its predicate up
to the shared parent does that work once: ``JOIN dim WHERE dim.col = X`` acts
as an existence predicate on the FK column already on the parent, and the
siblings shrink to thin projections of it.

Safety constraints:

  - INNER join only (a LEFT join a bundled predicate forces INNER counts).
  - Right side at-grain (dim grain within the join keys), so no fan-out.
  - The dim concepts the join brings in are referenced only by the bundled
    predicates, nowhere else in the child.
  - All siblings of the parent already carry the same predicate, so the
    post-hoist row set matches every sibling's existing expectation.

Runs after InlineDatasource so it does not hoist work to a dim CTE that will
immediately disappear. When the child's dim has already been folded, the hoist
preserves that folded binding on the parent.
"""

from dataclasses import dataclass
from typing import cast

from trilogy.core.enums import JoinType, SourceType
from trilogy.core.models.build.condition_null_proofs import gather_non_null_proofs
from trilogy.core.models.build.condition_utility import (
    is_scalar_condition,
    membership_set_addresses,
)
from trilogy.core.models.build.conditions import BoolExpr, BuildConditional
from trilogy.core.models.build.datasource import BuildDatasource
from trilogy.core.models.build.functions import BuildWindowItem
from trilogy.core.models.execute.cte import CTE, DatasourceCTE, UnionCTE
from trilogy.core.models.execute.datasource import QueryDatasource
from trilogy.core.models.execute.joins import Join
from trilogy.core.models.execute.pairs import ConceptPair
from trilogy.core.models.execute.sources import UnnestJoin
from trilogy.core.optimizations.base_optimization import (
    MergedCTEMap,
    OptimizationRule,
)
from trilogy.core.optimizations.render_probe import cte_used_map
from trilogy.core.optimizations.utils import (
    add_datasource_sorted,
    append_condition,
    condition_contains_atom,
    datasource_providing,
    is_grouped_cte,
    output_addresses,
    strip_condition_atom,
)
from trilogy.utility import append_new, assume_unique

HOISTABLE_JOIN_TYPES = {JoinType.INNER, JoinType.LEFT_OUTER}


def _datasource_matches(
    left: object,
    right: QueryDatasource | BuildDatasource,
) -> bool:
    if not isinstance(left, (QueryDatasource, BuildDatasource)):
        return False
    if left.identifier == right.identifier:
        return True
    left_base = left.base_datasource if isinstance(left, QueryDatasource) else None
    right_base = right.base_datasource if isinstance(right, QueryDatasource) else None
    if left_base is not None and left_base is right:
        return True
    if right_base is not None and right_base is left:
        return True
    return left_base is not None and left_base is right_base


def _joins_datasource(
    join: Join | UnnestJoin, datasource: QueryDatasource | BuildDatasource
) -> bool:
    return isinstance(join, Join) and _datasource_matches(join.right.source, datasource)


@dataclass(frozen=True)
class _HoistTarget:
    """A parent a child's joins can hoist into: what it materializes, who
    else reads it and the child's predicates that may ride along."""

    parent: CTE
    materialized: set[str]
    siblings: list[CTE | UnionCTE]
    candidates: list


@dataclass(frozen=True)
class _Dim:
    """The dim a hoisted join reads, as the child renders it."""

    cte: CTE
    qds: QueryDatasource | BuildDatasource
    was_inlined: bool
    render_token: str
    tokens: set[str]


def _dim_of(cte: CTE, join: Join) -> _Dim:
    assert isinstance(join.right, CTE)
    dim_cte = join.right
    dim_qds: QueryDatasource | BuildDatasource = dim_cte.source
    dim_was_inlined = False
    if isinstance(dim_cte, DatasourceCTE) and cte.renders_inline(dim_cte):
        dim_was_inlined = True
        dim_qds = dim_cte.datasource
    # An inlined dim appears in cte.source_map under its folded datasource
    # identifier, not its CTE name; the cleanup below scrubs whichever
    # token occurs so nothing references a table no longer in the FROM.
    dim_render_token = cte.source_key_for(dim_cte)
    return _Dim(
        dim_cte,
        dim_qds,
        dim_was_inlined,
        dim_render_token,
        {dim_cte.name, dim_render_token},
    )


def _without_dim(sources: set, dim_qds: QueryDatasource | BuildDatasource) -> set:
    return {s for s in sources if not _datasource_matches(s, dim_qds)}


def _hoist_target(
    parent_cte: CTE, inverse_map: dict[str, list[CTE | UnionCTE]]
) -> tuple[set[str], list[CTE | UnionCTE]] | None:
    """The parent's materialized columns and its readers, or None when no
    join can hoist into it."""
    if parent_cte.condition and not is_scalar_condition(parent_cte.condition):
        return None
    # Hoisting a join+predicate into a row-limited parent filters before
    # the LIMIT, changing which rows fill it.
    if parent_cte.limit is not None:
        return None
    non_materialized = {k for k, v in parent_cte.source_map.items() if v == []}
    for x in parent_cte.output_columns:
        if x.address in non_materialized and isinstance(x.lineage, BuildWindowItem):
            return None
    materialized = {k for k, v in parent_cte.source_map.items() if v != []}
    siblings = inverse_map.get(parent_cte.name, [])
    if not siblings:
        return None
    if not is_grouped_cte(parent_cte):
        return None
    return materialized, siblings


def _child_joins(cte: CTE, parent_cte: CTE) -> list[Join]:
    return [
        j
        for j in cte.joins
        if isinstance(j, Join)
        and isinstance(j.right, CTE)
        and j.right.name != parent_cte.name
        and j.right.source is not parent_cte.source
    ]


def _reads(cte: CTE | UnionCTE, name: str) -> bool:
    return any(p.name == name or _reads(p, name) for p in cte.dependency_nodes())


def _join_shape_hoistable(
    cte: CTE, target: _HoistTarget, j: Join, parent_source_names: set[str]
) -> bool:
    """Whether the join itself can move: its type, its dim, its keys."""
    parent_cte = target.parent
    if j.join_type not in HOISTABLE_JOIN_TYPES:
        return False
    if j.right.name == parent_cte.name or j.right.source is parent_cte.source:
        return False
    if _reads(j.right, parent_cte.name):
        return False
    if j.right.name in parent_source_names or any(
        _datasource_matches(d, j.right.source) for d in parent_cte.source.datasources
    ):
        return False
    if not j.pairs:
        return False
    if j.has_predicate:
        return False
    # another join keyed off this dim would lose its left side
    if any(
        pair.node.name == j.right.name
        for other in cte.joins
        if isinstance(other, Join) and other is not j
        for pair in other.pairs or []
    ):
        return False
    join_keys_left = {p.left.address for p in j.pairs or []}
    join_keys_right = {p.right.address for p in j.pairs or []}
    if not join_keys_left.issubset(target.materialized):
        return False
    # the predicate filters the child's rows only through the side its
    # keys are read off: a parent that merely consumes them (a total
    # over them) is not that side
    if not join_keys_left <= output_addresses(parent_cte) or any(
        p.node is not None and p.node.name != parent_cte.name for p in j.pairs
    ):
        return False
    dim_grain = set(j.right.grain.components)
    return not (dim_grain and not dim_grain.issubset(join_keys_right))


def _bundled_candidates(
    target: _HoistTarget, filter_concepts: set[str]
) -> tuple[list, list] | None:
    """The candidates to push onto the parent and those it already carries
    (hoisted via a sibling, only stripped from the child), or None when a
    candidate over the dim cannot move."""
    parent_cte = target.parent
    to_push: list = []
    to_strip_only: list = []
    for cand in target.candidates:
        cand_args = {x.address for x in cand.row_arguments}
        if not (cand_args & filter_concepts):
            continue
        if not cand_args.issubset(filter_concepts | target.materialized):
            return None
        already_on_parent = condition_contains_atom(cand, parent_cte.condition)
        if already_on_parent:
            to_strip_only.append(cand)
            continue
        # The candidate must apply to all siblings, on each sibling's
        # own condition or already pushed up to the parent.
        if not all(
            condition_contains_atom(cand, s.condition)
            or condition_contains_atom(cand, parent_cte.condition)
            for s in target.siblings
        ):
            return None
        to_push.append(cand)
    return to_push, to_strip_only


def _visible_dim_columns(dim_cte: CTE) -> list:
    # a column the dim hides is no column of its rendered rows
    return [
        c for c in dim_cte.output_columns if c.address not in dim_cte.hidden_concepts
    ]


def _strip_dim_filters(cte: CTE, dim: _Dim, join: Join) -> None:
    """Drop the join from the child, and the filter-only concepts the dim
    brought in; join keys remain because cte may still need them from the
    FK side."""
    cte.joins.remove(join)
    join_keys_right = {p.right.address for p in (join.pairs or [])}
    dim_filter_addresses = {c.address for c in dim.cte.output_columns} - join_keys_right
    still_referenced = any(_joins_datasource(j, dim.qds) for j in cte.joins)
    if not still_referenced and dim.qds in cte.source.datasources:
        cte.source.datasources = [
            d for d in cte.source.datasources if d.identifier != dim.qds.identifier
        ]
    for addr in dim_filter_addresses:
        qds_sources = cte.source.source_map.get(addr)
        if qds_sources is not None:
            qds_sources = _without_dim(qds_sources, dim.qds)
            if not qds_sources:
                del cte.source.source_map[addr]
            else:
                cte.source.source_map[addr] = qds_sources
    cte.source.input_concepts = assume_unique(
        [c for c in cte.source.input_concepts if c.address not in dim_filter_addresses]
    )
    for addr in dim_filter_addresses:
        cte.source_map.pop(addr, None)


def _redirect_join_keys(cte: CTE, dim: _Dim, join: Join, join_type: JoinType) -> None:
    # Join keys in cte.source_map that pointed to the dim redirect to the
    # FK source (the original pair.node), or cte renders `dim_cte.col` for a
    # dim no longer in its FROM. The FK (left) key always redirects. The
    # dim (right) key only renders identically to the FK after an INNER
    # join; a scoped join onto a rowset carries that key forward as cte's
    # own output, so it redirects too and get_alias resolves it via the FK
    # source's pseudonym.
    for pair in join.pairs or []:
        redirect_addrs = [pair.left.address]
        if join_type == JoinType.INNER and pair.right.address != pair.left.address:
            redirect_addrs.append(pair.right.address)
        for addr in redirect_addrs:
            rendering_sources = cte.source_map.get(addr)
            if not rendering_sources or not dim.tokens.intersection(rendering_sources):
                continue
            new_sources = [s for s in rendering_sources if s not in dim.tokens]
            if pair.node is not None and pair.node.name not in new_sources:
                new_sources.append(pair.node.name)
            cte.source_map[addr] = new_sources
            qds_set = cte.source.source_map.get(addr)
            if qds_set is not None:
                qds_set = _without_dim(qds_set, dim.qds)
                if not qds_set:
                    cte.source.source_map[addr] = {pair.node.source}
                else:
                    cte.source.source_map[addr] = qds_set


def _drop_unused_dim(cte: CTE, dim: _Dim) -> None:
    still_used = any(
        isinstance(jj, Join)
        and isinstance(jj.right, CTE)
        and jj.right.name == dim.cte.name
        for jj in cte.joins
    )
    if still_used:
        return
    cte.parent_ctes = assume_unique(
        [p for p in cte.dependency_nodes() if p.name != dim.cte.name]
    )
    # A folded dim with no remaining join is gone from the FROM: drop
    # it from inlined_parents and purge its dangling token from any
    # leftover source_map entries.
    if dim.was_inlined:
        cte.inlined_parents = [p for p in cte.inlined_parents if p.name != dim.cte.name]
        for addr, srcs in list(cte.source_map.items()):
            if isinstance(srcs, list) and dim.render_token in srcs:
                cte.source_map[addr] = [s for s in srcs if s != dim.render_token]


class JoinHoist(OptimizationRule):
    def __init__(self, *args, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self.complete: dict[str, bool] = {}

    def _find_left_base_cte(
        self, parent_cte: CTE, fk_addresses: set[str]
    ) -> CTE | UnionCTE | None:
        """Find which dependency provides the FK columns for the hoisted join."""
        for p in parent_cte.dependency_nodes(include_inlined=True):
            if isinstance(p, (CTE, UnionCTE)) and fk_addresses.issubset(
                output_addresses(p)
            ):
                return p
        return None

    def _find_left_base_join_cte(
        self,
        parent_cte: CTE,
        left_base_ds: QueryDatasource | BuildDatasource,
        fk_addresses: set[str],
    ) -> tuple[CTE | UnionCTE | None, bool]:
        left_base_cte = self._find_left_base_cte(parent_cte, fk_addresses)
        if left_base_cte is not None:
            return left_base_cte, False
        if isinstance(left_base_ds, BuildDatasource):
            return CTE.from_datasource(left_base_ds), True
        return None, False

    def _candidates(self, cte: CTE) -> list:
        if not cte.condition:
            return []
        if isinstance(cte.condition, BuildConditional):
            return cte.condition.decompose()
        return [cte.condition]

    def _collect_referenced_addresses_excluding(
        self, cte: CTE, exclude_candidates: list, join: Join
    ) -> set[str]:
        """Addresses cte still consumes from any parent after the bundled
        candidates and the hoisted join are hypothetically removed.

        Renders cte so the check follows alias/lineage chains a shallow scan
        of ``output_columns`` would miss. The bundled candidates are
        temporarily stripped from ``cte.condition`` so their own references
        are not counted as needed elsewhere. The join goes too: with it, a
        filter's CASE reads as elided because the dim holds its predicate
        (`filter_case_elided`), a proof the hoist takes away.
        """
        original_condition = cte.condition
        original_joins = cte.joins
        original_parents = cte.parent_ctes
        stripped_condition = original_condition
        for cand in exclude_candidates:
            stripped_condition = strip_condition_atom(stripped_condition, cand)
        cte.condition = stripped_condition
        cte.joins = [j for j in original_joins if j is not join]
        cte.parent_ctes = assume_unique(
            [p for p in original_parents if p.name != join.right.name]
        )
        try:
            used_map = cte_used_map(cte)
        finally:
            cte.condition = original_condition
            cte.joins = original_joins
            cte.parent_ctes = original_parents
        referenced: set[str] = set()
        for addrs in used_map.values():
            referenced.update(addrs)
        # Outputs do not show up in cte's own used_map but still have to be
        # projected, so they pin source_map entries.
        referenced.update(c.address for c in cte.output_columns)
        return referenced

    def _join_hoist_plan(
        self,
        cte: CTE,
        parent_cte: CTE,
        inverse_map: dict[str, list[CTE | UnionCTE]],
    ) -> list[tuple[Join, list, list, JoinType]] | None:
        """Per-join plan: which joins to hoist, and which candidate predicates
        ride along with each.

        A join is included only when the dim concepts it supplies are
        referenced solely by the bundled candidates, all siblings of
        parent_cte already carry every bundled candidate, and the FK keys are
        materialized on parent_cte. Returns None if nothing is hoistable."""
        hoist_target = _hoist_target(parent_cte, inverse_map)
        if hoist_target is None:
            return None
        materialized, siblings = hoist_target
        candidates = [
            c
            for c in self._candidates(cte)
            if isinstance(c, BoolExpr) and is_scalar_condition(c)
            # `existence_arguments` may carry literal IN-list values; only
            # reject concept-bearing ones.
            and not any(arg for tup in c.existence_arguments for arg in tup)
        ]
        if not candidates:
            return None
        target = _HoistTarget(parent_cte, materialized, siblings, candidates)

        child_joins = _child_joins(cte, parent_cte)
        # A dim the parent already reads from cannot be hoisted: the parent
        # would render an unaliased self-join `FROM dim <join> dim`.
        parent_source_names = {p.name for p in parent_cte.dependency_nodes()}
        plan: list[tuple[Join, list, list, JoinType]] = []
        for j in child_joins:
            if not _join_shape_hoistable(cte, target, j, parent_source_names):
                continue
            step = self._join_plan_step(cte, target, j)
            if step is not None:
                plan.append(step)
        if len(siblings) == 1 and len(plan) != len(child_joins):
            return None
        return plan or None

    def _join_plan_step(
        self, cte: CTE, target: _HoistTarget, join: Join
    ) -> tuple[Join, list, list, JoinType] | None:
        """One shape-hoistable join's plan entry, or None when its predicates
        cannot ride along."""
        join_keys_right = {p.right.address for p in join.pairs or []}
        join_brings = output_addresses(join.right)
        filter_concepts = join_brings - join_keys_right
        bundles = _bundled_candidates(target, filter_concepts)
        if bundles is None:
            return None
        to_push, to_strip_only = bundles
        bundled = to_push + to_strip_only
        if not bundled:
            return None
        join_type = self._join_type_after_hoist(join, bundled)
        if join_type is None:
            return None
        needed_elsewhere = self._collect_referenced_addresses_excluding(
            cte, bundled, join
        )
        if filter_concepts & needed_elsewhere:
            return None
        return (join, to_push, to_strip_only, join_type)

    def _parent_already_joins_dim(
        self, parent_cte: CTE, dim_qds: QueryDatasource | BuildDatasource
    ) -> bool:
        return any(_joins_datasource(j, dim_qds) for j in parent_cte.joins)

    def _join_type_after_hoist(self, join: Join, bundled: list) -> JoinType | None:
        if join.join_type == JoinType.INNER:
            return JoinType.INNER
        if join.join_type != JoinType.LEFT_OUTER:
            return None
        right_addresses = output_addresses(join.right)
        forced = {addr for cand in bundled for addr in gather_non_null_proofs(cand)}
        if forced & right_addresses:
            return JoinType.INNER
        return None

    def _hoist_join(
        self,
        cte: CTE,
        parent_cte: CTE,
        join: Join,
        join_type: JoinType,
    ) -> bool:
        """Construct a fresh Join on parent_cte for `join`, and
        strip the original from cte. If parent_cte already joins the same dim
        (a sibling hoisted it earlier), only strip from cte. Returns True on
        success."""
        dim = _dim_of(cte, join)
        if not self._parent_already_joins_dim(parent_cte, dim.qds):
            left_base = self._left_base(parent_cte, join)
            if left_base is None:
                return False
            self._attach_dim(parent_cte, dim, join, join_type, *left_base)
        _strip_dim_filters(cte, dim, join)
        _redirect_join_keys(cte, dim, join, join_type)
        _drop_unused_dim(cte, dim)
        return True

    def _left_base(
        self, parent_cte: CTE, join: Join
    ) -> tuple[QueryDatasource | BuildDatasource, CTE | UnionCTE, bool] | None:
        """The parent's datasource and CTE that provide the join's FK keys,
        and whether that CTE is the datasource inlined."""
        fk_addresses = {p.left.address for p in (join.pairs or [])}
        left_base_ds = datasource_providing(parent_cte, fk_addresses)
        if left_base_ds is None:
            self.debug(
                f"Cannot locate left base for FK {fk_addresses} on "
                f"{parent_cte.name}; "
                f"parents={[p.name for p in parent_cte.dependency_nodes()]}, "
                f"datasources={[d.identifier for d in parent_cte.source.datasources]}"
            )
            return None
        left_base_cte, inline_left_base = self._find_left_base_join_cte(
            parent_cte,
            left_base_ds,
            fk_addresses,
        )
        if left_base_cte is None:
            self.debug(
                f"Cannot locate left CTE for FK {fk_addresses} on "
                f"{parent_cte.name}; "
                f"parents={[p.name for p in parent_cte.dependency_nodes()]}, "
                f"datasources={[d.identifier for d in parent_cte.source.datasources]}"
            )
            return None
        return left_base_ds, left_base_cte, inline_left_base

    def _attach_dim(
        self,
        parent_cte: CTE,
        dim: _Dim,
        join: Join,
        join_type: JoinType,
        left_base_ds: QueryDatasource | BuildDatasource,
        left_base_cte: CTE | UnionCTE,
        inline_left_base: bool,
    ) -> None:
        add_datasource_sorted(parent_cte, dim.qds)
        visible = _visible_dim_columns(dim.cte)
        for c in visible:
            append_new(parent_cte.source.input_concepts, c)
        for c in visible:
            parent_cte.source.source_map.setdefault(c.address, set()).add(dim.qds)
        new_pairs = [
            ConceptPair(
                left=p.left,
                right=p.right,
                modifiers=p.modifiers,
                node=left_base_cte,
            )
            for p in (join.pairs or [])
        ]
        new_join = Join(
            right=dim.cte,
            join_type=join_type,
            left=None,
            pairs=new_pairs,
            modifiers=list(join.modifiers),
            # The synthetic left base is the parent's own raw datasource
            # (no parent-CTE alias); its FK keys are local columns.
            left_local=left_base_ds if inline_left_base else None,
        )
        parent_cte.joins.append(new_join)
        if dim.was_inlined:
            assert isinstance(dim.cte, DatasourceCTE)
            dim_source_key = parent_cte.add_inlined_datasource(dim.cte)
        else:
            parent_cte.add_dependency(dim.cte)
            dim_source_key = parent_cte.source_key_for(dim.cte)
        for c in visible:
            parent_cte.source_map.setdefault(c.address, [])
            if dim_source_key not in parent_cte.source_map[c.address]:
                parent_cte.source_map[c.address].append(dim_source_key)

    def optimize(
        self, cte: CTE | UnionCTE, inverse_map: dict[str, list[CTE | UnionCTE]]
    ) -> tuple[bool, MergedCTEMap | None]:
        if isinstance(cte, UnionCTE):
            return False, None
        if self.complete.get(cte.name):
            return False, None
        parents = cte.dependency_nodes()
        if not cte.condition or not cte.joins or not parents:
            self.complete[cte.name] = True
            return False, None
        existence_parent_names = {
            source
            for sources in cte.existence_source_map.values()
            for source in sources
        }
        flattened_existence = membership_set_addresses(cte.condition)
        candidate_parents = [
            p
            for p in parents
            if isinstance(p, CTE)
            and p.name not in existence_parent_names
            and not (
                flattened_existence
                and all(x.address in flattened_existence for x in p.output_columns)
            )
            and p.source.source_type not in (SourceType.WINDOW, SourceType.UNNEST)
        ]
        if not candidate_parents:
            self.complete[cte.name] = True
            return False, None

        actions = False
        for parent_cte in candidate_parents:
            plan = self._join_hoist_plan(cte, parent_cte, inverse_map)
            if not plan:
                continue
            for join, to_push, to_strip_only, join_type in plan:
                if not self._hoist_join(cte, parent_cte, join, join_type):
                    continue
                for cand in to_push:
                    parent_cte.condition = append_condition(
                        parent_cte.condition,
                        cast(
                            BoolExpr,
                            cand,
                        ),
                    )
                    cte.condition = strip_condition_atom(cte.condition, cand)
                for cand in to_strip_only:
                    cte.condition = strip_condition_atom(cte.condition, cand)
                self.log(
                    f"Hoisted join {join.right.name} from {cte.name} to "
                    f"{parent_cte.name}: pushed {len(to_push)}, "
                    f"stripped {len(to_strip_only)}"
                )
                actions = True
                self.complete[parent_cte.name] = False
        self.complete[cte.name] = True
        return actions, None
