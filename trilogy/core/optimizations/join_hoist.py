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

from typing import cast

from trilogy.core.enums import JoinType, SourceType
from trilogy.core.models.build import (
    BoolExpr,
    BuildConditional,
    BuildDatasource,
    BuildWindowItem,
)
from trilogy.core.models.execute import (
    CTE,
    ConceptPair,
    DatasourceCTE,
    Join,
    QueryDatasource,
    UnionCTE,
    UnnestJoin,
)
from trilogy.core.optimizations.base_optimization import (
    MergedCTEMap,
    OptimizationRule,
)
from trilogy.core.optimizations.utils import (
    add_datasource_sorted,
    append_condition,
    condition_contains_atom,
    is_grouped_cte,
    output_addresses,
    render_cte_used_map,
    strip_condition_atom,
)
from trilogy.core.processing.condition_utility import (
    gather_non_null_proofs,
    is_scalar_condition,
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

    def _find_left_base_datasource(
        self, parent_cte: CTE, fk_addresses: set[str]
    ) -> QueryDatasource | BuildDatasource | None:
        """Find which datasource on parent_cte.source provides the FK columns
        (used as the new join's key pairs' node)."""
        for ds in parent_cte.source.datasources:
            ds_outputs = {c.address for c in ds.output_concepts}
            if fk_addresses.issubset(ds_outputs):
                return ds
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
            used_map = render_cte_used_map(cte)
        except ValueError:
            # a clause that must resolve (an ORDER BY) reads the join's side
            return output_addresses(join.right)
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

        child_joins = [
            j
            for j in cte.joins
            if isinstance(j, Join)
            and isinstance(j.right, CTE)
            and j.right.name != parent_cte.name
            and j.right.source is not parent_cte.source
        ]
        # A dim the parent already reads from cannot be hoisted: the parent
        # would render an unaliased self-join `FROM dim <join> dim`.
        parent_source_names = {p.name for p in parent_cte.dependency_nodes()}
        plan: list[tuple[Join, list, list, JoinType]] = []
        for j in child_joins:
            if j.join_type not in HOISTABLE_JOIN_TYPES:
                continue
            if j.right.name == parent_cte.name or j.right.source is parent_cte.source:
                continue
            if j.right.name in parent_source_names or any(
                _datasource_matches(d, j.right.source)
                for d in parent_cte.source.datasources
            ):
                continue
            if not j.pairs:
                continue
            if j.has_predicate:
                continue
            # another join keyed off this dim would lose its left side
            if any(
                pair.node.name == j.right.name
                for other in cte.joins
                if isinstance(other, Join) and other is not j
                for pair in other.pairs or []
            ):
                continue
            join: Join = j
            join_keys_left = {p.left.address for p in join.pairs or []}
            join_keys_right = {p.right.address for p in join.pairs or []}
            if not join_keys_left.issubset(materialized):
                continue
            # the predicate filters the child's rows only through the side its
            # keys are read off: a parent that merely consumes them (a total
            # over them) is not that side
            if not join_keys_left <= output_addresses(parent_cte) or any(
                p.node is not None and p.node.name != parent_cte.name
                for p in join.pairs
            ):
                continue
            dim_grain = set(join.right.grain.components)
            if dim_grain and not dim_grain.issubset(join_keys_right):
                continue
            join_brings = output_addresses(join.right)
            filter_concepts = join_brings - join_keys_right
            # to_push: not yet on parent.condition, AND-extend the parent.
            # to_strip_only: already on parent.condition (hoisted via a
            # sibling), only strip from cte.
            to_push: list = []
            to_strip_only: list = []
            bail = False
            for cand in candidates:
                cand_args = {x.address for x in cand.row_arguments}
                if not (cand_args & filter_concepts):
                    continue
                if not cand_args.issubset(filter_concepts | materialized):
                    bail = True
                    break
                already_on_parent = condition_contains_atom(cand, parent_cte.condition)
                if already_on_parent:
                    to_strip_only.append(cand)
                    continue
                # The candidate must apply to all siblings, on each sibling's
                # own condition or already pushed up to the parent.
                if not all(
                    condition_contains_atom(cand, s.condition)
                    or condition_contains_atom(cand, parent_cte.condition)
                    for s in siblings
                ):
                    bail = True
                    break
                to_push.append(cand)
            if bail:
                continue
            bundled = to_push + to_strip_only
            if not bundled:
                continue
            join_type = self._join_type_after_hoist(join, bundled)
            if join_type is None:
                continue
            needed_elsewhere = self._collect_referenced_addresses_excluding(
                cte, bundled, join
            )
            if filter_concepts & needed_elsewhere:
                continue
            plan.append((join, to_push, to_strip_only, join_type))
        if len(siblings) == 1 and len(plan) != len(child_joins):
            return None
        return plan or None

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
        dim_tokens = {dim_cte.name, dim_render_token}

        if not self._parent_already_joins_dim(parent_cte, dim_qds):
            fk_addresses = {p.left.address for p in (join.pairs or [])}
            left_base_ds = self._find_left_base_datasource(parent_cte, fk_addresses)
            if left_base_ds is None:
                self.debug(
                    f"Cannot locate left base for FK {fk_addresses} on "
                    f"{parent_cte.name}; "
                    f"parents={[p.name for p in parent_cte.dependency_nodes()]}, "
                    f"datasources={[d.identifier for d in parent_cte.source.datasources]}"
                )
                return False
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
                return False

            add_datasource_sorted(parent_cte, dim_qds)
            # a column the dim hides is no column of its rendered rows
            visible = [
                c
                for c in dim_cte.output_columns
                if c.address not in dim_cte.hidden_concepts
            ]
            for c in visible:
                append_new(parent_cte.source.input_concepts, c)
            for c in visible:
                parent_cte.source.source_map.setdefault(c.address, set()).add(dim_qds)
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
                right=dim_cte,
                join_type=join_type,
                left=None,
                pairs=new_pairs,
                modifiers=list(join.modifiers),
                # The synthetic left base is the parent's own raw datasource
                # (no parent-CTE alias); its FK keys are local columns.
                left_local=left_base_ds if inline_left_base else None,
            )
            parent_cte.joins.append(new_join)
            if dim_was_inlined:
                assert isinstance(dim_cte, DatasourceCTE)
                dim_source_key = parent_cte.add_inlined_datasource(dim_cte)
            else:
                parent_cte.add_dependency(dim_cte)
                dim_source_key = parent_cte.source_key_for(dim_cte)
            for c in visible:
                parent_cte.source_map.setdefault(c.address, [])
                if dim_source_key not in parent_cte.source_map[c.address]:
                    parent_cte.source_map[c.address].append(dim_source_key)

        cte.joins.remove(join)
        # Filter-only concepts the dim brought in go away entirely; join keys
        # remain because cte may still need them from the FK side.
        join_keys_right = {p.right.address for p in (join.pairs or [])}
        dim_filter_addresses = {
            c.address for c in dim_cte.output_columns
        } - join_keys_right
        still_referenced = any(_joins_datasource(j, dim_qds) for j in cte.joins)
        if not still_referenced and dim_qds in cte.source.datasources:
            cte.source.datasources = [
                d for d in cte.source.datasources if d.identifier != dim_qds.identifier
            ]
        for addr in dim_filter_addresses:
            qds_sources = cte.source.source_map.get(addr)
            if qds_sources is not None:
                qds_sources = {
                    s
                    for s in qds_sources
                    if not hasattr(s, "identifier")
                    or not _datasource_matches(s, dim_qds)
                }
                if not qds_sources:
                    del cte.source.source_map[addr]
                else:
                    cte.source.source_map[addr] = qds_sources
        cte.source.input_concepts = assume_unique(
            [
                c
                for c in cte.source.input_concepts
                if c.address not in dim_filter_addresses
            ]
        )
        for addr in dim_filter_addresses:
            cte.source_map.pop(addr, None)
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
                if not rendering_sources or not dim_tokens.intersection(
                    rendering_sources
                ):
                    continue
                new_sources = [s for s in rendering_sources if s not in dim_tokens]
                if pair.node is not None and pair.node.name not in new_sources:
                    new_sources.append(pair.node.name)
                cte.source_map[addr] = new_sources
                qds_set = cte.source.source_map.get(addr)
                if qds_set is not None:
                    qds_set = {
                        s
                        for s in qds_set
                        if not hasattr(s, "identifier")
                        or not _datasource_matches(s, dim_qds)
                    }
                    if not qds_set:
                        cte.source.source_map[addr] = {pair.node.source}
                    else:
                        cte.source.source_map[addr] = qds_set
        still_used = any(
            isinstance(jj, Join)
            and isinstance(jj.right, CTE)
            and jj.right.name == dim_cte.name
            for jj in cte.joins
        )
        if not still_used:
            cte.parent_ctes = assume_unique(
                [p for p in cte.dependency_nodes() if p.name != dim_cte.name]
            )
            # A folded dim with no remaining join is gone from the FROM: drop
            # it from inlined_parents and purge its dangling token from any
            # leftover source_map entries.
            if dim_was_inlined:
                cte.inlined_parents = [
                    p for p in cte.inlined_parents if p.name != dim_cte.name
                ]
                for addr, srcs in list(cte.source_map.items()):
                    if isinstance(srcs, list) and dim_render_token in srcs:
                        cte.source_map[addr] = [
                            s for s in srcs if s != dim_render_token
                        ]
        return True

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
        flattened_existence = {
            x.address for y in cte.condition.existence_arguments for x in y
        }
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
