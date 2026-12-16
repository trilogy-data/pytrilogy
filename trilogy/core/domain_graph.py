"""Concept domain graph (docs/domain_graph_design.md, phase 3).

One directed graph over concept ADDRESSES carrying two edge families:

* Domain edges — how concepts' VALUE SETS relate: SUBSET (source ⊑ target),
  EQUAL (source ≡ target), INCOMPARABLE (source ∦ target — declared
  never-narrow). Each edge carries a provenance, the scope the declaration
  was authored at, and an optional condition the relation holds under
  (a filtered derivation is a subset edge carrying its filter).
* FD edges — which concept tuples uniquely determine which others, scoped to
  the population where the dependency holds (None = the concept's full
  domain; a datasource identifier = that source's row population).

Author environments carry NO graph state: declared edges derive on demand
from ``Environment.merges`` (global scope) and statement join clauses
(overlay scopes), so authoring stays light. The full graph — declared +
structural + binding + FD edges — is assembled once per build and lives on
``BuildEnvironment.domain_graph``. Query-scoped joins are an overlay over
the declared base, never a mutation.

Bindings are recorded as ``BindingEdge`` population facts (datasource
projection ⊑/≡ concept) rather than synthetic domain nodes; FD scopes
reference the same populations by datasource identifier.

Invariants (phase 2): domains are value sets — NULL is not a value and
nullability is a separate axis; row multiplicity is the FD family's job.
Declared edges are trusted (a lying declaration is an author error);
structural and binding edges are true by construction. All derivations are
deterministic in edge insertion order.
"""

from collections.abc import Callable, Collection, Iterable
from dataclasses import dataclass, replace
from enum import Enum
from functools import partial
from typing import Any
from weakref import ReferenceType, ref

from trilogy.core.enums import Derivation, FunctionType, JoinType, Purpose
from trilogy.core.models.author import RowsetItem, _reads_bare_aggregate
from trilogy.core.union_find import find


class DomainRelation(Enum):
    SUBSET = "subset"
    EQUAL = "equal"
    INCOMPARABLE = "incomparable"


class EdgeProvenance(Enum):
    DECLARED = "declared"
    STRUCTURAL = "structural"
    BINDING = "binding"


class EdgeScope(Enum):
    GLOBAL = "global"  # environment `merge` statement
    STATEMENT = "statement"  # outer query join clause
    ROWSET = "rowset"  # join clause inside a rowset body


ScopedJoin = tuple[str, str, JoinType]


def tag_scoped_joins(
    statement: Iterable[ScopedJoin] = (),
    merges: Iterable[ScopedJoin] = (),
    rowset: Iterable[ScopedJoin] = (),
) -> list[tuple[ScopedJoin, EdgeScope]]:
    """Scope-tag join tuples in declaration-priority order (statement, global
    merges, rowset bodies); a tuple declared at several scopes keeps its first.
    Order matters: `DomainGraph.from_scoped_joins` canonical roots follow it."""
    out: list[tuple[ScopedJoin, EdgeScope]] = []
    seen: set[ScopedJoin] = set()
    for joins, scope in (
        (statement, EdgeScope.STATEMENT),
        (merges, EdgeScope.GLOBAL),
        (rowset, EdgeScope.ROWSET),
    ):
        for join in joins:
            if join not in seen:
                seen.add(join)
                out.append((join, scope))
    return out


class ResolvedRelation(Enum):
    SUBSET = "subset"
    SUPERSET = "superset"
    EQUAL = "equal"
    INCOMPARABLE = "incomparable"
    UNKNOWN = "unknown"


@dataclass
class DomainEdge:
    """source RELATION target; SUBSET reads `source ⊑ target`."""

    source: str
    target: str
    relation: DomainRelation
    provenance: EdgeProvenance = EdgeProvenance.DECLARED
    scope: EdgeScope = EdgeScope.GLOBAL
    # BoolExpr-ish object the relation holds under (e.g. a filter derivation's
    # WHERE). Opaque to the graph; compared via condition_implies by consumers.
    condition: Any = None

    @property
    def is_identity_merge(self) -> bool:
        """A global `merge` other than `merge union`: it makes its endpoints
        one concept, so it pairs INNER and never null-extends a side. A
        global ∦ relates two concepts exactly as a query `union join` does."""
        return (
            self.scope is EdgeScope.GLOBAL
            and self.relation is not DomainRelation.INCOMPARABLE
        )

    @property
    def null_extends(self) -> bool:
        """A query-scoped relation or a global `merge union`: its completion
        merge can null-extend a side."""
        return self.scope is EdgeScope.STATEMENT or (
            self.scope is EdgeScope.GLOBAL
            and self.relation is DomainRelation.INCOMPARABLE
        )

    def identity(self) -> tuple:
        return (
            self.source,
            self.target,
            self.relation,
            self.provenance,
            self.scope,
            str(self.condition) if self.condition is not None else None,
        )


@dataclass
class BindingEdge:
    """A datasource column binding: the source's projection of `concept`.

    complete=True means the projection carries the concept's full domain
    (projection ≡ concept); complete=False (`~` binding) means a proper
    projection ⊑ concept. `condition` carries non_partial_for when present.
    """

    datasource: str
    safe_identifier: str
    concept: str
    complete: bool = True
    condition: Any = None

    def identity(self) -> tuple:
        return (self.datasource, self.concept, self.complete)


@dataclass
class FDEdge:
    """determinants → dependent, holding on `scope` (a datasource identifier
    population) or globally (scope=None)."""

    determinants: frozenset[str]
    dependent: str
    provenance: EdgeProvenance = EdgeProvenance.DECLARED
    scope: str | None = None

    def identity(self) -> tuple:
        return (self.determinants, self.dependent, self.scope)


def declared_edge_from_join(
    source: str, target: str, join_type: JoinType, scope: EdgeScope
) -> DomainEdge | None:
    """Translate a scoped-join/merge tuple into its domain declaration.

    Tuple convention (merge_to_join / join normalization): LEFT_OUTER(s, t)
    anchors on `s` with `t` the subset side, so it declares t ⊑ s. EQUAL
    (`equal join` / `merge a into b`) declares one identity; FULL (`union
    join` / `merge union`) declares neither domain contains the other. The
    meaning is the same at every scope. Other join types declare nothing
    about domains.
    """
    if join_type is JoinType.EQUAL:
        return DomainEdge(
            source=source, target=target, relation=DomainRelation.EQUAL, scope=scope
        )
    if join_type is JoinType.LEFT_OUTER:
        return DomainEdge(
            source=target, target=source, relation=DomainRelation.SUBSET, scope=scope
        )
    if join_type is JoinType.FULL:
        return DomainEdge(
            source=source,
            target=target,
            relation=DomainRelation.INCOMPARABLE,
            scope=scope,
        )
    return None


class DomainGraph:
    def __init__(
        self,
        edges: Iterable[DomainEdge] | None = None,
        binding_edges: Iterable[BindingEdge] | None = None,
        fd_edges: Iterable[FDEdge] | None = None,
    ):
        self.edges: list[DomainEdge] = []
        self.binding_edges: list[BindingEdge] = []
        self.fd_edges: list[FDEdge] = []
        self._edge_keys: set[tuple] = set()
        self._binding_keys: set[tuple] = set()
        self._fd_keys: set[tuple] = set()
        self._canonical: dict[str, str] | None = None
        self._join_key_groups: dict[str, set[str]] | None = None
        self._eq_classes: dict[str, str] | None = None
        self._authored_join_members: frozenset[str] | None = None
        self._subset_sources: set[str] | None = None
        self._declared_subset_pairs: list[tuple[str, str]] | None = None
        self._fd_minimal: dict[frozenset[str], frozenset[str]] = {}
        self._canonical_fds: (
            list[tuple[frozenset[str], str, str | None, bool]] | None
        ) = None
        self._fd_closures: dict[tuple[frozenset[str], str | None], frozenset[str]] = {}
        self._covering_fd_edges: list[tuple[frozenset[str], str]] | None = None
        self._covering_closures: dict[frozenset[str], frozenset[str]] = {}
        self._bound: dict[str, set[str]] | None = None
        self._whole_domain_holders: dict[str, list[str]] | None = None
        for e in edges or []:
            self.add_edge(e)
        for b in binding_edges or []:
            self.add_binding(b)
        for f in fd_edges or []:
            self.add_fd(f)

    @classmethod
    def from_scoped_joins(
        cls, joins: Iterable[tuple[tuple[str, str, JoinType], EdgeScope]]
    ) -> "DomainGraph":
        """Build a declared-edge graph from scope-tagged join tuples, in order
        (canonical roots are order-sensitive, matching the historical
        union-find contract)."""
        graph = cls()
        for (source, target, join_type), scope in joins:
            edge = declared_edge_from_join(source, target, join_type, scope)
            if edge is not None:
                graph.add_edge(edge)
        return graph

    def add_edge(self, edge: DomainEdge) -> bool:
        key = edge.identity()
        if key in self._edge_keys:
            return False
        self._edge_keys.add(key)
        self.edges.append(edge)
        self._canonical = None
        self._join_key_groups = None
        self._eq_classes = None
        self._authored_join_members = None
        self._subset_sources = None
        self._declared_subset_pairs = None
        self._invalidate_fds()
        return True

    def add_binding(self, edge: BindingEdge) -> bool:
        key = edge.identity()
        if key in self._binding_keys:
            return False
        self._binding_keys.add(key)
        self.binding_edges.append(edge)
        self._invalidate_fds()
        return True

    def add_fd(self, edge: FDEdge) -> bool:
        key = edge.identity()
        if key in self._fd_keys:
            return False
        self._fd_keys.add(key)
        self.fd_edges.append(edge)
        self._invalidate_fds()
        return True

    def _invalidate_fds(self) -> None:
        self._fd_minimal.clear()
        self._canonical_fds = None
        self._fd_closures.clear()
        self._covering_fd_edges = None
        self._covering_closures.clear()
        self._bound = None
        self._whole_domain_holders = None

    def bound_by_datasource(self) -> dict[str, set[str]]:
        """Concepts each datasource binds, as authored (not canonicalized)."""
        if self._bound is None:
            self._bound = {}
            for b in self.binding_edges:
                self._bound.setdefault(b.datasource, set()).add(b.concept)
        return self._bound

    def whole_domain_holders(self, concept: str) -> list[str]:
        """Datasources binding `concept` completely and unconditionally."""
        if self._whole_domain_holders is None:
            self._whole_domain_holders = {}
            for b in self.binding_edges:
                if b.complete and b.condition is None:
                    self._whole_domain_holders.setdefault(b.concept, []).append(
                        b.datasource
                    )
        return self._whole_domain_holders.get(concept, [])

    def with_conditions_met(self, met: Callable[[BindingEdge], bool]) -> "DomainGraph":
        """Copy where a conditioned binding `met` accepts is complete
        outright: for a statement its WHERE implies, a `complete where`
        datasource holds the whole domain."""
        promoted = [
            (
                replace(b, complete=True, condition=None)
                if b.condition is not None and met(b)
                else b
            )
            for b in self.binding_edges
        ]
        if all(p is b for p, b in zip(promoted, self.binding_edges)):
            return self
        return DomainGraph(
            edges=self.edges, binding_edges=promoted, fd_edges=self.fd_edges
        )

    def with_overlay(self, edges: Iterable[DomainEdge] | None = None) -> "DomainGraph":
        """Copy-on-write view: a new graph with this graph's edges plus the
        statement overlay. Never mutates the base."""
        return DomainGraph(
            edges=[*self.edges, *(edges or [])],
            binding_edges=self.binding_edges,
            fd_edges=self.fd_edges,
        )

    # --- canonical collapse (union-find over declared edges) ---------------

    def canonical_map(self) -> dict[str, str]:
        """Collapse declared edges into address -> canonical-root map (only
        non-root entries), reproducing the historical scoped-merge union-find:
        a SUBSET edge roots on its superset (target); EQUAL/INCOMPARABLE root
        on the authored target. Processed in insertion order."""
        if self._canonical is not None:
            return self._canonical
        parent: dict[str, str] = {}

        for edge in self.edges:
            if edge.provenance is not EdgeProvenance.DECLARED:
                continue
            if edge.relation is DomainRelation.SUBSET:
                # preserve historical find() call order: anchor (superset)
                # first, then the subset side, rooting on the anchor.
                anchor, other = find(parent, edge.target), find(parent, edge.source)
                if anchor != other:
                    parent[other] = anchor
            else:
                source_root, target_root = find(parent, edge.source), find(
                    parent, edge.target
                )
                if source_root != target_root:
                    parent[source_root] = target_root
        self._canonical = {a: find(parent, a) for a in parent if find(parent, a) != a}
        return self._canonical

    def canonical(self, address: str) -> str:
        return self.canonical_map().get(address, address)

    # --- registry derivations (phase 3 step 1 compat shims) ----------------

    def declared_subset_pairs(self) -> list[tuple[str, str]]:
        """(subset source, declared anchor) for every declared SUBSET edge, in
        edge order. The one scan every other declared-SUBSET accessor derives
        from, so the predicate has a single home.

        Order is part of the contract, not incidental: the accessors below are
        set comprehensions over this list, so each inserts in edge order and
        reproduces the iteration order its own direct scan of `edges` had.
        Grouping first would not — a dict of sets loses edge order, and the
        resulting set's order leaks into the dict `subset_join_map` builds and
        from there into join-tree ordering."""
        if self._declared_subset_pairs is None:
            self._declared_subset_pairs = [
                (e.source, e.target)
                for e in self.edges
                if e.relation is DomainRelation.SUBSET
                and e.provenance is EdgeProvenance.DECLARED
            ]
        return self._declared_subset_pairs

    def declared_subset_anchors(self) -> dict[str, set[str]]:
        """Every declared SUBSET source mapped to the anchors it is declared a
        subset of."""
        anchors: dict[str, set[str]] = {}
        for source, target in self.declared_subset_pairs():
            anchors.setdefault(source, set()).add(target)
        return anchors

    def subset_sources(self) -> set[str]:
        """The subset side of every declared SUBSET relation, by its OWN
        address (historical scoped_partial_sources). Cached — completeness
        predicates consult it per join pair."""
        if self._subset_sources is None:
            self._subset_sources = {
                source for source, _ in self.declared_subset_pairs()
            }
        return self._subset_sources

    def subset_join_map(self) -> dict[str, str]:
        """subset address -> its canonical superset counterpart."""
        canonical = self.canonical_map()
        return {
            addr: canonical[addr] for addr in self.subset_sources() if addr in canonical
        }

    def outer_relation_keys(self) -> set[str]:
        """Canonicalized endpoints of every EQUAL/INCOMPARABLE declaration —
        the keys whose authored preservation the outer-join upgrade must never
        collapse (historical full_join_keys / scoped_full_join_keys)."""
        return {
            self.canonical(addr)
            for e in self.edges
            if e.relation in (DomainRelation.EQUAL, DomainRelation.INCOMPARABLE)
            and e.provenance is EdgeProvenance.DECLARED
            for addr in (e.source, e.target)
        }

    def coalescing_relation_members(self) -> set[str]:
        """Raw (uncanonicalized) endpoints of declared INCOMPARABLE relations —
        the authored key members of coalescing (`full`/`union`) joins. Only a
        query or rowset-body join declares one: a global FULL `merge` is EQUAL,
        so a planning build's graph holds statement-scoped ones alone. Each
        pairs by its own physical column; equality on them is part of the
        authored join semantics and must never be inferred away. EQUAL
        (`merge`) declarations are excluded: their domains are declared
        identical, so FD implication across the sides is sound."""
        return {
            addr
            for e in self.edges
            if e.relation is DomainRelation.INCOMPARABLE
            and e.provenance is EdgeProvenance.DECLARED
            for addr in (e.source, e.target)
        }

    def padded_members(self) -> set[str]:
        """Raw join-key members a row can lack its side's rows beside: both
        sides of a coalescing relation and the subset side of a query or
        rowset `subset` join. A global `merge` pads nothing."""
        return self.coalescing_relation_members() | {
            e.source
            for e in self.edges
            if e.relation is DomainRelation.SUBSET
            and e.provenance is EdgeProvenance.DECLARED
            and not e.is_identity_merge
        }

    def subset_hosts(self) -> set[str]:
        """Raw join-key members on the superset side of a query or rowset
        `subset` join: the side whose rows the join keeps."""
        return {
            e.target
            for e in self.edges
            if e.relation is DomainRelation.SUBSET
            and e.provenance is EdgeProvenance.DECLARED
            and not e.is_identity_merge
        }

    def authored_join_members(self) -> frozenset[str]:
        """Raw endpoints of every query-authored join declaration (`subset` /
        `equal` / `union`, statement or rowset scope). Each is an equality
        condition the author wrote between two sides' own columns, so no
        grain or FD implication may infer it away: within one side a grain
        determines its columns, but nothing makes two sides' rows agree. A
        global identity merge is excluded — it makes the two one concept; a
        global `merge union` is included."""
        if self._authored_join_members is None:
            self._authored_join_members = frozenset(
                addr
                for e in self.edges
                if e.provenance is EdgeProvenance.DECLARED and not e.is_identity_merge
                for addr in (e.source, e.target)
            )
        return self._authored_join_members

    def incomparable_keys(self) -> set[str]:
        """Canonicalized endpoints of statement-scoped and global ∦
        declarations (historical statement_full_keys)."""
        return {
            self.canonical(addr)
            for e in self.edges
            if e.relation is DomainRelation.INCOMPARABLE and e.null_extends
            for addr in (e.source, e.target)
        }

    def equal_narrowable_keys(self) -> set[str]:
        """Canonicalized endpoints of EQUAL declarations, minus keys also
        declared ∦ (historical equal_join_keys): an
        EQUAL key may narrow to INNER once completeness tests pass; a ∦ key
        keeps the veto."""
        return {
            self.canonical(addr)
            for e in self.edges
            if e.relation is DomainRelation.EQUAL
            and e.provenance is EdgeProvenance.DECLARED
            for addr in (e.source, e.target)
        } - self.incomparable_keys()

    def declared_relation_keys(self) -> frozenset[str]:
        """Canonicalized endpoints of every declared relation. Such a relation
        speaks for the two keys' populations, NULL groups included; a
        binding's completeness speaks only for the key's domain, which holds
        no NULL."""
        return frozenset(
            self.canonical(addr)
            for e in self.edges
            if e.provenance is EdgeProvenance.DECLARED
            for addr in (e.source, e.target)
        )

    def full_relation_keys(self) -> set[str]:
        """The outer-relation keys no narrowing may collapse: an EQUAL key
        (`merge a into b`, `equal join`) narrows once both sides prove
        complete; an INCOMPARABLE one never does."""
        return self.outer_relation_keys() - self.equal_narrowable_keys()

    def left_anchor_keys(self) -> set[str]:
        """Canonicalized superset anchors of declared SUBSET relations
        (historical scoped_left_anchor_keys)."""
        return {self.canonical(target) for _, target in self.declared_subset_pairs()}

    def statement_subset_pairs(self) -> list[tuple[str, str]]:
        """(subset side, anchor) of the statement's own `subset join`s."""
        return [
            (e.source, e.target)
            for e in self.edges
            if e.relation is DomainRelation.SUBSET
            and e.provenance is EdgeProvenance.DECLARED
            and e.scope is EdgeScope.STATEMENT
        ]

    def statement_subset_anchors(self) -> set[str]:
        """Canonicalized anchors of the statement's own `subset join`s."""
        return {self.canonical(a) for _, a in self.statement_subset_pairs()}

    def statement_kept_side_keys(self) -> set[str]:
        """Raw anchors of the statement's own `subset join`s that no relation
        pads: a chained `r ⊂ t ⊂ u` keeps `u`'s rows, not `t`'s."""
        anchors = {a for _, a in self.statement_subset_pairs()}
        return anchors - self.padded_members()

    def join_key_groups(self) -> dict[str, set[str]]:
        """Authored join-key equivalence groups, canonical -> all members."""
        if self._join_key_groups is None:
            groups: dict[str, set[str]] = {}
            for source, target in self.canonical_map().items():
                groups.setdefault(target, {target}).add(source)
            self._join_key_groups = groups
        return self._join_key_groups

    def binding_sources(self, address: str) -> set[str]:
        """Identifiers of datasources natively binding `address`."""
        out: set[str] = set()
        for b in self.binding_edges:
            if b.concept == address:
                out.add(b.datasource)
                out.add(b.safe_identifier)
        return out

    def sole_grain_keys(self) -> set[str]:
        """Addresses that are the SOLE grain component of some datasource — a
        key bound 1:1 on its own table (a dimension key). Its declared `keys`
        are an FK-path addressing artifact, not a physical determinant: key
        promotion must not route through them, which pulls the coarser entity
        and fans out (a transitive property `X → A → B` sourced through A's
        table instead of B's own grain — TPC-DS q64 customer→address).

        Read off the BINDING FD family: a single-column datasource grain mints
        FDs whose determinant set is exactly that lone grain address."""
        return {
            next(iter(fd.determinants))
            for fd in self.fd_edges
            if fd.provenance is EdgeProvenance.BINDING and len(fd.determinants) == 1
        }

    # --- resolution semantics ----------------------------------------------

    def _equivalence_classes(self) -> dict[str, str]:
        """Representative map under EQUAL edges (declared or structural,
        unconditioned) — the ≡-classes the partial order lives over. Cached;
        invalidated on edge mutation (relation queries are hot in join
        planning)."""
        if self._eq_classes is not None:
            return self._eq_classes
        parent: dict[str, str] = {}

        for edge in self.edges:
            if edge.relation is DomainRelation.EQUAL and edge.condition is None:
                left_root, right_root = find(parent, edge.source), find(
                    parent, edge.target
                )
                if left_root != right_root:
                    parent[left_root] = right_root
        self._eq_classes = {a: find(parent, a) for a in parent}
        return self._eq_classes

    def _subset_reachable(self, start: str, goal: str, rep: dict[str, str]) -> bool:
        """Directed reachability start ⊑ ... ⊑ goal over SUBSET edges between
        ≡-classes. Edge conditions identify WHICH subset, so they never weaken
        containment."""
        successors: dict[str, set[str]] = {}
        for edge in self.edges:
            if edge.relation is DomainRelation.SUBSET:
                successors.setdefault(rep.get(edge.source, edge.source), set()).add(
                    rep.get(edge.target, edge.target)
                )
        seen = {start}
        frontier = [start]
        while frontier:
            node = frontier.pop()
            for nxt in sorted(successors.get(node, ())):
                if nxt == goal:
                    return True
                if nxt not in seen:
                    seen.add(nxt)
                    frontier.append(nxt)
        return False

    def _declared_incomparable(
        self, left: str, right: str, rep: dict[str, str]
    ) -> bool:
        """A DECLARED ∦ edge directly between the two operands' ≡-classes."""
        left_class, right_class = rep.get(left, left), rep.get(right, right)
        for edge in self.edges:
            if edge.relation is not DomainRelation.INCOMPARABLE:
                continue
            if edge.provenance is not EdgeProvenance.DECLARED:
                continue
            ends = {
                rep.get(edge.source, edge.source),
                rep.get(edge.target, edge.target),
            }
            if ends == {left_class, right_class}:
                return True
        return False

    def proven_subset(self, sub: str, sup: str) -> bool:
        """Directed ⊑ reachability between ≡-classes, ignoring ∦ declarations.

        The containment EVIDENCE alone — declared/structural ⊑ edges and
        unconditioned ≡ hops. Proof-based row-identity narrowing consults this
        where ``relation``'s ∦ short-circuit would mask it: an authored ∦ can
        be conservatively wrong in one direction, and a proven ⊑ path means
        every sub-side row finds a partner on a complete superset side, so
        preserving the sub side is a no-op. The ∦ stays in the graph; nothing
        narrows where no proof exists. A same-class pair proves only through
        STRUCTURAL equality (identity images — containment by construction):
        declared EQUAL narrowing is trust-gated by config elsewhere, so a
        class merged by a declared ≡ is not itself a proof.

        Directional evidence — a ⊑ edge path between DISTINCT classes — may
        override a ∦ (rule B): the two populations reach one another only one
        way. Same-class STRUCTURAL equality is symmetric and cannot: when the
        author DECLARED the two operands ∦ (a `union`/`full` join of two
        independent aggregates), an alias chain that transitively equates their
        keys through a shared dimension column (`sales.item as k` and
        `returns.item as k` both ≡ item) is exactly the same-column/different-
        population coincidence the ∦ guards against — narrowing on it would drop
        the rows present on only one side. Trust the declaration."""
        rep = self._equivalence_classes()
        sub_class, sup_class = rep.get(sub, sub), rep.get(sup, sup)
        if sub_class == sup_class:
            if self._declared_incomparable(sub, sup, rep):
                return False
            return self._structurally_equal(sub, sup)
        return self._subset_reachable(sub_class, sup_class, rep)

    def proven_within(
        self, sub: str, sup: str, sup_spellings: Collection[str] = ()
    ) -> bool:
        """`proven_subset` from `sub` to `sup` or a spelling of it: rendering
        may have re-addressed the sup side, so it matches through its
        pseudonyms, while `sub` keys on its own address (two relation
        endpoints are distinct concepts, one per side).

        A spelling is no free stand-in for `sup`. A scoped incomparable merge
        collapses every member of a chained group onto one canonical, so the
        sup side's pseudonyms include its siblings, populations the
        declaration says are incomparable: `sub ⊑ sibling` says nothing about
        `sub ⊑ sup`. Siblings are excluded, and so is a spelling `sup` is
        itself a subset of: `subset join kb = ka` and `subset join kc = ka`
        spell `kc` as `ka` too, and `kb ⊑ ka` says nothing about `kb ⊑ kc`."""
        if sub == sup:
            return False
        group = self.join_key_groups().get(self.canonical(sup), set())
        siblings = (group & self.coalescing_relation_members()) - {sup}
        for candidate in sorted({sup, *sup_spellings}):
            if candidate == sub or candidate in siblings:
                continue
            if candidate != sup and self.proven_subset(sup, candidate):
                continue
            if self.proven_subset(sub, candidate):
                return True
        return False

    def _structurally_equal(self, left: str, right: str) -> bool:
        """Same ≡-class under STRUCTURAL unconditioned EQUAL edges alone —
        true-by-construction value identity (alias/unfiltered-rowset images),
        independent of any declaration."""
        parent: dict[str, str] = {}

        for edge in self.edges:
            if (
                edge.relation is DomainRelation.EQUAL
                and edge.provenance is EdgeProvenance.STRUCTURAL
                and edge.condition is None
            ):
                left_root, right_root = find(parent, edge.source), find(
                    parent, edge.target
                )
                if left_root != right_root:
                    parent[left_root] = right_root
        return find(parent, left) == find(parent, right) and left != right

    def relation(
        self,
        left: str,
        right: str,
        left_condition: Any = None,
        right_condition: Any = None,
    ) -> ResolvedRelation:
        """Resolve how left's domain relates to right's: ⊑ / ⊒ / ≡ / ∦ /
        unknown. Conditions refine same-class comparisons: (x|c1) ⊑ (x|c2)
        when c1 ⇒ c2 (condition_implies)."""
        rep = self._equivalence_classes()
        left_class, right_class = rep.get(left, left), rep.get(right, right)
        if left_class == right_class:
            return self._conditioned_same_class(left_condition, right_condition)
        for edge in self.edges:
            if edge.relation is not DomainRelation.INCOMPARABLE:
                continue
            ends = {
                rep.get(edge.source, edge.source),
                rep.get(edge.target, edge.target),
            }
            if ends == {left_class, right_class}:
                return ResolvedRelation.INCOMPARABLE
        forward = self._subset_reachable(left_class, right_class, rep)
        backward = self._subset_reachable(right_class, left_class, rep)
        if forward and backward:
            return ResolvedRelation.EQUAL
        if forward:
            return ResolvedRelation.SUBSET
        if backward:
            return ResolvedRelation.SUPERSET
        return ResolvedRelation.UNKNOWN

    @staticmethod
    def _conditioned_same_class(
        left_condition: Any, right_condition: Any
    ) -> ResolvedRelation:
        if left_condition is None and right_condition is None:
            return ResolvedRelation.EQUAL
        if right_condition is None:
            return ResolvedRelation.SUBSET
        if left_condition is None:
            return ResolvedRelation.SUPERSET
        from trilogy.core.processing.condition_implication import condition_implies

        forward = condition_implies(left_condition, right_condition)
        backward = condition_implies(right_condition, left_condition)
        if forward and backward:
            return ResolvedRelation.EQUAL
        if forward:
            return ResolvedRelation.SUBSET
        if backward:
            return ResolvedRelation.SUPERSET
        return ResolvedRelation.UNKNOWN

    def determines(
        self,
        determinants: Iterable[str],
        dependent: str,
        population: str | None = None,
    ) -> bool:
        """FD closure membership: does the determinant tuple uniquely fix
        `dependent` for the rows of `population` (a datasource identifier, or
        None for the global domain)?

        A binding FD holds model-wide: its determinants already carry an
        arm's discriminator (`_row_determinants`). Closure is transitive over
        ≡-classes.
        """
        rep = self._equivalence_classes()
        closure = self._fd_closure(
            frozenset(rep.get(a, a) for a in determinants), population
        )
        return rep.get(dependent, dependent) in closure

    def _canonical_fd_edges(self) -> list[tuple[frozenset[str], str, str | None, bool]]:
        """Each FD as (canonical determinants, canonical dependent, scope,
        applies-globally)."""
        if self._canonical_fds is not None:
            return self._canonical_fds
        rep = self._equivalence_classes()
        canonical: list[tuple[frozenset[str], str, str | None, bool]] = [
            (
                frozenset(rep.get(a, a) for a in fd.determinants),
                rep.get(fd.dependent, fd.dependent),
                fd.scope,
                True,
            )
            for fd in self.fd_edges
        ]
        self._canonical_fds = canonical
        return canonical

    def _fd_closure(
        self, determinants: frozenset[str], population: str | None
    ) -> frozenset[str]:
        key = (determinants, population)
        cached = self._fd_closures.get(key)
        if cached is not None:
            return cached
        fds = [
            (dets, dep)
            for dets, dep, scope, is_global in self._canonical_fd_edges()
            if is_global or scope == population
        ]
        closure = set(determinants)
        changed = True
        while changed:
            changed = False
            for dets, dep in fds:
                if dep not in closure and dets <= closure:
                    closure.add(dep)
                    changed = True
        cached = self._fd_closures[key] = frozenset(closure)
        return cached

    def covers(self, determinants: Iterable[str], dependent: str) -> bool:
        """`determines`, through bindings that carry each value's whole domain:
        the rows that hold the determinants also hold every `dependent` the
        query could owe.

        An FD says a value is unique per determinant, which a `~` binding
        proves as well as any other; it does not say the binding table is where
        the value's domain lives. `order_item.id -> ~user.id` is one user per
        item, and still no row for a user who never ordered. So an FD whose
        dependent some table binds partially beside the determinants is not
        walked, and nothing reached only through it is covered."""
        rep = self._equivalence_classes()
        seed = frozenset(rep.get(a, a) for a in determinants)
        cached = self._covering_closures.get(seed)
        if cached is None:
            closure = set(seed)
            fds = self._covering_fds()
            changed = True
            while changed:
                changed = False
                for dets, dep in fds:
                    if dep not in closure and dets <= closure:
                        closure.add(dep)
                        changed = True
            cached = self._covering_closures[seed] = frozenset(closure)
        return rep.get(dependent, dependent) in cached

    def _covering_fds(self) -> list[tuple[frozenset[str], str]]:
        """Canonical FDs `covers` may walk: those whose dependent no table
        binds partially beside the determinants."""
        if self._covering_fd_edges is not None:
            return self._covering_fd_edges
        rep = self._equivalence_classes()
        bound: dict[str, set[str]] = {}
        partial: dict[str, set[str]] = {}
        for b in self.binding_edges:
            concept = rep.get(b.concept, b.concept)
            bound.setdefault(b.datasource, set()).add(concept)
            if not b.complete:
                partial.setdefault(b.datasource, set()).add(concept)
        walkable: list[tuple[frozenset[str], str]] = []
        for fd in self.fd_edges:
            dets = frozenset(rep.get(a, a) for a in fd.determinants)
            dep = rep.get(fd.dependent, fd.dependent)
            witnesses = (
                partial.items()
                if fd.scope is None
                else [(fd.scope, partial.get(fd.scope, set()))]
            )
            if not any(
                dep in concepts and dets <= bound.get(datasource, set())
                for datasource, concepts in witnesses
            ):
                walkable.append((dets, dep))
        self._covering_fd_edges = walkable
        return walkable

    def fd_minimal(self, addresses: Iterable[str]) -> frozenset[str]:
        """`addresses` less every member the rest determine globally:
        `{order.id, customer.region}` -> `{order.id}`. Over a key DAG the
        result is unique; only a key cycle leans on `sorted`."""
        key = frozenset(addresses)
        cached = self._fd_minimal.get(key)
        if cached is None:
            kept = set(key)
            for address in sorted(key):
                if self.determines(kept - {address}, address):
                    kept.discard(address)
            cached = self._fd_minimal[key] = frozenset(kept)
        return cached

    # --- contradiction lint --------------------------------------------------

    def contradicts(self, edge: DomainEdge) -> str | None:
        """Reason the declaration contradicts what the graph already knows,
        or None. Declared edges are trusted, so this fires only on internal
        inconsistency — the lying-declaration DATA check stays opt-in
        (validate_domains)."""
        existing = self.relation(edge.source, edge.target)
        if edge.relation is DomainRelation.INCOMPARABLE:
            if existing in (
                ResolvedRelation.SUBSET,
                ResolvedRelation.SUPERSET,
                ResolvedRelation.EQUAL,
            ):
                return (
                    f"'{edge.source}' and '{edge.target}' are already related "
                    f"({existing.value}); declaring them incomparable (union) "
                    "contradicts that relation"
                )
            return None
        if existing is ResolvedRelation.INCOMPARABLE:
            return (
                f"'{edge.source}' and '{edge.target}' are declared incomparable "
                f"(union); declaring a {edge.relation.value} relation contradicts that"
            )
        if edge.relation is DomainRelation.SUBSET:
            reversed_structural = any(
                e.relation is DomainRelation.SUBSET
                and e.provenance is EdgeProvenance.STRUCTURAL
                and e.condition is not None
                and e.source == edge.target
                and e.target == edge.source
                for e in self.edges
            )
            if reversed_structural:
                return (
                    f"'{edge.target}' is derived from '{edge.source}' with a filter, "
                    f"so '{edge.target}' ⊑ '{edge.source}' structurally; declaring "
                    f"'{edge.source}' as the subset side is contradictory — "
                    "reversed operands?"
                )
        return None


# --- build-time edge minting (author facts -> full graph) --------------------
# Imports are deferred: this module must stay importable from environment.py
# and build.py without model-import cycles.


def structural_domain_edge(concept: Any) -> DomainEdge | None:
    """The domain edge a derived concept's lineage implies, if any.

    Filter derivation `x' <- x ? cond` and a filtered rowset body give a
    subset edge carrying the filter; an unfiltered rowset output is
    value-equal to its body concept (grouping preserves the value set); a
    pure alias (`x as y` — the identity image, trivially injective) is
    value-equal to its argument. Other BASIC image edges are deferred (they
    transfer completeness but not distinctness without an injectivity table
    — design doc open question 2).
    """
    from trilogy.core.enums import FunctionType
    from trilogy.core.models.author import (
        ConceptRef,
        FilterItem,
        Function,
        RowsetItem,
        SelectLineage,
    )

    lineage = concept.lineage
    if (
        isinstance(lineage, Function)
        and lineage.operator is FunctionType.ALIAS
        and len(lineage.arguments) == 1
        and isinstance(lineage.arguments[0], ConceptRef)
    ):
        return DomainEdge(
            source=concept.address,
            target=lineage.arguments[0].address,
            relation=DomainRelation.EQUAL,
            provenance=EdgeProvenance.STRUCTURAL,
        )
    if isinstance(lineage, FilterItem) and isinstance(lineage.content, ConceptRef):
        return DomainEdge(
            source=concept.address,
            target=lineage.content.address,
            relation=DomainRelation.SUBSET,
            provenance=EdgeProvenance.STRUCTURAL,
            condition=lineage.where.conditional,
        )
    if isinstance(lineage, RowsetItem):
        body = lineage.rowset.select
        # A scoped join in the body collapses join-group members onto one
        # rendered key: the output's domain is then the GROUP's (a FULL body
        # key is the union of both members — a proper superset of either), so
        # neither ≡ nor ⊑ against the single content concept holds. Mint
        # nothing rather than a lying edge.
        if isinstance(body, SelectLineage) and body.scoped_joins:
            return None
        where = body.where_clause
        having = body.having_clause
        restricting = where if where is not None else having
        # A body `limit N` truncates rows the where/having gate can't see:
        # the output is a proper subset the condition (if any) UNDERSTATES,
        # so the edge must be an UNCONDITIONED ⊑ — a conditioned edge could
        # prove same-class equality via condition_implies, and ≡ lies in the
        # ⊒ direction (the 2026-07-03 mint audit's one reachable hole).
        limited = body.limit is not None
        if restricting is not None:
            # a HAVING also restricts the body; the edge carries the WHERE
            # when both exist (condition completeness is a consumer concern
            # once the narrowing pass migrates — direction is what matters).
            condition = None if limited else restricting.conditional
            return DomainEdge(
                source=concept.address,
                target=lineage.content.address,
                relation=DomainRelation.SUBSET,
                provenance=EdgeProvenance.STRUCTURAL,
                condition=condition,
            )
        if limited:
            return DomainEdge(
                source=concept.address,
                target=lineage.content.address,
                relation=DomainRelation.SUBSET,
                provenance=EdgeProvenance.STRUCTURAL,
            )
        # Unfiltered, unlimited body ≡ soundness (audited 2026-07-03): a
        # MULTI-SOURCE body cannot silently drop content rows — enrichment
        # sourcing is always-preserving (phase 2), planner-emitted INNER zips
        # require complete-by-declaration bindings on both sides, and an
        # all-partial key has no complete source so the unresolvable gate
        # rejects the query.
        return DomainEdge(
            source=concept.address,
            target=lineage.content.address,
            relation=DomainRelation.EQUAL,
            provenance=EdgeProvenance.STRUCTURAL,
        )
    return None


def _unique_concepts(environment: Any) -> Iterable[Any]:
    seen: set[str] = set()
    for concept in environment.concepts.values():
        if concept.address in seen:
            continue
        seen.add(concept.address)
        yield concept


def mint_structural_edges(environment: Any) -> list[DomainEdge]:
    out: list[DomainEdge] = []
    for concept in _unique_concepts(environment):
        edge = structural_domain_edge(concept)
        if edge is not None:
            out.append(edge)
    return out


def mint_binding_edges(environment: Any) -> list[BindingEdge]:
    out: list[BindingEdge] = []
    for datasource in environment.datasources.values():
        non_partial_for = datasource.non_partial_for
        for column in datasource.columns:
            complete = column.is_complete
            out.append(
                BindingEdge(
                    datasource=datasource.identifier,
                    safe_identifier=datasource.safe_identifier,
                    concept=column.concept.address,
                    complete=complete,
                    condition=(
                        non_partial_for.conditional
                        if not complete and non_partial_for is not None
                        else None
                    ),
                )
            )
    return out


def _row_determinants(datasource: Any) -> frozenset[str]:
    """What a table's bindings are a function of: its grain, plus the
    discriminator it binds when it is a `complete where` arm, which is unique
    on its grain only among its own rows (`Stack.unbound_arm_repeats_grain`).
    A `~` column is unique per row all the same: partiality bounds a value's
    domain (`DomainGraph.covers`), not its uniqueness."""
    grain = frozenset(datasource.grain.components)
    non_partial_for = datasource.non_partial_for
    if not grain or non_partial_for is None:
        return grain
    bound = {column.concept.address for column in datasource.columns}
    return grain | {
        c.address for c in non_partial_for.concept_arguments if c.address in bound
    }


def _is_alias(lineage: Any) -> bool:
    from trilogy.core.models.author import Function
    from trilogy.core.models.build import BuildFunction

    return (
        isinstance(lineage, (Function, BuildFunction))
        and lineage.operator == FunctionType.ALIAS
    )


def derived_key_inputs(concept: Any, concepts: Any = None) -> frozenset[str]:
    """The grain of a derived key's inputs (`key cls <- case ...`): its values
    are its own grain, but it is a function of those rows, as a property is of
    its keys. Empty for anything else, a rename of a key included."""
    lineage = concept.lineage
    if (
        concept.purpose != Purpose.KEY
        or concept.derivation != Derivation.BASIC
        or lineage is None
    ):
        return frozenset()
    args = [
        (concepts.get(arg.address) if concepts else None) or arg
        for arg in lineage.concept_arguments
    ]
    if _is_alias(lineage) and all(arg.purpose == Purpose.KEY for arg in args):
        return frozenset()
    out: set[str] = set()
    for arg in args:
        if arg.grain:
            out |= arg.grain.components
    return frozenset(out - {concept.address})


def _bare_value(concept: Any, environment: Any, read_back: dict[str, Any]) -> bool:
    """`max(x) - max(x) by k` read back from a rowset: the bare aggregate is
    read at the body's grain, so `k` alone determines no value of it."""
    return (
        concept.address in read_back
        and concept.derivation == Derivation.BASIC
        and concept.lineage is not None
        and _reads_bare_aggregate(concept.lineage, environment)
    )


def _declared_keys(
    concept: Any, environment: Any, read_back: dict[str, Any]
) -> frozenset[str]:
    """A bare value is keyed by the grain of the select it is read in; any
    other concept by its own keys."""
    if _bare_value(concept, environment, read_back):
        grain = read_back[concept.address].grain.components
        return frozenset(grain) - {concept.address}
    return frozenset(concept.keys or derived_key_inputs(concept, environment.concepts))


def mint_fd_edges(environment: Any) -> list[FDEdge]:
    out: list[FDEdge] = []
    concepts = list(_unique_concepts(environment))
    read_back = {
        c.lineage.content.address: c.lineage.rowset.select
        for c in concepts
        if isinstance(c.lineage, RowsetItem)
    }
    for concept in concepts:
        keys = _declared_keys(concept, environment, read_back)
        if keys:
            out.append(
                FDEdge(
                    determinants=keys,
                    dependent=concept.address,
                    provenance=EdgeProvenance.DECLARED,
                )
            )
    for datasource in environment.datasources.values():
        grain = _row_determinants(datasource)
        if not grain:
            continue
        for column in datasource.columns:
            address = column.concept.address
            if address in grain:
                continue
            out.append(
                FDEdge(
                    determinants=grain,
                    dependent=address,
                    provenance=EdgeProvenance.BINDING,
                    scope=datasource.identifier,
                )
            )
    return out


# id(environment) -> (weak handle, mutation stamp, minted edge tuples). Same
# identity idiom as functional_dependency._FACTS_CACHE, PLUS a mutation stamp:
# the AUTHOR environment, unlike a BuildEnvironment, mutates between statements
# (each parse adds concepts), so identity alone cannot prove freshness. The
# stamp is the write counters of the two dicts minting reads — overlay
# push/pop counts as a write (see EnvironmentConceptDict.mutations).
_MINTED_CACHE: dict[
    int,
    tuple[
        ReferenceType,
        tuple[int, int],
        tuple[tuple[DomainEdge, ...], tuple[BindingEdge, ...], tuple[FDEdge, ...]],
    ],
] = {}


def _evict_minted(key: int, _dead: ReferenceType) -> None:
    _MINTED_CACHE.pop(key, None)
    _ASSEMBLED_CACHE.pop(key, None)


def _minted_edges(
    environment: Any,
) -> tuple[tuple[DomainEdge, ...], tuple[BindingEdge, ...], tuple[FDEdge, ...]]:
    key = id(environment)
    stamp = (environment.concepts.mutations, environment.datasources.mutations)
    cached = _MINTED_CACHE.get(key)
    if cached is not None and cached[0]() is environment and cached[1] == stamp:
        return cached[2]
    minted = (
        tuple(mint_structural_edges(environment)),
        tuple(mint_binding_edges(environment)),
        tuple(mint_fd_edges(environment)),
    )
    _MINTED_CACHE[key] = (ref(environment, partial(_evict_minted, key)), stamp, minted)
    return minted


# id(environment) -> (minted tuple the entry was built against, declared edge
# identities -> assembled graph). Freshness rides on the minted tuple's object
# identity: `_minted_edges` returns a new tuple whenever the environment state
# stamp moves, so `entry minted is current minted` proves the whole entry.
# Evicted alongside _MINTED_CACHE by the same weakref callback. Holds no
# reference to the environment (edges are plain address strings), so the entry
# cannot keep its own key alive.
_ASSEMBLED_CACHE: dict[
    int,
    tuple[
        tuple[tuple[DomainEdge, ...], tuple[BindingEdge, ...], tuple[FDEdge, ...]],
        dict[tuple[tuple, ...], DomainGraph],
    ],
] = {}


def assemble_full_graph(environment: Any, declared: DomainGraph) -> DomainGraph:
    """The BuildEnvironment graph: the declared edges (global + this build's
    scoped overlay, already collected in `declared`) plus structural, binding
    and FD edges minted from the author environment. Linear in model size —
    and re-run once per materialization (11x on a nested-heavy statement), so
    the assembled graph is cached per (environment state, declared edge set):
    it is a pure function of the two, no consumer mutates a built graph
    (`with_overlay` copies), and edge objects are plain shared data."""
    minted = _minted_edges(environment)
    key = id(environment)
    entry = _ASSEMBLED_CACHE.get(key)
    if entry is None or entry[0] is not minted:
        entry = (minted, {})
        _ASSEMBLED_CACHE[key] = entry
    # Only `declared.edges` is consumed below, so it alone keys the entry —
    # widen this if the assembly ever starts reading declared bindings/FDs.
    declared_key = tuple(e.identity() for e in declared.edges)
    cached = entry[1].get(declared_key)
    if cached is not None:
        return cached
    graph = DomainGraph(edges=declared.edges)
    structural, bindings, fds = minted
    for edge in structural:
        graph.add_edge(edge)
    for binding in bindings:
        graph.add_binding(binding)
    for fd in fds:
        graph.add_fd(fd)
    entry[1][declared_key] = graph
    return graph
