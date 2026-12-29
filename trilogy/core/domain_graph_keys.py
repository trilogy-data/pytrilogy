"""A domain graph's edges, their canonical collapse, and the key sets read
off them: subsets, relation keys, bindings and grain keys."""

from collections.abc import Iterable
from typing import Self, TypeVar

from trilogy.core.domain_edges import (
    BindingEdge,
    DomainEdge,
    DomainRelation,
    EdgeProvenance,
    EdgeScope,
    FDEdge,
)
from trilogy.core.union_find import find

EdgeT = TypeVar("EdgeT", DomainEdge, BindingEdge, FDEdge)


def _first_by_identity(edges: Iterable[EdgeT]) -> dict[tuple, EdgeT]:
    out: dict[tuple, EdgeT] = {}
    for edge in edges:
        out.setdefault(edge.identity(), edge)
    return out


class DomainGraphKeys:
    """A domain graph's edges, their canonical collapse, and the key sets read
    off them: subsets, relation keys, bindings and grain keys."""

    def __init__(
        self,
        edges: Iterable[DomainEdge] | None = None,
        binding_edges: Iterable[BindingEdge] | None = None,
        fd_edges: Iterable[FDEdge] | None = None,
    ):
        by_edge = _first_by_identity(edges or ())
        by_binding = _first_by_identity(binding_edges or ())
        by_fd = _first_by_identity(fd_edges or ())
        self.edges: list[DomainEdge] = list(by_edge.values())
        self.binding_edges: list[BindingEdge] = list(by_binding.values())
        self.fd_edges: list[FDEdge] = list(by_fd.values())
        self._edge_keys: set[tuple] = set(by_edge)
        self._binding_keys: set[tuple] = set(by_binding)
        self._fd_keys: set[tuple] = set(by_fd)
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
        # positions of the bindings a statement completes -> the graph it reads
        self._conditions_met: dict[tuple[int, ...], Self] = {}
        # `grain_pin._entity_keys` answers, a fact of the environment state
        # these edges were minted from
        self.entity_keys: dict[str, frozenset[str]] = {}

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
        self._conditions_met.clear()
        self.entity_keys.clear()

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
