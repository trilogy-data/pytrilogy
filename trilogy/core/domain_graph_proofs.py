"""What a domain graph proves: equivalence, subset and relation between
concepts, and what a set of concepts determines or covers."""

from collections.abc import Collection, Iterable
from typing import Any

from trilogy.core.domain_edges import (
    DomainEdge,
    DomainRelation,
    EdgeProvenance,
    ResolvedRelation,
)
from trilogy.core.domain_graph_keys import DomainGraphKeys
from trilogy.core.union_find import find


class DomainGraphProofs(DomainGraphKeys):
    """What a domain graph proves: equivalence, subset and relation between
    concepts, and what a set of concepts determines or covers."""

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
        from trilogy.core.models.build.condition_implication import condition_implies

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
