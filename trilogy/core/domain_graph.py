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

from collections.abc import Callable, Iterable
from dataclasses import replace
from typing import Self

from trilogy.core.domain_edges import (
    BindingEdge,
    DomainEdge,
    EdgeScope,
    declared_edge_from_join,
)
from trilogy.core.domain_graph_proofs import DomainGraphProofs
from trilogy.core.enums import JoinType


class DomainGraph(DomainGraphProofs):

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

    def with_conditions_met(self, met: Callable[[BindingEdge], bool]) -> Self:
        """Copy where a conditioned binding `met` accepts is complete
        outright: for a statement its WHERE implies, a `complete where`
        datasource holds the whole domain."""
        holding = tuple(
            i
            for i, b in enumerate(self.binding_edges)
            if b.condition is not None and met(b)
        )
        if not holding:
            return self
        # one copy per set of met bindings, so statements filtered alike share
        # its closures
        known = self._conditions_met.get(holding)
        if known is None:
            promoted = list(self.binding_edges)
            for i in holding:
                promoted[i] = replace(promoted[i], complete=True, condition=None)
            known = self._conditions_met[holding] = type(self)(
                edges=self.edges, binding_edges=promoted, fd_edges=self.fd_edges
            )
        return known

    def with_overlay(self, edges: Iterable[DomainEdge] | None = None) -> "DomainGraph":
        """Copy-on-write view: a new graph with this graph's edges plus the
        statement overlay. Never mutates the base."""
        return DomainGraph(
            edges=[*self.edges, *(edges or [])],
            binding_edges=self.binding_edges,
            fd_edges=self.fd_edges,
        )

    # --- canonical collapse (union-find over declared edges) ---------------

    # --- registry derivations (phase 3 step 1 compat shims) ----------------

    # --- resolution semantics ----------------------------------------------

    # --- contradiction lint --------------------------------------------------
