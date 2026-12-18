"""What an environment's bindings and merges declare: the functional
dependencies its datasources bind, and a `merge` as a join pair."""

from __future__ import annotations

from collections.abc import Iterable

from trilogy.core.domain_minting import derived_key_inputs
from trilogy.core.enums import Derivation, JoinType, Modifier, Purpose
from trilogy.core.exceptions import InvalidSyntaxException
from trilogy.core.models.author.concept import Concept
from trilogy.core.models.environment.definitions import EnvironmentDefinitions


class EnvironmentBindings(EnvironmentDefinitions):
    """What an environment's bindings and merges declare: the functional
    dependencies its datasources bind, and a `merge` as a join pair."""

    def binding_fds(self) -> tuple[tuple[frozenset[str], frozenset[str]], ...]:
        """(determinants, bound) per datasource: a table binding columns at
        its grain declares each a function of its rows, the foreign key on a
        fact table included. An arm is unique on its grain only among its own
        rows, so its determinants add the discriminator it binds
        (`Stack.unbound_arm_repeats_grain`). Every table contributes its own
        dependency; none overwrites another's."""
        stamp = (self.datasources.content_version, self.concepts.content_version)
        if self._binding_fds is not None and self._binding_fds[0] == stamp:
            return self._binding_fds[1]
        self._binding_closures = {}
        out: list[tuple[frozenset[str], frozenset[str]]] = []
        for datasource in self.datasources.values():
            grain = datasource.grain
            if not grain or not grain.components:
                continue
            bound = frozenset(c.concept.address for c in datasource.columns)
            arm = (
                frozenset(
                    c.address for c in datasource.non_partial_for.concept_arguments
                )
                if datasource.non_partial_for is not None
                else frozenset()
            )
            determinants = frozenset(grain.components) | (arm & bound)
            out.append((determinants, bound - determinants))
        # A declared property is a function of its keys, which is how a key
        # can determine an arm's discriminator (`property tree_id.source`).
        # So is a key declared by derivation of its inputs' rows.
        for concept in self.concepts.values():
            if (
                concept.keys
                and concept.purpose == Purpose.PROPERTY
                and concept.derivation != Derivation.FILTER
            ):
                out.append((frozenset(concept.keys), frozenset({concept.address})))
            elif inputs := derived_key_inputs(concept, self.concepts):
                out.append((inputs, frozenset({concept.address})))
        self._binding_fds = (stamp, tuple(out))
        return self._binding_fds[1]

    def binding_determines(self, determinants: Iterable[str], address: str) -> bool:
        """Whether datasource bindings make `address` a function of
        `determinants`, transitively."""
        return address in self.binding_closure(determinants)

    def bound_on(self, address: str) -> frozenset[str]:
        """The determinants of every table binding `address` beside them: the
        rows a key is read on outside its own table."""
        out: set[str] = set()
        for determinants, bound in self.binding_fds():
            if address in bound:
                out |= determinants
        return frozenset(out)

    def binding_closure(self, determinants: Iterable[str]) -> frozenset[str]:
        rows = self.binding_fds()
        seed = frozenset(determinants)
        cached = self._binding_closures.get(seed)
        if cached is not None:
            return cached
        closure = set(seed)
        changed = True
        while changed:
            changed = False
            for keys, bound in rows:
                if keys <= closure and not bound <= closure:
                    closure |= bound
                    changed = True
        result = self._binding_closures[seed] = frozenset(closure)
        return result

    @staticmethod
    def merge_to_join(
        source: Concept,
        target: Concept,
        modifiers: list[Modifier],
        relation: JoinType | None = None,
    ) -> tuple[str, str, JoinType] | None:
        """Normalize a merge onto the tuple its query-scoped join spelling
        produces: `merge subset a = b` / `merge a into ~b` is `subset join`,
        `merge union a = b` is `union join`, `merge a into b` is `equal join`."""
        if source.address == target.address:
            return None
        if relation is None:
            relation = (
                JoinType.SUBSET if Modifier.PARTIAL in modifiers else JoinType.EQUAL
            )
        if relation is JoinType.SUBSET:
            return (target.address, source.address, JoinType.LEFT_OUTER)
        if relation is JoinType.UNION:
            return (source.address, target.address, JoinType.FULL)
        return (source.address, target.address, JoinType.EQUAL)

    def add_merge_join(
        self,
        source: Concept,
        target: Concept,
        modifiers: list[Modifier],
        relation: JoinType | None = None,
    ) -> bool:
        if self.frozen:
            raise ValueError("Environment is frozen, cannot merge concepts")
        pair = self.merge_to_join(source, target, modifiers, relation)
        if pair is None or pair in self.merges:
            return False
        self._lint_merge_declaration(pair, source, target)
        self.merges.append(pair)
        return True

    def _lint_merge_declaration(
        self,
        pair: tuple[str, str, JoinType],
        source: Concept,
        target: Concept,
    ) -> None:
        """Author-time contradiction lint: check the new declared domain edge
        against prior merge declarations plus the two endpoints' own
        structural derivation edges. Deliberately shallow — the full graph is
        a build-time artifact; this only needs the facts already in hand."""
        from trilogy.core.domain_edges import (
            EdgeScope,
            declared_edge_from_join,
            structural_domain_edge,
            tag_scoped_joins,
        )
        from trilogy.core.domain_graph import DomainGraph

        edge = declared_edge_from_join(*pair, scope=EdgeScope.GLOBAL)
        if edge is None:
            return
        cached = self._merge_lint_graph
        if cached is None or cached[0] != len(self.merges):
            graph = DomainGraph.from_scoped_joins(tag_scoped_joins(merges=self.merges))
        else:
            graph = cached[1]
        probe = graph.with_overlay(
            structural
            for concept in (source, target)
            if (structural := structural_domain_edge(concept)) is not None
        )
        reason = probe.contradicts(edge)
        if reason:
            raise InvalidSyntaxException(f"Invalid merge declaration: {reason}")
        # The caller appends `pair` next; carry the base graph forward to
        # that length so the next declaration extends it rather than
        # re-deriving every prior merge's edge.
        graph.add_edge(edge)
        self._merge_lint_graph = (len(self.merges) + 1, graph)
