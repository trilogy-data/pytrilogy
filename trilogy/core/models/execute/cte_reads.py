"""Where a CTE reads a concept: the parent columns a join key coalesces,
the alias it reads a column under, and how it renders the binding."""

from __future__ import annotations

from collections import defaultdict
from typing import TYPE_CHECKING

from trilogy.core.enums import FunctionType, JoinType
from trilogy.core.exceptions import UnionOutputResolutionError
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.functions import BuildAggregateWrapper, BuildFunction
from trilogy.core.models.build.lineage import BuildMultiSelectLineage, BuildRowsetItem
from trilogy.core.models.datasource.columns import RawColumnExpr
from trilogy.core.models.execute.cte_sources import CTESources
from trilogy.core.models.execute.filters import _spells
from trilogy.core.models.execute.joins import Join, _pair_side
from trilogy.core.models.execute.pairs import coalesced_key_groups

if TYPE_CHECKING:
    from trilogy.core.models.execute.cte import CTE, UnionCTE

INVALID_ALIAS_PREFIX = "INVALID_ALIAS"


class CTEReads(CTESources):
    """Where a CTE reads a concept: the parent columns a join key coalesces,
    the alias it reads a column under, and how it renders the binding."""

    if TYPE_CHECKING:

        def source_key_for(self, source: str | CTE | UnionCTE) -> str: ...

        def alias_of(self, node: CTE | UnionCTE) -> str: ...

    def outer_join_key_class(self, address: str) -> list[BuildConcept]:
        """Transitive equivalence class of ``address`` under this CTE's
        outer-join keys (LEFT/RIGHT/FULL). More than one member means no
        single side is guaranteed non-null, so the key must render null-safely
        (coalesced across members)."""
        adjacent: dict[str, set[str]] = defaultdict(set)
        for join in self.joins:
            if not isinstance(join, Join) or join.join_type not in (
                JoinType.LEFT_OUTER,
                JoinType.RIGHT_OUTER,
                JoinType.FULL,
            ):
                continue
            for pair in join.pairs or []:
                left = pair.left.address
                right = pair.right.address
                if left == right:
                    continue
                adjacent[left].add(right)
                adjacent[right].add(left)
        if address not in adjacent:
            return []
        pending = [address]
        seen: set[str] = set()
        concepts: list[BuildConcept] = []
        while pending:
            current = pending.pop()
            if current in seen:
                continue
            seen.add(current)
            concept = self.get_concept(current)
            if concept is not None:
                concepts.append(concept)
            pending.extend(adjacent[current] - seen)
        return concepts

    def inner_join_key_sources(self, address: str) -> set[str]:
        """Sources this CTE's INNER joins equate on ``address`` (or a
        pseudonym of it, a merged key spelled at its own side): on every
        surviving row the sides agree, so any one of them renders the key."""
        concept = self.get_concept(address)
        spellings = {address} | (set(concept.pseudonyms) if concept else set())
        out: set[str] = set()
        for join in self.joins:
            if not isinstance(join, Join) or join.join_type is not JoinType.INNER:
                continue
            for group in coalesced_key_groups(
                (
                    pair
                    for pair in join.pairs or []
                    if _spells(pair.left, spellings) and _spells(pair.right, spellings)
                ),
                _pair_side,
            ):
                out.add(join.right.name)
                names = {pair.node.name for pair in group}
                if len(names) == 1:
                    out |= names
        return out

    def column_reads(self, concept: BuildConcept) -> list[tuple[BuildConcept, str]]:
        """The parent columns, as (concept, source), that ``concept`` renders
        from in this CTE; more than one renders coalesced. An outer-join key
        reads every in-scope member of its class, since any side may be the
        padded NULL. A bound column reads its in-scope sources, or one of them
        when an INNER join equates them all on this key. Empty when unbound."""
        scope = self.from_scope_aliases()
        key_class = self.outer_join_key_class(concept.address)
        if len(key_class) > 1:
            reads: dict[tuple[str, str], tuple[BuildConcept, str]] = {}
            for member in key_class:
                for source in self.source_map.get(member.address, []):
                    key = self.source_key_for(source)
                    alias = self.get_alias(member, source)
                    if key not in scope or (
                        isinstance(alias, str)
                        and alias.startswith(INVALID_ALIAS_PREFIX)
                    ):
                        continue
                    # a non-column alias renders the same off any source
                    column = key if isinstance(alias, str) else ""
                    reads.setdefault((column, str(alias)), (member, source))
            if len(reads) > 1:
                return self._preserved_own_read(concept, list(reads.values()))
        sources = list(self.source_map.get(concept.address, []))
        if len(sources) > 1:
            # An existence-only parent (the HAVING semijoin CTE) can leak into
            # source_map; prefer FROM-scope providers whenever any exist.
            sources = [s for s in sources if self.source_key_for(s) in scope] or sources
        if len(sources) > 1 and self.inner_join_key_sources(concept.address) >= set(
            sources
        ):
            sources = sorted(sources, key=self._plan_of)[:1]
        return [(concept, source) for source in sources]

    def _preserved_own_read(
        self, concept: BuildConcept, reads: list[tuple[BuildConcept, str]]
    ) -> list[tuple[BuildConcept, str]]:
        """Under a lone LEFT/RIGHT join the preserved side is never padded, and
        a padded side's key equals it whenever present, so the class coalesces
        to its preserved reads alone: the concept's own column there, else the
        one preserved read."""
        if len(self.joins) != 1 or not isinstance(self.joins[0], Join):
            return reads
        join = self.joins[0]
        right = self.alias_of(join.right)
        if join.join_type is JoinType.RIGHT_OUTER:
            preserved = frozenset({right})
        elif join.join_type is JoinType.LEFT_OUTER:
            preserved = self.from_scope_aliases() - {right}
        else:
            return reads
        kept = [r for r in reads if self.source_key_for(r[1]) in preserved]
        own = [r for r in kept if r[0].address == concept.address]
        return own[:1] or kept or reads

    def from_scope_aliases(self) -> frozenset[str]:
        """Alias tokens referenceable in this CTE's rendered FROM clause: the
        base plus every join participant. A parent wired in only through an
        EXISTS subquery (the post-aggregation HAVING semijoin) is in
        parent_ctes, and can appear in source_map, but is not in scope."""
        held = self._render_scope
        if held is None:
            return self._from_scope_aliases()
        if held.from_scope_aliases is None:
            held.from_scope_aliases = self._from_scope_aliases()
        return held.from_scope_aliases

    def _from_scope_aliases(self) -> frozenset[str]:
        scope = {self.base_alias}
        for join in self.joins:
            if not isinstance(join, Join):
                continue
            scope.update(self.alias_of(c) for c in join.participants())
        return frozenset(scope)

    def get_alias(
        self, concept: BuildConcept, source: str | None = None
    ) -> str | RawColumnExpr | BuildFunction | BuildAggregateWrapper:
        for cte in self.parent_ctes:
            if concept.address in cte.output_columns:
                if source and source != cte.name:
                    continue
                # A normal parent (incl. a materialized DatasourceCTE) is
                # referenced as ``name.safe_address``. Inlined datasources are
                # not in parent_ctes; the fallback below handles them.
                return concept.safe_address

        # A derived-key FULL join coalesces the canonical key across both sides;
        # the null-extendable side outputs it under a pseudonym column, so
        # render that side's own column. Walk the pseudonym closure so a
        # transitively-equivalent key resolves (an OUTER merge key whose only
        # pseudonym is a binding key that is itself a pseudonym of the rendered
        # join-key alias), and prefer a non-hidden member: a hidden column is
        # absent from the source's SELECT, so referencing it is invalid SQL.
        for cte in self.parent_ctes:
            if source and source != cte.name:
                continue
            by_address = {col.address: col for col in cte.output_columns}
            # Pseudonym sets on chained merged keys (`a=b=c`) are pairwise, not
            # closed: a and c may relate only through an ABSENT intermediate b
            # (both list b as a pseudonym), so walk undirected pseudonym edges
            # rather than requiring direct adjacency to a present column.
            edges: dict[str, set[str]] = defaultdict(set)
            for col in cte.output_columns:
                for pseudonym in col.pseudonyms:
                    edges[col.address].add(pseudonym)
                    edges[pseudonym].add(col.address)
            for pseudonym in concept.pseudonyms:
                edges[concept.address].add(pseudonym)
                edges[pseudonym].add(concept.address)
            seen: set[str] = set()
            frontier = [concept.address]
            hidden_match: str | None = None
            while frontier:
                addr = frontier.pop()
                if addr in seen:
                    continue
                seen.add(addr)
                # sorted: several equivalent members can match and the first
                # non-hidden one wins, so traversal order must be stable.
                frontier.extend(sorted(edges.get(addr, set()) - seen))
                match = by_address.get(addr)
                if match is None or addr == concept.address:
                    continue
                if addr not in cte.hidden_concepts:
                    return match.safe_address
                hidden_match = match.safe_address
            if hidden_match is not None:
                return hidden_match

        # An inlined datasource exposes *all* its raw columns to the consumer,
        # not just the leaf's pruned projection (e.g. ``_raw_name`` backing a
        # derived ``name``). Resolve those through the underlying datasource.
        inlined = self.inlined_parent_providing(concept)
        if inlined is not None and (source is None or source == inlined.name):
            return inlined.consumer_column(concept)

        try:
            return self.source.get_alias(concept, source=source)
        except ValueError as e:
            return f"{INVALID_ALIAS_PREFIX}: {e!s}"

    def render_binding(
        self, concept: BuildConcept, seen: frozenset[str] = frozenset()
    ) -> tuple[str, ...]:
        """What ``concept`` renders as in this CTE: the parent column it reads,
        or the expression it computes. Aliases, ``group(x, ...)``, rowset items
        and aligned multiselect columns render as their content, so they bind
        to it; an unbound column renders through a pseudonym or canonical
        sibling this CTE does bind."""
        seen = seen | {concept.address}
        reads = self.column_reads(concept)
        if reads:
            return (
                "columns",
                *sorted(
                    f"{self.source_key_for(source)}.{self.get_alias(member, source)}"
                    for member, source in reads
                ),
            )
        lineage = concept.lineage
        if isinstance(lineage, BuildRowsetItem):
            return self.render_binding(lineage.content, seen)
        if (
            isinstance(lineage, BuildFunction)
            and lineage.operator in (FunctionType.ALIAS, FunctionType.GROUP)
            and isinstance(lineage.arguments[0], BuildConcept)
        ):
            return self.render_binding(lineage.arguments[0], seen)
        if isinstance(lineage, BuildMultiSelectLineage):
            try:
                return self.render_binding(lineage.find_source(concept, self), seen)
            except UnionOutputResolutionError:
                return ("address", concept.address)
        if lineage is not None:
            return ("expression", str(lineage))
        for other in self.output_columns:
            if other.address in seen or not self.source_map.get(other.address, []):
                continue
            if (
                other.address in concept.pseudonyms
                or concept.address in other.pseudonyms
                or other.canonical_address == concept.canonical_address
            ):
                return self.render_binding(other, seen)
        return ("address", concept.address)
