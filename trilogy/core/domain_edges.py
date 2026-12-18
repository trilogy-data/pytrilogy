"""The domain graph's edges: a value-set relation between two concepts
(`DomainEdge`), a datasource's binding of one (`BindingEdge`), a functional
dependency (`FDEdge`), and the edges a join or a lineage declares."""

from collections.abc import Iterable
from dataclasses import dataclass
from enum import Enum
from typing import Any

from trilogy.core.enums import JoinType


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
    from trilogy.core.models.author.concept import ConceptRef
    from trilogy.core.models.author.functions import FilterItem, Function
    from trilogy.core.models.author.lineage import RowsetItem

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
        return _rowset_domain_edge(concept.address, lineage)
    return None


def _rowset_domain_edge(address: str, lineage: Any) -> DomainEdge | None:
    """The edge a rowset output implies against its body content concept."""
    from trilogy.core.models.author.lineage import SelectLineage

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
            source=address,
            target=lineage.content.address,
            relation=DomainRelation.SUBSET,
            provenance=EdgeProvenance.STRUCTURAL,
            condition=condition,
        )
    if limited:
        return DomainEdge(
            source=address,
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
        source=address,
        target=lineage.content.address,
        relation=DomainRelation.EQUAL,
        provenance=EdgeProvenance.STRUCTURAL,
    )
