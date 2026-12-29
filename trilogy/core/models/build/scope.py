"""What a build reads its names through: the statement's scoped joins
(`JoinScope`), the environment's locals and their pseudonyms."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Collection
from dataclasses import dataclass, field
from typing import Any

from trilogy.core.domain_edges import EdgeScope
from trilogy.core.domain_graph import DomainGraph
from trilogy.core.enums import (
    SYMMETRIC_JOIN_TYPES,
    DatasourceState,
    Derivation,
    FunctionType,
    JoinType,
)
from trilogy.core.exceptions import InvalidSyntaxException
from trilogy.core.models.author.concept import Concept
from trilogy.core.models.author.functions import Function
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.environment.environment import Environment


def _rename_source(concept: Concept | None) -> str | None:
    lineage = concept.lineage if concept is not None else None
    if (
        isinstance(lineage, Function)
        and lineage.operator == FunctionType.ALIAS
        and len(lineage.concept_arguments) == 1
    ):
        return lineage.concept_arguments[0].address
    return None


def get_canonical_pseudonyms(environment: Environment) -> dict[str, set[str]]:
    roots: dict[str, set[str]] = defaultdict(set)
    for k, v in environment.concepts.items():
        roots[v.address].add(k)
        for x in v.pseudonyms:
            roots[v.address].add(x)
    for k, v in environment.alias_origin_lookup.items():
        lookup = environment.concepts[k].address
        roots[lookup].add(v.address)
        for x2 in v.pseudonyms:
            roots[lookup].add(x2)
    return roots


def scope_tagged_joins(
    joins: list[tuple[str, str, JoinType]],
    environment: Environment,
) -> list[tuple[tuple[str, str, JoinType], EdgeScope]]:
    """Tag each build-scoped join tuple with its declaration scope: a tuple
    persisted on the environment is a global `merge`, anything else arrived
    from a statement. The tuple alone decides what it declares; the scope
    says where (a global edge lives in every statement)."""
    global_merges = set(environment.merges)
    return [
        (
            join,
            EdgeScope.GLOBAL if join in global_merges else EdgeScope.STATEMENT,
        )
        for join in joins
    ]


@dataclass
class EnvUnit:
    """One top-level step of `Factory._build_environment`, with the
    `local_concepts` names its build READ (footprint) and WROTE. The footprint
    is the exact overlay-sensitivity set: under a fixed (environment,
    scoped-join set), a unit's result can differ between materializations only
    through a `local_concepts` lookup — address lookups in `__build_concept`,
    minted-name lookups in `instantiate_concept` — so a unit whose footprint
    misses every changed name reproduces the baseline result."""

    section: str
    key: str
    author_ref: Any
    canonical_addr: str | None
    footprint: frozenset[str]
    written: tuple[str, ...]

    def rebound(self, author_ref: Any) -> EnvUnit:
        """This unit for a duplicate of its environment."""
        return EnvUnit(
            self.section,
            self.key,
            author_ref,
            self.canonical_addr,
            self.footprint,
            self.written,
        )


@dataclass
class EnvBaseline:
    """A context-free (no select overlay) environment materialization plus the
    per-unit footprints needed to replay only what an overlay changes. Scoped
    to one resolution's `BuildCaches` under one scoped-join set — never reused
    across environments or join sets."""

    environment: Any
    end_locals: dict[str, BuildConcept]
    units: list[EnvUnit]
    # (section, key) of every unit built, so `build_environment_extend` can
    # append the units an author environment gained since.
    unit_keys: set[tuple[str, str]] = field(default_factory=set)
    # `len(base.concepts.data)` when last recorded/extended: the cheap
    # "anything new?" test for `Environment.ensure_baseline`.
    concept_count: int = 0


def rebase_locals(donor: EnvBaseline, dirty: set[str]) -> dict[str, BuildConcept]:
    """The donor's builds a rebase onto `dirty` keeps: everything but the
    dirty names and what only dirty units wrote. A minted name is spelled
    from the addresses it reads, so one written under a rebound concept
    keeps its name and loses its meaning; a unit that is kept and reads it
    reads none of the dirty names, so its copy is still right."""
    kept: set[str] = set()
    written: set[str] = set()
    for unit in donor.units:
        if unit.key in dirty:
            written.update(unit.written)
        else:
            kept.update(unit.footprint)
            kept.add(unit.key)
    purged = dirty | (written - kept)
    return {
        name: built for name, built in donor.end_locals.items() if name not in purged
    }


class JoinScope:
    """Everything a Factory derives from its scoped-join set: the declared
    domain graph, the substitution / identity registries and the pseudonym map
    augmented with the join groups' mutual links. A pure function of
    (environment, scoped_joins, pseudonym_map), so a materialization builds it
    once and every sub-factory under the same join set (one per datasource,
    hundreds of them) adopts it instead of re-deriving it. The endpoint
    identity validation runs here, once per scope."""

    def __init__(
        self,
        environment: Environment,
        scoped_joins: list[tuple[str, str, JoinType]] | None,
        pseudonym_map: dict[str, set[str]] | None,
    ):
        self.scoped_joins: list[tuple[str, str, JoinType]] = scoped_joins or []
        # The declared-edge domain graph for this build: every scoped join is
        # a domain DECLARATION (subset / equal / incomparable) and the legacy
        # registries below are graph queries (docs/domain_graph_design.md).
        self.domain_graph = DomainGraph.from_scoped_joins(
            scope_tagged_joins(self.scoped_joins, environment)
        )
        self.scoped_merge_map = dict(self.domain_graph.canonical_map())
        # what a build's grain normalization reads; keys caches shared across
        # join sets
        self.merge_token = frozenset(self.scoped_merge_map.items())
        self.scoped_partial_sources = self.domain_graph.subset_sources()
        # A global `merge` IS a scoped join persisted on the environment (EQUAL
        # / FULL union / LEFT subset). It resolves identically to the equivalent
        # query-scoped join; the only difference is scope (merges are re-injected
        # at sub-build boundaries, query joins are not).
        full_join_sources = {
            source
            for source, target, join_type in self.scoped_joins
            if join_type in SYMMETRIC_JOIN_TYPES
        }
        self.scoped_merge_sources_by_target: dict[str, set[str]] = defaultdict(set)
        for source, target in self.scoped_merge_map.items():
            self.scoped_merge_sources_by_target[target].add(source)
        # FULL-join canonical keys (graph EQUAL/∦ endpoints) and LEFT anchor keys
        # (declared-subset anchors) are no longer materialized here — join
        # resolution queries them from BuildEnvironment.domain_graph directly
        # (outer_relation_keys / left_anchor_keys).
        self._validate_scoped_join_endpoint_identity(environment)
        coalescing_endpoints = self.domain_graph.coalescing_relation_members()
        rowset_outer = [
            (s, t)
            for s, t, jt in self.scoped_joins
            if _rowset_outer_pair(environment, coalescing_endpoints, s, t, jt)
        ]
        self.scoped_rowset_outer_sources: set[str] = {s for s, _ in rowset_outer}
        self.scoped_rowset_outer_targets: set[str] = {t for _, t in rowset_outer}
        self.scoped_key_merge_map = {
            source: target
            for source, target in self.scoped_merge_map.items()
            if source not in full_join_sources
            and source not in self.scoped_rowset_outer_targets
        }
        # OUTER-join keys with a datasource/rowset binding (ROOT/ROWSET) keep
        # their own identity + a pseudonym back to the canonical key so both
        # joined subgraphs stay sourceable; the merge node coalesces the physical
        # key columns. Their partiality is carried by that binding / the rowset
        # machinery, NOT scoped_partial_derived, so they are tracked here and
        # subtracted from it below. (A *derived* key has no binding to carry
        # partiality, so it stays in scoped_partial_derived and out of this set.)
        self.scoped_merge_sources: set[str] = _outer_endpoints(
            self.scoped_joins, self.scoped_merge_map
        )
        self.scoped_outer_identity_sources: set[str] = {
            addr
            for addr in self.scoped_merge_sources
            if _is_binding_keyed(environment, addr)
        }
        self.pseudonym_map = pseudonym_map or get_canonical_pseudonyms(environment)
        if self.scoped_merge_map:
            self.pseudonym_map = _closed_pseudonyms(
                environment,
                self.pseudonym_map,
                self.scoped_merge_sources,
                self.scoped_merge_map,
                self.scoped_joins,
            )

    @classmethod
    def matching(
        cls,
        existing: JoinScope | None,
        environment: Environment,
        scoped_joins: list[tuple[str, str, JoinType]] | None,
        pseudonym_map: dict[str, set[str]] | None,
    ) -> JoinScope:
        """`existing` when it was derived from this exact join set, else a
        fresh scope. A sub-factory almost always passes its parent's list
        object straight through, so the identity test carries the hot case."""
        if existing is not None and (
            existing.scoped_joins is scoped_joins
            or existing.scoped_joins == (scoped_joins or [])
        ):
            return existing
        return cls(environment, scoped_joins, pseudonym_map)

    def _validate_scoped_join_endpoint_identity(self, environment: Environment) -> None:
        """Reject a FULL/UNION relation between two ROOT keys bound only in the
        same table(s): the unified key is a coalesce ACROSS the two endpoints'
        populations, which a single scan cannot represent — the plan silently
        renders one endpoint's own column as the unified axis instead (wrong
        whenever either domain has values the other lacks). No two-instance
        plan exists yet (docs/domain_graph_design.md, endpoint-identity seam);
        fail clean and point at the working idiom. LEFT/SUBSET relations
        resolve fine one-table: the anchor column IS the unified axis. Endpoints
        with a binding OUTSIDE the shared tables can still resolve and pass."""
        pairs = [(s, t) for s, t, jt in self.scoped_joins if jt in SYMMETRIC_JOIN_TYPES]
        if not pairs:
            return
        binding_map: dict[str, set[str]] | None = None
        for source, target in pairs:
            source_concept = environment.concepts.get(source)
            target_concept = environment.concepts.get(target)
            if source_concept is None or target_concept is None:
                continue
            if not (
                source_concept.derivation is Derivation.ROOT
                and target_concept.derivation is Derivation.ROOT
            ):
                continue
            if binding_map is None:
                binding_map = defaultdict(set)
                for datasource in environment.datasources.values():
                    if datasource.status != DatasourceState.PUBLISHED:
                        continue
                    for column in datasource.columns:
                        binding_map[column.concept.address].add(datasource.identifier)
            source_bindings = binding_map.get(source, set())
            target_bindings = binding_map.get(target, set())
            if source_bindings and source_bindings == target_bindings:
                shared = ", ".join(sorted(source_bindings))
                raise InvalidSyntaxException(
                    f"Cannot union '{source}' with '{target}': both keys are bound "
                    f"only in the same datasource(s) ({shared}), and the unified "
                    "key must coalesce across two separate reads of it. Import the "
                    "model twice under different namespaces and relate the two "
                    "imports' keys instead (e.g. `import emp as e1; import emp as "
                    "e2; ... join e1.key = e2.other_key`)."
                )


def _is_binding_keyed(environment: Environment, addr: str) -> bool:
    c = environment.concepts.get(addr)
    return c is None or c.derivation in (Derivation.ROOT, Derivation.ROWSET)


def _is_rowset_keyed(environment: Environment, addr: str) -> bool:
    c = environment.concepts.get(addr)
    return c is not None and c.derivation == Derivation.ROWSET


def _is_derived_keyed(environment: Environment, addr: str) -> bool:
    c = environment.concepts.get(addr)
    return c is not None and c.derivation == Derivation.BASIC


def _rowset_outer_pair(
    environment: Environment,
    coalescing_endpoints: Collection[str],
    s: str,
    t: str,
    jt: JoinType,
) -> bool:
    """A FULL relation is symmetric, so the rowset-outer identity handling
    must engage whichever side the rowset key was authored on — keying on
    the source alone let `full join <derived expr> = <rowset key>` fall
    through to the substitution path, which destroys the derived key's
    column (the rowset key becomes the group canonical and the derived
    side has no binding for it). LEFT stays source-keyed: its operand
    order is directional by definition. A COALESCING (∦ — query
    `full`/`union` join) pair whose endpoints are BOTH derived
    expressions (`cast(a.k) = cast(b.k)`, q97) has the same problem with
    no rowset key to catch it: substituting one virt key onto the other
    destroys its side's compute expression, and with only one distinct
    group member left the exposure machinery disengages — sourcing the
    surviving key then re-enters its own rowset (infinite recursion).
    Both endpoints keep identity; each side materializes its own key
    column and the merge coalesces them. Gated to ∦ declarations: an
    EQUAL (global `merge`) pair of derived concepts declares identical
    domains, where substitution is the correct single-column plan."""
    if jt is JoinType.LEFT_OUTER:
        # Either side: a rowset ANCHOR (source) cannot be substituted
        # onto, and a rowset SUBSET side (target) must not be
        # substituted AWAY — collapsing it onto a ROOT anchor makes
        # every authored reference (a projection, a null-test) read
        # the anchor's full population and lets the rowset body (and
        # its WHERE) prune out of the plan entirely (TPC-DS q35
        # `subset join <rowset> = <root key>`). A DERIVED anchor
        # (`nb.w = ta.w + 52`) keeps the substitution path: the
        # derived-key machinery materializes the expression on its own
        # side and needs the rowset member collapsed onto the anonymous
        # canonical to pair the composite legs.
        return _is_rowset_keyed(environment, s) or (
            _is_rowset_keyed(environment, t) and not _is_derived_keyed(environment, s)
        )
    if jt in SYMMETRIC_JOIN_TYPES:
        return (
            _is_rowset_keyed(environment, s)
            or _is_rowset_keyed(environment, t)
            or (
                s in coalescing_endpoints
                and t in coalescing_endpoints
                and _is_derived_keyed(environment, s)
                and _is_derived_keyed(environment, t)
            )
        )
    return False


def _outer_endpoints(
    scoped_joins: list[tuple[str, str, JoinType]], scoped_merge_map: dict[str, str]
) -> set[str]:
    """EVERY collapsed-away endpoint of a FULL/LEFT relation (any endpoint the
    union-find mapped to a canonical other than itself — a LEFT's target, a
    FULL's source, or either endpoint displaced by a chained relation) keeps
    its own identity plus a mutual pseudonym to its canonical, so the
    relation stays sourceable from both sides even when one side has no
    independent source (e.g. `merge derived_metric into unbound_property`,
    where the canonical is only reachable through the source's derivation)."""
    return {
        addr
        for s, t, jt in scoped_joins
        if jt == JoinType.LEFT_OUTER or jt in SYMMETRIC_JOIN_TYPES
        for addr in (s, t)
        if addr in scoped_merge_map
    }


def _closed_pseudonyms(
    environment: Environment,
    pseudonym_map: dict[str, set[str]],
    endpoints: set[str],
    scoped_merge_map: dict[str, str],
    scoped_joins: list[tuple[str, str, JoinType]],
) -> dict[str, set[str]]:
    """A scoped join collapses source->target like a global `merge`, but
    unlike `merge_concept` it never linked the source back onto the
    target as a pseudonym. Without that link discovery only knows the
    target's own lineage, so a *derived* join key (rowset output, basic
    transform, union, ...) becomes unsourceable from the source side and
    the query dead-ends. Mirror `merge_concept`: make source and target
    mutual pseudonyms so the merged concept can be sourced via either
    side's derivation, exactly as the global-merge path resolves it.
    Sub-factories inherit the already-augmented map, so skip the copy
    when the links are present.

    The links are the EQUIVALENCE CLASS of the group, not a star
    around the canonical: a chained relation (`a = b = c`) puts two
    non-canonical members one hop apart only THROUGH the canonical,
    and resolution walks pseudonym edges within the scope of a single
    side — where the canonical (a different side's column) is absent,
    so the members are unreachable from each other. Close the group.
    A group whose every declared relation has the canonical as an
    endpoint is a pure star (N `merge x_i into k` declarations onto
    one key): no member relates to another except through the
    canonical, so the star IS its closure and the N^2 pairs a closed
    class would mint (and every graph edge / equivalence scan over
    them) are pure waste that grows quadratically with N."""
    groups: dict[str, set[str]] = defaultdict(set)
    for source in endpoints:
        canonical_addr = scoped_merge_map[source]
        groups[canonical_addr].update((source, canonical_addr))
        # a bare rename (`auto a <- b`) merged into a key names what
        # it renames: a scan storing `b` stores the key
        renamed = _rename_source(environment.concepts.get(source))
        if renamed is not None:
            groups[canonical_addr].add(renamed)
    chained: set[str] = set()
    for s, t, _ in scoped_joins:
        root = scoped_merge_map.get(s, scoped_merge_map.get(t))
        if root is not None and root not in (s, t):
            chained.add(root)
    pending: list[tuple[str, str]] = []
    for canonical_addr, members in groups.items():
        if canonical_addr in chained:
            pairs = [(a, b) for a in sorted(members) for b in sorted(members) if a != b]
        else:
            pairs = [
                pair
                for a in sorted(members)
                if a != canonical_addr
                for pair in ((a, canonical_addr), (canonical_addr, a))
            ]
        pending.extend((a, b) for a, b in pairs if b not in pseudonym_map.get(a, ()))
    if not pending:
        return pseudonym_map
    augmented = {k: set(v) for k, v in pseudonym_map.items()}
    for source_addr, target_addr in pending:
        augmented.setdefault(target_addr, set()).add(source_addr)
        augmented.setdefault(source_addr, set()).add(target_addr)
    return augmented
