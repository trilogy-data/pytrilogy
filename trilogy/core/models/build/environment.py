import difflib
from collections.abc import Callable, ItemsView, Iterable, Iterator, ValuesView
from collections.abc import Set as AbstractSet
from dataclasses import dataclass, field
from functools import cached_property, partial
from pathlib import Path
from typing import Generic, Never, TypeVar
from weakref import ReferenceType, ref

from trilogy.constants import DEFAULT_NAMESPACE, PRESENCE_PROBE_PREFIX
from trilogy.core.domain_graph import DomainGraph
from trilogy.core.enums import Derivation, FunctionType, Purpose
from trilogy.core.exceptions import (
    UndefinedConceptException,
)
from trilogy.core.models.author.lineage import UnionSelectLineage
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.datasource import BuildDatasource
from trilogy.core.models.build.functions import BuildFunction
from trilogy.core.models.build.lineage import BuildGroupingSets, BuildRowsetLineage
from trilogy.core.models.build.rowsets import body_address, rowset_of
from trilogy.core.models.core import DataType
from trilogy.core.models.keyspace import Keyspace
from trilogy.core.union_find import find

# (concept items, alias origin items) a build's classes were computed over
_NamesSnapshot = tuple[list[tuple[str, BuildConcept]], list[tuple[str, BuildConcept]]]


def _grain_pinned(concept: BuildConcept) -> bool:
    return (
        isinstance(concept.lineage, BuildFunction)
        and concept.lineage.operator == FunctionType.GRAIN_PIN
    )


def _ranked_classes(
    edges: Iterable[tuple[str, str]],
    rank: Callable[[str], tuple[bool, bool, bool, str]] | None = None,
) -> dict[str, tuple[str, ...]]:
    parent: dict[str, str] = {}
    for left, right in edges:
        # most names spell only themselves: register them without a union
        if left == right:
            parent.setdefault(left, left)
        else:
            parent[find(parent, right)] = find(parent, left)
    classes: dict[str, list[str]] = {}
    for address, up in parent.items():
        root = address if up == address else find(parent, address)
        classes.setdefault(root, []).append(address)
    out: dict[str, tuple[str, ...]] = {}
    for members in classes.values():
        if len(members) == 1:
            out[members[0]] = (members[0],)
            continue
        ranked = tuple(sorted(members, key=rank))
        out.update(dict.fromkeys(ranked, ranked))
    return out


_LOCAL = f"{DEFAULT_NAMESPACE}."


class BuildEnvironmentConceptDict(dict):
    def __init__(self, *args, **kwargs) -> None:
        super().__init__(self, *args, **kwargs)

    def values(self) -> ValuesView[BuildConcept]:  # type: ignore
        return super().values()

    def get(self, key: str, default: BuildConcept | None = None) -> BuildConcept | None:  # type: ignore
        found = super().get(key)
        if found is None:
            found = super().get(
                key.removeprefix(_LOCAL) if key.startswith(_LOCAL) else _LOCAL + key
            )
        return default if found is None else found

    def raise_undefined(
        self, key: str, line_no: int | None = None, file: Path | str | None = None
    ) -> Never:
        # build environment should never check for missing values.
        if line_no is not None:
            message = f"Concept '{key}' not found in environment at line {line_no}."
        else:
            message = f"Concept '{key}' not found in environment."
        raise UndefinedConceptException(message, [])

    def __getitem__(
        self, key: str, line_no: int | None = None, file: Path | None = None
    ) -> BuildConcept:
        try:
            return super().__getitem__(key)
        except KeyError:
            if "." in key and key.split(".", 1)[0] == DEFAULT_NAMESPACE:
                return self.__getitem__(key.split(".", 1)[1], line_no)
            if DEFAULT_NAMESPACE + "." + key in self:
                return self.__getitem__(DEFAULT_NAMESPACE + "." + key, line_no)
        self.raise_undefined(key, line_no, file)

    def _find_similar_concepts(self, concept_name: str):
        def strip_local(input: str):
            if input.startswith(f"{DEFAULT_NAMESPACE}."):
                return input[len(DEFAULT_NAMESPACE) + 1 :]
            return input

        candidates = [strip_local(x) for x in self.keys()]
        # Hide internal names (`_`-prefixed segments) unless the reference itself
        # uses one — mirrors EnvironmentConceptDict._find_similar_concepts.
        if not any(seg.startswith("_") for seg in concept_name.split(".")):
            candidates = [
                c
                for c in candidates
                if not any(seg.startswith("_") for seg in c.split("."))
            ]
        return difflib.get_close_matches(strip_local(concept_name), candidates)

    def items(self) -> ItemsView[str, BuildConcept]:  # type: ignore
        return super().items()


class BuildEnvironmentDatasourceDict(dict):
    def __init__(self, *args, **kwargs) -> None:
        super().__init__(self, *args, **kwargs)

    def __getitem__(self, key: str) -> BuildDatasource:
        try:
            return super().__getitem__(key)
        except KeyError:
            if DEFAULT_NAMESPACE + "." + key in self:
                return self.__getitem__(DEFAULT_NAMESPACE + "." + key)
            if "." in key and key.split(".", 1)[0] == DEFAULT_NAMESPACE:
                return self.__getitem__(key.split(".", 1)[1])
            raise

    def values(self) -> ValuesView[BuildDatasource]:  # type: ignore
        return super().values()

    def items(self) -> ItemsView[str, BuildDatasource]:  # type: ignore
        return super().items()


@dataclass(frozen=True)
class SpanScope:
    """The `~` routing every merge built under it captures at construction, so
    the decision is fixed before the node resolves (a rowset body's merge can
    resolve after the outer plan's scope is restored)."""

    # plan: its row universe (spans it can pad for, families, witnessed
    # spellings)
    keyspace: Keyspace = field(default_factory=Keyspace)
    # spans whose rows are not this scope's: a holder's (a region's domain or
    # lone source) that no parent the group is built from reads
    # (`group_build._parent_reads`), or the plan reading this one (a
    # rowset body's reader). No merge built here extends them, and their padding and
    # rows are not its own
    held: frozenset[str] = frozenset()
    # spans whose regions hold no row for this scope: nothing in the
    # statement demands them, (a group's) none of its grouping's values
    # exists on them (`absent_spans`), or FINAL joins the group onto rows
    # already holding every member (`group_build._lookup_spans`), whoever
    # holds their rows
    unextended: frozenset[str] = frozenset()
    # the spans whose every member is counted, shown or not: by a total
    # (`count(city) by *`), or (a group's) by a WHERE's aggregate with a value
    # on no record (`group_build._valued_spans`)
    totalled: frozenset[str] = frozenset()
    # holder spans the group reads through a parent it is built from: a merge
    # extends one only where it joins the holder's rows (`merge_node_joins.joined_scope`)
    reads: frozenset[str] = frozenset()
    # the spans this group is itself a holder of: a merge extends one whether
    # or not it reads another holder's rows of it
    own: frozenset[str] = frozenset()

    @property
    def declined(self) -> frozenset[str]:
        """Spans this group does not extend: another group holds their rows,
        or none of them is its to make. Source search reads a fact's `~`
        column on one as a full binding; a merge, and a rowset boundary
        handing a region over, mark what they hold of one partial."""
        return self.held | self.unextended

    def carries(self, address: str, spans: set[str] | frozenset[str]) -> bool:
        """`address` is one of `spans`, or an extension row of a region held
        elsewhere for one of them carries it. A region with no row for this
        scope has none held for it either, and its padding carries nothing."""
        held = spans & (self.held - self.unextended)
        return address in spans or any(
            r.spans & held and self.keyspace.carried_on(address, r)
            for r in self.keyspace.live_regions
        )


@dataclass
class BuildEnvironment:
    concepts: BuildEnvironmentConceptDict = field(
        default_factory=BuildEnvironmentConceptDict
    )
    canonical_concepts: BuildEnvironmentConceptDict = field(
        default_factory=BuildEnvironmentConceptDict
    )
    datasources: BuildEnvironmentDatasourceDict = field(
        default_factory=BuildEnvironmentDatasourceDict
    )
    functions: dict[str, BuildFunction] = field(default_factory=dict)
    data_types: dict[str, DataType] = field(default_factory=dict)
    namespace: str = DEFAULT_NAMESPACE
    cte_name_map: dict[str, str] = field(default_factory=dict)
    materialized_concepts: set[str] = field(default_factory=set)
    materialized_canonical_concepts: set[str] = field(default_factory=set)
    non_partial_materialized_canonical_concepts: set[str] = field(default_factory=set)
    alias_origin_lookup: dict[str, BuildConcept] = field(default_factory=dict)
    # The subset of the graph's declared-subset sources whose key is a *derived*
    # concept (no datasource column binding) and is therefore resolved via the
    # merge mechanism. It survives as a distinct output only on the partial side,
    # so join resolution marks it partial there (a root/rowset partial key
    # collapses away and is handled by the column-partial / rowset machinery
    # instead). Composite of graph facts and author-time derivations the build
    # no longer holds, so the Factory computes it.
    scoped_partial_derived: set[str] = field(default_factory=set)
    # The full concept domain graph for this build: declared edges (global
    # merges + this build's scoped-join overlay) plus structural, binding and
    # FD edges minted from the author model (docs/domain_graph_design.md).
    domain_graph: DomainGraph = field(default_factory=DomainGraph)
    # Transitive closure of AUTHOR-referenced concept addresses for the select
    # this environment was materialized for (outputs, WHERE/HAVING/ORDER BY,
    # and their lineage) — computed on the author statement, BEFORE scoped-join
    # canonical substitution, and deliberately excluding the scoped-join
    # declarations themselves. None means unknown (conservative consumers
    # treat every member as referenced). Set by `generate_scope_graph`.
    statement_authored_addresses: set[str] | None = None
    # Same closure restricted to the SELECT outputs (WHERE excluded): a rowset
    # referenced only in a condition is population-scope (d1) demand, not a
    # row-stream contributor. Set by `generate_scope_graph`.
    statement_output_addresses: set[str] | None = None
    # Outputs the statement carries but does not show (a HAVING's aggregate
    # promoted to the projection, an ORDER BY carry); what it SHOWS decides
    # whether a filter value's NULL rows are rows nobody would keep.
    statement_hidden_addresses: set[str] | None = None
    # Set around each plan (`_build_from_graph`) and each group
    # (`build_strategy_node`); merges capture it.
    span_scope: SpanScope = field(default_factory=SpanScope)
    # Each aggregate this statement re-aggregates from a finer demanded partial
    # of it, by address (`aggregate_rollup.elect_partials`). A sourcing
    # decision the plan reads; no concept's lineage changes.
    partial_sources: dict[str, BuildConcept] = field(default_factory=dict)
    # The one ROLLUP/CUBE/GROUPING SETS pass of the select this environment
    # plans (a rollup arm, `gen_rollup_select`): the pass is the select's, and
    # every aggregate at its keys computes in it.
    grouping: BuildGroupingSets | None = None
    # A build's select: its keyed rows alone, no padded row to show a total
    # beside none. Set by `get_query_node`; a rowset body's own is unset.
    rows_only: bool = False
    # A delta materialization's baseline (`Factory.build_environment_delta`):
    # its classes carry over while every name matches the baseline's.
    class_baseline: "BuildEnvironment | None" = field(
        default=None, repr=False, compare=False
    )
    _unscoped_roots: dict[bool, dict[str, str]] = field(
        default_factory=dict, repr=False, compare=False
    )
    _classes_seen: dict[bool, _NamesSnapshot] = field(
        default_factory=dict, repr=False, compare=False
    )

    @cached_property
    def unnamed_keys(self) -> frozenset[str]:
        """Keys some table binds `?`: rows of it name no member. One declared
        nullable has NULL among its members."""
        return frozenset(
            column.concept.address
            for datasource in self.datasources.values()
            if isinstance(datasource, BuildDatasource)
            for column in datasource.columns
            if column.optional
            and column.concept.purpose == Purpose.KEY
            and not column.concept.is_nullable
        )

    def pass_of(self, concept: BuildConcept) -> BuildGroupingSets | None:
        """The select's grouping pass when `concept` is one of its aggregates."""
        if self.grouping is not None and self.grouping.computes(concept):
            return self.grouping
        return None

    @property
    def scoped_join_key_groups(self) -> dict[str, set[str]]:
        """Members of each build-scoped join key equivalence group, keyed by
        the group's canonical address: exactly the authored relation endpoints
        (the declared canonical map's source->canonical entries), NOT the
        transitive pseudonym closure, since a rowset key's body/parent
        pseudonyms are not join operands."""
        return self.domain_graph.join_key_groups()

    def _distinct_scoped_join_groups(self) -> list[tuple[str, list[str]]]:
        """Per scoped-join key group, its canonical plus the members that keep
        their own physical identity (a substituted member resolves to the group
        canonical, not itself), for groups with two or more such members."""
        out: list[tuple[str, list[str]]] = []
        for canonical, members in self.scoped_join_key_groups.items():
            # sorted: members is a set, and this order propagates through
            # group-mate exposure into datasource output order — and from there
            # into which group member join resolution picks as the shared key.
            distinct = [
                member
                for member in sorted(members)
                if (concept := self.concepts.get(member)) is not None
                and concept.address == member
            ]
            if len(distinct) >= 2:
                out.append((canonical, distinct))
        return out

    def scoped_join_relations(self) -> list[frozenset[str]]:
        """Each scoped-join key group as one set: its canonical and members."""
        return [
            frozenset({canonical, *members})
            for canonical, members in self.scoped_join_key_groups.items()
        ]

    def all_scoped_join_group_members(self) -> frozenset[str]:
        """Every address participating in a scoped-join key group — each
        group's canonical plus all its members, with no identity filter.

        The authored keys ARE the join axis for these, so passes that
        volunteer extra equalities (rowset-grain resolution, lineage grain
        pinning) must skip them or they silently narrow the authored fan-out.
        Contrast `distinct_scoped_join_group_mates`, which asks
        the narrower question of who must MATERIALIZE a column."""
        return frozenset().union(*self.scoped_join_relations())

    def rowset_of(self, address: str) -> str | None:
        """The rowset `address` is a handle of."""
        return rowset_of(self.concepts.get(address))

    def rowsets_of(self, addresses: Iterable[str]) -> set[str]:
        return {n for a in addresses if (n := self.rowset_of(a))}

    def rowset_relation_keys(self, names: AbstractSet[str | None]) -> set[str]:
        """The scoped-join keys that are handles of the rowsets `names`."""
        return {
            a
            for a in self.all_scoped_join_group_members()
            if (n := self.rowset_of(a)) is not None and n in names
        }

    def rowset_row_identity(self, rowset: BuildRowsetLineage) -> list[BuildConcept]:
        """A rowset's row identity expressed in its own members: the authored
        select's grain, prefix-mapped into the rowset namespace.

        Every member of one rowset shares this identity: an aggregate over any
        member consumes the rowset's ROWS, so per-member inherited FD grains must
        not stand in for it (they would split same-output-grain sums into sibling
        aggregate buckets re-joined null-safe on the dim tuple, and dedup a
        deliberately fanned-out member). Empty when the select is grainless or a
        grain key has no member handle; callers fall back to the per-member
        walk. A set op's identity is its key outputs (its arms' grain and a UNION
        ALL's arm key)."""
        if isinstance(rowset.select, UnionSelectLineage):
            return [
                member
                for address in sorted(rowset.derived_concepts)
                if (member := self.concepts.get(address)) is not None
                and member.purpose == Purpose.KEY
            ]
        # a renamed output (`s_cust as cust`) re-exposes its body column through
        # a select alias; the grain is spelled in body columns
        by_body: dict[str, BuildConcept] = {}
        for address in sorted(rowset.derived_concepts):
            member = self.concepts.get(address)
            if member is not None and (body := body_address(member)) is not None:
                by_body.setdefault(body, member)
        out: list[BuildConcept] = []
        for comp in sorted(rowset.select.grain.components):
            member = by_body.get(comp) or self.concepts.get(f"{rowset.name}.{comp}")
            if member is None:
                return []
            out.append(member)
        return out

    def distinct_scoped_join_group_mates(self) -> dict[str, set[str]]:
        """Map each distinct-identity group member to its distinct group-mates,
        restricted to COALESCING (INCOMPARABLE — query `full`/`union` join) key
        groups: there both sides keep identity and each must materialize its
        own column. SUBSET (`left`/`subset`) groups are excluded — they resolve
        by substituting the optional side onto the anchor, so satisfying a
        member through its group-mate pseudonym is the mechanism, not a leak.
        EQUAL (global `merge`) groups are likewise excluded: the merged domains
        are declared identical and the canonical key may have no binding of its
        own, so the pseudonym IS how it resolves."""
        coalescing = {
            self.domain_graph.canonical(addr)
            for addr in self.domain_graph.coalescing_relation_members()
        }
        out: dict[str, set[str]] = {}
        for canonical, distinct in self._distinct_scoped_join_groups():
            if canonical not in coalescing:
                continue
            for member in distinct:
                out.setdefault(member, set()).update(m for m in distinct if m != member)
        return out

    def pseudonym_unsatisfiable_group_mates(self) -> dict[str, set[str]]:
        """`distinct_scoped_join_group_mates` widened for STACK VALIDATION:
        additionally, in SUBSET (`left`/`subset`) groups, an authored member
        is never satisfied through a group-mate pseudonym when EITHER end of
        the pairing is a rowset key. A rowset member's values and per-row
        presence exist only in its own scope: counting it as found off a
        mate drops its source from the plan entirely, stranding every
        reference (a presence probe, a projection) as a render sentinel or
        silently swapping in the mate's row population (q35 `subset join`
        between rowsets); and in the mirror direction a rowset mate carries
        only its own filtered rows, so crediting the ROOT anchor off the
        rowset's pseudonym silently narrows the anchor's population to the
        subset (q35 `subset join <rowset> = <root key>`, member projected).
        Carve-outs keep the mechanism cases working: an UNREFERENCED member
        stays satisfiable — it enters requests only synthetically (an
        aggregate grain canonicalized onto the group root), where the
        declaration is pure domain metadata and satisfying it via the mate
        is the ruled collapse-to-referenced-side semantics; an all-ROOT
        group resolves by binding substitution; and a group with a
        derived-expression member is exempt entirely — a derived key
        relates the sides BY materializing the key and pairing it with the
        anchor over the pseudonym, so blocking would break that machinery.
        Validation-only: the rowset enrichment machinery consumes the
        narrower map, where a subset mate is a satisfiable request, not an
        exposure obligation."""
        out = self.distinct_scoped_join_group_mates()
        subset_anchored = {
            self.domain_graph.canonical(addr)
            for addr in self.domain_graph.subset_sources()
        }
        authored = self.statement_authored_addresses
        for canonical, distinct in self._distinct_scoped_join_groups():
            if canonical not in subset_anchored:
                continue
            concepts = {m: self.concepts.get(m) for m in distinct}
            if any(c is None for c in concepts.values()):
                continue
            derivations = {m: c.derivation for m, c in concepts.items() if c}
            if any(
                d not in (Derivation.ROWSET, Derivation.ROOT)
                for d in derivations.values()
            ):
                continue
            if all(d is Derivation.ROOT for d in derivations.values()):
                continue
            unsatisfiable = {m for m in distinct if authored is None or m in authored}
            for member in distinct:
                blocked = {
                    m
                    for m in unsatisfiable
                    if m != member
                    and (
                        derivations[m] is Derivation.ROWSET
                        or derivations[member] is Derivation.ROWSET
                    )
                }
                if blocked:
                    out.setdefault(member, set()).update(blocked)
        return out

    def merge_origins(self, concept: BuildConcept) -> list[BuildConcept]:
        """The lineage-carrying origins a merge demoted `concept` to a bare key
        over, address-sorted. A merge collapses its members onto one canonical
        and keeps each derived member's real lineage in `alias_origin_lookup`,
        under its own address (the demoted side: `merge first_org into org.code`
        leaves `local.first_org` a ROOT whose split survives only here) or a
        pseudonym's (the surviving side, reached through the demoted one).
        Empty for a key no merge computes."""
        origins = {
            origin.address: origin
            for alias in (concept.address, *concept.pseudonyms)
            if (origin := self.alias_origin_lookup.get(alias)) is not None
            and origin.lineage is not None
        }
        return [origins[address] for address in sorted(origins)]

    def _value_edges(self) -> Iterator[tuple[str, str]]:
        for key, concept in self.concepts.items():
            yield key, concept.address
            for pseudonym in concept.pseudonyms:
                if not self._pinned_apart(concept, pseudonym):
                    yield concept.address, pseudonym
        for key, origin in self.alias_origin_lookup.items():
            yield key, origin.address

    def _pinned_apart(self, concept: BuildConcept, pseudonym: str) -> bool:
        """The statement pins `pseudonym` to its select's grain and not
        `concept`: an alias of the row value (`auto s2 <- status`) names
        another value where the select's row is padded, and a column storing
        the alias must not answer the pinned read (`grain_pin`)."""
        other = self.concepts.get(pseudonym)
        return other is not None and _grain_pinned(other) and not _grain_pinned(concept)

    def _spelling_edges(self) -> Iterator[tuple[str, str]]:
        yield from self._value_edges()
        for origin in self.alias_origin_lookup.values():
            for pseudonym in origin.pseudonyms:
                yield origin.address, pseudonym
        for concept in [*self.concepts.values(), *self.alias_origin_lookup.values()]:
            address, canonical = concept.address, concept.canonical_address
            if (
                PRESENCE_PROBE_PREFIX not in address
                and PRESENCE_PROBE_PREFIX not in canonical
            ):
                yield address, canonical

    def _names_snapshot(self) -> _NamesSnapshot:
        return list(self.concepts.items()), list(self.alias_origin_lookup.items())

    def _matches_names(self, seen: _NamesSnapshot, spellings: bool) -> bool:
        """Every concept and alias origin, in order, names what `seen` does:
        the edges `_value_edges` (`_spelling_edges`) read agree. A built
        concept's names are fixed at construction, so a shared object agrees."""
        for mine, theirs in zip(
            (self.concepts, self.alias_origin_lookup), seen, strict=True
        ):
            if len(mine) != len(theirs):
                return False
            for (key, concept), (seen_key, seen_concept) in zip(mine.items(), theirs):
                if key != seen_key:
                    return False
                if concept is not seen_concept and (
                    concept.address != seen_concept.address
                    or tuple(concept.pseudonyms) != tuple(seen_concept.pseudonyms)
                    or (
                        spellings
                        and concept.canonical_address != seen_concept.canonical_address
                    )
                ):
                    return False
        return True

    def _classes(self, spellings: bool) -> dict[str, tuple[str, ...]]:
        """A delta build inherits its baseline's classes when its names match
        what the baseline's were computed over (the baseline may have grown
        since)."""
        base = self.class_baseline
        if base is not None:
            inherited = base.spelling_classes if spellings else base.value_classes
            seen = base._classes_seen.get(spellings)
            if seen is not None and self._matches_names(seen, spellings):
                return inherited
        out = self._compute_classes(spellings)
        self._classes_seen[spellings] = self._names_snapshot()
        return out

    def _compute_classes(self, spellings: bool) -> dict[str, tuple[str, ...]]:
        if spellings:
            return _ranked_classes(self._spelling_edges())
        return _ranked_classes(self._value_edges(), self._value_rank)

    def _value_rank(self, address: str) -> tuple[bool, bool, bool, str]:
        """A value's own concept names its class, not an alias over it
        (`auto c2 <- customer_id` is a spelling of `customer_id`): the name
        alone must not decide which member every consumer reads."""
        # the plain lookup: the dict's own `get` resolves other spellings
        concept = dict.get(self.concepts, address)
        return (
            address in self.alias_origin_lookup,
            concept is None,
            concept is not None and concept.canonical_address != concept.address,
            address,
        )

    @cached_property
    def value_classes(self) -> dict[str, tuple[str, ...]]:
        """Every name of one value -> all of its names, an authored concept
        address first: a concept's key, address and pseudonyms, and a
        merge-demoted alias's origin. A surviving merge target outranks the
        alias it demoted."""
        return self._classes(spellings=False)

    @cached_property
    def spelling_classes(self) -> dict[str, tuple[str, ...]]:
        """`value_classes` widened to the reference graph's spellings, each
        concept's and alias origin's canonical (`_virt_*`) address, which is
        how a scan's edge names what a request asks for by address. Wider than
        a value: a union join's member and a projection of the same expression
        share a canonical but not their NULLs. A presence probe keeps its own
        canonical, which pins side membership.

        Named by the smallest spelling. Source planning reads these names back
        as concepts and its plans depend on which one it gets: an authored
        name loses the merge variant a scan renders, and a canonical-first one
        grows TPC-DS plans."""
        return self._classes(spellings=True)

    def address_roots(
        self, scope: AbstractSet[str] | None = None, spellings: bool = False
    ) -> dict[str, str]:
        """Each name -> the first name of its class (`spelling_classes` when
        `spellings`) that `scope` holds, any when unscoped. A consumer that
        reads its roots back as concepts scopes them to what it can read."""
        classes = self.spelling_classes if spellings else self.value_classes
        if scope is None:
            roots = self._unscoped_roots.get(spellings)
            if roots is None:
                base = self.class_baseline
                if base is not None and classes is (
                    base.spelling_classes if spellings else base.value_classes
                ):
                    roots = base.address_roots(spellings=spellings)
                else:
                    roots = {address: names[0] for address, names in classes.items()}
                self._unscoped_roots[spellings] = roots
            return roots
        out: dict[str, str] = {}
        for address in scope:
            names = classes.get(address)
            if names is not None and address not in out:
                root = next(n for n in names if n in scope)
                out.update(dict.fromkeys(names, root))
        return out

    def gen_concept_list_caches(self) -> None:
        concrete_concepts: list[BuildConcept] = []
        non_partial_concrete_concepts: list[BuildConcept] = []
        for datasource in self.datasources.values():
            for column in datasource.columns:
                if column.is_complete:
                    non_partial_concrete_concepts.append(column.concept)
                concrete_concepts.append(column.concept)
        concrete_addresses = {x.address for x in concrete_concepts}
        canonical_addresses = {x.canonical_address for x in concrete_concepts}
        non_partial_canonical_addresses = {
            x.canonical_address for x in non_partial_concrete_concepts
        }
        self.materialized_concepts = set()
        self.materialized_canonical_concepts = set()
        self.non_partial_materialized_canonical_concepts = set()

        for c in self.concepts.values():
            if c.address in concrete_addresses:
                self.materialized_concepts.add(c.address)
            if c.canonical_address in canonical_addresses:
                self.materialized_canonical_concepts.add(c.canonical_address)
            if c.canonical_address in non_partial_canonical_addresses:
                self.non_partial_materialized_canonical_concepts.add(
                    c.canonical_address
                )
        for c in self.alias_origin_lookup.values():
            if c.address in concrete_addresses:
                self.materialized_concepts.add(c.address)
            if c.canonical_address in canonical_addresses:
                self.materialized_canonical_concepts.add(c.canonical_address)
            if c.canonical_address in non_partial_canonical_addresses:
                self.non_partial_materialized_canonical_concepts.add(
                    c.canonical_address
                )


T = TypeVar("T")


class EnvCache(dict[int, tuple[ReferenceType[BuildEnvironment], T]], Generic[T]):
    """id(environment) -> (weak handle, value). A BuildEnvironment's concepts
    and datasources are fixed at construction (later writes go to the
    ReferenceGraph, the authored Environment or a StrategyNode), so a value
    can never go stale, only be discarded with its environment. The weak
    handle makes the identity check exact: a recycled id cannot false-hit,
    because a dead referent is never the live environment."""

    def lookup(self, environment: BuildEnvironment) -> T | None:
        cached = self.get(id(environment))
        if cached is not None and cached[0]() is environment:
            return cached[1]
        return None

    def store(self, environment: BuildEnvironment, value: T) -> T:
        key = id(environment)
        self[key] = (ref(environment, partial(self._evict, key)), value)
        return value

    def _evict(self, key: int, _dead: ReferenceType) -> None:
        self.pop(key, None)
