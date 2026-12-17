"""Functional dependencies of a build environment: what determines what,
read off its concepts' keys and grains and the tables binding them."""

from __future__ import annotations

from collections.abc import Iterable, Iterator
from dataclasses import dataclass

from trilogy.core.enums import Derivation, Granularity, Purpose, WindowType
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.datasource import BuildDatasource
from trilogy.core.models.build.environment import BuildEnvironment, EnvCache
from trilogy.core.models.build.functions import (
    BuildAggregateWrapper,
    BuildNavigationWindowItem,
)
from trilogy.core.models.build.lineage import BuildRowsetItem


def _fd_rows(
    environment: BuildEnvironment,
) -> Iterator[tuple[str, frozenset[str], frozenset[str]]]:
    """(address, grain, keys) rows: each concept, and each datasource column.
    A table binding a column at its grain declares it a function of the row
    (the foreign key on a fact table, an attribute on a dimension), over the
    table's `row_determinants`: an arm is unique on its grain only among its
    own rows. The authored bindings, not a plan's scope: a heal or a hidden
    partition arm leaves a column's concept unchanged. A grainless table
    identifies no row, so it determines nothing; its columns carry an empty
    grain, which would read as constants (`Binding.grainless_determines_nothing`)."""
    selected = _select_copies(environment)
    for concept in environment.concepts.values():
        if _grainless_rowset_column(concept):
            continue
        if not _reads_select_grain_row(concept, selected):
            yield _row(concept, _concept_grain(concept))
        elif concept.address in selected:
            # an expression over a bare aggregate is one per its select's
            # grain, not its other parents' (`sum(h) / (sum(h) by city)` by
            # city, tag is not one per city: 213062)
            yield (concept.address, _grain_of(selected[concept.address]), frozenset())
    for datasource in environment.datasources.values():
        grain = frozenset(datasource.grain.components)
        determinants = datasource.row_determinants
        if not determinants:
            continue
        for concept in datasource.output_concepts:
            components = _grain_of(concept)
            yield _row(concept, determinants if components == grain else components)


def _reads_select_grain_row(
    concept: BuildConcept, selected: dict[str, BuildConcept]
) -> bool:
    """An expression, or a rowset's window, over a bare aggregate: one value
    per its select's row. A rowset's `count(min(h)) over (partition by city
    ...)` is no value of `city` (72242); a plain select's window keeps the
    row its partition claims, as does one that orders no rows (20114)."""
    if concept.derivation == Derivation.WINDOW and (
        concept.address not in selected or _partition_value(concept)
    ):
        return False
    return concept.derivation in (
        Derivation.BASIC,
        Derivation.WINDOW,
    ) and reads_select_grain(concept)


def _partition_value(concept: BuildConcept) -> bool:
    """`min(c) over (partition by city)`: one value over the whole partition."""
    lineage = concept.lineage
    return (
        isinstance(lineage, BuildNavigationWindowItem)
        and not lineage.order_by
        and lineage.type not in (WindowType.LAG, WindowType.LEAD)
    )


def _grainless_rowset_column(concept: BuildConcept) -> bool:
    """A rowset column left without a grain because it is a component of its
    rowset's own (a filtered key, `city ? c as v0`): it varies per row, so it
    claims nothing, where an empty grain reads as a constant (57199). Under a
    `limit 1` the rowset is one row, and every column a constant (4063)."""
    lineage = concept.lineage
    return (
        isinstance(lineage, BuildRowsetItem)
        and not concept.grain.components
        and concept.granularity != Granularity.SINGLE_ROW
        and not (lineage.rowset.select.limit or 2) <= 1
    )


def _select_copies(environment: BuildEnvironment) -> dict[str, BuildConcept]:
    """Each rowset column's select output, built at the select's grain."""
    return {
        concept.lineage.content.address: concept.lineage.content
        for concept in environment.concepts.values()
        if isinstance(concept.lineage, BuildRowsetItem)
    }


def reads_select_grain(concept: BuildConcept) -> bool:
    """Whether `concept` reads an aggregate at the select's grain, whose grain
    its own claims nothing of."""
    stack, seen = list(concept.concept_arguments), set()
    while stack:
        arg = stack.pop()
        if arg.address in seen:
            continue
        seen.add(arg.address)
        if (
            isinstance(arg.lineage, BuildAggregateWrapper)
            and arg.lineage.grain_inherited
        ):
            return True
        stack.extend(arg.concept_arguments)
    return False


def _concept_grain(concept: BuildConcept) -> frozenset[str]:
    """A filtered row value is built at its select's grain, but its keys say
    what determines it: `tree_id ? c` in a select by `(city, species)` is one
    value per tree, not per `(city, species)`."""
    if concept.derivation == Derivation.FILTER and concept.keys:
        return frozenset(concept.keys)
    return _grain_of(concept)


def _grain_of(concept: BuildConcept) -> frozenset[str]:
    return frozenset(concept.grain.components) if concept.grain else frozenset()


def _row(
    concept: BuildConcept, grain: frozenset[str]
) -> tuple[str, frozenset[str], frozenset[str]]:
    return (concept.address, grain, frozenset(concept.keys or ()))


@dataclass(frozen=True)
class _FDFacts:
    """The FD-relevant attributes of one environment, as plain data.

    `build_fd_closure` is a fixpoint over a set of addresses, and every
    attribute it tests is immutable for the life of the environment, so they
    are read off the BuildConcepts once rather than per iteration
    (`equivalent_addresses` and the keys set both allocate per read)."""

    # (address, grain components, keys) for concepts AND datasource columns.
    # Deduplicated on the whole triple, never on address alone: a datasource
    # column can carry a different grain than the environment's concept of the
    # same address, and each spelling is its own FD.
    rows: tuple[tuple[str, frozenset[str], frozenset[str]], ...]
    # Address -> its equivalents, filled lazily for addresses that are not
    # environment keys (`concepts.get` resolves namespace-prefixed spellings).
    equivalents: dict[str, frozenset[str]]
    # (determinants, include_empty_grain) -> closure. The closure is a pure
    # function of these facts, so memoizing it here needs no soundness argument
    # beyond the one `_FACTS_CACHE` already makes, and eviction rides on the
    # facts entry.
    closures: dict[tuple[frozenset[str], bool, bool], frozenset[str]]
    # determinants -> `joined_fd_closure` of them
    joined: dict[frozenset[str], frozenset[str]]
    # grain -> `minimize_build_grain` of it; pure over the closures above.
    minimized: dict[frozenset[str], frozenset[str]]
    # address -> the row determinants of every datasource binding it
    bound_on: dict[str, frozenset[str]]
    # address -> the environment keys it adds (as the key's concept address
    # or an equivalent: a key can differ from its concept's own address, and
    # the closure carries both) and the rows whose grain or keys read it
    entry_triggers: dict[str, list[str]]
    row_triggers: dict[str, list[int]]
    # each member of a statement join's key a side's padding reaches
    padded_keys: dict[str, _PaddedKey]
    # rowset column -> the columns of its rowset that determine it
    # (`_rowset_rows`)
    lifted: dict[str, tuple[frozenset[str], ...]]

    def equivalents_for(
        self, environment: BuildEnvironment, address: str
    ) -> frozenset[str]:
        # The environment is passed in rather than held: the table outlives the
        # call (see `_FACTS_CACHE`), and a field here would pin every
        # environment it was ever built for.
        cached = self.equivalents.get(address)
        if cached is None:
            concept = environment.concepts.get(address)
            cached = (
                frozenset(concept.equivalent_addresses)
                if concept is not None
                else frozenset()
            )
            self.equivalents[address] = cached
        return cached


_FACTS_CACHE: EnvCache[_FDFacts] = EnvCache()


def _fd_facts(environment: BuildEnvironment) -> _FDFacts:
    cached = _FACTS_CACHE.lookup(environment)
    if cached is not None:
        return cached
    rows = list(dict.fromkeys(_fd_rows(environment)))
    facts = _FACTS_CACHE.store(environment, _facts_of(environment, rows))
    lifted = [row for row in _rowset_rows(environment) if row not in rows]
    if not lifted:
        return facts
    return _FACTS_CACHE.store(environment, _facts_of(environment, rows, lifted))


def _rowset_rows(
    environment: BuildEnvironment,
) -> Iterator[tuple[str, frozenset[str], frozenset[str]]]:
    """A rowset's columns are its select's outputs renamed, so what one output
    determines over the model, its rename determines among the rowset's
    columns (`r.tree_id -> r.species` off `tree_id -> species`; 238518).
    Read off the closure, not single rows: the chain may pass through a
    value the select does not output."""
    handles: dict[str, dict[str, str]] = {}
    for address, concept in environment.concepts.items():
        if isinstance(concept.lineage, BuildRowsetItem) and address == concept.address:
            handles.setdefault(concept.lineage.rowset.name, {})[
                concept.lineage.content.address
            ] = address
    for renamed in handles.values():
        for content, handle in renamed.items():
            for fixed in strict_fd_closure(environment, {content}) & renamed.keys():
                if fixed != content:
                    yield (renamed[fixed], frozenset({handle}), frozenset())


def _facts_of(
    environment: BuildEnvironment,
    rows: list[tuple[str, frozenset[str], frozenset[str]]],
    lifted: list[tuple[str, frozenset[str], frozenset[str]]] | None = None,
) -> _FDFacts:
    lifted = lifted or []
    rows = rows + lifted
    by_address: dict[str, tuple[frozenset[str], ...]] = {}
    for address, determinants, _ in lifted:
        by_address[address] = (*by_address.get(address, ()), determinants)
    entries: list[tuple[str, str, frozenset[str]]] = []
    equivalents: dict[str, frozenset[str]] = {}
    for key, concept in environment.concepts.items():
        equivalent = frozenset(concept.equivalent_addresses)
        entries.append((key, concept.address, equivalent))
        equivalents[key] = equivalent
    entry_triggers: dict[str, list[str]] = {}
    for key, own, equivalent in entries:
        for address in {own, *equivalent}:
            entry_triggers.setdefault(address, []).append(key)
    row_triggers: dict[str, list[int]] = {}
    for i, (_, grain, keys) in enumerate(rows):
        for address in grain | keys:
            row_triggers.setdefault(address, []).append(i)
    return _FDFacts(
        rows=tuple(rows),
        equivalents=equivalents,
        closures={},
        minimized={},
        bound_on=_bound_on(environment),
        entry_triggers=entry_triggers,
        row_triggers=row_triggers,
        padded_keys=_padded_keys(environment),
        joined={},
        lifted=by_address,
    )


@dataclass(frozen=True)
class _PaddedKey:
    """A member of a statement join's key group, every spelling of the joined
    key. On a row the join pads, the padded side's columns are NULL while the
    key is the other side's, so an FD reaches the key off a padded member's
    own columns on that side's rows only (`Rowsets.padded_column_fixes_no_row`):
    it is not read through to the others (`blocked`), and the key is fixed
    once the members no side pads (`required`) are."""

    group: frozenset[str]
    blocked: frozenset[str]
    required: frozenset[str]


def _padded_keys(environment: BuildEnvironment) -> dict[str, _PaddedKey]:
    graph = environment.domain_graph
    coalescing = {graph.canonical(a) for a in graph.coalescing_relation_members()}
    subsets = graph.subset_sources()
    out: dict[str, _PaddedKey] = {}
    for group in environment.scoped_join_relations():
        if any(graph.canonical(m) in coalescing for m in group):
            for member in group:
                out[member] = _PaddedKey(group, group, group)
            continue
        padded = group & subsets
        kept = group - padded
        if not padded or not kept:
            continue
        for member in group:
            blocked = group if member in padded else frozenset()
            out[member] = _PaddedKey(group, blocked, kept)
    return out


def _fires(
    determinants: frozenset[str],
    target: str,
    closure: set[str],
    padding: dict[str, _PaddedKey],
) -> bool:
    """`determinants` fix `target`: all are in the closure, and none is a
    padded member reading through to it, NULL on the rows its side pads."""
    if not determinants or not determinants <= closure:
        return False
    if target not in padding:
        return True
    return not any(target in padding[d].blocked for d in determinants if d in padding)


def build_fd_closure(
    environment: BuildEnvironment,
    determinants: Iterable[str],
    *,
    include_empty_grain: bool = True,
    split_padded: bool = False,
) -> frozenset[str]:
    facts = _fd_facts(environment)
    seed = frozenset(determinants)
    memo_key = (seed, include_empty_grain, split_padded)
    memoized = facts.closures.get(memo_key)
    if memoized is not None:
        return memoized
    # A worklist over the rules each new address can fire: the closure is a
    # least fixpoint, so the order rules fire in cannot change it. A rule's
    # padding block is read off all its determinants, never the one that fired
    # it last, or the closure would follow the seed's hash order (1255).
    padding = facts.padded_keys if split_padded else {}
    closure: set[str] = set()
    pending = list(seed)
    if include_empty_grain:
        pending.extend(address for address, grain, _ in facts.rows if not grain)
    while pending:
        address = pending.pop()
        if address in closure:
            continue
        closure.add(address)
        padded = padding.get(address)
        blocked = padded.blocked if padded else frozenset()
        reached = (
            *facts.equivalents_for(environment, address),
            *facts.entry_triggers.get(address, ()),
        )
        pending.extend(a for a in reached if a not in blocked)
        for i in facts.row_triggers.get(address, ()):
            target, grain, keys = facts.rows[i]
            if target in closure:
                continue
            # Declared keys are an FD even when the concept carries no grain
            # (a filter virtual with keys and an empty grain).
            if _fires(grain, target, closure, padding) or _fires(
                keys, target, closure, padding
            ):
                pending.append(target)
    result = frozenset(closure)
    facts.closures[memo_key] = result
    return result


def build_fd_determines(
    environment: BuildEnvironment,
    determinants: Iterable[str],
    address: str,
    *,
    include_empty_grain: bool = True,
) -> bool:
    return address in build_fd_closure(
        environment,
        determinants,
        include_empty_grain=include_empty_grain,
    )


def build_fd_determines_all(
    environment: BuildEnvironment,
    determinants: Iterable[str],
    targets: Iterable[str],
    *,
    include_empty_grain: bool = True,
) -> bool:
    return set(targets) <= build_fd_closure(
        environment, determinants, include_empty_grain=include_empty_grain
    )


def _bound_on(environment: BuildEnvironment) -> dict[str, frozenset[str]]:
    out: dict[str, set[str]] = {}
    for datasource in environment.datasources.values():
        determinants = datasource.row_determinants
        if not determinants:
            continue
        for column in datasource.columns:
            if column.concept.address not in determinants:
                out.setdefault(column.concept.address, set()).update(determinants)
    return {address: frozenset(keys) for address, keys in out.items()}


def row_keys(concept: BuildConcept, environment: BuildEnvironment) -> frozenset[str]:
    """The keys whose rows `concept` lives on: its declared keys, or for a
    bare key, the row determinants of every table binding it beside its grain
    (the facts a foreign key is read off)."""
    if concept.keys:
        return frozenset(concept.keys)
    if concept.purpose != Purpose.KEY:
        return frozenset()
    return _fd_facts(environment).bound_on.get(concept.address, frozenset())


def minimize_build_grain(
    environment: BuildEnvironment,
    grain: Iterable[str],
) -> frozenset[str]:
    memo = _fd_facts(environment).minimized
    key = frozenset(grain)
    cached = memo.get(key)
    if cached is not None:
        return cached
    result = memo[key] = _minimize_build_grain(environment, key)
    return result


def _minimize_build_grain(
    environment: BuildEnvironment, grain: frozenset[str]
) -> frozenset[str]:
    minimized = set(grain)
    changed = True
    while changed:
        changed = False
        for address in sorted(minimized):
            determinants = minimized - {address}
            if not determinants:
                continue
            if address in joined_fd_closure(environment, determinants):
                minimized.remove(address)
                changed = True
                break
    return frozenset(minimized)


def origin_relation_stored(
    origin: BuildConcept, canonical: BuildConcept, environment: BuildEnvironment
) -> bool:
    """A complete datasource binds `canonical` at a grain that determines the
    keys `origin` is computed over (`merge (max(raw) by cluster_id) into
    species` beside a `(tree_id, species)` table with `tree_id -> cluster_id`).
    The origin then relates nothing a scan cannot: every row that could carry
    its value already carries the canonical's. A recursion or an unnest into a
    dimension key relates keys no table pairs (nothing binds `ecoregion_id`
    beside `species`), so it stays the join."""
    relating = (set(origin.keys or ()) | set(origin.grain.components)) - {
        origin.address,
        canonical.address,
    }
    if not relating:
        return False
    return any(
        canonical.address in datasource.full_concepts
        and build_fd_determines_all(environment, datasource.full_concepts, relating)
        for datasource in environment.datasources.values()
        if isinstance(datasource, BuildDatasource)
    )


def rowset_determinants(
    environment: BuildEnvironment, address: str
) -> tuple[frozenset[str], ...]:
    """The columns of `address`'s rowset that determine it."""
    return _fd_facts(environment).lifted.get(address, ())


def strict_fd_closure(
    environment: BuildEnvironment, determinants: Iterable[str]
) -> frozenset[str]:
    """`build_fd_closure` without the grainless concepts anything determines."""
    return build_fd_closure(environment, determinants, include_empty_grain=False)


def joined_fd_closure(
    environment: BuildEnvironment, determinants: Iterable[str]
) -> frozenset[str]:
    """`strict_fd_closure` read as groups of a statement's joined rows, where
    a NULL determinant is one group: a joined key is fixed where the
    determinants name it, or fix each member no side pads without reading
    through a padded one (`_PaddedKey`)."""
    facts = _fd_facts(environment)
    keys = facts.padded_keys
    if not keys:
        return strict_fd_closure(environment, determinants)
    seed = frozenset(determinants)
    memoized = facts.joined.get(seed)
    if memoized is not None:
        return memoized
    named = set(seed)
    for address in seed & keys.keys():
        named |= keys[address].group
    closure = build_fd_closure(
        environment, named, include_empty_grain=False, split_padded=True
    )
    result = frozenset(
        a for a in closure if a not in keys or keys[a].required <= closure
    )
    facts.joined[seed] = result
    return result


def _namespace(environment: BuildEnvironment, address: str) -> str | None:
    concept = environment.concepts.get(address)
    return concept.namespace if concept is not None else address.rpartition(".")[0]


def reads_padded_rows(environment: BuildEnvironment, addresses: Iterable[str]) -> bool:
    """Whether rows reading `addresses` may hold a statement join's padding:
    they read two sides of one of its keys. One side's rows alone hold none,
    so there its own columns fix the key and `strict_fd_closure` is exact
    (`count(t.tree_id)` over `t` surfaces `t.tree_form`: 4244)."""
    read = {_namespace(environment, a) for a in addresses}
    return any(
        len({_namespace(environment, m) for m in key.group} & read) > 1
        for key in _fd_facts(environment).padded_keys.values()
    )


def strict_fd_determines(
    environment: BuildEnvironment, determinants: Iterable[str], address: str
) -> bool:
    return address in strict_fd_closure(environment, determinants)


def strict_fd_determines_all(
    environment: BuildEnvironment, determinants: Iterable[str], targets: Iterable[str]
) -> bool:
    return set(targets) <= strict_fd_closure(environment, determinants)
