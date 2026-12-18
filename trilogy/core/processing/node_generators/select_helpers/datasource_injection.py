from collections import defaultdict
from collections.abc import Iterable, Sequence
from dataclasses import dataclass

from trilogy.constants import MagicConstants
from trilogy.core.enums import (
    BooleanOperator,
    ComparisonOperator,
    Modifier,
)
from trilogy.core.graph_models import ScopeDatasources
from trilogy.core.models.build.concept import BuildConcept, BuildGrain
from trilogy.core.models.build.condition_atoms import decompose_condition
from trilogy.core.models.build.condition_domains import (
    NULL_MEMBER,
    ExcludedEnumValues,
    conditions_partition_covers,
    conditions_partition_domain,
    effective_enum_domain,
)
from trilogy.core.models.build.condition_utility import merge_conditions
from trilogy.core.models.build.conditions import (
    BoolExpr,
    BuildComparison,
    BuildConditional,
    BuildParenthetical,
    BuildWhereClause,
)
from trilogy.core.models.build.datasource import BuildDatasource, BuildUnionDatasource
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.build.functional_dependency import (
    build_fd_determines_all,
)
from trilogy.core.models.build.functions import BuildFunction
from trilogy.core.models.core import EnumType
from trilogy.core.models.datasource.address import Address
from trilogy.core.processing.basic_graph import (
    build_basic_concept_graph,
    get_derivable_concepts,
)


def _datasource_score(ds: BuildDatasource) -> int:
    """Score by materialization level: 2=table, 1=static file (parquet/csv), 0=script/query."""
    if not isinstance(ds.address, Address):
        return 2
    if ds.address.is_query:
        return 0
    if ds.address.type.is_program:
        return 0
    if ds.address.is_file:
        return 1
    return 2


@dataclass(frozen=True)
class _CoverUnit:
    """A set of arms that jointly cover one discriminator value.

    ``score`` sums the members' materialization scores and ``width`` counts
    them, so among equally materialized covers the one with fewer scans wins.
    ``cols`` is the column overlap every member binds."""

    members: tuple[BuildDatasource, ...]
    cols: frozenset[str]
    score: int
    width: int


_Claim = dict[str, BuildComparison]
_Arm = tuple[BuildDatasource, _Claim]


def _claim_atoms(conditional: BoolExpr) -> _Claim | None:
    """A `complete where` as ``{concept address: its equality atom}``.

    Only a pure conjunction of ``concept = literal`` atoms is a partition
    claim the cover proof can reason about exactly; anything else (an OR, a
    range, a concept-to-concept comparison, a repeated concept) returns None
    and the arm stays out of enum-family election."""
    out: _Claim = {}
    for chunk in decompose_condition(conditional):
        atom: object = chunk
        while isinstance(atom, BuildParenthetical):
            atom = atom.content
        if isinstance(atom, BuildConditional):
            # `decompose_condition` splits every AND it can; a conditional it
            # handed back is an OR (or an AND over non-conditions). Only one
            # freshly unwrapped from parentheses still has an AND to split.
            if atom is chunk or atom.operator != BooleanOperator.AND:
                return None
            nested = _claim_atoms(atom)
            if nested is None or set(nested) & set(out):
                return None
            out.update(nested)
            continue
        if not isinstance(atom, BuildComparison) or atom.operator not in (
            ComparisonOperator.EQ,
            ComparisonOperator.IS,
        ):
            return None
        if isinstance(atom.left, BuildConcept) and not isinstance(
            atom.right, BuildConcept
        ):
            concept = atom.left
        elif isinstance(atom.right, BuildConcept) and not isinstance(
            atom.left, BuildConcept
        ):
            concept = atom.right
        else:
            return None
        if concept.address in out:
            return None
        out[concept.address] = atom
    return out


def _claimed_value(atom: BuildComparison) -> str:
    literal: object = atom.right if isinstance(atom.left, BuildConcept) else atom.left
    if isinstance(literal, BuildFunction) and literal.arguments:
        literal = literal.arguments[0]
    if literal is MagicConstants.NULL:
        return NULL_MEMBER
    return str(literal)


def _claimed_concept(atom: BuildComparison) -> BuildConcept:
    concept = atom.left if isinstance(atom.left, BuildConcept) else atom.right
    assert isinstance(concept, BuildConcept)
    return concept


def _columns(ds: BuildDatasource) -> frozenset[str]:
    return frozenset(col.concept.address for col in ds.columns)


def _cover_units(
    arms: list[_Arm],
    excluded: ExcludedEnumValues | None,
) -> list[_CoverUnit]:
    """The arm sets that jointly cover the population these arms were asked
    to cover, best per column overlap.

    An arm whose residual claim is empty covers by itself. Arms that still
    claim other discriminators cover only jointly: they are partitioned on
    one of those discriminators and every value of it must be covered in
    turn, recursively. A claim on ``(city, source)`` therefore never covers
    ``city`` by itself; it covers it together with the arms for the other
    ``source`` values."""
    units = [
        _CoverUnit(
            members=(ds,), cols=_columns(ds), score=_datasource_score(ds), width=1
        )
        for ds, claim in arms
        if not claim
    ]
    constrained = [(ds, claim) for ds, claim in arms if claim]
    if not constrained:
        return units
    counts: dict[str, int] = defaultdict(int)
    for _, claim in constrained:
        for address in claim:
            counts[address] += 1
    key_address = max(sorted(counts), key=lambda a: counts[a])
    key = next(
        _claimed_concept(claim[key_address])
        for _, claim in constrained
        if key_address in claim
    )
    if isinstance(key.datatype, EnumType):
        units.extend(_enum_cover_units(constrained, key, excluded))
        return units
    # A non-enum residual is provable only as a range/boolean cover, one atom
    # per arm.
    if all(len(claim) == 1 for _, claim in constrained) and conditions_partition_domain(
        [claim[key_address] for _, claim in constrained if key_address in claim],
        excluded,
    ):
        members = tuple(ds for ds, _ in constrained)
        units.append(
            _CoverUnit(
                members=members,
                cols=frozenset.intersection(*(_columns(ds) for ds in members)),
                score=sum(_datasource_score(ds) for ds in members),
                width=len(members),
            )
        )
    return units


_State = tuple[int, int, tuple[BuildDatasource, ...], tuple[int, ...], tuple[int, ...]]


def _enum_cover_units(
    arms: list[_Arm],
    key: BuildConcept,
    excluded: ExcludedEnumValues | None,
) -> list[_CoverUnit]:
    """Best covering combinations over an enum discriminator, one per column
    overlap signature.

    Each value of the effective domain (values the statement's row gate rules
    out need no arm) must have a cover: the arms claiming that value with the
    claim stripped, plus arms silent on this discriminator (their claim applies
    to every value), reduced by `_cover_units`. A dynamic program over values
    whose state is the combo's column overlap so far (minus the discriminator)
    keeps the highest-scoring combo per signature; the score is separable and
    the overlap is the only coupling, so this is exhaustive over achievable
    signatures without enumerating the product. One combo per overlap lets
    parallel partitionings (sales vs. returns vs. dim, all keyed by one channel
    enum) each contribute their own union. Ties break to the first
    max-scoring combo in product order; signatures order by their first
    achieving combo."""
    required = _required_enum_values(key, excluded)
    per_value = _per_value_cover_units(arms, key, required, excluded)
    if per_value is None:
        return []
    states = _seed_states(per_value[0], key.address)
    for units in per_value[1:]:
        states = _extend_states(states, units)
        if not states:
            return []
    return [
        _CoverUnit(members=members, cols=sig, score=score, width=width)
        for sig, (score, width, members, _, _) in sorted(
            states.items(), key=lambda kv: kv[1][4]
        )
    ]


def _required_enum_values(
    key: BuildConcept, excluded: ExcludedEnumValues | None
) -> list[str]:
    """The discriminator values that need a cover: its effective domain, and
    NULL when the key can hold it and the row gate does not rule it out."""
    domain = effective_enum_domain(key.datatype, key, excluded)
    assert isinstance(domain, EnumType)
    required = [str(v) for v in domain.values]
    gone = (excluded or {}).get(key.address, frozenset())
    if key.is_nullable and NULL_MEMBER not in gone:
        required.append(NULL_MEMBER)
    return required


def _per_value_cover_units(
    arms: list[_Arm],
    key: BuildConcept,
    required: list[str],
    excluded: ExcludedEnumValues | None,
) -> list[list[_CoverUnit]] | None:
    """Each required value's covers, or None when one value has none."""
    silent = [(ds, claim) for ds, claim in arms if key.address not in claim]
    by_value: dict[str, list[_Arm]] = defaultdict(list)
    for ds, claim in arms:
        atom = claim.get(key.address)
        if atom is None:
            continue
        value = _claimed_value(atom)
        if value in required:
            residual = {a: c for a, c in claim.items() if a != key.address}
            by_value[value].append((ds, residual))
    per_value: list[list[_CoverUnit]] = []
    for value in required:
        candidates = by_value.get(value, []) + silent
        units = _cover_units(candidates, excluded) if candidates else []
        if not units:
            return None
        per_value.append(units)
    return per_value


def _seed_states(
    units: list[_CoverUnit], key_address: str
) -> dict[frozenset[str], _State]:
    states: dict[frozenset[str], _State] = {}
    for idx, unit in enumerate(units):
        sig = unit.cols - {key_address}
        if not sig:
            continue
        existing = states.get(sig)
        if existing is None:
            states[sig] = (unit.score, unit.width, unit.members, (idx,), (idx,))
        elif (unit.score, -unit.width) > (existing[0], -existing[1]):
            states[sig] = (unit.score, unit.width, unit.members, (idx,), existing[4])
    return states


def _kept_state(existing: _State, new: _State) -> _State:
    """The better of two combos on one signature, ordered by the first
    combo that reached it."""
    new_min_key = min(existing[4], new[4])
    if (new[0], -new[1]) > (existing[0], -existing[1]) or (
        (new[0], new[1]) == (existing[0], existing[1]) and new[3] < existing[3]
    ):
        return (*new[:4], new_min_key)
    return (*existing[:4], new_min_key)


def _extend_states(
    states: dict[frozenset[str], _State], units: list[_CoverUnit]
) -> dict[frozenset[str], _State]:
    """Each kept combo extended by each cover of the next value."""
    next_states: dict[frozenset[str], _State] = {}
    for sig, (score, width, members, combo_key, min_key) in states.items():
        for idx, unit in enumerate(units):
            new_sig = sig & unit.cols
            if not new_sig:
                continue
            new: _State = (
                score + unit.score,
                width + unit.width,
                _dedupe_members(members + unit.members),
                combo_key + (idx,),
                min_key + (idx,),
            )
            existing = next_states.get(new_sig)
            next_states[new_sig] = (
                new if existing is None else _kept_state(existing, new)
            )
    return next_states


def _dedupe_members(
    members: tuple[BuildDatasource, ...],
) -> tuple[BuildDatasource, ...]:
    seen: set[str] = set()
    out: list[BuildDatasource] = []
    for ds in members:
        if ds.identifier not in seen:
            seen.add(ds.identifier)
            out.append(ds)
    return tuple(out)


def _best_enum_union(
    dses: list[BuildDatasource],
    enum_type: EnumType,
    merge_key: BuildConcept,
    excluded: ExcludedEnumValues | None = None,
) -> list[list[BuildDatasource]] | None:
    """The minimal covering unions for an enum-partitioned key: every value of
    the effective domain covered, with a multi-discriminator claim covering its
    value only jointly with the arms for the other discriminators' values
    (`_cover_units`). One union per maximal column overlap; None when no
    complete cover exists or the only cover is a single source (not a union)."""
    arms: list[_Arm] = []
    for ds in dses:
        if not ds.non_partial_for:
            continue
        claim = _claim_atoms(ds.non_partial_for.conditional)
        if claim is not None and merge_key.address in claim:
            arms.append((ds, claim))
    units = [
        unit
        for unit in _enum_cover_units(arms, merge_key, excluded)
        if len(unit.members) >= 2
    ]
    if not units:
        return None
    # Keep only maximal overlap signatures: a mixed combo whose overlap is a
    # strict subset of a pure-family combo's is dropped, while parallel
    # partitionings remain incomparable and all survive.
    sigs = [unit.cols for unit in units]
    return [
        list(unit.members)
        for unit in units
        if not any(unit.cols < other for other in sigs)
    ]


def _partition_families(
    datasources: Sequence[BuildDatasource],
) -> dict[str, list[BuildDatasource]]:
    """Discriminator address -> the `complete where` arms partitioned on it:
    every source with a non_partial_for clause and a partial column."""
    candidates = [
        x
        for x in datasources
        if x.non_partial_for
        and any(Modifier.PARTIAL in col.modifiers for col in x.columns)
    ]

    assocs: dict[str, list[BuildDatasource]] = defaultdict(list[BuildDatasource])
    for x in candidates:
        ca = x.non_partial_for.concept_arguments  # type: ignore[union-attr]
        if len(ca) == 1:
            assocs[ca[0].address].append(x)
        else:
            # Multi-concept: register under each enum concept so _best_enum_union
            # can determine which one is the discriminating merge key.
            for c in ca:
                if isinstance(c.datatype, EnumType):
                    assocs[c.address].append(x)
    return assocs


def _merge_key(dses: list[BuildDatasource], merge_key_addr: str) -> BuildConcept | None:
    if not dses or not dses[0].non_partial_for:
        return None
    args = dses[0].non_partial_for.concept_arguments  # type: ignore[union-attr]
    return next((c for c in args if c.address == merge_key_addr), args[0])


def get_union_sources(
    datasources: Sequence[BuildDatasource],
    excluded: ExcludedEnumValues | None = None,
) -> list[list[BuildDatasource]]:
    """The arm groups that union into a complete source, per partition family."""
    final: list[list[BuildDatasource]] = []
    for merge_key_addr, dses in _partition_families(datasources).items():
        merge_key = _merge_key(dses, merge_key_addr)
        if merge_key is None:
            continue
        if isinstance(merge_key.datatype, EnumType) and (
            result := _best_enum_union(dses, merge_key.datatype, merge_key, excluded)
        ):
            final.extend(result)
        # Value-set arms (`x in (...)`) cover jointly, which the per-value
        # enum search cannot see (`Stack.per_value_choice_double_counts`);
        # the cell model checks them exactly. One arm left by the statement's
        # gate is a scan, not a union.
        elif (best := _best_range_cover(dses, excluded)) and _shares_data(
            best, merge_key
        ):
            final.append(best)
    return final


def _shares_data(cover: list[BuildDatasource], key: BuildConcept) -> bool:
    """A cover worth a union: two or more arms that share a column besides
    an enum discriminator, as `_enum_cover_units` requires."""
    if len(cover) < 2:
        return False
    if not isinstance(key.datatype, EnumType):
        return True
    return bool(frozenset.intersection(*(_columns(ds) for ds in cover)) - {key.address})


def _best_range_cover(
    dses: list[BuildDatasource],
    excluded: ExcludedEnumValues | None,
) -> list[BuildDatasource] | None:
    """The arms of a non-enum family that partition its discriminator, widest
    column overlap first, then most materialized, then fewest scans."""
    arms = [ds for ds in dses if ds.non_partial_for]
    covers = conditions_partition_covers(
        [ds.non_partial_for.conditional for ds in arms], excluded  # type: ignore[union-attr]
    )
    if not covers:
        return None
    best = max(
        covers,
        key=lambda cover: (
            len(frozenset.intersection(*(_columns(arms[i]) for i in cover))),
            sum(_datasource_score(arms[i]) for i in cover),
            -len(cover),
        ),
    )
    return [arms[i] for i in sorted(best)]


def stacks_at_grain(ds: BuildDatasource, environment: BuildEnvironment) -> bool:
    """Whether stacking this arm with its siblings still stores one row per
    grain value: true when the grain determines the arm, so each grain value's
    rows lie in one arm (`Stack.stacked_summary_sum_exact`). A bound
    discriminator is the binding's own FK claim; an unbound one must follow
    from the grain, or a grain value repeats across arms
    (`Stack.unbound_arm_repeats_grain`)."""
    if ds.non_partial_for is None or not ds.grain.components:
        return True
    unbound = {c.address for c in ds.non_partial_for.concept_arguments} - _columns(ds)
    return not unbound or build_fd_determines_all(
        environment, ds.grain.components, unbound
    )


def union_sources(
    scope: ScopeDatasources, environment: BuildEnvironment
) -> list[tuple[BuildUnionDatasource, list[BuildConcept]]]:
    """Every covering union over the scope's partition families, with the
    concepts it emits: the outputs every arm binds, plus the derivations the
    arms compute inline that some other source is keyed on. A scope fact,
    decided once when its reference graph is generated, over the domain the
    statement's row gate leaves (``excluded_enum_values``)."""
    datasources = scope.datasources
    stackable = [ds for ds in datasources if stacks_at_grain(ds, environment)]
    excluded = scope.excluded_enum_values
    out: list[tuple[BuildUnionDatasource, list[BuildConcept]]] = []
    for group in get_union_sources(stackable, excluded):
        merged = merge_conditions(
            [
                child.non_partial_for.conditional
                for child in group
                if child.non_partial_for is not None
            ],
            excluded,
        )
        union = BuildUnionDatasource(
            children=group,
            non_partial_for=(
                BuildWhereClause(conditional=merged) if merged is not None else None
            ),
        )
        common = set(group[0].output_concepts)
        for child in group[1:]:
            common &= set(child.output_concepts)
        # An arm's aggregate is a partial at the stack's grain when the arm
        # binds a discriminator outside its own grain; only a rollup reads it.
        stack_grain = BuildGrain.from_concepts(
            union.grain.components, environment=environment
        )
        common = {
            c
            for c in common
            if not c.is_aggregate
            or stack_grain.issubset(
                BuildGrain.from_concepts(c.grain.components, environment=environment)
            )
        }
        emits = sorted(common, key=lambda c: c.address) + union_derived_concepts(
            group, environment, datasources
        )
        out.append((union, emits))
    return out


def union_derived_concepts(
    children: list[BuildDatasource],
    environment: BuildEnvironment,
    datasources: Iterable[BuildDatasource],
) -> list[BuildConcept]:
    """BASIC derivations a partition union computes inline that some OTHER
    datasource is keyed on (`cell <- f(lat, lon)`; `lookup ... grain (cell)`).

    The graph attaches a derivation to a scan only off complete columns, and a
    `partial` arm has none, so no arm carries `cell`; the covering union heals
    that partiality and renders by planning each arm for the same outputs, so
    it can emit the derivation and join the lookup on it. Only key-bearing
    derivations are emitted: a union computing every derivation its arms
    could becomes a mandatory anchor for values the merge would otherwise
    compute post-join, and that re-types multi-fact FULL joins to LEFT
    (TPC-DS q05)."""
    arms = {child.name for child in children}
    keyed: set[str] = set()
    for datasource in datasources:
        if datasource.name in arms:
            continue
        for address in datasource.grain.components:
            keyed.add(address)
            # `merge row_cell into cell` keys the lookup on `cell` while the
            # arms derive its pseudonym `row_cell`; the network joins the two
            # through the equivalence map once the union emits the pseudonym.
            key = environment.concepts.get(address)
            if key is not None:
                keyed.update(key.pseudonyms)
    if not keyed:
        return []
    union = BuildUnionDatasource(children=children)
    present = {column.concept.canonical_address for column in union.columns}
    unhealed = union.column_level_partial_addresses
    complete = {
        column.concept.canonical_address
        for column in union.columns
        if column.concept.address not in unhealed
    }
    basic_graph = build_basic_concept_graph(
        list(environment.concepts.values())
        + list(environment.alias_origin_lookup.values())
    )
    return [
        concept
        for concept in get_derivable_concepts(basic_graph, complete, present)
        if concept.spellings & keyed
    ]


def describe_incomplete_partitions(
    datasources: list[BuildDatasource],
    concepts: list[BuildConcept],
    excluded: ExcludedEnumValues | None = None,
) -> str | None:
    """Why a `complete where` family failed to union into a complete source.

    ``get_union_sources`` only unions arms whose predicates provably partition
    the discriminator's domain. A plain `string` family of `=` arms leaves every
    other string uncovered; this names that modeling gap instead of a generic
    "no complete sources".
    """
    requested = {c.address for c in concepts}
    reasons: list[str] = []
    for merge_key_addr, dses in _partition_families(datasources).items():
        # only the arms leaving partial what the query could not source
        dses = [
            ds
            for ds in dses
            if any(
                Modifier.PARTIAL in col.modifiers and col.concept.address in requested
                for col in ds.columns
            )
        ]
        if len(dses) < 2:
            continue
        merge_key = _merge_key(dses, merge_key_addr)
        if merge_key is None:
            continue
        if isinstance(merge_key.datatype, EnumType):
            if _best_enum_union(dses, merge_key.datatype, merge_key, excluded):
                continue
        elif _best_range_cover(dses, excluded):
            continue
        names = ", ".join(sorted(d.name for d in dses))
        reasons.append(
            f"partial sources ({names}) partition on `{merge_key_addr}`"
            f" ({merge_key.datatype}), but their `complete where` clauses do not"
            " provably partition that type (every value, NULL included when it is"
            " nullable, in exactly one arm), so they cannot be unioned into a"
            " complete source"
        )
    if not reasons:
        return None
    return (
        "; ".join(reasons)
        + ". Declare the discriminator with an exhaustible type (e.g."
        " `enum<string>['a', 'b']`) so the partitioning can be proven complete,"
        " or filter the query to one partition."
    )
