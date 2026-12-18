"""FINAL's pairings: how each pair of contributors joins."""

from collections.abc import Mapping
from dataclasses import replace
from itertools import combinations

from trilogy.core.enums import Derivation
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.build.functional_dependency import build_fd_determines_all

from .join_plan_held import _determined, _filters_read_off
from .join_plan_model import Pairing, PairingKind, _FinalSides, _keyed_on_held
from .models import pairing_keys


def _axis_of(
    address: str, roots: dict[str, str], environment: BuildEnvironment
) -> frozenset[str]:
    """`address` with every name of the same axis: its value class root, and
    the members of an authored relation it belongs to (`union join a.k = b.k`
    keys one axis under two names)."""
    names = {address, roots.get(address, address)}
    for relation in environment.scoped_join_relations():
        if address in relation:
            names |= relation
    return frozenset(names)


def _pair(
    left: str,
    right: str,
    identity: dict[str, frozenset[str]],
    carries: dict[str, frozenset[str]],
    reach: dict[str, frozenset[str]],
    scalars: frozenset[str],
    environment: BuildEnvironment,
    merge_keys: frozenset[str] = frozenset(),
) -> Pairing:
    # scoped: an unscoped lookup caches on the statement's class baseline
    # one row pairs with every row: no key, whatever the sides share
    if {left, right} & scalars:
        return Pairing(left, right, frozenset(), PairingKind.SCALAR)
    roots = environment.address_roots(
        carries[left] | carries[right] | identity[left] | identity[right]
    )
    # one value under two names (`ws` beside `week_seq`) is shared
    right_values = {roots.get(a, a) for a in carries[right]}
    left_values = {roots.get(a, a) for a in carries[left]}
    shared = frozenset(
        a
        for side, other in (
            (carries[left], right_values),
            (carries[right], left_values),
        )
        for a in side
        if roots.get(a, a) in other
    )
    # two scans identified by nothing pair on the keys the merge is (the trees
    # and their WHERE-filtered copy, both holding `species`)
    named = identity[left] | identity[right] or (
        merge_keys if not (identity[left] or identity[right]) else frozenset()
    )
    axes = frozenset().union(*(_axis_of(a, roots, environment) for a in named))
    keys = {a for a in shared if _axis_of(a, roots, environment) & axes}
    # a relation both sides carry a member of is an axis by declaration;
    # authored when the sides hold different members of it
    authored: set[str] = set()
    reached: set[str] = set()
    for relation in environment.scoped_join_relations():
        lhs, rhs = relation & reach[left], relation & reach[right]
        if lhs and rhs:
            reached |= lhs | rhs
            keys |= (lhs & carries[left]) | (rhs & carries[right])
            if lhs | rhs != lhs & rhs:
                authored |= lhs | rhs
    implied = (
        (shared & _determined(keys, environment) if keys else frozenset())
        | _determined(reached, environment)
    ) - keys
    if authored:
        kind = PairingKind.AUTHORED
    elif merge_keys and keys and not (identity[left] or identity[right]):
        # two scans paired on the merge's keys hold the same rows there
        kind = PairingKind.LOOKUP
    elif any(
        (named_by := pairing_keys(identity[gid]))
        and build_fd_determines_all(
            environment, keys, named_by - _filters_read_off(named_by, keys, environment)
        )
        for gid in (left, right)
    ):
        kind = PairingKind.LOOKUP
    else:
        kind = PairingKind.BLEND
    return Pairing(left, right, frozenset(keys), kind, frozenset(implied))


def _final_pairings(
    sides: _FinalSides,
    identity: dict[str, frozenset[str]],
    carries: dict[str, frozenset[str]],
    reach: dict[str, frozenset[str]],
    scalars: frozenset[str],
    pins: dict[str, frozenset[str]],
    columns: Mapping[str, frozenset[str]] | None,
) -> tuple[Pairing, ...]:
    attrs, environment = sides.attrs, sides.environment
    pairings = tuple(
        pairing
        for left, right in combinations(sides.contributors, 2)
        if (
            pairing := _pair(
                left,
                right,
                identity,
                carries,
                reach,
                scalars,
                environment,
                (
                    frozenset().union(*(identity[g] for g in sides.supplying))
                    if attrs[left].derivation == Derivation.ROOT
                    and attrs[right].derivation == Derivation.ROOT
                    else frozenset()
                ),
            )
        ).keys
        or pairing.implied
        or pairing.kind == PairingKind.SCALAR
    )
    if columns:
        pairings = tuple(
            _keyed_on_held(p, columns, carries, pins, environment) for p in pairings
        )
    return tuple(_keyed_apart(p, environment) for p in pairings)


def _keyed_apart(pairing: Pairing, environment: BuildEnvironment) -> Pairing:
    """An implied key present on a live region a key of the pairing is absent
    on: the absent key is padding there, which determines nothing, so the
    region's rows are told apart by the key present (the aircraft-less model,
    `model_code` beside a padded `tail_num`)."""
    if not pairing.implied:
        return pairing
    keyspace = environment.span_scope.keyspace
    requested = keyspace.regions[0].present if keyspace.regions else frozenset()
    promoted = frozenset(
        key
        for region in keyspace.live_regions
        if region.spans and pairing.keys & (requested - region.present)
        for key in pairing.implied & region.present
    )
    if not promoted:
        return pairing
    return replace(
        pairing, keys=pairing.keys | promoted, implied=pairing.implied - promoted
    )
