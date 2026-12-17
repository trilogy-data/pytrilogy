"""Finer passengers a merge drops, and the filters applied beside them."""

from collections.abc import Sequence

from trilogy.core.enums import Derivation
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.processing.nodes import StrategyNode

from .grain_contract import _rows_finer_than
from .models import GroupAttrs
from .planned_key_sides import _origin_group


def _drop_finer_passengers(
    parents: list[StrategyNode],
    needed: set[str],
    input_grain: frozenset[str],
    attrs: dict[str, GroupAttrs],
    origin: dict[int, str],
    environment: BuildEnvironment,
    columns: Sequence[set[str]],
    reads: Sequence[frozenset[str]],
) -> list[StrategyNode]:
    """An unfiltered row scan finer than an aggregate's input grain, beside
    parents supplying everything it would, adds only its multiplicity: a
    re-sum of the summary's `count(tree_id)` by `(city, species)` joined to
    the trees counts each partial once per tree. Never beside a region's rows:
    the scan may be what pairs a member the others lack. A scan the WHERE
    filters is a passenger too when a root beside it applies the same atoms:
    the rows it keeps are the keys the other already kept
    (`Rollup.filtered_passenger_multiplies`). `columns` are what each parent
    emits, as stated (`_emitted_columns`), and `reads` the regions each reads
    (`_planned_region_reads`)."""
    if any(reads):
        return parents
    held = {id(p): cols for p, cols in zip(parents, columns)}
    kept = list(parents)
    for parent in parents:
        gid = _origin_group(parent, origin)
        if (
            gid is None
            or attrs[gid].derivation != Derivation.ROOT
            or not _rows_finer_than(parent, input_grain, environment)
        ):
            continue
        others = [p for p in kept if p is not parent]
        if not _filter_applied_beside(parent, gid, others, attrs, origin):
            continue
        supplied = set().union(*(held[id(p)] for p in others))
        own = {o.address for o in parent.usable_outputs} & needed
        if others and own <= supplied:
            kept = others
    return kept


def _filter_applied_beside(
    parent: StrategyNode,
    gid: str,
    others: list[StrategyNode],
    attrs: dict[str, GroupAttrs],
    origin: dict[int, str],
) -> bool:
    """`parent`'s row filter, if any, is applied by a root among `others`."""
    atoms = attrs[gid].condition_atoms
    if not atoms and parent.conditions is None:
        return True
    if not atoms:
        return False
    for other in others:
        ogid = _origin_group(other, origin)
        if (
            ogid is not None
            and attrs[ogid].derivation == Derivation.ROOT
            and all(atom in attrs[ogid].condition_atoms for atom in atoms)
        ):
            return True
    return False
