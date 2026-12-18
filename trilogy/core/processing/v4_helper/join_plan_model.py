"""The join plan and its pairings, and the small reads its steps share."""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field, replace
from enum import Enum

from trilogy.core import graph as nx
from trilogy.core.constants import ALL_ROWS_ADDRESS
from trilogy.core.enums import Derivation
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.build.functional_dependency import strict_fd_closure

from .constants import FINAL_NODE_ID, GROUPING_DERIVATIONS
from .join_plan_identity import _group_parents
from .models import GroupAttrs


class PairingKind(Enum):
    # the keys identify one side's rows: the pair cannot multiply
    LOOKUP = "lookup"
    # an authored statement relation (`subset join a.k = b.k`) is the pairing
    AUTHORED = "authored"
    # one side is a single row: the legitimate cross product
    SCALAR = "scalar"
    # shared keys that identify neither side
    BLEND = "blend"


@dataclass(frozen=True)
class Pairing:
    left: str
    right: str
    keys: frozenset[str]
    kind: PairingKind
    # what the keys determine: equating it too changes nothing, so resolve
    # may (a side's physical grain is never pruned, a re-sourced side carries
    # its raw key)
    implied: frozenset[str] = frozenset()


@dataclass(frozen=True)
class JoinPlan:
    contributors: tuple[str, ...]
    # the keys each contributor fixes the merge's grain at (`row_identity`)
    pins: dict[str, frozenset[str]]
    # the keys each contributor's rows are unique at, as a pairing reads them
    identity: dict[str, frozenset[str]]
    # keys a ROOT contributor must be widened to carry
    carry_demands: dict[str, frozenset[str]]
    pairings: tuple[Pairing, ...]
    # contributors of one row, which pair with every row
    scalars: frozenset[str] = frozenset()
    # the columns each contributor's rows hold or can be widened to
    carries: dict[str, frozenset[str]] = field(default_factory=dict)
    # members of the statement's coalescing (`union`/`full`) relations
    coalescing: frozenset[str] = frozenset()
    # the contributors supplying outputs; the rest join to pair or filter them
    suppliers: frozenset[str] = frozenset()
    # bridges elected to key a pairing, not to join islands
    keying: frozenset[str] = frozenset()
    # contributors holding a declared `subset` member whose anchor another
    # contributor holds
    subset_sides: frozenset[str] = frozenset()
    # BASIC contributors computed off grouped rows alone: a group's rows
    over_groups: frozenset[str] = frozenset()

    @property
    def merge_grain(self) -> frozenset[str]:
        """The grain the suppliers fix: a side joined only to pair or filter
        them (a bridge, a filter argument's producer) fixes none."""
        return frozenset().union(
            *(pins for gid, pins in self.pins.items() if gid in self.suppliers)
        )

    def over(self, sides: Sequence[str]) -> "JoinPlan":
        """The plan for a merge joining `sides`: a contributor folded into
        another side pairs with nothing there. A side joined more than once is
        split: its projections pair on anything they both hold."""
        return self.across([frozenset({gid}) for gid in sides])

    def across(self, sides: Sequence[frozenset[str]]) -> "JoinPlan":
        """The plan for a merge joining `sides`, each the contributors whose
        rows it holds (a merge assembled below the consumer holds several):
        only pairings between two sides are joined here, the rest were joined
        below. A contributor on more than one side, or split already, pairs
        with itself."""
        index: dict[str, set[int]] = {}
        for i, side in enumerate(sides):
            for gid in side:
                index.setdefault(gid, set()).add(i)
        return replace(
            self,
            pairings=tuple(
                p
                for p in self.pairings
                if p.left == p.right
                and p.left in index
                or any(
                    i != j
                    for i in index.get(p.left, ())
                    for j in index.get(p.right, ())
                )
            ),
        ).with_split(frozenset(gid for gid, at in index.items() if len(at) > 1))

    def with_split(self, split: frozenset[str]) -> "JoinPlan":
        """The plan with each `split` contributor joined as several projections
        of its own rows, which pair on anything they both hold."""
        return replace(
            self,
            pairings=self.pairings
            + tuple(
                Pairing(gid, gid, frozenset(), PairingKind.LOOKUP, self.carries[gid])
                for gid in self.contributors
                if gid in split
            ),
        )

    @property
    def extras(self) -> list[str]:
        """The sides joined to pair or filter the suppliers."""
        return [gid for gid in self.contributors if gid not in self.suppliers]

    @property
    def precedence(self) -> tuple[str, ...]:
        """The order resolve joins the contributors in when nothing else
        decides: a declared `subset` member after the side holding its
        anchor, a row stream before the lookups its pairings identify (a
        bridge holding the rows included), the suppliers before the sides
        joined to pair or filter them, and finer rows first."""
        looked_up = self.looked_up
        return tuple(
            sorted(
                self.contributors,
                key=lambda gid: (
                    gid in self.subset_sides,
                    gid in looked_up,
                    gid not in self.suppliers,
                    # every row holds the one `by *` value: it makes none finer
                    -len(self.identity.get(gid, frozenset()) - {ALL_ROWS_ADDRESS}),
                ),
            )
        )

    @property
    def looked_up(self) -> frozenset[str]:
        """Contributors some pairing's keys identify the rows of."""
        return frozenset(
            gid
            for p in self.pairings
            if p.left != p.right
            for gid in (p.left, p.right)
            if self.identity.get(gid) and self.identity[gid] <= p.keys | p.implied
        )

    @property
    def join_keys(self) -> frozenset[str]:
        return frozenset().union(*(p.keys for p in self.pairings))

    @property
    def permitted_keys(self) -> frozenset[str]:
        """Everything resolve may equate: the keys and what they imply."""
        return self.join_keys | frozenset().union(*(p.implied for p in self.pairings))

    def pair_keys(self) -> dict[frozenset[str], frozenset[str]]:
        """What resolve may equate between each two contributors (one, for a
        contributor split into projections that pair with each other)."""
        out: dict[frozenset[str], frozenset[str]] = {}
        for p in self.pairings:
            pair = frozenset({p.left, p.right})
            out[pair] = out.get(pair, frozenset()) | p.keys | p.implied
        return out

    def keys_for(self, gid: str) -> frozenset[str]:
        """The keys `gid`'s own side of its pairings holds. A side of a
        `subset` relation carries its member, never its mate's (two rowsets
        over one table pair on `a.id = b.id`, not on the base `id`); a
        coalescing (`union`) relation is one axis every side presents under
        all of its names."""
        held = self.carries.get(gid, frozenset()) | self.coalescing
        return frozenset().union(
            *(p.keys & held for p in self.pairings if gid in (p.left, p.right))
        )

    def owed_by(self, gid: str) -> frozenset[str]:
        """What `gid`'s side is widened to: its pairing keys and the keys
        the consumer's contract asks it to carry."""
        return self.keys_for(gid) | self.carry_demands.get(gid, frozenset())

    def islands(self) -> list[set[str]]:
        """Contributors grouped by what pairs them, single-row ones aside."""
        islands: list[set[str]] = [
            {gid} for gid in self.contributors if gid not in self.scalars
        ]
        for p in self.pairings:
            if p.kind == PairingKind.SCALAR:
                continue
            joined = [i for i in islands if p.left in i or p.right in i]
            if len(joined) > 1:
                for island in joined:
                    islands.remove(island)
                islands.append(set().union(*joined))
        return islands


# a filtered column's stream holds its parents' rows, one for one
_ROW_STREAMS = (Derivation.ROOT, Derivation.FILTER)


def _over_groups_only(
    group_graph: nx.DiGraph, attrs: dict[str, GroupAttrs], gid: str
) -> bool:
    """A BASIC computed off grouped rows alone (`count(id) + 1`): it holds what
    they output, and no row of it reaches a key they determine but lack. A
    group at its input rows' own grain (`sum(x)` by `tree_id`) is those rows."""
    if attrs[gid].derivation != Derivation.BASIC:
        return False
    parents = _group_parents(group_graph, attrs, gid)
    return bool(parents) and all(
        _groups_its_rows(attrs[p]) or _over_groups_only(group_graph, attrs, p)
        for p in parents
    )


def _groups_its_rows(group: GroupAttrs) -> bool:
    return group.derivation in GROUPING_DERIVATIONS and not (
        group.aggregate_input_grain
        and group.aggregate_input_grain <= group.grain_components
    )


@dataclass(frozen=True)
class _FinalSides:
    """What the final join's steps read: the graph, the contributors (the
    cover's `supplying` sides, then the extras) and what each supplies."""

    group_graph: nx.DiGraph
    attrs: dict[str, GroupAttrs]
    environment: BuildEnvironment
    supplying: tuple[str, ...]
    contributors: tuple[str, ...]
    cover: dict[str, list[BuildConcept]]
    built: Mapping[str, frozenset[str]]
    # the keys of each filter built off one group's rows alone
    grouped: Mapping[str, frozenset[str]]


def _keyed_on_held(
    pairing: Pairing,
    columns: Mapping[str, frozenset[str]],
    carries: dict[str, frozenset[str]],
    pins: Mapping[str, frozenset[str]],
    environment: BuildEnvironment,
) -> Pairing:
    """A filter claims the select's grain but holds its groups' keys: where
    its node lacks a key of the pairing, the columns the keys determine and
    it holds key it in that key's place, for resolve drops a key a side lacks
    (`Filters.built_filter_keys_its_groups`). A key of its own rows the
    missing one determines does too: `tree_form` for a claimed `tree_id`
    (`Filters.claimed_key_pairs_on_held`)."""
    promoted: frozenset[str] = frozenset()
    for side, other in ((pairing.left, pairing.right), (pairing.right, pairing.left)):
        held = columns.get(side)
        if held is None or not (missing := pairing.keys - held):
            continue
        keyed = pairing.implied & held & carries[other]
        # a key of the side's own rows the missing one determines: the other
        # side looks it up off a key it carries
        looked_up = (
            strict_fd_closure(environment, missing)
            & held
            & pins[side]
            & strict_fd_closure(environment, carries[other])
        ) - pairing.keys
        carries[other] |= looked_up
        promoted |= keyed | looked_up
    if not promoted:
        return pairing
    return replace(
        pairing, keys=pairing.keys | promoted, implied=pairing.implied - promoted
    )


def subset_sides(
    carries: dict[str, frozenset[str]], environment: BuildEnvironment
) -> frozenset[str]:
    """The sides holding a declared `subset` member whose anchor another side
    holds: the anchor's rows are the relation's, and each member hangs off
    them (`subset join a = b` is a LEFT anchored on `b`)."""
    graph = environment.domain_graph
    return frozenset(
        gid
        for member, anchor in graph.declared_subset_pairs()
        for gid, held in carries.items()
        if member in held
        and any(
            {anchor, graph.canonical(anchor)} & other
            for o, other in carries.items()
            if o != gid and member not in other
        )
    )


def final_predecessors(
    group_graph: nx.DiGraph, attrs: dict[str, GroupAttrs]
) -> list[str]:
    return sorted(
        gid for gid in group_graph.predecessors(FINAL_NODE_ID) if gid in attrs
    )
