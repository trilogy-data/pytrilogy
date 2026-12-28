"""Drop tautological ``X IS NOT NULL`` atoms from a CTE's condition.

Runs on the built query tree, where ``nullable_concepts`` reflects the real join
path: a column non-null at its source and not padded by any outer join feeding the
CTE can never be NULL there. Before join planning only model nullability is known,
which would force a global over-conservative guess.

The CTE's own ``nullable_concepts`` cannot decide it: build-time refinement
removes a concept from that set when the CTE's own WHERE null-rejects it, so
judging that very condition by it is circular and would strip the only thing
keeping the column non-null. The rule reads one level down instead
(``_nullable_before_own_filter``): the parents' sets, which only filters that
really ran have narrowed, plus the CTE's own tables and outer-join padding.

The concept must also be a tracked, non-derived output of the CTE:

- ``Derivation.ROOT``: a derived concept (FILTER, ``CASE``, ...) can be NULL via
  its own expression, which ``nullable_concepts`` does not record.
- present in ``output_columns``: only there is ``nullable_concepts`` authoritative.
  A concept appearing solely inside the condition is not tracked, so absence from
  the nullable set says nothing about whether it can be NULL.

Independently, an atom on a key this CTE's own INNER join pairs by plain equality
is tautological when it reads the key off a side of that pair and no later RIGHT
or FULL join can pad that side back (`ss.customer.sk is not null` beside
``INNER JOIN customer on ss.customer_sk = c.customer_sk``).

And an atom is tautological beside a sibling of the same AND that rejects NULL
in that column (`v = 'b' and v is not null`): the sibling reads the column as
the atom does, and keeps no row where it is NULL. That judges an atom by other
atoms, so it is a gated remover, not a fact remover (`atom_contract`).
"""

from __future__ import annotations

from typing import Any

from trilogy.core.enums import Derivation, JoinType, Modifier
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.condition_null_proofs import gather_non_null_proofs
from trilogy.core.models.build.condition_utility import (
    combine_condition_atoms,
    is_scalar_condition,
    not_null_concept,
)
from trilogy.core.models.build.conditions import and_atoms
from trilogy.core.models.build.datasource import BuildDatasource
from trilogy.core.models.execute.cte import CTE, UnionCTE
from trilogy.core.models.execute.joins import Join
from trilogy.core.models.execute.pairs import pair_matches_nulls
from trilogy.core.optimizations.atom_contract import register_remover
from trilogy.core.optimizations.base_optimization import MergedCTEMap, OptimizationRule
from trilogy.core.optimizations.utils import null_padded_nodes
from trilogy.core.processing.utility import (
    PADS_LEFT_JOIN_TYPES,
    equivalent_addresses,
)


def _node_nullable(node: CTE | UnionCTE) -> list[BuildConcept]:
    """What a parent hands its consumer as possibly NULL. A union's arms are
    not tracked one by one, so every column it emits counts."""
    if isinstance(node, UnionCTE):
        return node.output_columns
    return node.nullable_concepts


def _raw_nullable(datasource: BuildDatasource) -> list[BuildConcept]:
    """Columns the table can hold NULL in before its own `where` runs: one that
    `where` tests with `is not null` is non-null only because of that test."""
    where = datasource.where
    tested = (
        [not_null_concept(a) for a in and_atoms(where.conditional)] if where else []
    )
    return datasource.nullable_concepts + [c for c in tested if c is not None]


def _nullable_before_own_filter(cte: CTE) -> set[str]:
    """Addresses `cte` could hold NULL before its own WHERE runs: what its
    parents hand it, its raw tables' nullable columns, and every column its
    own outer joins pad. Its own ``nullable_concepts`` is narrowed by that
    WHERE, so judging the WHERE by it would be circular; the parents' lists
    are narrowed only by filters that really ran."""
    base = cte.source.base_datasource
    nullable = [c for c in cte.output_columns if c.is_nullable]
    if isinstance(base, BuildDatasource):
        nullable += _raw_nullable(base)
    for node in cte.dependency_nodes():
        nullable += _node_nullable(node)
    # an inlined parent's WHERE may now be this CTE's own: read its table
    for inlined in cte.inlined_parents:
        nullable += _raw_nullable(inlined.datasource)
    for node in null_padded_nodes(cte):
        nullable += node.output_columns
    return equivalent_addresses(nullable)


def _inner_join_rejected(cte: CTE) -> set[tuple[str, str]]:
    """(source, address) pairs every row of ``cte`` holds non-null: a side of a
    plain-equality INNER join pair no later RIGHT or FULL join can pad."""
    out: set[tuple[str, str]] = set()
    for idx, join in enumerate(cte.joins):
        if (
            not isinstance(join, Join)
            or join.join_type != JoinType.INNER
            or Modifier.NULLABLE in join.modifiers
            or any(
                isinstance(later, Join) and later.join_type in PADS_LEFT_JOIN_TYPES
                for later in cte.joins[idx + 1 :]
            )
        ):
            continue
        for pair in join.pairs or []:
            if pair_matches_nulls(pair):
                continue
            for node, concept in ((pair.node, pair.left), (join.right, pair.right)):
                alias = cte.alias_of(cte.parent_instance(node))
                out.update((alias, a) for a in concept.equivalent_addresses)
    return out


def _read_off_rejected_side(
    cte: CTE, address: str, rejected: set[tuple[str, str]]
) -> bool:
    sources = cte.source_map.get(address, [])
    return len(sources) == 1 and (sources[0], address) in rejected


class _NotNullFacts:
    """What `cte` guarantees non-null, read once for all its atoms."""

    def __init__(self, cte: CTE) -> None:
        self.cte = cte
        self.nullable = _nullable_before_own_filter(cte)
        self.output = equivalent_addresses(cte.output_columns)
        self.rejected = _inner_join_rejected(cte)
        # a plain `X IS NOT NULL` proves only itself, so never its own sibling
        self.sibling_proven = {
            address
            for atom in (and_atoms(cte.condition) if cte.condition else [])
            if not_null_concept(atom) is None
            for address in gather_non_null_proofs(atom)
        }

    def redundant(self, atom: Any) -> str | None:
        """Why `atom` is a tautological `X IS NOT NULL` in the CTE, if it is."""
        concept = not_null_concept(atom)
        if concept is None or not is_scalar_condition(atom):
            return None
        if _read_off_rejected_side(self.cte, concept.address, self.rejected):
            return f"{concept.address} IS NOT NULL is an INNER key"
        if (
            concept.derivation == Derivation.ROOT
            and not concept.equivalent_addresses.isdisjoint(self.output)
            and concept.equivalent_addresses.isdisjoint(self.nullable)
        ):
            return f"dropping tautological {concept.address} IS NOT NULL"
        return None

    def beside_sibling(self, atom: Any) -> str | None:
        """Why `atom` is an `X IS NOT NULL` a sibling atom already implies."""
        concept = not_null_concept(atom)
        if concept is None or concept.equivalent_addresses.isdisjoint(
            self.sibling_proven
        ):
            return None
        return f"{concept.address} IS NOT NULL beside a sibling rejecting NULL"


def tautological_not_null(cte: CTE, atom: Any) -> bool:
    return _NotNullFacts(cte).redundant(atom) is not None


@register_remover("strip_redundant_not_null", facts=tautological_not_null)
def redundant_not_null(cte: CTE, atom: Any) -> bool:
    """Whether `atom` would be stripped from `cte`'s WHERE: a rule adding it
    there would only be undone."""
    facts = _NotNullFacts(cte)
    return (facts.redundant(atom) or facts.beside_sibling(atom)) is not None


class StripRedundantNotNull(OptimizationRule):
    def optimize(
        self, cte: CTE | UnionCTE, inverse_map: dict[str, list[CTE | UnionCTE]]
    ) -> tuple[bool, MergedCTEMap | None]:
        if not isinstance(cte, CTE) or cte.condition is None:
            return False, None
        facts = _NotNullFacts(cte)
        survivors: list = []
        for atom in and_atoms(cte.condition):
            reason = facts.redundant(atom) or facts.beside_sibling(atom)
            if reason is None:
                survivors.append(atom)
            else:
                self.log(f"{cte.name}: {reason}")
        if len(survivors) == len(and_atoms(cte.condition)):
            return False, None
        cte.condition = combine_condition_atoms(survivors)
        return True, None
