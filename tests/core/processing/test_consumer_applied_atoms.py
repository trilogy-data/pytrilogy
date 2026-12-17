"""The filter atoms a merge's consumers apply to its rows (`ConsumerProofs.atoms`):
a gated join narrows on them only where every consumer applies them, reading
columns the merge supplies."""

from dataclasses import dataclass
from types import SimpleNamespace
from typing import cast

from trilogy.core.models.build.conditions import BoolExpr
from trilogy.core.processing.consumer_proofs import ConsumerProofs


@dataclass(frozen=True)
class _Atom:
    reads: tuple[str, ...]

    @property
    def concept_arguments(self) -> list[SimpleNamespace]:
        return [SimpleNamespace(address=a) for a in self.reads]


YEAR = cast(BoolExpr, _Atom(("year",)))
SHOW = cast(BoolExpr, _Atom(("show",)))
BOTH = cast(BoolExpr, _Atom(("year", "hour")))


def test_siblings_of_one_row_set_apply_what_either_applies():
    assert (
        ConsumerProofs(atoms=(YEAR,)) | ConsumerProofs(atoms=(YEAR, SHOW))
    ).atoms == (
        YEAR,
        SHOW,
    )


def test_every_consumer_must_apply_an_atom():
    assert (
        ConsumerProofs(atoms=(YEAR, SHOW)) & ConsumerProofs(atoms=(SHOW,))
    ).atoms == (SHOW,)


def test_an_atom_survives_only_where_the_merge_supplies_all_it_reads():
    assert ConsumerProofs(atoms=(YEAR, BOTH)).restrict({"year"}).atoms == (YEAR,)


def test_an_atom_no_longer_applied_no_longer_covers_what_a_merge_took():
    took = ConsumerProofs(atoms=(YEAR,))
    assert ConsumerProofs(atoms=(YEAR, SHOW)).covers(took)
    assert not ConsumerProofs(atoms=(SHOW,)).covers(took)


def test_an_atom_is_a_proof():
    assert ConsumerProofs(atoms=(YEAR,))
