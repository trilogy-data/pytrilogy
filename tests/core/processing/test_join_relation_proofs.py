import networkx as nx

from trilogy.core.enums import JoinType
from trilogy.core.models.execute.joins import Join
from trilogy.core.processing.join_proofs import JoinProofs, _relation_proofs
from trilogy.core.processing.v4_helper.placement_relation_hosts import (
    _reaches_final_past,
)


class _Concept:
    def __init__(self, address: str):
        self.address = address


def test_relation_without_pairs_keeps_its_proofs():
    join = Join(right="t", left="r", join_type=JoinType.FULL, concepts=[_Concept("k")])
    proofs = JoinProofs(proofs={"k"}, coalescing_keys={"k"})
    assert _relation_proofs(join, proofs) is proofs


def test_nothing_reaches_a_missing_final():
    graph = nx.DiGraph([("rows", "total")])
    assert not _reaches_final_past(("total",), ["rows"], graph)
