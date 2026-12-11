from trilogy.core import graph as nx
from trilogy.core.enums import Derivation
from trilogy.core.processing.v4_helper.constants import FINAL_NODE_ID
from trilogy.core.processing.v4_helper.models import DepthLabel, GroupAttrs
from trilogy.core.processing.v4_helper.strategy_builder import _rowset_reaches_around


def _attrs(derivation: Derivation) -> GroupAttrs:
    return GroupAttrs(depth_label=DepthLabel.D1, derivation=derivation)


def _graph(*edges: tuple[str, str]) -> nx.DiGraph:
    graph = nx.DiGraph()
    graph.add_edges_from(edges)
    return graph


def test_rowset_reaches_around_the_host_through_a_scan() -> None:
    graph = _graph(("rs", "scan"), ("scan", "win"), ("host", "win"))
    attrs = {
        "rs": _attrs(Derivation.ROWSET),
        "scan": _attrs(Derivation.ROOT),
        "host": _attrs(Derivation.AGGREGATE),
        "win": _attrs(Derivation.WINDOW),
    }
    assert _rowset_reaches_around(graph, attrs, "win", "host")


def test_no_rowset_past_the_host_reaches_around() -> None:
    graph = _graph(
        ("rs", "host"), ("host", "win"), ("scan", "win"), (FINAL_NODE_ID, "win")
    )
    attrs = {
        "rs": _attrs(Derivation.ROWSET),
        "host": _attrs(Derivation.AGGREGATE),
        "scan": _attrs(Derivation.ROOT),
        "win": _attrs(Derivation.WINDOW),
    }
    assert not _rowset_reaches_around(graph, attrs, "win", "host")
