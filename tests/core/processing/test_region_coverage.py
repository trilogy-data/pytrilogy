"""FINAL reads no row of a region that a WHERE atom never met, whatever placed
the atom: it drops the group holding them, looks a value up on it, or tests."""

import pytest

from trilogy import Dialects
from trilogy.core import graph as nx
from trilogy.core.enums import ComparisonOperator, Derivation
from trilogy.core.models.build.conditions import BuildComparison
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.processing.v4_helper.constants import (
    FINAL_NODE_ID,
    DepthLabel,
    EdgeKind,
)
from trilogy.core.processing.v4_helper.edges import EdgeMap, add_edge, remove_edge
from trilogy.core.processing.v4_helper.models import GroupBucket
from trilogy.core.processing.v4_helper.placement_base import (
    ConditionPlacement,
    PlacementReason,
)
from trilogy.core.processing.v4_helper.region_coverage import (
    read_tested_rows,
    untested_groups,
    with_final_hosts,
)

MODEL = """
key region int;
property region.climate int;
key city int;
property city.pop int;
datasource regions (region: region, climate: climate) grain (region)
query '''select 7 as region, 70 as climate''';
datasource cities (city: city, pop: pop, region: ~region) grain (city)
query '''select 1 as city, 10 as pop, 7 as region''';
"""
ROWS, DOMAIN, TOTAL, GATE = "rows", "domain", "total", "gate"
Plan = tuple[nx.DiGraph, EdgeMap, dict[str, GroupBucket]]
SHOWN = frozenset({"local.region", "local.total"})


@pytest.fixture(scope="module")
def environment() -> BuildEnvironment:
    executor = Dialects.DUCK_DB.default_executor()
    executor.parse_text(MODEL)
    return executor.environment.materialize_for_select()


def _bucket(
    derivation: Derivation, *members: str, grain: str = "", spans: str = ""
) -> GroupBucket:
    return GroupBucket(
        depth_label=DepthLabel.ROOT,
        derivation=derivation,
        grain_components=frozenset({grain} if grain else ()),
        primary_members=list(members),
        extent_spans=frozenset({spans} if spans else ()),
    )


@pytest.fixture
def plan() -> Plan:
    """The cities and the regions' domain feed a total by region; FINAL reads
    all three."""
    buckets = {
        ROWS: _bucket(Derivation.ROOT, "local.city", "local.pop", "local.region"),
        DOMAIN: _bucket(
            Derivation.ROOT, "local.region", "local.climate", spans="local.region"
        ),
        TOTAL: _bucket(Derivation.AGGREGATE, "local.total", grain="local.region"),
    }
    graph, edges = nx.DiGraph(), {}
    for source in (ROWS, DOMAIN):
        add_edge(graph, edges, source, TOTAL, EdgeKind.LINEAGE)
    for gid in buckets:
        add_edge(graph, edges, gid, FINAL_NODE_ID, EdgeKind.MERGE)
    return graph, edges, buckets


def _placed(
    environment: BuildEnvironment,
    *hosts: str,
    reason: PlacementReason = PlacementReason.FINAL_SPAN_DOMAIN,
) -> list[ConditionPlacement]:
    atom = BuildComparison(
        left=environment.concepts["local.pop"],
        right=5,
        operator=ComparisonOperator.GT,
    )
    return [ConditionPlacement(atom, hosts, reason)]


def _final_tests(plan: Plan, environment: BuildEnvironment, *hosts: str) -> bool:
    placements = with_final_hosts(
        *plan, _placed(environment, *hosts), SHOWN, environment
    )
    return FINAL_NODE_ID in placements[0].group_ids


def _final_reads_domain(
    plan: Plan,
    environment: BuildEnvironment,
    placements: list[ConditionPlacement],
    *shown: str,
) -> bool:
    read_tested_rows(*plan, placements, SHOWN.union(shown), environment)
    return plan[0].has_edge(DOMAIN, FINAL_NODE_ID)


@pytest.mark.parametrize("reason", PlacementReason)
def test_final_drops_untested_rows_whatever_placed_the_atom(plan, environment, reason):
    placements = _placed(environment, TOTAL, reason=reason)
    assert not _final_reads_domain(plan, environment, placements)
    assert not _final_tests(plan, environment, TOTAL)


def test_final_looks_up_what_the_tested_rows_fix(plan, environment):
    placements = _placed(environment, TOTAL)
    assert _final_reads_domain(plan, environment, placements, "local.climate")


def test_a_tested_domain_is_read_as_any_group(plan, environment):
    assert _final_reads_domain(plan, environment, _placed(environment, DOMAIN))


def test_a_column_of_another_group_is_not_the_regions_rows(plan, environment):
    remove_edge(plan[0], plan[1], DOMAIN, TOTAL)
    assert _final_tests(plan, environment, TOTAL)
    with pytest.raises(ValueError, match="never tested"):
        read_tested_rows(*plan, _placed(environment, TOTAL), SHOWN, environment)


def test_a_total_over_untested_rows_is_no_answer(plan, environment):
    with pytest.raises(ValueError, match="never tested"):
        read_tested_rows(*plan, _placed(environment, ROWS), SHOWN, environment)


def test_untested_rows_flow_to_every_reader_short_of_a_host(plan):
    graph, edges, _ = plan
    assert untested_groups([DOMAIN], {ROWS}, graph, edges) == {DOMAIN, TOTAL}
    assert untested_groups([DOMAIN], {TOTAL}, graph, edges) == {DOMAIN}


@pytest.fixture
def gated(plan: Plan) -> Plan:
    """The rows are tested on a value of every region."""
    graph, edges, buckets = plan
    buckets[ROWS].primary_members.append("local.climate")
    buckets[GATE] = _bucket(Derivation.BASIC, "local.pop")
    add_edge(graph, edges, DOMAIN, GATE, EdgeKind.LINEAGE)
    add_edge(graph, edges, GATE, ROWS, EdgeKind.CONSTRAINT)
    return plan


def test_a_host_reading_the_region_through_its_gate_hands_the_rows_on(
    gated, environment
):
    assert not _final_tests(gated, environment, ROWS)
    assert not _final_reads_domain(gated, environment, _placed(environment, ROWS))
    assert not gated[0].has_edge(DOMAIN, TOTAL)
    assert gated[0].has_edge(DOMAIN, GATE)


def test_a_host_short_of_a_column_leaves_the_region_its_reader(gated, environment):
    gated[2][ROWS].primary_members.remove("local.climate")
    with pytest.raises(ValueError, match="never tested"):
        read_tested_rows(*gated, _placed(environment, ROWS), SHOWN, environment)


def test_a_host_past_another_keeps_the_rows_it_tests(gated, environment):
    placements = _placed(environment, ROWS, TOTAL)
    assert not _final_reads_domain(gated, environment, placements)
    assert gated[0].has_edge(DOMAIN, TOTAL)
