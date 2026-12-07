from trilogy.dialect.enums import Dialects
from trilogy.dialect.profile import DuckDBProfiler, duckdb_profile, profiler_for
from trilogy.telemetry.model import decode_operators, encode_operators

SCAN_V2 = {
    "name": "SEQ_SCAN ",
    "type": "TABLE_SCAN",
    "intermediate_rows": 90,
    "rows_scanned": 100,
    "timing": 0.002,
    "extra_info": {"Table": "memory.main.t", "Filters": "(a > 5)"},
}


def test_duckdb_2_document():
    profile = duckdb_profile(
        {
            "query": {"total_time": 0.5, "cpu_time": 0.25},
            "planner": {"total_time": 0.01},
            "optimizer": {"total_time": 0.02},
            "operator": [
                {
                    "name": "RESULT_COLLECTOR",
                    "type": "RESULT_COLLECTOR",
                    "intermediate_rows": 0,
                    "timing": 0.0,
                    "children": [
                        {
                            "name": "HASH_GROUP_BY",
                            "type": "HASH_GROUP_BY",
                            "intermediate_rows": 4,
                            "timing": 0.001,
                            "children": [SCAN_V2],
                        }
                    ],
                }
            ],
        }
    )
    assert (profile.rows_in, profile.rows_out, profile.rows_written) == (100, 4, None)
    assert profile.attributes == {
        "duckdb.total_time_ns": 500_000_000,
        "duckdb.cpu_time_ns": 250_000_000,
        "duckdb.planner_time_ns": 10_000_000,
        "duckdb.optimizer_time_ns": 20_000_000,
    }
    (group,) = profile.operators
    assert (group.rows_in, group.rows_out, group.cpu_ns) == (90, 4, 1_000_000)
    scan = group.children[0]
    assert (scan.name, scan.operator_type) == ("SEQ_SCAN", "TABLE_SCAN")
    assert (scan.rows_in, scan.rows_out) == (100, 90)
    assert scan.source == "memory.main.t"
    assert scan.attributes == {}
    assert decode_operators(encode_operators(profile.operators)) == profile.operators


def test_duckdb_1_document():
    profile = duckdb_profile(
        {
            "latency": 0.5,
            "cpu_time": 0.1,
            "children": [
                {
                    "operator_name": "PROJECTION",
                    "operator_type": "PROJECTION",
                    "operator_cardinality": 7,
                    "operator_timing": 0.5,
                    "children": [
                        {
                            "operator_name": "SEQ_SCAN",
                            "operator_type": "TABLE_SCAN",
                            "operator_cardinality": 7,
                            "operator_rows_scanned": 20,
                            "operator_timing": 0.25,
                            "extra_info": {},
                            "children": [],
                        }
                    ],
                }
            ],
        }
    )
    assert (profile.rows_in, profile.rows_out) == (20, 7)
    assert profile.attributes["duckdb.latency_ns"] == 500_000_000
    assert profile.operators[0].children[0].cpu_ns == 250_000_000


def test_a_write_reports_what_it_was_fed():
    profile = duckdb_profile(
        {
            "operator": [
                {
                    "name": "BATCH_CREATE_TABLE_AS",
                    "type": "BATCH_CREATE_TABLE_AS",
                    "intermediate_rows": 1,
                    "children": [SCAN_V2],
                }
            ]
        }
    )
    assert (profile.rows_out, profile.rows_written) == (None, 90)


def test_a_leaf_with_no_scan_count_ingests_its_output():
    profile = duckdb_profile(
        {"operator": [{"name": "RANGE", "type": "TABLE_SCAN", "intermediate_rows": 9}]}
    )
    assert (profile.rows_in, profile.rows_out) == (9, 9)


def test_a_union_emits_what_its_children_did():
    child = {"name": "PROJECTION", "type": "PROJECTION", "intermediate_rows": 3}
    profile = duckdb_profile(
        {
            "operator": [
                {
                    "name": "UNION",
                    "type": "UNION",
                    "intermediate_rows": 0,
                    "children": [child, child],
                }
            ]
        }
    )
    assert profile.rows_out == 6


def test_a_cte_emits_what_its_reader_did():
    definition = {"name": "PROJECTION", "type": "PROJECTION", "intermediate_rows": 40}
    reader = {"name": "TOP_N", "type": "TOP_N", "intermediate_rows": 5}
    profile = duckdb_profile(
        {
            "operator": [
                {
                    "name": "CTE",
                    "type": "CTE",
                    "intermediate_rows": 0,
                    "children": [definition, reader],
                }
            ]
        }
    )
    assert (profile.rows_out, profile.operators[0].rows_in) == (5, 5)


def test_empty_document():
    profile = duckdb_profile({})
    assert profile.operators == []
    assert (profile.rows_in, profile.rows_out, profile.rows_written) == (
        None,
        None,
        None,
    )


def test_profiler_for():
    assert isinstance(profiler_for(Dialects.DUCK_DB), DuckDBProfiler)
    assert profiler_for(Dialects.SQLITE) is None
