import re
from pathlib import Path

from tests.modeling._benchmark_artifacts import record_timing, write_query_log
from tests.modeling._benchmark_timing import benchmark_query, repeat_count_for_env
from tests.modeling._query_size import query_size
from tests.modeling._row_compare import rows_match
from trilogy import Executor
from trilogy.core.models.environment.environment import Environment
from trilogy.core.processing import statement_scope

working_path = Path(__file__).parent

# Sub-cutoff timings are dominated by scheduler/timer jitter rather than real
# query cost, so a single sample is not reproducible. When any stage lands
# under the cutoff we re-run it REPEAT_COUNT extra times (trilogy/reference
# interleaved so cache warmth stays symmetric) and keep the minimum -- noise
# only ever adds time, so the min is the most faithful estimate of true cost.
REPEAT_TIME_CUTOFF = 0.15
REPEAT_COUNT = repeat_count_for_env(3)


def _substitute(text: str, subs: list[tuple[str, str]], source: str) -> str:
    """Apply TPC-DS substitution-parameter swaps, failing loudly on a no-op.

    A silent miss would quietly restore the original constants — which for a
    query whose small-scale value depends on them means the test passes on an
    empty result set.
    """
    for old, new in subs:
        assert old in text, f"substitution {old!r} not found in {source}"
        text = text.replace(old, new)
    return text


def run_query(
    engine: Executor,
    idx: int,
    sql_override: bool = False,
    preql_file: str | None = None,
    label: str | None = None,
    preql_subs: list[tuple[str, str]] | None = None,
    sql_subs: list[tuple[str, str]] | None = None,
    min_rows: int = 0,
):
    engine.environment = Environment(working_path=working_path)
    filename = preql_file or f"query{idx:02d}.preql"
    query_label = label or f"{idx:02d}"
    with open(working_path / filename) as f:
        text = f.read()
    if preql_subs:
        text = _substitute(text, preql_subs, filename)
    preql_size = query_size(text, "preql")

    # Resolve the reference SQL up front so file IO never lands inside a
    # timing window.
    if sql_override:
        rquery = (working_path / f"query{idx:02d}.sql").read_text()
        if sql_subs:
            rquery = _substitute(rquery, sql_subs, f"query{idx:02d}.sql")
    else:
        rquery = f"PRAGMA tpcds({idx});"

    def _exec_reference() -> list:
        return list(engine.execute_raw_sql(rquery).fetchall())

    benchmark = benchmark_query(
        generate=lambda: engine.generate_sql(text)[-1],
        execute_candidate=lambda query: list(engine.execute_raw_sql(query).fetchall()),
        execute_reference=_exec_reference,
        repeat_time_cutoff=REPEAT_TIME_CUTOFF,
        repeat_count=REPEAT_COUNT,
    )
    parse_time = benchmark.parse_time
    query = benchmark.query
    exec_time = benchmark.candidate_time
    comp_results = benchmark.candidate_result
    comp_time = benchmark.reference_time
    base_results = benchmark.reference_result

    # Always prefer the on-disk reference SQL for size comparison when available,
    # so the PRAGMA-driven runs still report a meaningful comp_size.
    sql_path = working_path / f"query{idx:02d}.sql"
    comp_source = sql_path.read_text() if sql_path.exists() else rquery
    comp_size = query_size(comp_source, "sql")

    # Two empty result sets compare equal, so a query whose filters stop
    # matching anything passes while testing nothing. Callers that know their
    # data pin a floor.
    assert (
        len(base_results) >= min_rows
    ), f"reference returned {len(base_results)} rows, expected at least {min_rows}"

    if len(base_results) > 0:
        assert len(comp_results) > 0, "No results returned"

    # # check we got it
    if len(base_results) != len(comp_results):
        assert (
            False
        ), f"Row count mismatch: expected {len(base_results)}, got {len(comp_results)}"
    for qidx, row in enumerate(base_results):
        assert rows_match(
            row, comp_results[qidx]
        ), f"Row mismatch in row {qidx} (expected v actual): {row} != {comp_results[qidx]}"

    write_query_log(
        working_path,
        query_label,
        query,
        gen_length=query_size(query, "sql"),
        preql_size=preql_size,
        comp_size=comp_size,
    )
    record_timing(working_path, query_label, parse_time, exec_time, comp_time)
    return query


def test_adhoc_one(engine: Executor):
    engine.environment = Environment(working_path=working_path)
    idx = 1
    with open(working_path / f"adhoc{idx:02d}.preql") as f:
        text = f.read()
    # find better non-hacky way to do this
    with open(working_path / f"adhoc{idx:02d}_imports.preql", "r") as f:
        text2 = f.read()
        engine.execute_text(text2, non_interactive=True)
    query = engine.generate_sql(text)[-1]

    engine.execute_raw_sql(query)


def test_adhoc_two(engine: Executor):
    # adhoc02.preql imports its own companion, so it plans standalone -- no
    # out-of-band injection like test_adhoc_one, whose companion also carries
    # query and overwrite statements that must execute first.
    engine.environment = Environment(working_path=working_path)
    idx = 2
    with open(working_path / f"adhoc{idx:02d}.preql") as f:
        text = f.read()
    query = engine.generate_sql(text)[-1]

    results = engine.execute_raw_sql(query)
    assert "is not distinct from" in query, query
    assert len(results.fetchall()) == 6, query


# def test_adhoc_shape_two(engine: Executor):
#     engine.environment = Environment(working_path=working_path)
#     from trilogy.core.processing.node_generators import gen_group_node
#     from trilogy.core.processing.concept_strategies_v3 import search_concepts, History
#     idx = 11
#     with open(working_path / f"adhoc{idx:02d}.preql") as f:
#         text = f.read()
#     engine.environment.parse(text)
#     built = engine.environment.materialize_for_select()

#     base = gen_group_node(
#         environment=built,
#         depth = 0,
#         source_concepts = search_concepts,
#         history = History(),
#         conditions=[]
#     )


def test_one(engine):
    query = run_query(engine, 1)
    assert len(query) < 4300, query


def test_two(engine):
    query = run_query(engine, 2, sql_override=True)
    assert len(query) < 7500, query
    assert '"memory"."store_sales"' not in query


def test_two_one(engine):
    query = run_query(
        engine, 2, sql_override=True, preql_file="query02-one.preql", label="2.1"
    )
    assert len(query) < 7500, query


def test_two_two(engine):
    query = run_query(
        engine, 2, sql_override=True, preql_file="query02-two.preql", label="2.2"
    )
    assert len(query) < 7500, query


def test_three(engine):
    query = run_query(engine, 3)
    assert len(query) < 2000, query


def test_four(engine):
    query = run_query(engine, 4)
    # Once date_dim is pushed into the union, the customer-attribute dedup only
    # needs (customer, year); UnionDimPushdown coarsens the now-dead sale-date
    # FK out of its grain, so no GROUP BY should key on date_id.
    assert not re.search(r"GROUP BY[^)]*sales_date_id", query), query


def test_five(engine):
    run_query(engine, 5)


def test_six(engine):
    query = run_query(engine, 6)
    assert len(query) < 3200, query


def test_seven(engine):
    query = run_query(engine, 7)
    assert len(query) < 2500, query


def test_eight(engine):
    query = run_query(engine, 8)
    assert len(query) < 3800, query


def test_nine(engine):
    query = run_query(engine, 9)
    assert len(query) < 8000, query


def test_ten(engine):
    query = run_query(engine, 10)
    # Bound is a touch higher than the un-pushed plan: UnionDimPushdown joins
    # date_dim in each of the 3 union branches (vs one shared join downstream),
    # trading a little SQL text for pruning every channel's scan to 2002 Q1.
    assert len(query) < 7500, query
    # date_dim must be joined *before* the first UNION ALL (one join per branch).
    before_first_union = query.split("UNION ALL")[0]
    assert "date_dim" in before_first_union, query


def test_eleven(engine):
    query = run_query(engine, 11)
    assert len(query) < 12000, query


def test_twelve(engine):
    query = run_query(engine, 12)
    assert len(query) <= 3200, query


def test_thirteen(engine):
    query = run_query(engine, 13)
    assert len(query) < 5500, query


def test_fourteen(engine):
    run_query(engine, 14)


def test_fifteen(engine):
    query = run_query(engine, 15)
    assert len(query) < 2300, query


def test_sixteen(engine):
    query = run_query(engine, 16)
    # size gating
    assert len(query) < 5500, query


def test_seventeen(engine):
    # query17.preql/.sql widen the spec's 2001Q1 / Q1-Q3 windows to full-year
    # 2001 sales and 2001-2002 return+catalog windows: the three-way
    # store-sale/return/catalog same-(customer,item) join is empty at this
    # scale with the spec quarters. Compare against the matching .sql file
    # rather than PRAGMA, which still uses the spec constants (and is empty).
    query = run_query(engine, 17, sql_override=True)
    assert len(query) < 12000, query


def test_eighteen(engine):
    _ = run_query(engine, 18)


def test_nineteen(engine):
    query = run_query(engine, 19, sql_override=True)
    assert len(query) < 4000, query


def test_twenty(engine):
    query = run_query(engine, 20)
    # size gating
    assert len(query) < 3200, query


def test_twenty_one(engine):
    query = run_query(engine, 21)
    # each read of `date.date` (a string binding cast to a date) carries the
    # string-read guard, ~360 chars (formal/Trilogy/Readings.lean)
    assert len(query) < 4000, query


def test_twenty_two(engine):
    _ = run_query(engine, 22)


# sf=1 (not sf=0.01): q23 returns 0 rows at sf=0.01, so the smaller dataset makes
# this a degenerate empty-vs-empty comparison that validates nothing. At sf=1 it
# returns 4 real rows, and run_query asserts them against the reference exactly.
def test_twenty_three(engine):
    query = run_query(engine, 23)
    assert len(query) < 8500, query


def test_twenty_four(engine):
    _ = run_query(engine, 24)
    # size gating
    # assert len(query) < 1000, query


def test_twenty_five(engine):
    query = run_query(engine, 25)
    # size gating
    assert len(query) < 8500, query


def test_twenty_six(engine):
    _ = run_query(engine, 26)
    # size gating
    # assert len(query) < 6000, query


def test_twenty_seven(engine):
    query = run_query(engine, 27)
    assert len(query) < 14000, query


def test_twenty_eight(engine):
    query = run_query(engine, 28)
    assert len(query) < 12000, query
    assert query.count('END as "bucket_id"') == 1, query


def test_twenty_nine(engine):
    # query29.preql/.sql drop the spec query's fan-out: it sums the store
    # quantities over store_sale x return x catalog_order pairs, so a purchase
    # matched by three catalog orders counts three times. Both files count each
    # purchase once and each catalog order once per reported group. Compare
    # against the matching .sql file rather than PRAGMA, which still pairs.
    # (At this scale the two agree anyway: no (billing customer, item) pair has
    # more than one catalog line.)
    query = run_query(engine, 29, sql_override=True, min_rows=1)
    assert len(query) < 9000, query


def test_thirty(engine):
    query = run_query(engine, 30)
    # size gating
    assert len(query) < 12000, query


def test_thirty_alt(engine):
    # Non-rowset staged (`then where`) form; equivalent to PRAGMA tpcds(30).
    # The year/state stage pre-filters the scan CTE (INNER joins, no CASE
    # sums), so the customer-grain sum groups in its own CTE. The select drops
    # the state the sum is `by`, so the FINAL dedups its tuples
    # (`SelectGrain.fixed_value_rows_distinct`): 3 GROUP BYs.
    query = run_query(engine, 30, preql_file="query30-alt.preql", label="30.alt")
    assert len(query) < 12000, query
    assert query.count('"memory"."web_returns"') == 1, query
    assert query.count("GROUP BY") == 3, query
    assert '"WR_RETURNING_ADDR_SK" as "ws_return_address_id"' not in query
    assert 'LEFT OUTER JOIN "abundant"' not in query
    assert 'ws_return_address_state" is not distinct from' in query


def test_thirty_one(engine):
    query = run_query(engine, 31)
    # Larger after UnionDimPushdown: dim joins + WHEREs land per branch.
    assert len(query) < 7500, query


def test_thirty_two(engine):
    # Our query32.preql uses manufacturer 48 (sf=1 has zero catalog sales for
    # the spec's 977 in the date window); compare against the matching .sql
    # file rather than PRAGMA, which still uses the spec constant.
    query = run_query(engine, 32, sql_override=True)
    # size gating
    assert len(query) < 12640, query


def test_thirty_three(engine):
    query = run_query(engine, 33)
    # Larger after UnionDimPushdown: dim joins + WHEREs land per branch.
    assert len(query) < 5500, query


def test_thirty_four(engine):
    query = run_query(engine, 34, sql_override=True)
    assert len(query) < 6000, query


def test_thirty_five(engine):
    query = run_query(engine, 35)
    assert len(query) < 11000, query


def test_thirty_six(engine):
    query = run_query(engine, 36)
    assert len(query) < 8500, query


def test_thirty_seven(engine):
    query = run_query(engine, 37)
    assert len(query) < 2200, query


def test_thirty_eight(engine):
    _ = run_query(engine, 38)


def test_thirty_nine(engine):
    query = run_query(engine, 39)
    assert len(query) < 4500, query


def test_forty(engine):
    query = run_query(engine, 40, sql_override=True)
    assert len(query) < 8000, query


def test_forty_one(engine):
    # query41.preql uses manufacturer_id BETWEEN 1 AND 500 (spec's narrow
    # profiles produce zero rows at this scale); compare against the matching
    # .sql file rather than PRAGMA, which still uses spec constants.
    query = run_query(engine, 41, sql_override=True)
    assert len(query) < 8000, query


def test_forty_two(engine):
    _ = run_query(engine, 42)


def test_forty_three(engine):
    query = run_query(engine, 43)
    assert len(query) < 5000, query


def test_forty_four(engine):
    # query44.preql/.sql both filter to store id=1 (spec uses 4, which has
    # no rows at this scale); compare against the matching .sql file rather
    # than PRAGMA, which still uses the spec constant.
    query = run_query(engine, 44, sql_override=True)
    # The item-name lookup inlines as a direct join per consumer — a
    # rename-only scan CTE (`I_PRODUCT_NAME as ...`) must not rematerialize
    # (InlineDatasource rename fold).
    assert query.count('"memory"."item"') == 2, query


def test_forty_five(engine):
    query = run_query(engine, 45)
    assert len(query) < 6000, query


def test_forty_six(engine):
    query = run_query(engine, 46)
    assert len(query) < 8000, query
    assert '"memory"."customer" as "store_sales_customer_customers"' not in query, query
    # `bought` is one row per (customer, city, ticket) and the select shows no
    # customer key, so its distinct tuples need a second GROUP BY: a ticket
    # does not determine its customer (dsdgen nulls the key line by line).
    assert query.count("GROUP BY") == 2, query


def test_forty_seven(engine):
    query = run_query(engine, 47)
    assert len(query) < 6800, query


def test_forty_eight(engine):
    query = run_query(engine, 48)
    assert len(query) < 3000, query


def test_forty_nine(engine):
    query = run_query(engine, 49)
    assert len(query) < 13000, query


def test_fifty(engine):
    query = run_query(engine, 50)
    assert len(query) < 7000, query


def test_fifty_one(engine):
    query = run_query(engine, 51)
    assert len(query) < 8000, query


def test_fifty_two(engine):
    query = run_query(engine, 52)
    assert len(query) < 2000, query


def test_fifty_three(engine):
    query = run_query(engine, 53)
    assert len(query) < 6000, query


def test_fifty_four(engine):
    # Official DuckDB `PRAGMA tpcds(54)` has the well-known store fan-out: its
    # my_revenue cross-joins `store` on (county, state) WITHOUT `ss_store_sk =
    # s_store_sk`, so each store sale is counted once per store in the customer's
    # county/state (~12x here). We deliberately do NOT goal on that — the on-disk
    # query54.sql is corrected (adds the sale->store link) and the .preql matches
    # it, so validate against the corrected .sql, not the fan-out PRAGMA.
    _ = run_query(engine, 54, sql_override=True)


def test_fifty_five(engine):
    _ = run_query(engine, 55)


def test_fifty_six(engine):
    _ = run_query(engine, 56, sql_override=True)


def test_fifty_seven(engine):
    query = run_query(engine, 57)
    assert len(query) < 6500, query


def test_fifty_eight(engine):
    query = run_query(engine, 58)
    assert len(query) < 7000, query


# Override: reference y/x subqueries cross-join wss to date_dim on week_seq,
# producing ~49 duplicate rows per (store, week_seq) pair. The override
# pre-dedups the week filter so row-by-row comparison is meaningful.
def test_fifty_nine(engine):
    query = run_query(engine, 59, sql_override=True)
    assert len(query) < 12000, query
    # The store-label scan (`S_STORE_ID as "s_store_id1"`) inlines into its
    # consumer as a direct join (InlineDatasource rename fold); a separate
    # rename-only CTE reappearing means the fold regressed.
    assert query.count('"memory"."store"') == 1, query
    assert query.count("SELECT") <= 8, query


def test_sixty(engine):
    query = run_query(engine, 60)
    assert len(query) < 5000, query


def test_sixty_one(engine):
    query = run_query(engine, 61)
    assert len(query) < 8000, query


def test_sixty_two(engine):
    query = run_query(engine, 62)
    assert len(query) < 2500, query


def test_sixty_three(engine):
    query = run_query(engine, 63)
    assert len(query) < 6000, query


def test_sixty_four(engine_sf001):
    # The sf=1 price window [65,74] selects 0 of the 180 items at sf=0.01, so
    # the query compared 0 rows against 0 rows. i_current_price's base is a
    # TPC-DS substitution parameter; shifting 64 -> 74 lands on the two purple
    # items at ~75.2 and yields 48 rows. Colors are left alone — the canonical
    # list is well represented at this scale.
    _ = run_query(
        engine_sf001,
        64,
        sql_override=True,
        preql_subs=[("between 65 and 74", "between 75 and 84")],
        sql_subs=[
            ("BETWEEN 64 AND 64 + 10", "BETWEEN 74 AND 74 + 10"),
            ("BETWEEN 64 + 1 AND 64 + 15", "BETWEEN 74 + 1 AND 74 + 15"),
        ],
        min_rows=48,
    )


def test_sixty_four_no_transitive_key_fanout(engine):
    # q64 enriches a 2-hop transitive property (ss.customer.current_address.city) across a
    # coalescing full-join boundary. Sourcing that property through the customer
    # grain (customer FULL JOIN customer_address, ~2.3 rows/address) instead of the
    # address grain fans each correct row out by #customers-sharing-the-address.
    # test_sixty_four covers sf=0.01 (shifted price parameter); this one pins the
    # sf=1 row count to the reference, so any duplication is a pure fan-out.
    engine.environment = Environment(working_path=working_path)
    text = (working_path / "query64.preql").read_text()
    sql = engine.generate_sql(text)[-1]
    rows = list(engine.execute_raw_sql(sql).fetchall())
    assert len(rows) == len(set(rows)), (
        f"transitive-key enrichment fan-out: {len(rows)} rows, "
        f"{len(set(rows))} distinct"
    )
    expected = len(engine.execute_raw_sql("PRAGMA tpcds(64);").fetchall())
    assert len(rows) == expected, f"expected {expected} rows, got {len(rows)}"
    # The dimension lookups hang off the agg_99/agg_00 boundaries at the
    # boundaries' identity; a boundary that claimed that grain without
    # exposing it left the lookups FULL and RIGHT OUTER over whole dimensions.
    assert "FULL JOIN" not in sql and "RIGHT OUTER JOIN" not in sql, sql


def test_sixty_five(engine):
    query = run_query(engine, 65)
    assert len(query) < 5000, query
    assert query.count('"memory"."store_sales"') == 1, query


def test_sixty_six(engine):
    query = run_query(engine, 66)
    assert len(query) < 38000, query
    assert query.count('"memory"."warehouse"') == 1, query


def test_sixty_seven(engine):
    query = run_query(engine, 67)
    assert len(query) < 5000, query


def test_sixty_eight(engine):
    query = run_query(engine, 68)
    assert len(query) < 8000, query
    assert '"memory"."customer" as "store_sales_customer_customers"' not in query, query


def test_sixty_nine(engine):
    query = run_query(engine, 69)
    assert len(query) < 5000, query


def test_seventy(engine):
    _ = run_query(engine, 70)


def test_seventy_one(engine):
    query = run_query(engine, 71)
    # Larger after UnionDimPushdown: dim joins + WHEREs land per branch.
    assert len(query) < 5500, query


def test_seventy_two(engine_sf001):
    query = run_query(engine_sf001, 72)
    assert len(query) < 8000, query


def test_seventy_three(engine):
    query = run_query(engine, 73)
    assert len(query) < 3000, query


def test_seventy_four(engine):
    _ = run_query(engine, 74)


def test_seventy_five(engine):
    # query75.preql is the query-scoped `join` form: two per-year rowsets each
    # summing per-line net (sale - matched return) directly, joined on the 4
    # item-attribute keys. Scored against query75.sql (sql_override), which uses
    # UNION ALL - we deliberately drop the official q75's artificial
    # UNION-DISTINCT dedup, so PRAGMA tpcds(75) is NOT the reference here.
    _ = run_query(engine, 75, sql_override=True)


def test_seventy_six(engine):
    query = run_query(engine, 76)
    assert len(query) < 10000, query


def test_seventy_seven(engine):
    # The stock TPC-DS query cross-joins catalog sales and return groups,
    # inflating sales. Our reference matches all three channels by outlet.
    query = run_query(engine, 77, sql_override=True)
    # 9195 with the TVF-arm identity layers folded (the unbound-rowset guard's
    # identity carve-out); regressing past ~300 chars of headroom means the
    # `SELECT x as x` layers rematerialized.
    # each read of `date.date` (a string binding cast to a date) carries the
    # string-read guard, ~360 chars (formal/Trilogy/Readings.lean)
    assert len(query) < 10800, query


def test_seventy_eight(engine):
    _ = run_query(engine, 78)


def test_seventy_nine(engine):
    query = run_query(engine, 79)
    assert len(query) < 8000, query


def test_eighty(engine):
    query = run_query(engine, 80)
    # each read of `date.date` (a string binding cast to a date) carries the
    # string-read guard, ~360 chars (formal/Trilogy/Readings.lean)
    assert len(query) < 9000, query


def test_eighty_one(engine):
    query = run_query(engine, 81)
    # size gating
    assert len(query) < 10000, query


def test_eighty_two(engine):
    query = run_query(engine, 82, sql_override=True)
    assert len(query) < 4000, query


def test_eighty_three(engine):
    query = run_query(engine, 83)
    assert len(query) < 6500, query
    assert query.count(' as "item_id"') == 1, query


def test_eighty_three_unhealed(engine, monkeypatch):
    """Without the `~` heal the per-channel presence counts read the returns
    family: one arm alone lost the other channels' return dates."""
    monkeypatch.setattr(statement_scope, "decide_heal", lambda *args, **kwargs: {})
    engine.environment = Environment(working_path=working_path)
    text = (working_path / "query83.preql").read_text()
    rows = engine.execute_text(text)[-1].fetchall()
    expected = engine.execute_raw_sql("PRAGMA tpcds(83);").fetchall()
    assert len(rows) == len(expected) > 0
    assert all(rows_match(e, r) for e, r in zip(expected, rows))


def test_eighty_four(engine):
    query = run_query(engine, 84)
    # Larger after ROOT presence probes: the return-side `is not null` now
    # rides a per-side probe CTE pinned to store_returns.
    assert len(query) < 4600, query


def test_eighty_five(engine_sf001):
    query = run_query(engine_sf001, 85)
    assert len(query) < 12000, query


def test_eighty_six(engine):
    query = run_query(engine, 86)
    assert len(query) < 6000, query


def test_eighty_seven(engine):
    _ = run_query(engine, 87)


def test_eighty_eight(engine):
    query = run_query(engine, 88)
    assert len(query) < 5000, query


def test_eighty_nine(engine):
    query = run_query(engine, 89)
    assert len(query) < 8000, query


def test_ninety(engine):
    query = run_query(engine, 90)
    assert len(query) < 2500, query


def test_ninety_one(engine):
    query = run_query(engine, 91)
    assert len(query) < 8000, query


def test_ninety_two(engine):
    query = run_query(engine, 92)
    assert len(query) < 2000, query


def test_ninety_three(engine):
    query = run_query(engine, 93)
    assert len(query) < 6000, query


def test_ninety_four(engine):
    query = run_query(engine, 94)
    assert len(query) < 5000, query


def test_ninety_five(engine):
    query = run_query(engine, 95)
    assert len(query) < 6000, query


def test_ninety_six(engine):
    query = run_query(engine, 96)
    assert len(query) < 3000, query


def test_ninety_seven(engine):
    query = run_query(engine, 97)
    assert len(query) < 3000, query


def test_ninety_seven_one(engine):
    query = run_query(engine, 97, preql_file="query97-one.preql", label="97.1")
    assert len(query) < 4250, query


def test_ninety_seven_two(engine):
    query = run_query(engine, 97, preql_file="query97-two.preql", label="97.2")
    assert len(query) < 4250, query


def test_ninety_eight(engine):
    _ = run_query(engine, 98)
    # assert len(query) < 4200, query


def test_ninety_nine(engine):
    query = run_query(engine, 99, sql_override=True)
    # each read of `date.date` (a string binding cast to a date) carries the
    # string-read guard, ~360 chars (formal/Trilogy/Readings.lean)
    assert len(query) < 7600, query


def run_adhoc(number: int, text: str | None = None):
    from logging import INFO

    from trilogy import Dialects
    from trilogy.hooks.query_debugger import DebuggingHook

    env = Environment(working_path=Path(__file__).parent)
    engine: Executor = Dialects.DUCK_DB.default_executor(
        environment=env, hooks=[DebuggingHook(INFO)]
    )
    engine.execute_raw_sql("""INSTALL tpcds;
LOAD tpcds;
SELECT * FROM dsdgen(sf=1);""")
    if text:
        rows = engine.execute_raw_sql(text)
        for row in rows:
            print(row)
    run_query(engine, number)


if __name__ == "__main__":

    run_adhoc(95)
