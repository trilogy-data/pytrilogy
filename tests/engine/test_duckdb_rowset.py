import pytest

from trilogy import Dialects
from trilogy.core.exceptions import (
    InvalidSyntaxException,
    UnresolvableQueryException,
)
from trilogy.core.models.core import DataType

_CONFLICTING_FILTER_FIXTURE = """
key line_id int;
property line_id.item_id int;
property line_id.yr int;

datasource lines (
    line_id: line_id,
    item_id: item_id,
    yr: yr,
)
grain (line_id)
query '''
select 1 as line_id, 10 as item_id, 1999 as yr union all
select 2 as line_id, 10 as item_id, 1999 as yr union all
select 3 as line_id, 10 as item_id, 2000 as yr union all
select 4 as line_id, 10 as item_id, 2000 as yr union all
select 5 as line_id, 10 as item_id, 2000 as yr union all
select 6 as line_id, 20 as item_id, 1999 as yr union all
select 7 as line_id, 20 as item_id, 2000 as yr union all
select 8 as line_id, 30 as item_id, 2000 as yr union all
select 9 as line_id, 40 as item_id, 1999 as yr
''';
"""


def test_rowset_query_scoped_join_conflicting_filter():
    # A query-scoped subset join to a rowset (with a `having <partial> is not null`
    # expressing the intersection), where the rowset and the outer
    # query filter the SAME dimension to DIFFERENT values (year 2000 vs 1999).
    # This used to crash the planner with `Have {...} need ...` because the
    # validator demanded every node carry the outer condition, but the rowset
    # node legitimately carries its own (year=2000) scope. A rowset is a
    # self-contained subquery: its WHERE stays inside it and the outer WHERE
    # only filters the outer scan, yielding a meaningful year-over-year join.
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text(_CONFLICTING_FILTER_FIXTURE)
    results = executor.execute_text("""
rowset yr2000 <-
    where yr = 2000
    select
        item_id as r_item_id,
        count(line_id) as cnt_2000;

where yr = 1999
subset join yr2000.r_item_id = item_id
select
    item_id,
    count(line_id) as cnt_1999,
    yr2000.cnt_2000 as cnt_2000
having cnt_1999 > 0 and yr2000.cnt_2000 is not null
order by item_id asc;
""")[0].fetchall()
    # joins are row-preserving, so a 2000-only item survives with a 0 count on
    # the 1999 side (count over no rows is 0, not NULL) — the intersection is
    # the explicit both-sides filter: `cnt_1999 > 0` drops item 30 (2000 only)
    # and the `is not null` drops item 40 (1999 only). Each count reflects its
    # own year scope independently.
    assert [tuple(r) for r in results] == [(10, 2, 3), (20, 1, 1)]


_HIDDEN_AGG_FIXTURE = """
key sale_id int;
property sale_id.cust_id int;
property sale_id.quantity int;
property sale_id.price float;

datasource sales (
    sale_id: sale_id,
    cust_id: cust_id,
    quantity: quantity,
    price: price,
)
grain (sale_id)
query '''
select 1 as sale_id, 100 as cust_id, 2 as quantity, 5.0 as price union all
select 2 as sale_id, 100 as cust_id, 3 as quantity, 4.0 as price union all
select 3 as sale_id, 200 as cust_id, 1 as quantity, 9.0 as price
''';
"""


def test_rowset_hidden_aggregate_output_materialized_when_referenced():
    # The q23 shape: a rowset hides (`--`) an aggregate output, then a downstream
    # select references it. The hidden marker dropped the aggregate from the
    # rowset's grouping CTE entirely, so the downstream projection re-derived its
    # inner expression (`quantity * price`) against the already-grouped parent
    # whose raw operands are gone → `INVALID_REFERENCE_BUG * INVALID_REFERENCE_BUG`
    # (a hard `generate_sql` failure). A hidden rowset output that backs a
    # referenced rowset concept must still materialize at its grouping node.
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text(_HIDDEN_AGG_FIXTURE)
    sql = executor.generate_sql("""
with customer_totals as
where cust_id is not null
select
    cust_id as ct_cust_id,
    --sum(quantity * price) as lifetime_total;

select customer_totals.ct_cust_id, customer_totals.lifetime_total
order by customer_totals.ct_cust_id asc;
""")[-1]
    assert "INVALID_REFERENCE_BUG" not in sql
    results = executor.execute_text("""
with customer_totals as
where cust_id is not null
select
    cust_id as ct_cust_id,
    --sum(quantity * price) as lifetime_total;

select customer_totals.ct_cust_id, customer_totals.lifetime_total
order by customer_totals.ct_cust_id asc;
""")[0].fetchall()
    # cust 100 = 2*5 + 3*4 = 22; cust 200 = 1*9 = 9
    assert [tuple(r) for r in results] == [(100, 22.0), (200, 9.0)]


_SELF_WELD_FIXTURE = """
key sale_id int;
property sale_id.wk int;
property sale_id.yr int;
property sale_id.chan string;
property sale_id.amt float;

datasource sales (
    sale_id: sale_id,
    wk: wk,
    yr: yr,
    chan: chan,
    amt: amt,
)
grain (sale_id)
query '''
select 1 as sale_id, 1 as wk, 2001 as yr, 'WEB' as chan, 10.0 as amt union all
select 2 as sale_id, 2 as wk, 2001 as yr, 'WEB' as chan, 20.0 as amt union all
select 3 as sale_id, 54 as wk, 2002 as yr, 'WEB' as chan, 30.0 as amt
''';
"""


def test_rowset_membership_feeder_scoped_joined_to_own_output_no_recursion():
    # The TPC-DS q02 shape an agent stumbled into. A feeder rowset (`weeks`)
    # defines week keys plus their +53 counterparts; two sum rowsets each filter
    # their rows to a membership in a `weeks` column (`wk in weeks.ws` /
    # `wk in weeks.nxt`) AND the outer query scoped-joins each sum's own output
    # key back onto that same `weeks` column. The outer scoped join collapses the
    # feeder key onto the rowset's own output and adds it as a pseudonym; that
    # pseudonym used to leak into the rowset's independent-scope WHERE sourcing, so
    # building a sum rowset's membership existence resolved back to the rowset
    # itself — it depended on itself and the planner blew the Python stack
    # (`RecursionError`) instead of erroring cleanly. The fix strips scoped joins
    # touching a rowset's own outputs from that rowset's inner build, so the
    # self-weld no longer recurses. This bridge-via-a-third-rowset shape still
    # isn't resolvable (a separate scoped-join-to-rowset limitation), but now
    # surfaces as a clean, catchable error rather than a stack overflow.
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text(_SELF_WELD_FIXTURE)
    with pytest.raises(UnresolvableQueryException):
        executor.generate_sql("""
rowset weeks <- select wk as ws, wk + 53 as nxt where yr = 2001;
rowset cur_sums <-
    where chan = 'WEB' and wk in weeks.ws
    select wk as src_ws, sum(amt) as cur;
rowset nxt_sums <-
    where chan = 'WEB' and wk in weeks.nxt
    select wk as nxt_ws, sum(amt) as nxt;
select cur_sums.src_ws, cur_sums.cur, nxt_sums.nxt
subset join weeks.ws = cur_sums.src_ws
subset join nxt_sums.nxt_ws = weeks.nxt
order by cur_sums.src_ws asc;
""")


_PER_ARM_FILTER_FIXTURE = """
key line_id int;
property line_id.item_id int;
property line_id.yr int;
property line_id.val int;

datasource lines (
    line_id: line_id,
    item_id: item_id,
    yr: yr,
    val: val,
)
grain (line_id)
query '''
select 1 as line_id, 1 as item_id, 2001 as yr, 10 as val union all
select 2 as line_id, 1 as item_id, 2002 as yr, 30 as val union all
select 3 as line_id, 2 as item_id, 2001 as yr, 5 as val union all
select 4 as line_id, 2 as item_id, 2002 as yr, 5 as val
''';
"""


def test_rowset_multiselect_per_arm_filter_on_exposed_column():
    # The q75 shape: a rowset (`deduped`) exposes a `yr` column, and the two
    # multi-select arms each narrow it to a different value (2002 / 2001). That
    # per-arm filter is a consumer filter on the rowset's exposed output and
    # MUST be applied to each arm independently. A too-broad independent-scope
    # exemption drops it, summing both years into both arms (10+30=40, 5+5=10)
    # so curr==prev everywhere; the correct result keeps the years separate.
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text(_PER_ARM_FILTER_FIXTURE)
    results = executor.execute_text("""
rowset deduped <- where
    yr in (2001, 2002)
select
    item_id,
    yr,
    val,
;

rowset year_pair <- where
    deduped.yr = 2002
select
    deduped.item_id as item_curr,
    sum(deduped.val) as curr_total,
merge
where
    deduped.yr = 2001
select
    deduped.item_id as item_prev,
    sum(deduped.val) as prev_total,
align
    item: item_curr, item_prev
;

select
    year_pair.item,
    year_pair.prev_total,
    year_pair.curr_total,
order by year_pair.item asc;
""")[0].fetchall()
    assert [tuple(r) for r in results] == [(1, 10, 30), (2, 5, 5)]


_ROWSET_DEDUP_FIXTURE = """
key row_id int;
property row_id.group_key int;
property row_id.val1 int;
property row_id.val2 int;
property row_id.return_val1 int?;
property row_id.return_val2 int?;
property row_id.is_returned bool;

datasource src (
    row_id,
    group_key,
    val1,
    val2,
)
grain (row_id)
query '''
select 1 as row_id, 100 as group_key, 10 as val1, 100 as val2 union all
select 2 as row_id, 100 as group_key, 10 as val1, 200 as val2 union all
select 3 as row_id, 100 as group_key, 20 as val1, 100 as val2 union all
select 4 as row_id, 100 as group_key, 20 as val1, 200 as val2
''';

datasource src_returns (
    row_id: ~row_id,
    return_val1,
    return_val2,
    raw(''' True '''): is_returned,
)
grain (row_id)
complete where is_returned is True
query '''
select 0 as row_id, 0 as return_val1, 0 as return_val2 where false
''';
"""

# Source has 4 rows differing on (val1, val2) but sharing val1 ∈ {10, 20}
# and val2 ∈ {100, 200}. A full-tuple SELECT DISTINCT over (group_key,
# net_val1, net_val2) keeps all 4 rows; a per-column dedup collapses 4→2.


def test_rowset_full_tuple_dedup_plain_select():
    # Plain SELECT of the rowset's columns — no aggregates downstream. The
    # rowset's declared grain is the full projection; there should be one
    # materialization with GROUP BY over all 3 cols. This is the baseline:
    # if this fails the planner can't even get the dedup right when nothing
    # downstream consumes it.
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text(_ROWSET_DEDUP_FIXTURE)
    results = executor.execute_text("""
auto net_val1 <- val1 - coalesce(return_val1, 0);
auto net_val2 <- val2 - coalesce(return_val2, 0);

SELECT group_key, net_val1, net_val2;
""")[0].fetchall()
    assert (
        len(results) == 4
    ), f"expected 4 distinct (gk, val1, val2) rows, got {len(results)}: {results}"
    assert {(r[0], r[1], r[2]) for r in results} == {
        (100, 10, 100),
        (100, 10, 200),
        (100, 20, 100),
        (100, 20, 200),
    }


def test_rowset_full_tuple_dedup_with_aggregates():
    # Same rowset shape, but with two SUM aggregates over the rowset's
    # row-level columns. This is the q75-shape bug: each aggregate plans
    # its own rowset materialization pruned to its own column, silently
    # splitting the rowset's declared grain across consumers. Both
    # aggregates should resolve via one shared rowset materialization at
    # the rowset's full grain.
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text(_ROWSET_DEDUP_FIXTURE)
    results = executor.execute_text("""
auto net_val1 <- val1 - coalesce(return_val1, 0);
auto net_val2 <- val2 - coalesce(return_val2, 0);

with deduped as
SELECT group_key, net_val1, net_val2,
;

SELECT
    deduped.group_key as gk,
    sum(deduped.net_val1) as total_val1,
;
""")[0].fetchall()
    assert len(results) == 1
    row = results[0]
    assert row.gk == 100
    # 4 distinct (group_key, net_val1, net_val2) rows: sums should be 10+10+20+20=60 and 100+200+100+200=600
    assert (
        row.total_val1 == 60
    ), f"expected 60, got {row.total_val1} (per-column dedup of net_val1 collapsed 4 rows to 2)"


def test_rowset_full_tuple_dedup_with_aggregates_two():
    # Same rowset shape, but with two SUM aggregates over the rowset's
    # row-level columns. This is the q75-shape bug: each aggregate plans
    # its own rowset materialization pruned to its own column, silently
    # splitting the rowset's declared grain across consumers. Both
    # aggregates should resolve via one shared rowset materialization at
    # the rowset's full grain.
    executor = Dialects.DUCK_DB.default_executor()

    executor.execute_text(_ROWSET_DEDUP_FIXTURE)
    results = executor.execute_text("""
auto net_val1 <- val1 - coalesce(return_val1, 0);
auto net_val2 <- val2 - coalesce(return_val2, 0);

with deduped as
SELECT group_key, net_val1, net_val2,
;

SELECT
    deduped.group_key as gk,
    sum(deduped.net_val1) as total_val1,
    sum(deduped.net_val2) as total_val2,
;
""")[0].fetchall()
    assert len(results) == 1
    row = results[0]
    assert row.gk == 100
    # 4 distinct (group_key, net_val1, net_val2) rows: sums should be 10+10+20+20=60 and 100+200+100+200=600
    assert (
        row.total_val1 == 60
    ), f"expected 60, got {row.total_val1} (per-column dedup of net_val1 collapsed 4 rows to 2)"
    assert (
        row.total_val2 == 600
    ), f"expected 600, got {row.total_val2} (per-column dedup of net_val2 collapsed 4 rows to 2)"


# Variant: source has a 'year' column distinguishing rows. The q75 shape
# adds inline `?` filters per year (`sum(x ? year=YYYY)`), which trilogy
# implements by generating `_virt_filter_*` BASIC autos that wrap the
# rowset value via `CASE WHEN year=YYYY THEN x ELSE NULL END`. Those
# BASIC wrappers are an extra layer between the SUM and the rowset item;
# the planner must still see them as sourcing from the rowset and
# materialize the rowset *once* with its full declared grain.
_ROWSET_DEDUP_YEAR_FIXTURE = """
key row_id int;
property row_id.year int;
property row_id.group_key int;
property row_id.val1 int;
property row_id.val2 int;
property row_id.return_val1 int?;
property row_id.return_val2 int?;
property row_id.is_returned bool;

datasource src (
    row_id,
    year,
    group_key,
    val1,
    val2,
)
grain (row_id)
query '''
-- Two years × four (val1, val2) tuples that won't survive per-col dedup:
-- val1 ∈ {10, 20}, val2 ∈ {100, 200} per year.
select 1 as row_id, 2001 as year, 100 as group_key, 10 as val1, 100 as val2 union all
select 2 as row_id, 2001 as year, 100 as group_key, 10 as val1, 200 as val2 union all
select 3 as row_id, 2001 as year, 100 as group_key, 20 as val1, 100 as val2 union all
select 4 as row_id, 2001 as year, 100 as group_key, 20 as val1, 200 as val2 union all
select 5 as row_id, 2002 as year, 100 as group_key, 11 as val1, 110 as val2 union all
select 6 as row_id, 2002 as year, 100 as group_key, 11 as val1, 220 as val2 union all
select 7 as row_id, 2002 as year, 100 as group_key, 22 as val1, 110 as val2 union all
select 8 as row_id, 2002 as year, 100 as group_key, 22 as val1, 220 as val2
''';

datasource src_returns (
    row_id: ~row_id,
    return_val1,
    return_val2,
    raw(''' True '''): is_returned,
)
grain (row_id)
complete where is_returned is True
query '''
select 0 as row_id, 0 as return_val1, 0 as return_val2 where false
''';
"""


def test_rowset_full_tuple_dedup_with_filtered_aggregates():
    # The q75 shape: aggregates use inline `?` filters (e.g.,
    # `sum(deduped.x ? year = 2001)`). Each filtered SUM produces a
    # `_virt_filter_*` BASIC auto wrapping the rowset value, so the
    # SUM's direct argument is a BASIC concept — not a rowset item
    # directly. The planner must still recognize the underlying rowset
    # source and share one materialization across the four filtered
    # aggregates (val1 ∈ {2001, 2002} × val2 ∈ {2001, 2002}).
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text(_ROWSET_DEDUP_YEAR_FIXTURE)
    results = executor.execute_text("""
auto net_val1 <- val1 - coalesce(return_val1, 0);
auto net_val2 <- val2 - coalesce(return_val2, 0);

with deduped as
SELECT year, group_key, net_val1, net_val2,
;

SELECT
    deduped.group_key as gk,
    sum(deduped.net_val1 ? deduped.year = 2001) as v1_2001,
    sum(deduped.net_val1 ? deduped.year = 2002) as v1_2002,
    sum(deduped.net_val2 ? deduped.year = 2001) as v2_2001,
    sum(deduped.net_val2 ? deduped.year = 2002) as v2_2002,
;
""")[0].fetchall()
    assert len(results) == 1
    row = results[0]
    assert row.gk == 100
    # 4 distinct (year=2001, gk, v1, v2) rows: v1 sum = 10+10+20+20 = 60, v2 sum = 100+200+100+200 = 600
    # 4 distinct (year=2002, gk, v1, v2) rows: v1 sum = 11+11+22+22 = 66, v2 sum = 110+220+110+220 = 660
    assert row.v1_2001 == 60, f"expected 60, got {row.v1_2001}"
    assert row.v2_2001 == 600, f"expected 600, got {row.v2_2001}"
    assert row.v1_2002 == 66, f"expected 66, got {row.v1_2002}"
    assert row.v2_2002 == 660, f"expected 660, got {row.v2_2002}"


_TVF_UNION_FIXTURE = """
key line_id int;
property line_id.item_id int;
property line_id.yr int;
property line_id.val int;

datasource lines (
    line_id: line_id,
    item_id: item_id,
    yr: yr,
    val: val,
)
grain (line_id)
query '''
select 1 as line_id, 1 as item_id, 2001 as yr, 10 as val union all
select 2 as line_id, 1 as item_id, 2002 as yr, 30 as val union all
select 3 as line_id, 2 as item_id, 2001 as yr, 5 as val union all
select 4 as line_id, 2 as item_id, 2002 as yr, 5 as val
''';
"""


_HISTOGRAM_FIXTURE = """
key sale_id int;
property sale_id.sale_cust int;
property sale_id.amount int;

datasource sales (
    sale_id,
    sale_cust,
    amount,
)
grain (sale_id)
query '''
select 1 as sale_id, 1 as sale_cust, 5 as amount union all
select 2 as sale_id, 1 as sale_cust, 5 as amount union all
select 3 as sale_id, 2 as sale_cust, 4 as amount union all
select 4 as sale_id, 2 as sale_cust, 6 as amount union all
select 5 as sale_id, 3 as sale_cust, 10 as amount union all
select 6 as sale_id, 3 as sale_cust, 10 as amount union all
select 7 as sale_id, 4 as sale_cust, 25 as amount union all
select 8 as sale_id, 4 as sale_cust, 25 as amount union all
select 9 as sale_id, 5 as sale_cust, 20 as amount union all
select 10 as sale_id, 5 as sale_cust, 30 as amount
''';
"""


# SCD-style: business id 'W' (web) has THREE surrogate keys (sk 10/11/12), 'S'
# (store) has one (sk 1). A measure that loses its grain and is read as a grouped
# property fans out across the surrogate versions of the same business id (the
# real q05 WEB over-count).
_SCD_FANOUT_FIXTURE = """
key line_id int;
property line_id.chan string;
property line_id.sk int;
property line_id.ent string;
property line_id.amt int;

datasource lines (
    line_id: line_id,
    chan: chan,
    sk: sk,
    ent: ent,
    amt: amt,
)
grain (line_id)
query '''
select 1 as line_id, 'WEB' as chan, 10 as sk, 'W' as ent, 100 as amt union all
select 2 as line_id, 'WEB' as chan, 11 as sk, 'W' as ent, 200 as amt union all
select 3 as line_id, 'WEB' as chan, 12 as sk, 'W' as ent, 300 as amt union all
select 4 as line_id, 'STORE' as chan, 1 as sk, 'S' as ent, 50 as amt
''';
"""


def test_rowset_aggregate_output_bucketed_and_counted_groups_per_bucket():
    # Two-level aggregation (TPC-DS q54 histogram shape): a rowset holds a
    # per-customer total (`sum(amount) by cust`); the outer query buckets that
    # total and counts customers per bucket. The grain-less aggregate output
    # inherited the inner aggregate's SINGLE_ROW granularity, so the derived
    # bucket key read as a scalar — it was dropped from the select grain, the
    # count was computed UNGROUPED (grand total), and CROSS-JOINed (FULL JOIN
    # ON 1=1) to every bucket. Every bucket reported the total count (5).
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text(_HISTOGRAM_FIXTURE)
    query = """
with cust_totals as
select sale_cust as cust, sum(amount) as total;

select round(cust_totals.total / 10) as seg, count(cust_totals.cust) as cnt
where cust_totals.total is not null
order by seg asc;
"""
    sql = executor.generate_sql(query)[-1]
    assert "on 1=1" not in sql
    results = [tuple(r) for r in executor.execute_text(query)[0].fetchall()]
    # c1=10,c2=10 -> seg 1; c3=20 -> seg 2; c4=50,c5=50 -> seg 5
    assert results == [(1, 2), (2, 1), (5, 2)]


def test_global_aggregate_over_two_level_rowset_chain_collapses():
    # A union rowset (`combined`) feeds a SECOND passthrough rowset (`formatted`)
    # that only relabels a grain column and re-projects the measure. A global
    # `sum(formatted.v)` (abstract grain) must collapse to ONE row — same as the
    # single-level `sum(combined.v)`. It used to fan out (one row per formatted
    # row, sum silently dropped) because the passthrough measure `formatted.v` —
    # grain-less since `combined.v` is an abstract union output — wrongly took the
    # q54 grain-less-aggregate branch and adopted the rowset's row grain
    # (self-referential), so the planner read it as a grouped property and never
    # re-aggregated (q05).
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text(_TVF_UNION_FIXTURE)
    query = """
with combined as union(
    (where yr = 2001 select item_id as k, val as v),
    (where yr = 2002 select item_id as k, 0 as v)
) -> (k, v);

with formatted as select concat('x', cast(combined.k as string)) as kf, combined.v;

select sum(formatted.v) as total;
"""
    sql = executor.generate_sql(query)[-1]
    assert "sum(" in sql.lower()
    # single-level reference: yr2001 vals 10 + 5 = 15, yr2002 zeroed.
    single = executor.execute_text("""
with combined as union(
    (where yr = 2001 select item_id as k, val as v),
    (where yr = 2002 select item_id as k, 0 as v)
) -> (k, v);
select sum(combined.v) as total;
""")[0].fetchall()
    assert [tuple(r) for r in single] == [(15,)]
    results = [tuple(r) for r in executor.execute_text(query)[0].fetchall()]
    assert results == [(15,)]


def test_grouped_aggregate_over_two_level_rowset_chain_no_scd_fanout():
    # Same chain as the global-sum test, but the outer aggregate GROUPS BY a
    # carried dimension (the real q05 WEB shape). The passthrough measure
    # `formatted.amt` is grain-less (it relabels an abstract union output); if it
    # adopts the formatted row grain it reads as a grouped property and fans out
    # across the SCD surrogate keys of each business id, inflating the per-group
    # sum. `WEB` ('W' = 100+200+300) must total 600, not a fanned multiple.
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text(_SCD_FANOUT_FIXTURE)
    query = """
with combined as union(
    (where line_id.amt > 0 select line_id.chan as channel, line_id.ent as entity, line_id.amt as gross),
    (where line_id.amt < 0 select line_id.chan as channel, line_id.ent as entity, 0 as gross)
) -> (channel, entity, gross);

with formatted as
select concat('x', combined.entity) as ent_fmt, combined.channel as channel2, combined.gross as gross2;

select formatted.channel2, sum(formatted.gross2) as g
order by formatted.channel2 asc;
"""
    results = [tuple(r) for r in executor.execute_text(query)[0].fetchall()]
    assert results == [("STORE", 50), ("WEB", 600)]


def test_tvf_union_named():
    # A named relational `union(...)` TVF: a column-positional row stack of two
    # arms. Output is exactly the bound columns; the result is a SQL UNION ALL
    # (rows stacked), NOT a key-join.
    executor = Dialects.DUCK_DB.default_executor()

    executor.execute_text(_TVF_UNION_FIXTURE)
    query = """
with combined as union(
    (where yr = 2001 select item_id -> k, val -> v),
    (where yr = 2002 select item_id -> k, val -> v)
) -> (k, v);

select combined.k, combined.v
order by combined.k asc, combined.v asc;
"""
    sql = executor.generate_sql(query)[-1]
    assert "UNION ALL" in sql
    assert "FULL JOIN" not in sql
    results = [tuple(r) for r in executor.execute_text(query)[0].fetchall()]
    # A stack of the arms' (k, v) tuples; projecting (k, v) returns each tuple
    # once, as from any relation (the stacked (2, 5) is summed twice, below).
    assert results == [(1, 10), (1, 30), (2, 5)]


def test_tvf_union_named_aggregating_consumer():
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text(_TVF_UNION_FIXTURE)
    results = executor.execute_text("""
with combined as union(
    (where yr = 2001 select item_id -> k, val -> v),
    (where yr = 2002 select item_id -> k, val -> v)
) -> (k, v);

select combined.k, sum(combined.v) -> total
order by combined.k asc;
""")[0].fetchall()
    assert [tuple(r) for r in results] == [(1, 40), (2, 10)]


def test_tvf_union_derived_concept_over_output_aggregated_no_recursion():
    # A derived `auto` concept (case/concat) reading a `union(...)` output column,
    # projected alongside an aggregate over union columns, used to overflow the
    # planner stack (RecursionError, q05). Root cause: the union output kept an
    # abstract grain and inherited the consuming select's grain at build time;
    # that grain was the aggregate itself, so the aggregate's parent-concept walk
    # re-added the aggregate forever. The union output must keep its own grain.
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text(_TVF_UNION_FIXTURE)
    query = """
with combined as union(
    (where yr = 2001 select item_id -> k, val -> v),
    (where yr = 2002 select item_id -> k, val -> v)
) -> (k, v);

auto klabel <- case combined.k when 1 then 'one' when 2 then 'two' end;

select klabel, sum(combined.v) by combined.k as total
order by klabel asc;
"""
    # the UNION ALL stack must not be deduped on (k, v): item 2 has val 5 in both
    # arms, so its total is 10, not 5.
    results = executor.execute_text(query)[0].fetchall()
    assert [tuple(r) for r in results] == [("one", 40), ("two", 10)]


def test_rowset_over_union_rowset_multiref_downstream_no_recursion():
    # A rowset (`rolled`) that aggregates a union-rowset (`combined`), consumed by
    # a downstream select that references rolled's grain columns in CASE labels
    # AND order-by alongside the measures, used to overflow the planner stack
    # (uncaught RecursionError, q05). Root cause: `_carry_order_by_concepts` walked
    # the order-by handle `rolled.k` past the materializing `rolled` rowset all the
    # way to the inner union column (`local._combined_k`) and pulled THAT into the
    # query grain — splitting it off the rolled node (disconnect) and forcing the
    # union to be enriched with aggregates of itself (recursion). The carry must
    # stop at the outer rowset's own output handle.
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text(_TVF_UNION_FIXTURE)
    query = """
with combined as union(
    (where yr = 2001 select item_id as k, val as v, 0 as w),
    (where yr = 2002 select item_id as k, 0 as v, val as w)
) -> (k, v, w);

with rolled as
rollup((select combined.k,
       sum(combined.v) as sv, sum(combined.w) as sw
), combined.k);

select
  case when rolled.k is null then 'all' else cast(rolled.k as string) end as klabel,
  coalesce(rolled.sv, 0) as sv,
  coalesce(rolled.sv, 0) - coalesce(rolled.sw, 0) as net
order by rolled.k asc nulls first;
"""
    results = executor.execute_text(query)[0].fetchall()
    # rollup grand-total row (k null) first, then per-item; item 1: v=10 (2001),
    # w=30 (2002); item 2: v=5, w=5.
    assert [tuple(r) for r in results] == [
        ("all", 15, -20),
        ("1", 10, -20),
        ("2", 5, 0),
    ]


def test_tvf_union_inline_from():
    # Inline `from union(...) -> (...)`: bare output names resolve in the
    # trailing select; same UNION semantics as the named form.
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text(_TVF_UNION_FIXTURE)
    query = """
from union(
    (where yr = 2001 select item_id -> k, val -> v),
    (where yr = 2002 select item_id -> k, val -> v)
) -> (k, v)
select k, sum(v) -> total
order by k asc;
"""
    sql = executor.generate_sql(query)[-1]
    assert "UNION ALL" in sql
    results = executor.execute_text(query)[0].fetchall()
    assert [tuple(r) for r in results] == [(1, 40), (2, 10)]


def test_tvf_union_explicit_output_types():
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text(_TVF_UNION_FIXTURE)
    results = executor.execute_text("""
with combined as union(
    (where yr = 2001 select item_id -> k, val -> v),
    (where yr = 2002 select item_id -> k, val -> v)
) -> (k int, v int?);

select combined.k, sum(combined.v) -> total
order by combined.k asc;
""")[0].fetchall()
    assert [tuple(r) for r in results] == [(1, 40), (2, 10)]


def test_tvf_union_arity_mismatch_errors():
    import pytest

    from trilogy.core.exceptions import InvalidSyntaxException

    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text(_TVF_UNION_FIXTURE)
    with pytest.raises(InvalidSyntaxException, match="exactly one"):
        executor.execute_text("""
with combined as union(
    (select item_id -> k, val -> v),
    (select item_id -> k)
) -> (k, v);
select combined.k;
""")


def test_tvf_union_named_output_self_alias_resolves():
    # A named `union(...)` re-projecting or aggregating its own output columns to
    # the same name (`combined.k as k`, `sum(combined.v) as v`) must work: the
    # named form registers its aligned outputs under the hidden per-rowset name
    # (`local._combined_k`), so the user-facing `local.k` is free and the outer
    # `as k`/`as v` no longer closes a build cycle with the rowset wrapper. This
    # used to blow the stack with a RecursionError (q05).
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text(_TVF_UNION_FIXTURE)

    # Re-aliasing an output to its own name must behave identically to aliasing
    # it to a fresh name — the self-name no longer special-cases (or cycles).
    self_named = executor.execute_text("""
with combined as union(
    (where yr = 2001 select item_id -> k, val -> v),
    (where yr = 2002 select item_id -> k, val -> v)
) -> (k, v);
select combined.k as k, combined.v as v order by k asc, v asc;
""")[0].fetchall()
    distinct_named = executor.execute_text("""
with combined as union(
    (where yr = 2001 select item_id -> k, val -> v),
    (where yr = 2002 select item_id -> k, val -> v)
) -> (k, v);
select combined.k as kk, combined.v as vv order by kk asc, vv asc;
""")[0].fetchall()
    assert [tuple(r) for r in self_named] == [tuple(r) for r in distinct_named]

    aggregated = executor.execute_text("""
with combined as union(
    (where yr = 2001 select item_id -> k, val -> v),
    (where yr = 2002 select item_id -> k, val -> v)
) -> (k, v);
select combined.k, sum(combined.v) as v order by combined.k asc;
""")[0].fetchall()
    assert [tuple(r) for r in aggregated] == [(1, 40), (2, 10)]


def test_tvf_union_renamed_output_preserves_arm_duplicates():
    # Regression: renaming a `union(...)` output (`combined.k as kk`) is a pure
    # 1:1 relabel and must NOT change row multiplicity. The rename used to mint a
    # BASIC alias that re-grained to the select grain, forcing a GROUP BY that
    # collapsed the UNION ALL cross-arm duplicate (item 2 has val=5 in both arms),
    # silently dropping a row vs the bare projection.
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text(_TVF_UNION_FIXTURE)
    bare_query = """
with combined as union(
    (where yr = 2001 select item_id -> k, val -> v),
    (where yr = 2002 select item_id -> k, val -> v)
) -> (k, v);
select combined.k, combined.v order by 1, 2;
"""
    bare_sql = executor.generate_sql(bare_query)[-1]
    bare = [tuple(r) for r in executor.execute_text(bare_query)[0].fetchall()]
    renamed_sql = executor.generate_sql("""
with combined as union(
    (where yr = 2001 select item_id -> k, val -> v),
    (where yr = 2002 select item_id -> k, val -> v)
) -> (k, v);
select combined.k as kk, combined.v as vv order by 1, 2;
""")[-1]
    renamed = [tuple(r) for r in executor.execute_text("""
with combined as union(
    (where yr = 2001 select item_id -> k, val -> v),
    (where yr = 2002 select item_id -> k, val -> v)
) -> (k, v);
select combined.k as kk, combined.v as vv order by 1, 2;
""")[0].fetchall()]
    assert bare == [(1, 10), (1, 30), (2, 5)]
    assert renamed == bare
    assert renamed_sql.count("GROUP BY") == bare_sql.count("GROUP BY")


def test_tvf_union_inline_output_self_alias_errors():
    # The inline form (`from union(...) -> (k, v) select ...`) keeps its outputs
    # under the bare names so the trailing select resolves them, so re-aliasing an
    # output to its own name there genuinely closes a cycle and must raise a clean
    # error rather than overflowing the stack.
    import pytest

    from trilogy.core.exceptions import InvalidSyntaxException

    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text(_TVF_UNION_FIXTURE)
    with pytest.raises(InvalidSyntaxException, match="cannot reference itself"):
        executor.generate_sql("""
from union(
    (where yr = 2001 select item_id -> k, val -> v),
    (where yr = 2002 select item_id -> k, val -> v)
) -> (k, v)
select k, sum(v) as v order by k asc;
""")
    with pytest.raises(InvalidSyntaxException, match="refers back to itself"):
        executor.generate_sql("""
from union(
    (where yr = 2001 select item_id -> k, val -> v),
    (where yr = 2002 select item_id -> k, val -> v)
) -> (k, v)
select k, v as v order by k asc;
""")


# Multiple rows per (item_id, yr) so an arm-level `sum(val)` is meaningful: a
# GROUP BY that wrongly includes the aggregate would either error or miscount.
_TVF_UNION_AGG_FIXTURE = """
key line_id int;
property line_id.item_id int;
property line_id.yr int;
property line_id.val int;

datasource lines (
    line_id: line_id,
    item_id: item_id,
    yr: yr,
    val: val,
)
grain (line_id)
query '''
select 1 as line_id, 1 as item_id, 2001 as yr, 10 as val union all
select 2 as line_id, 1 as item_id, 2001 as yr, 5 as val union all
select 3 as line_id, 2 as item_id, 2001 as yr, 5 as val union all
select 4 as line_id, 1 as item_id, 2002 as yr, 30 as val union all
select 5 as line_id, 2 as item_id, 2002 as yr, 5 as val union all
select 6 as line_id, 2 as item_id, 2002 as yr, 5 as val
''';
"""


def test_tvf_union_aggregating_arm_groups_by_dims_only():
    # An arm whose output column is itself an aggregate (`sum(val)`) must group
    # by the dimension column only, never by the aggregate. Per (item, yr):
    #   2001: item1 = 10+5 = 15, item2 = 5
    #   2002: item1 = 30,        item2 = 5+5 = 10
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text(_TVF_UNION_AGG_FIXTURE)
    query = """
with combined as union(
    (where yr = 2001 select item_id -> k, sum(val) -> v),
    (where yr = 2002 select item_id -> k, sum(val) -> v)
) -> (k, v);
select combined.k, combined.v
order by combined.k asc, combined.v asc;
"""
    sql = executor.generate_sql(query)[-1]
    assert "UNION ALL" in sql
    assert "GROUP BY" in sql
    results = [tuple(r) for r in executor.execute_text(query)[0].fetchall()]
    assert results == [(1, 15), (1, 30), (2, 5), (2, 10)]


def test_tvf_union_aggregating_arm_reaggregating_consumer():
    # The consumer can re-aggregate the stacked arm aggregates: total per item
    # across both years = item1: 15+30 = 45, item2: 5+10 = 15.
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text(_TVF_UNION_AGG_FIXTURE)
    results = executor.execute_text("""
with combined as union(
    (where yr = 2001 select item_id -> k, sum(val) -> v),
    (where yr = 2002 select item_id -> k, sum(val) -> v)
) -> (k, v);
select combined.k, sum(combined.v) -> total
order by combined.k asc;
""")[0].fetchall()
    assert [tuple(r) for r in results] == [(1, 45), (2, 15)]


def test_tvf_union_arm_is_set_semantic_within_arm():
    # Each union arm is an ordinary Trilogy select — a SET at its output grain.
    # Duplicate source rows projecting to the same arm tuple collapse before the
    # stack (lines 5 and 6 both project to (2, 5) in the 2002 arm), exactly as
    # in a bare `select item_id, val`; cross-arm duplicates still stack. A
    # multiplicity-preserving stack must carry a row key or aggregate per arm.
    # This set-dedup silently undersummed tpcds q02 (duplicate same-price sales
    # within a (week, weekday) cell) — verdict: semantics, not a planner bug.
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text(_TVF_UNION_AGG_FIXTURE)
    stacked = executor.execute_text("""
with combined as union(
    (where yr = 2001 select item_id -> k, val -> v),
    (where yr = 2002 select item_id -> k, val -> v)
) -> (k, v);
select combined.k, sum(combined.v) -> total
order by combined.k asc;
""")[0].fetchall()
    # arm sets: 2001 {(1,10),(1,5),(2,5)}, 2002 {(1,30),(2,5)}
    assert [tuple(r) for r in stacked] == [(1, 45), (2, 10)]

    keyed = executor.execute_text("""
with keyed as union(
    (where yr = 2001 select line_id -> lid, item_id -> k, val -> v),
    (where yr = 2002 select line_id -> lid, item_id -> k, val -> v)
) -> (lid, k, v);
select keyed.k, sum(keyed.v) -> total
order by keyed.k asc;
""")[0].fetchall()
    assert [tuple(r) for r in keyed] == [(1, 45), (2, 15)]


_TVF_UNION_DISJOINT_FIXTURE = """
key line_id int;
property line_id.kind string;
property line_id.ent string;
property line_id.gross int;
property line_id.ret int;

datasource lines (
    line_id: line_id,
    kind: kind,
    ent: ent,
    gross: gross,
    ret: ret,
)
grain (line_id)
query '''
select 1 as line_id, 'sale' as kind, 'A' as ent, 100 as gross, 0 as ret union all
select 2 as line_id, 'sale' as kind, 'A' as ent, 200 as gross, 0 as ret union all
select 3 as line_id, 'return' as kind, 'A' as ent, 0 as gross, 5 as ret union all
select 4 as line_id, 'sale' as kind, 'B' as ent, 300 as gross, 0 as ret union all
select 5 as line_id, 'return' as kind, 'B' as ent, 0 as gross, 7 as ret union all
select 6 as line_id, 'return' as kind, 'B' as ent, 0 as gross, 8 as ret
''';
"""


def test_tvf_union_disjoint_arm_measures_no_broadcast():
    # A line-grain union whose arms feed a shared key (`e`) plus DISJOINT measures
    # (each arm carries one real measure, `0` placeholder for the other), then a
    # grouped consumer sums each. The arm-1 measure (`r`) used to lose correlation
    # to `e`, get summed at the coarse arm grain, and broadcast that constant onto
    # every entity (q05 returns broadcast). `r` must stay per-entity: A=5, B=7+8=15
    # — NOT the channel total 20 on both rows.
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text(_TVF_UNION_DISJOINT_FIXTURE)
    query = """
with combined as union(
  (where line_id.kind = 'sale'   select line_id.ent as e, line_id.gross as g, 0 as r),
  (where line_id.kind = 'return' select line_id.ent as e, 0 as g, line_id.ret as r)
) -> (e, g, r);

select combined.e, sum(combined.g) as tg, sum(combined.r) as tr
order by combined.e asc;
"""
    results = [tuple(r) for r in executor.execute_text(query)[0].fetchall()]
    assert results == [("A", 300, 5), ("B", 300, 15)]


_TVF_UNION_JOIN_FIXTURE = """
key store_id int;
key return_store_id int;
property store_id.sale_amt int;
property return_store_id.return_amt int;

datasource sales (store_id: store_id, sale_amt: sale_amt)
grain (store_id)
query '''
select 1 as store_id, 100 as sale_amt union all
select 2 as store_id, 200 as sale_amt
''';

datasource returns (return_store_id: return_store_id, return_amt: return_amt)
grain (return_store_id)
query '''
select 1 as return_store_id, 10 as return_amt union all
select 2 as return_store_id, 20 as return_amt
''';

rowset srs <- select store_id as s_store, sum(sale_amt) as s_amt;
rowset rrs <- select return_store_id as r_store, sum(return_amt) as r_amt;
"""


def test_tvf_union_arm_local_join():
    # A union arm carries its OWN query-scoped join (across two rowsets with
    # distinct keys, mirroring q77's sales↔returns). The join is declared inside
    # the arm — not on the outer select — and must reach the arm's build via the
    # arm lineage's scoped_joins. Arm 0 nets returns off sales per store.
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text(_TVF_UNION_JOIN_FIXTURE)
    query = """
with combined as union(
    (subset join rrs.r_store = srs.s_store
     select srs.s_store -> k, srs.s_amt - coalesce(rrs.r_amt, 0) -> net),
    (select store_id -> k, sale_amt -> net)
) -> (k, net);
select combined.k, combined.net
order by combined.k asc, combined.net asc;
"""
    sql = executor.generate_sql(query)[-1]
    # the arm-local join was applied in the arm (joined on the scoped keys)
    assert "JOIN" in sql
    assert '"srs_s_store" = ' in sql and '"rrs_r_store"' in sql
    results = [tuple(r) for r in executor.execute_text(query)[0].fetchall()]
    # arm 0 (net of returns): store1 = 100-10 = 90, store2 = 200-20 = 180
    # arm 1 (raw sales):      store1 = 100,         store2 = 200
    assert results == [(1, 90), (1, 100), (2, 180), (2, 200)]


_LEFT_JOIN_UNMATCHED_FIXTURE = """
key store_id int;
key return_store_id int;
property store_id.sale_amt int;
property return_store_id.return_amt int;

datasource sales (store_id: store_id, sale_amt: sale_amt)
grain (store_id)
query '''
select 1 as store_id, 100 as sale_amt union all
select 2 as store_id, 200 as sale_amt
''';

datasource returns (return_store_id: return_store_id, return_amt: return_amt)
grain (return_store_id)
query '''select 1 as return_store_id, 10 as return_amt''';

rowset srs <- select store_id as s_store, sum(sale_amt) as s_amt;
rowset rrs <- select return_store_id as r_store, sum(return_amt) as r_amt;
"""


def test_scoped_left_join_coalesce_keeps_unmatched():
    # A scoped `subset join` where the partial (right) rowset is referenced ONLY
    # through a non-null wrapper (coalesce). Returns covers store 1 only, so
    # store 2 is unmatched on the left and must survive with coalesce(NULL,0)=0.
    # Previously rendered INNER and dropped store 2.
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text(_LEFT_JOIN_UNMATCHED_FIXTURE)
    query = """
subset join rrs.r_store = srs.s_store
select srs.s_store -> k, srs.s_amt - coalesce(rrs.r_amt, 0) -> net
order by k asc;
"""
    sql = executor.generate_sql(query)[-1]
    assert "INNER JOIN" not in sql
    assert "LEFT OUTER JOIN" in sql
    results = [tuple(r) for r in executor.execute_text(query)[0].fetchall()]
    assert results == [(1, 90), (2, 200)]


def test_tvf_union_order_by_grouped_away_column():
    # Regression: an outer aggregate consumes a `union(...)` with asymmetric
    # measure arms (constant 0 vs sum), relabels a union sort column via CASE,
    # and ORDERS BY that sort column — which is NOT in the projection (it only
    # feeds the CASE). The aggregate groups the sort column away, so the renderer
    # used to crash ("Could not find upstream map for multiselect ..."). The sort
    # column must be carried into the grain so the ORDER BY resolves. Mirrors the
    # full-99 TPC-DS q05 union shape.
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text(_TVF_UNION_FIXTURE)
    query = """
with combined as union(
    (where yr = 2001 select item_id -> sort_k, val -> a, 0 -> b),
    (where yr = 2002 select item_id -> sort_k, 0 -> a, val -> b)
) -> (sort_k, a, b);
select
  case combined.sort_k when 1 then 'one' when 2 then 'two' end -> label,
  sum(combined.a) -> total_a,
  sum(combined.b) -> total_b
order by combined.sort_k asc;
"""
    sql = executor.generate_sql(query)[-1]
    assert "UNION ALL" in sql
    results = [tuple(r) for r in executor.execute_text(query)[0].fetchall()]
    # item 1: a=val@2001=10, b=val@2002=30; item 2: a=val@2001=5, b=val@2002=5
    assert results == [("one", 10, 30), ("two", 5, 5)]


def test_tvf_union_signature_renamed_output_forward_reference():
    # Regression: a `union(...) -> (k, v)` whose arms project bare concept
    # literals (`item_id`, `val`) renamed ONLY by the output signature. A later
    # derived concept (`auto ... by combined.k`) forward-references those outputs
    # during BIND. collect_symbols declared the arm literals (combined.item_id)
    # and `as`-aliases but missed the signature renames, so combined.k was
    # undefined ("Suggestions: ['combined.v']"). The signature names must be
    # declared as forward-reference symbols.
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text(_TVF_UNION_FIXTURE)
    query = """
with combined as union(
    (where yr = 2001 select item_id, val),
    (where yr = 2002 select item_id, val)
) -> (k, v);

auto total <- sum(combined.v) by combined.k;

select combined.k, total
order by combined.k asc;
"""
    sql = executor.generate_sql(query)[-1]
    assert "UNION ALL" in sql
    results = [tuple(r) for r in executor.execute_text(query)[0].fetchall()]
    # k=1: 10+30=40; k=2: 5+5=10
    assert results == [(1, 40), (2, 10)]


def test_tvf_union_binds_only_signature_outputs():
    # Negative of the above: a union(...) TVF rowset's outputs are EXACTLY its
    # `-> (...)` signature. The arm-internal names (`item_id`, `val`, the WHERE
    # column `yr`) must NOT leak as `combined.<name>` — collect_symbols used to
    # declare them as resolvable forward-reference placeholders, masking what
    # should be an undefined-reference error.
    from trilogy.core.models.environment.environment import Environment
    from trilogy.parsing.parse_engine_v2 import TopLevelStatementParser, parse_syntax

    environment = Environment()
    environment.parse(_TVF_UNION_FIXTURE)
    parser = TopLevelStatementParser(environment=environment, import_keys=["root"])
    parser.parse(parse_syntax("""
with combined as union(
    (where yr = 2001 select item_id, val),
    (where yr = 2002 select item_id, val)
) -> (k, v);
"""))
    bound = {
        addr
        for addr in parser.hydrator.symbol_table.global_scope.definitions
        if "combined" in addr
    }
    assert bound == {"combined.k", "combined.v"}


_Q83_ORDER_BY_MEASURE_FIXTURE = """
key sale_id int;
property sale_id.channel string;
property sale_id.item int;
property sale_id.qty float;
datasource sales (id: sale_id, ch: channel, it: item, q: qty) grain (sale_id)
query '''
select 1 id,'STORE' ch,1 it,10.0 q union all
select 2 id,'STORE' ch,2 it,20.0 q union all
select 3 id,'CATALOG' ch,1 it,5.0 q union all
select 4 id,'CATALOG' ch,2 it,7.0 q union all
select 5 id,'WEB' ch,1 it,3.0 q union all
select 6 id,'WEB' ch,2 it,9.0 q''';

with store_agg as where channel='STORE' select item as item_code, sum(qty) as store_qty, count(sale_id) as store_row_count, count(qty) as store_non_null_qty_count;
with catalog_agg as where channel='CATALOG' select item as item_code, sum(qty) as catalog_qty, count(sale_id) as catalog_row_count, count(qty) as catalog_non_null_qty_count;
with web_agg as where channel='WEB' select item as item_code, sum(qty) as web_qty, count(sale_id) as web_row_count;
with combined as
subset join catalog_agg.item_code = store_agg.item_code
subset join web_agg.item_code = store_agg.item_code
select
    store_agg.item_code, store_agg.store_qty, store_agg.store_row_count, store_agg.store_non_null_qty_count,
    catalog_agg.catalog_qty, catalog_agg.catalog_row_count, catalog_agg.catalog_non_null_qty_count,
    web_agg.web_qty, web_agg.web_row_count
where store_agg.store_row_count > 0 and catalog_agg.catalog_row_count > 0 and web_agg.web_row_count > 0;
"""


def test_order_by_measure_through_nested_rowset_join_groups():
    # Regression (TPC-DS q83): ordering the final select by a measure that is
    # passed through a nested rowset join (`combined.store_agg.store_qty`) and is
    # only consumed inside a projected CASE (not a direct output). The measure is
    # sourced into the parent CTE to feed the CASE but is not a key of the final
    # group node, so DuckDB rejected the ORDER BY ("column ... must appear in the
    # GROUP BY"). The order-by carry now pulls such a rowset measure (functionally
    # determined by the select grain) into the grain as a hidden group key.
    executor = Dialects.DUCK_DB.default_executor()
    query = _Q83_ORDER_BY_MEASURE_FIXTURE + """
select
    combined.store_agg.item_code,
    case when combined.store_agg.store_non_null_qty_count = combined.store_agg.store_row_count then combined.store_agg.store_qty else null end as store_return_quantity,
    case when combined.catalog_agg.catalog_non_null_qty_count = combined.catalog_agg.catalog_row_count then combined.catalog_agg.catalog_qty else null end as catalog_return_quantity,
    combined.web_agg.web_qty as web_return_quantity
order by combined.store_agg.item_code nulls first,
         combined.store_agg.store_qty nulls first
limit 100;
"""
    sql = executor.generate_sql(query)[-1]
    final_group_by = sql.rsplit("GROUP BY", 1)[1].split("ORDER BY")[0]
    assert "store_agg_store_qty" in final_group_by
    results = [tuple(r) for r in executor.execute_text(query)[0].fetchall()]
    assert results == [(1, 10.0, 5.0, 3.0), (2, 20.0, 7.0, 9.0)]


_TOP_N_RANK_FIXTURE = """
key sale_id int;
property sale_id.state string;
property sale_id.profit float;

datasource sales (
    sale_id: sale_id,
    state: state,
    profit: profit,
)
grain (sale_id)
query '''
select 1 sale_id, 'A' state, 40.0 profit union all
select 2 sale_id, 'A' state, 20.0 profit union all
select 3 sale_id, 'B' state, 50.0 profit union all
select 4 sale_id, 'C' state, 40.0 profit union all
select 5 sale_id, 'D' state, 30.0 profit union all
select 6 sale_id, 'E' state, 20.0 profit union all
select 7 sale_id, 'F' state, 10.0 profit
''';
"""


def test_top_n_rank_filter_over_inline_aggregate_in_rowset():
    # Regression (TPC-DS q70): a rowset that BOTH projects an aggregate output
    # (`sum(profit) as state_total`) AND filters with `having rank(state) over
    # (order by sum(profit) desc) <= N`, where the rank's ORDER BY is an *inline*
    # aggregate rather than the projected concept. The inline order-by aggregate
    # was a different concept address from the projected one, so the QUALIFY CTE's
    # source_map lacked it and the renderer emitted an INVALID_REFERENCE_BUG
    # sentinel (`order by INVALID_REFERENCE_BUG desc`). Finalize now collapses the
    # inline order-by aggregate onto the matching SELECT alias.
    executor = Dialects.DUCK_DB.default_executor()
    query = _TOP_N_RANK_FIXTURE + """
rowset top_states <-
select
    state,
    sum(profit) as state_total
having
    rank(state) over (order by sum(profit) desc) <= 5;
select top_states.state, top_states.state_total
order by top_states.state_total desc, top_states.state asc;
"""
    sql = executor.generate_sql(query)[-1]
    assert "INVALID_REFERENCE_BUG" not in sql
    results = [tuple(r) for r in executor.execute_text(query)[0].fetchall()]
    # F (sum=10) is ranked 6th and excluded; A=60, B=50, C=40, D=30, E=20.
    assert results == [
        ("A", 60.0),
        ("B", 50.0),
        ("C", 40.0),
        ("D", 30.0),
        ("E", 20.0),
    ]


_AGG_RATIO_FIXTURE = """
key line_id int;
property line_id.wh_name string;
property line_id.wh_sqft int;
property line_id.yr int;
property line_id.amt float;

datasource lines (
    line_id: line_id,
    wh_name: wh_name,
    wh_sqft: wh_sqft,
    yr: yr,
    amt: amt,
)
grain (line_id)
query '''
select 1 as line_id, 'A' as wh_name, 100 as wh_sqft, 2001 as yr, 10.0 as amt union all
select 2 as line_id, 'A' as wh_name, 100 as wh_sqft, 2001 as yr, 20.0 as amt union all
select 3 as line_id, 'B' as wh_name, 50 as wh_sqft, 2001 as yr, 5.0 as amt union all
select 4 as line_id, 'B' as wh_name, 50 as wh_sqft, 2000 as yr, 99.0 as amt
''';
"""


def test_rowset_aggregate_over_dimension_ratio_not_grouped():
    # Regression (TPC-DS q66): an outer select that divides a rowset's aggregate
    # output by a rowset *dimension* output (`agg.sales / nullif(agg.sqft, 0)`)
    # collapses into a single grouping SELECT. The ratio is aggregate-bearing, but
    # has_local_aggregate lacked a Derivation.ROWSET arm (its sibling
    # check_is_not_in_group has one), so the ratio was misclassified as a group
    # key and emitted in GROUP BY -> DuckDB "GROUP BY cannot contain aggregates".
    executor = Dialects.DUCK_DB.default_executor()
    query = _AGG_RATIO_FIXTURE + """
rowset agg <-
where yr = 2001
select
    wh_name as warehouse_name,
    wh_sqft as warehouse_square_feet,
    sum(amt) as monthly_sales;
select
    agg.warehouse_name,
    agg.warehouse_square_feet,
    agg.monthly_sales,
    agg.monthly_sales / nullif(agg.warehouse_square_feet, 0) as sales_per_sqft
order by agg.warehouse_name asc;
"""
    sql = executor.generate_sql(query)[-1]
    assert "GROUP BY" in sql
    results = [tuple(r) for r in executor.execute_text(query)[0].fetchall()]
    assert results == [
        ("A", 100, 30.0, 0.3),
        ("B", 50, 5.0, 0.1),
    ]


# store_sales keyed on the composite (item, ticket) grain, mirroring real
# TPC-DS store_sales (one quantity per item-on-ticket).
_COMPOSITE_UNION_JOIN_STDDEV_FIXTURE = """
key item int;
key ticket int;
property <item,ticket>.store_id int;
property <item,ticket>.date_id int;
property <item,ticket>.quantity int;
key store_id int;
property store_id.state string;
key date_id int;
property date_id.year int;

datasource store_sales (
    i: item,
    t: ticket,
    s: store_id,
    d: date_id,
    q: quantity,
)
grain (item, ticket)
query '''
select 1 as i, 100 as t, 1 as s, 1 as d, 5 as q union all
select 2 as i, 100 as t, 1 as s, 1 as d, 7 as q union all
select 1 as i, 101 as t, 2 as s, 1 as d, 11 as q union all
select 3 as i, 102 as t, 2 as s, 2 as d, 13 as q
''';

datasource stores (s: store_id, st: state) grain (store_id)
query ''' select 1 as s, 'CA' as st union all select 2 as s, 'NY' as st ''';

datasource dates (d: date_id, y: year) grain (date_id)
query ''' select 1 as d, 2001 as y union all select 2 as d, 2000 as y ''';

key r_item int;
key r_ticket int;
property <r_item,r_ticket>.r_date_id int;
property <r_item,r_ticket>.return_quantity int;
key r_date_id int;
property r_date_id.r_year int;

datasource store_returns (
    ri: r_item,
    rt: r_ticket,
    rd: r_date_id,
    rq: return_quantity,
)
grain (r_item, r_ticket)
query '''
select 1 as ri, 100 as rt, 1 as rd, 2 as rq union all
select 1 as ri, 101 as rt, 2 as rd, 3 as rq
''';

datasource return_dates (rd: r_date_id, ry: r_year) grain (r_date_id)
query ''' select 1 as rd, 2001 as ry union all select 2 as rd, 2002 as ry ''';

with r_filtered as
where r_year in (2001, 2002)
select r_ticket, r_item as ritem, return_quantity;
"""


def _composite_union_join_query(agg: str, keys: int) -> str:
    join_keys = ["union join ticket = r_filtered.r_ticket"]
    if keys >= 2:
        join_keys.append("union join item = r_filtered.ritem")
    if keys >= 3:
        join_keys.append("union join quantity = r_filtered.return_quantity")
    joins = "\n    ".join(join_keys)
    return f"""
where year = 2001
select
    state as st,
    {agg}(quantity) as m,
    count(r_filtered.return_quantity) as c
    {joins}
order by st asc, c asc;
"""


# Expected rows per (aggregate, key-count): the axis pairs the input stream on
# every key, but the answer stays one row per state. Under three keys
# `return_quantity` coalesces with `quantity`, so it counts every axis row; the
# return-only rows carry no `year` and the where drops them.
_COMPOSITE_UNION_JOIN_EXPECTED = {
    ("stddev", 1): [("CA", 1.4142135623730951, 1), ("NY", None, 1)],
    ("stddev", 2): [("CA", 1.4142135623730951, 1), ("NY", None, 1)],
    ("stddev", 3): [("CA", 1.4142135623730951, 2), ("NY", None, 1)],
    ("variance", 1): [("CA", 2.0, 1), ("NY", None, 1)],
    ("variance", 2): [("CA", 2.0, 1), ("NY", None, 1)],
    ("variance", 3): [("CA", 2.0, 2), ("NY", None, 1)],
}


@pytest.mark.parametrize("keys", [1, 2, 3])
@pytest.mark.parametrize("agg", ["stddev", "variance"])
def test_composite_union_join_rowset_two_pass_aggregate_groups(agg, keys):
    # q17: a two-pass aggregate (stddev/variance) on the anchor of a union join
    # to a rowset is isolated into its own CTE joined back on the carried keys.
    # When that CTE sits at its own grain (composite unique key) the renderer
    # used to fall through to the real aggregate with no GROUP BY -> DuckDB
    # binder error. stddev/variance now have a grain-match formula (NULL for a
    # single-row group), so the CTE renders valid SQL without grouping.
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text(_COMPOSITE_UNION_JOIN_STDDEV_FIXTURE)
    query = _composite_union_join_query(agg, keys)
    sql = executor.generate_sql(query)[-1]
    assert "INVALID_REFERENCE_BUG" not in sql
    results = [tuple(r) for r in executor.execute_text(query)[0].fetchall()]
    assert results == _COMPOSITE_UNION_JOIN_EXPECTED[(agg, keys)]


@pytest.mark.parametrize("agg", ["avg", "sum", "count"])
def test_composite_union_join_rowset_simple_aggregate_still_groups(agg):
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text(_COMPOSITE_UNION_JOIN_STDDEV_FIXTURE)
    query = _composite_union_join_query(agg, keys=2)
    results = [tuple(r) for r in executor.execute_text(query)[0].fetchall()]
    assert [(r[0], r[2]) for r in results] == [("CA", 1), ("NY", 1)]


def test_composite_union_join_rowset_keeps_axis_only_rows():
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text(_COMPOSITE_UNION_JOIN_STDDEV_FIXTURE)
    query = _composite_union_join_query("stddev", keys=3).replace(
        "where year = 2001", ""
    )
    results = [tuple(r) for r in executor.execute_text(query)[0].fetchall()]
    assert results == [
        ("CA", 1.4142135623730951, 2),
        ("NY", 1.4142135623730951, 2),
        (None, 0.7071067811865476, 2),
    ]


@pytest.mark.parametrize("keys", [1, 2, 3])
def test_composite_union_join_rowset_lone_measure_count(keys):
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text(_COMPOSITE_UNION_JOIN_STDDEV_FIXTURE)
    query = _composite_union_join_query("stddev", keys).replace(
        "stddev(quantity) as m,", ""
    )
    results = [tuple(r) for r in executor.execute_text(query)[0].fetchall()]
    expected = [(r[0], r[2]) for r in _COMPOSITE_UNION_JOIN_EXPECTED[("stddev", keys)]]
    assert results == expected


@pytest.mark.parametrize(
    "select, where, expected",
    [
        (
            "ticket, count(r_filtered.return_quantity) as c",
            "",
            [(100, 1), (101, 1), (102, 0)],
        ),
        (
            "ticket, count(r_filtered.return_quantity) as c",
            "where year = 2001",
            [(100, 1), (101, 1)],
        ),
        (
            "ticket, r_filtered.return_quantity",
            "",
            [(100, 2), (101, 3), (102, None)],
        ),
        (
            "ticket, r_filtered.r_ticket, r_filtered.return_quantity",
            "",
            [(100, 100, 2), (101, 101, 3), (102, 102, None)],
        ),
    ],
)
def test_union_join_rowset_keeps_anchor_only_keys(select, where, expected):
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text(_COMPOSITE_UNION_JOIN_STDDEV_FIXTURE)
    query = f"""{where}
select {select}
union join ticket = r_filtered.r_ticket
order by ticket asc;"""
    oracle = query.replace("r_filtered.return_quantity", "return_quantity").replace(
        "r_filtered.r_ticket", "r_ticket"
    )
    results = [tuple(r) for r in executor.execute_text(query)[-1].fetchall()]
    assert results == expected
    assert [tuple(r) for r in executor.execute_text(oracle)[-1].fetchall()] == expected


def test_union_join_anchor_where_drops_rowset_only_keys():
    """`year` lives on the anchor, so a return with no sale has none and the
    WHERE drops it, even with the rowset's handle projected beside `ticket`."""
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text(
        _COMPOSITE_UNION_JOIN_STDDEV_FIXTURE.replace(
            "select 1 as ri, 101 as rt, 2 as rd, 3 as rq",
            "select 1 as ri, 101 as rt, 2 as rd, 3 as rq union all\n"
            "select 5 as ri, 104 as rt, 1 as rd, 4 as rq",
        )
    )
    query = """where year = 2001
select ticket, r_filtered.r_ticket, r_filtered.return_quantity
union join ticket = r_filtered.r_ticket
order by ticket asc;"""
    results = [tuple(r) for r in executor.execute_text(query)[-1].fetchall()]
    assert results == [(100, 100, 2), (101, 101, 3)]


# 103: a 2001 sale with no return. 104: a return with no sale.
_ANCHOR_WHERE_FIXTURE = _COMPOSITE_UNION_JOIN_STDDEV_FIXTURE.replace(
    "select 3 as i, 102 as t, 2 as s, 2 as d, 13 as q",
    "select 3 as i, 102 as t, 2 as s, 2 as d, 13 as q union all\n"
    "select 4 as i, 103 as t, 1 as s, 1 as d, 17 as q",
).replace(
    "select 1 as ri, 101 as rt, 2 as rd, 3 as rq",
    "select 1 as ri, 101 as rt, 2 as rd, 3 as rq union all\n"
    "select 5 as ri, 104 as rt, 1 as rd, 4 as rq",
)


@pytest.mark.parametrize(
    "where, select, expected",
    [
        ("year = 2001", "r_filtered.return_quantity", [(2,), (3,), (None,)]),
        ("store_id = 1", "r_filtered.return_quantity", [(2,), (None,)]),
        ("year = 2001", "count(r_filtered.return_quantity) as c", [(2,)]),
        (
            "year = 2001",
            "ticket, count(r_filtered.return_quantity) as c",
            [(100, 1), (101, 1), (103, 0)],
        ),
        (
            "year = 2001",
            "ticket, r_filtered.r_ticket",
            [(100, 100), (101, 101), (103, 103)],
        ),
        (
            "r_filtered.r_ticket in (ticket ? year = 2001)",
            "r_filtered.r_ticket, ticket",
            [(100, 100), (101, 101)],
        ),
    ],
)
def test_union_join_anchor_where_precedes_the_rowset_pairing(where, select, expected):
    """An anchor-side WHERE sources its columns through the anchor's fact and
    pairs with the rowset on the declared key, before any aggregate: the rows
    match the same statement over the base concepts."""
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text(_ANCHOR_WHERE_FIXTURE)
    query = f"where {where} select {select} union join ticket = r_filtered.r_ticket;"
    oracle = query.replace("r_filtered.return_quantity", "return_quantity").replace(
        "r_filtered.r_ticket", "r_ticket"
    )
    for statement in (query, oracle):
        rows = executor.execute_text(statement)[-1].fetchall()
        assert sorted((tuple(r) for r in rows), key=str) == expected, statement


_ROWSET_DERIVED_SEGMENT_FIXTURE = """
key sale_id int;
property sale_id.cust_id int;
property sale_id.price float;

datasource sales (
    sale_id: sale_id,
    cust_id: cust_id,
    price: price,
)
grain (sale_id)
query '''
select 1 as sale_id, 1 as cust_id, 20.0 as price union all
select 2, 1, 30.0 union all
select 3, 2, 25.0 union all
select 4, 2, 30.0 union all
select 5, 3, 20.0 union all
select 6, 3, 25.0 union all
select 7, 4, 60.0 union all
select 8, 4, 40.0 union all
select 9, 5, 55.0 union all
select 10, 5, 50.0
''';

rowset cust_revenue <- select
    cust_id as rev_cust_id,
    sum(price) as revenue,
;

auto segment <- round(cust_revenue.revenue / 50, 0)::int;
"""


def test_concept_derived_from_rowset_output_groups_at_rowset_grain():
    # tpc_ds q54's shape, reduced: a top-level `auto` derived from a rowset
    # output, then counted BY that derivation. Concept declarations build during
    # BIND, before rowset statements hydrate, so `cust_revenue.revenue` used to
    # bind an UNKNOWN forward placeholder. The planner then could not see that
    # `segment` lives at the rowset's per-customer grain: it built `segment` in
    # its own node, counted customers with no GROUP BY (one global count), and
    # cross-joined the two (`on 1=1`) — reporting the TOTAL customer count
    # against every segment. q54 could not catch it because its fixture yields a
    # single segment holding a single customer, where the two counts coincide.
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text(_ROWSET_DERIVED_SEGMENT_FIXTURE)
    assert executor.environment.concepts["segment"].datatype == DataType.INTEGER
    query = """
select
    segment,
    count(cust_revenue.rev_cust_id) as num_customers,
    segment * 50 as segment_base,
order by segment asc
;
"""
    results = [tuple(r) for r in executor.execute_text(query)[0].fetchall()]
    # Customers 1-3 sum to 50/55/45 (segment 1); customers 4-5 to 100/105 (segment 2).
    assert results == [(1, 3, 50), (2, 2, 100)]


def test_a_having_looks_its_feeder_up_on_the_feeder_grain(monkeypatch):
    from trilogy.core.processing.v4_node_generators import condition_sources

    plans = []
    inject = condition_sources.inject_condition_at_node

    def record(*args, **kwargs):
        plans.append(kwargs.get("planned_pairs"))
        return inject(*args, **kwargs)

    monkeypatch.setattr(condition_sources, "inject_condition_at_node", record)
    test_top_n_rank_filter_over_inline_aggregate_in_rowset()
    planned = [plan for plan in plans if plan is not None]
    assert planned and all(plan.permitted == {"local.state"} for plan in planned)


_UNION_TYPE_SCHEMA = """key id int; property id.name string;
datasource t (id: id, name: name) grain (id) address t;
"""


@pytest.mark.parametrize(
    "query,match",
    [
        (
            "with c as union((select id as k), (select name as k)) -> (k); select c.k;",
            "Datatypes do not align for union output",
        ),
        (
            "with c as union((select id as k), (select id as k)) -> (k date); select c.k;",
            "declared as DATE but arms produce incompatible types",
        ),
    ],
)
def test_tvf_union_rejects_misaligned_datatypes(query: str, match: str):
    executor = Dialects.DUCK_DB.default_executor()
    with pytest.raises(InvalidSyntaxException, match=match):
        executor.generate_sql(_UNION_TYPE_SCHEMA + query)
