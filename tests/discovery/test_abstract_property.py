from datetime import datetime

from trilogy import Dialects
from trilogy.core.constants import ALL_ROWS_CONCEPT, INTERNAL_NAMESPACE
from trilogy.core.enums import Granularity, Purpose
from trilogy.core.models.author.concept import Grain

SETUP = """
key order_id int;
property order_id.amount float;
property <*>.last_updated datetime;

datasource orders (
    order_id: order_id,
    amount: amount,
)
grain (order_id)
query '''
select 1 as order_id, 100.0 as amount
union all
select 2, 200.0
''';

datasource metadata (
    last_updated
)
query '''
select DATETIME '2024-01-15 00:00:00' as last_updated
''';
"""


def test_abstract_property_parsing():
    exec = Dialects.DUCK_DB.default_executor()
    exec.parse_text(SETUP)

    env = exec.environment
    concept = env.concepts["last_updated"]
    assert concept.purpose == Purpose.PROPERTY
    assert concept.granularity == Granularity.SINGLE_ROW
    assert concept.grain == Grain(
        components={f"{INTERNAL_NAMESPACE}.{ALL_ROWS_CONCEPT}"}
    )


def test_basic_over_grainless_aggregates_is_single_row():
    """A BASIC concept that inlines grand-total aggregates (`sum(x)/greatest(count(k),1)`)
    has an abstract (grand-total) grain and must be Granularity.SINGLE_ROW. Its
    `concept_arguments` flatten through the aggregates to the raw leaf columns
    (MULTI_ROW), so the "all args single-row" check fails; single-row-ness must be
    read off the abstract grain instead. If mis-tagged MULTI_ROW it is treated as a
    finer dimension in the HAVING promotion gate and silently misrouted."""
    exec = Dialects.DUCK_DB.default_executor()
    exec.parse_text("""
key order_id int;
property order_id.amount float;
datasource orders (order_id: order_id, amount: amount)
grain (order_id)
query '''select 1 as order_id, 100.0 as amount union all select 2, 200.0''';

auto gavg <- sum(amount) / greatest(count(order_id), 1);
auto gsum2 <- sum(amount) + sum(amount);
""")
    for name in ("gavg", "gsum2"):
        concept = exec.environment.concepts[name]
        assert concept.grain.abstract, (name, concept.grain.components)
        assert concept.granularity == Granularity.SINGLE_ROW, (
            name,
            concept.granularity,
        )


def test_abstract_property_sql_generation():
    exec = Dialects.DUCK_DB.default_executor()
    exec.parse_text(SETUP)
    built = exec.environment.materialize_for_select()
    assert "local.last_updated" in built.materialized_concepts
    materialized = built.concepts["local.last_updated"]
    assert materialized.keys == {
        f"{INTERNAL_NAMESPACE}.{ALL_ROWS_CONCEPT}",
    }, materialized.keys
    assert materialized.grain.abstract, materialized
    assert materialized.granularity == Granularity.SINGLE_ROW, materialized

    generated = exec.generate_sql("""
SELECT
    order_id,
    last_updated
ORDER BY order_id
;
""")[-1]
    assert "orders" in generated, generated
    assert "metadata" in generated, generated


def test_abstract_property_execution():
    exec = Dialects.DUCK_DB.default_executor()
    exec.parse_text(SETUP)

    results = exec.execute_text("""
SELECT
    order_id,
    last_updated
ORDER BY order_id
;
""")[0].fetchall()

    assert len(results) == 2
    assert results[0][0] == 1
    assert results[1][0] == 2
    # both rows share the single last_updated value
    assert results[0][1] == results[1][1]
    assert isinstance(results[0][1], datetime)


GATED_SETUP = SETUP + """
key region_id int;
property region_id.region string;

datasource regions (region_id: region_id, region: region)
query '''select 1 as region_id, 'A' as region union all select 2, 'B' ''';
"""


def test_abstract_property_aggregate_under_disconnected_where():
    exec = Dialects.DUCK_DB.default_executor()
    exec.parse_text(GATED_SETUP)
    results = exec.execute_text("""
SELECT max(last_updated) -> latest, count(last_updated) -> n
where region = 'A';
""")
    assert results[-1].fetchall() == [(datetime(2024, 1, 15), 1)]


def test_derived_abstract_scalar_aggregate_under_disconnected_where():
    exec = Dialects.DUCK_DB.default_executor()
    exec.parse_text(GATED_SETUP + """
const fallback <- '2024-01-01'::datetime;
auto lu2 <- greatest(last_updated, last_updated);
auto lu3 <- coalesce(greatest(lu2, lu2), fallback);
""")
    results = exec.execute_text("SELECT max(lu3) -> latest where region = 'A';")
    assert results[-1].fetchall() == [(datetime(2024, 1, 15),)]


SNAPSHOT_MODEL = """
property <*>.snap datetime;
key route_id string;
key trip_id string;

key schedule_id string;
property schedule_id.event_time datetime;
property schedule_id.gap_minutes int;
auto route_sched <- avg(gap_minutes ? event_time between snap and cast(date_add(snap, minute, 60) as datetime)) by route_id;

datasource schedules (id: schedule_id, route_id: ?route_id, trip_id: ?trip_id, event_time: event_time, gap_minutes: gap_minutes, snap: snap)
grain (schedule_id)
query '''select *, timestamp '2026-01-01 10:00' as snap from (values
  ('s1', 'Red', 'T1', timestamp '2026-01-01 10:05', null),
  ('s2', 'Red', 'T2', timestamp '2026-01-01 10:15', 10),
  ('s3', 'Red', 'T3', timestamp '2026-01-01 10:35', 20),
  ('s4', 'Blue', 'T4', timestamp '2026-01-01 10:20', 30)
) as t(id, route_id, trip_id, event_time, gap_minutes)''';

key prediction_id string;
auto route_predictions <- count(prediction_id) by route_id;

datasource predictions (id: prediction_id, route_id: ?route_id, trip_id: ?trip_id, snap: snap)
grain (prediction_id)
query '''select 'p1' as id, 'Red' as route_id, 'T2' as trip_id, timestamp '2026-01-01 10:00' as snap''';
"""


def test_fixed_grain_aggregate_reads_abstract_property_off_its_own_rows():
    """`route_sched`'s filter reads `snap`, which both tables bind. Selected
    beside `route_predictions`, the aggregate's input must still be the
    schedules alone, never joined to the predictions on the keys they share."""
    executor = Dialects.DUCK_DB.default_executor()
    executor.parse_text(SNAPSHOT_MODEL)
    alone = executor.execute_text(
        "select route_id, route_sched order by route_id asc;"
    )[-1].fetchall()
    assert alone == [("Blue", 30.0), ("Red", 15.0)]
    beside = executor.execute_text(
        "select route_id, route_predictions, route_sched order by route_id asc;"
    )[-1].fetchall()
    assert beside == [("Blue", 0, 30.0), ("Red", 1, 15.0)]
    sql = executor.generate_sql("select route_id, route_predictions, route_sched;")[-1]
    assert "INNER JOIN" not in sql


PARTIAL_BINDER_MODEL = """
property <*>.snap datetime;
key route_id string;
key stop_id string;

key prediction_id string;
datasource predictions (id: prediction_id, route_id: ?route_id, stop_id: ~?stop_id, snap: snap)
grain (prediction_id)
query '''select 'p1' as id, 'Red' as route_id, 'A' as stop_id, timestamp '2026-01-01 10:00' as snap''';
auto route_pred <- count(prediction_id) by route_id;

key schedule_id string;
property schedule_id.event_time datetime;
auto prior_event_time <- lag(event_time, 1) over (partition by route_id, stop_id order by event_time asc, schedule_id asc);
auto gap_minutes <- date_diff(prior_event_time, event_time, minute);
auto next_hour_gap <- case when event_time between snap and cast(date_add(snap, minute, 60) as datetime) then gap_minutes else null end;
auto route_sched <- avg(next_hour_gap) by route_id;

root datasource schedules (id: schedule_id, route_id: ?route_id, stop_id: ~?stop_id, event_time: event_time)
grain (schedule_id)
query '''select * from (values
  ('s1', 'Red', 'A', timestamp '2026-01-01 10:15'),
  ('s2', 'Red', 'A', timestamp '2026-01-01 11:00'),
  ('s3', 'Red', 'B', timestamp '2026-01-01 09:00'),
  ('s4', 'Red', 'B', timestamp '2026-01-01 10:19')
) as t(id, route_id, stop_id, event_time)''';

key alert_id string;
datasource alerts (alert_id: alert_id, route_id: ~?route_id, snap: snap)
grain (alert_id)
query '''select 'a1' as alert_id, 'Red' as route_id, timestamp '2026-01-01 10:00' as snap''';
"""


def test_abstract_property_is_never_a_join_key_between_its_binders():
    """Schedules bind no `snap`; stop B's rows have no prediction, so a `snap`
    threaded through predictions to alerts on `snap = snap` is NULL there and
    `avg` drops them. One value for every row is cross joined instead."""
    executor = Dialects.DUCK_DB.default_executor()
    executor.parse_text(PARTIAL_BINDER_MODEL)
    for query, expected in [
        ("select route_id, route_sched;", [("Red", 62.0)]),
        ("select alert_id, route_id, route_sched;", [("a1", "Red", 62.0)]),
        (
            "select alert_id, route_id, route_sched, route_pred;",
            [("a1", "Red", 62.0, 1)],
        ),
    ]:
        assert executor.execute_text(query)[-1].fetchall() == expected, query
