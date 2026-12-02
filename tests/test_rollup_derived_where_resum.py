import pytest

from trilogy import Dialects, Environment

# #1179: a WHERE on a concept derived from a summary's finer key filters the
# summary's rows before its partials are re-summed, as it does the base rows.
MODEL = """
key city string;
key species string;
key tree_id int;
auto country <- substring(city, 1, 2);
auto rollup_tree_count <- count(tree_id);
datasource trees (tree_id, city, species) grain (tree_id)
query '''select * from (values (1, 'USA', 'Acer'), (2, 'USA', 'Acer'),
(3, 'GBX', 'Acer'), (4, 'GBX', 'Acer'), (5, 'GBX', 'Acer'), (6, 'GBX', 'Acer'),
(7, 'USB', 'Quercus')) t(tree_id, city, species)''';
"""

SUMMARY = """
datasource rollup (city, species, rollup_tree_count) grain (city, species)
query '''select * from (values ('USA', 'Acer', 2), ('GBX', 'Acer', 4),
('USB', 'Quercus', 1)) t(city, species, rollup_tree_count)''';
"""

WHERES = ["country = 'US'", "substring(city, 1, 2) = 'US'"]
EXPECTED = {
    (0, False): 2,
    (1, False): 1,
    (3, False): 0,
    (0, True): 2,
    (1, True): 1,
    (3, True): 1,
}


def answer(model: str, query: str) -> tuple[str, list]:
    env = Environment()
    env.parse(model)
    executor = Dialects.DUCK_DB.default_executor(environment=env)
    sql = executor.generate_sql(query)[-1]
    return sql, executor.execute_raw_sql(sql).fetchall()


@pytest.mark.parametrize("where", WHERES)
@pytest.mark.parametrize("widened", [False, True])
@pytest.mark.parametrize("threshold", [0, 1, 3])
def test_summary_filtered_count_under_derived_where(
    where: str, widened: bool, threshold: int
):
    if widened:
        where = f"{where} or city = 'GBX'"
    query = (
        f"SELECT count(species ? count(tree_id) by species > {threshold}) as u "
        f"WHERE {where};"
    )
    sql, rows = answer(MODEL + SUMMARY, query)
    assert '"rollup"' in sql
    assert rows == answer(MODEL, query)[1] == [(EXPECTED[threshold, widened],)]


@pytest.mark.parametrize("where", WHERES)
def test_summary_filter_under_derived_where(where: str):
    query = f"SELECT species ? count(tree_id) by species > 1 as f WHERE {where};"
    sql, rows = answer(MODEL + SUMMARY, query)
    assert '"rollup"' in sql
    assert rows == answer(MODEL, query)[1] == [("Acer",)]


DIMENSION = """
property city.region string;
auto region_code <- substring(region, 1, 1);
datasource cities (city, region) grain (city)
query '''select * from (values ('USA', 'East'), ('USB', 'West'), ('GBX', 'Europe'))
t(city, region)''';
"""


@pytest.mark.parametrize(
    "where,expected",
    [("region = 'East'", [("Acer", 2)]), ("region_code = 'E'", [("Acer", 6)])],
)
def test_summary_joins_a_where_column_it_cannot_compute(where: str, expected: list):
    query = f"SELECT species, count(tree_id) as c WHERE {where};"
    sql, rows = answer(MODEL + DIMENSION + SUMMARY, query)
    assert '"rollup"' in sql
    assert rows == answer(MODEL + DIMENSION, query)[1] == expected
