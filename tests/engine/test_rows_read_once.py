"""A column or a row a plan already holds is not joined back to it."""

import pytest

from trilogy import Dialects

MODEL = """
key species string;
property species.tree_form string;
key tree_id string;
property tree_id.city string;
property tree_id.tag string;
property tree_id.height int;
property <*>.fun int;
property <*>.gone int;

datasource enrichment (species: species, tree_form: ?tree_form)
grain (species)
query '''select * from (values ('Acer','broad'),('Tilia','broad'),
    ('Pinus','conifer'),('Ulmus',null)) as t(species, tree_form)''';

datasource trees (tree_id: tree_id, city: city, species: species, tag: tag, height: height)
grain (tree_id)
query '''select * from (values ('a1','A','Acer','x',3),('a2','A','Acer','y',4),
    ('a3','A','Tilia','x',5),('b1','B','Acer','x',2),('b2','B','Pinus','x',6),
    ('b3','B','Ulmus','y',1)) as t(tree_id, city, species, tag, height)''';

datasource scalars (fun: fun, gone: gone)
query '''select 1 as fun, 2 as gone''';
"""


@pytest.mark.parametrize(
    "query,joins,expected",
    [
        pytest.param(
            """select city, species, tree_form, count(tree_id) as n
            where sum(height) by city, tree_form != 6;""",
            2,
            [
                ("A", "Acer", "broad", 2),
                ("A", "Tilia", "broad", 1),
                ("B", "Acer", "broad", 1),
                ("B", "Ulmus", None, 1),
            ],
            id="a_grouping_shows_the_column_its_where_read",
        ),
        pytest.param(
            """select species, count(tree_id) by * as t,
                count_distinct(tag) by tree_form / (count(tree_id) + 1) as r;""",
            2,
            [
                ("Acer", 6, 0.5),
                ("Pinus", 6, 0.5),
                ("Tilia", 6, 1.0),
                ("Ulmus", 6, 0.5),
            ],
            id="a_grouping_holds_the_key_of_a_coarser_one",
        ),
        pytest.param(
            """where rank tree_id order by height desc <= 4
            then where count(tree_id) by city > 1
            select city, sum(height) as total;""",
            1,
            [("A", 12)],
            id="a_window_takes_the_rows_its_siblings_pair_on",
        ),
        pytest.param(
            """select species, count(tree_id) as n, count_distinct(tag) by * as t
            where not (sum(height) by city, tree_form = 6 and fun > gone);""",
            2,
            [("Acer", 3, 2), ("Pinus", 1, 2), ("Tilia", 1, 2), ("Ulmus", 1, 2)],
            id="one_row_is_not_grouped_again",
        ),
        pytest.param(
            """select tree_id, species, tag as label,
                sum(height ? height is not null) as v
            where count(tree_id) by city, tree_form > 1;""",
            2,
            [
                ("a1", "Acer", "x", 3),
                ("a2", "Acer", "y", 4),
                ("a3", "Tilia", "x", 5),
            ],
            id="a_projection_takes_the_columns_of_the_rows_it_reads",
        ),
        pytest.param(
            """select tree_id, tag as label, sum(height ? height is not null) as v
            where count(tree_id) by city, tree_form > 1;""",
            2,
            [("a1", "x", 3), ("a2", "y", 4), ("a3", "x", 5)],
            id="a_join_takes_the_columns_projected_off_its_scan",
        ),
        pytest.param(
            """select tree_id, sum(height) by city, tree_form as v
            where max(height) by species - sum(height) by city, tree_form < 0
            having count(tree_id) by species >= 2;""",
            7,
            [("a1", 12), ("a2", 12)],
            id="a_total_pairs_on_the_key_the_rows_determine",
        ),
    ],
)
def test_held_rows_are_not_joined_back(
    query: str, joins: int, expected: list[tuple]
) -> None:
    executor = Dialects.DUCK_DB.default_executor()
    executor.parse_text(MODEL)
    sql = executor.generate_sql(query)[-1]
    rows = [tuple(row) for row in executor.execute_text(query)[-1].fetchall()]
    assert sorted(rows, key=str) == sorted(expected, key=str)
    assert sql.count("JOIN ") - sql.count("on 1=1") == joins, sql
