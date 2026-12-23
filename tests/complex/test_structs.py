import pytest

from trilogy import Dialects
from trilogy.core.enums import JoinType
from trilogy.core.exceptions import InvalidSyntaxException
from trilogy.core.models.core import DataType, StructType


def test_anon_struct():
    executor = Dialects.DUCK_DB.default_executor()
    executor.parse_text("""

key wrapper struct<a:int,b:int>;

datasource struct_array (
    wrapper
)
grain (wrapper)
query '''                    
select {a: 1, b: 2} as wrapper union all select {a: 3, b: 4}
'''
;
""")
    results = executor.execute_text("""
select 
    sum(wrapper.a) as a;
""")[0].fetchall()

    assert len(results) == 1
    assert results[0].a == 4, results[0].a


def test_lambda_access():
    executor = Dialects.DUCK_DB.default_executor()
    executor.parse_text("""

key wrapper struct<a:int,b:int>;

datasource struct_array (
    wrapper
)
grain (wrapper)
query '''                    
select {a: 1, b: 2} as wrapper union all select {a: 3, b: 4}
'''
;
""")
    results = executor.execute_text("""
def get_a(x)-> x.a; 
select 
    sum(@get_a(wrapper)) as a;
""")[0].fetchall()

    assert len(results) == 1
    assert results[0].a == 4, results[0].a


def test_flattening():
    executor = Dialects.DUCK_DB.default_executor()
    executor.parse_text("""

key wrapper struct<a:int,b:int>;

auto flat_a <- wrapper.a;

datasource struct_array (
    wrapper
)
grain (wrapper)
query '''                    
select {a: 1, b: 2} as wrapper union all select {a: 3, b: 4}
'''
;
""")
    results = executor.execute_text("""
select flat_a
order by flat_a asc;
""")[0].fetchall()

    assert len(results) == 2
    assert results[0].flat_a == 1, results[0].flat_a


def test_array_struct_lambda():
    executor = Dialects.DUCK_DB.default_executor()
    rows = executor.execute_text("""


key array_struct list<struct<a:int,b:int>>;

auto unnest_array<-unnest(array_struct);
                                    
datasource struct_array (
    array_struct: array_struct
)
grain (array_struct)
query '''                    
select [{a: 1, b: 2}, {a: 3, b: 4}] as array_struct
'''
;

def get_a(xz)-> getattr(xz,'a');          
def get_a2(x2)-> x2.a;       
SELECT
  array_sum(array_transform(array_struct,@get_a)) as total_a,
   @get_a(struct(1->a, 2->b)) as a2,
   @get_a2(struct(1->a, 2->b)) as a22
;
    
  """)[-1].fetchall()
    assert len(rows) == 1
    assert executor.environment.concepts["a2"].datatype == DataType.INTEGER
    assert executor.environment.concepts["a22"].datatype == DataType.INTEGER
    assert rows[0].total_a == 4, rows[0].total_a


def test_struct_in_array_parsing():
    executor = Dialects.DUCK_DB.default_executor()
    results = executor.parse_text("""

key a int;
key b int;
key array_struct list<struct<a,b>>;

auto unnest_array<-unnest(array_struct);
                                    
datasource struct_array (
    array_struct: array_struct
)
grain (array_struct)
query '''                    
select [{a: 1, b: 2}, {a: 3, b: 4}] as array_struct
'''
;
                          
SELECT
    unnest_array.a,
    unnest_array.b,
;
    
                                    """)
    assert isinstance(
        executor.environment.concepts["unnest_array"].datatype, StructType
    )

    for val in ["a", "b"]:
        assert (
            f"unnest_array.{val}",
            f"local.{val}",
            JoinType.EQUAL,
        ) in executor.environment.merges
        assert f"unnest_array.{val}" in executor.environment.concepts
        assert f"unnest_array.{val}" not in executor.environment.alias_origin_lookup

    # for x in results[-1].output_columns:
    #     assert len(list(x.pseudonyms)) == 1, x.pseudonyms
    results = executor.execute_text("""

key a int;
key b int;
key array_struct list<struct<a,b>>;

auto unnest_array<-unnest(array_struct);

datasource struct_array (
    array_struct: array_struct
)
grain (array_struct)
query '''                    
select [{a: 1, b: 2}, {a: 3, b: 4}] as array_struct
'''
;
                          

SELECT
    unnest_array.a,
    unnest_array.b,
order by
    unnest_array.a asc
;
                          """)
    rows = results[-1].fetchall()
    assert len(rows) == 2, rows
    assert rows[0].unnest_array_b == 2


def test_struct_in_array_concept_parsing():
    executor = Dialects.DUCK_DB.default_executor()
    results = executor.parse_text("""

key a int;
key b int;
key wrapper struct<a,b>;
key array_struct list<wrapper>;

auto unnest_array<-unnest(array_struct);
                                    
datasource struct_array (
    array_struct: array_struct
)
grain (array_struct)
query '''                    
select [{a: 1, b: 2}, {a: 3, b: 4}] as array_struct
'''
;
                          
SELECT
    unnest_array
;
    
                                    """)
    assert isinstance(
        executor.environment.concepts["unnest_array"].datatype, StructType
    )

    for val in ["a", "b"]:
        assert (
            f"wrapper.{val}",
            f"local.{val}",
            JoinType.EQUAL,
        ) in executor.environment.merges
        assert (
            f"unnest_array.{val}",
            f"local.{val}",
            JoinType.EQUAL,
        ) in executor.environment.merges
        assert f"unnest_array.{val}" in executor.environment.concepts
        assert f"unnest_array.{val}" not in executor.environment.alias_origin_lookup

    results = executor.execute_text("""
key a int;
key b int;
key wrapper struct<a,b>;
key array_struct list<wrapper>;

auto unnest_array<-unnest(array_struct);
                                    
datasource struct_array (
    array_struct: array_struct
)
grain (array_struct)
query '''                    
select [{a: 1, b: 2}, {a: 3, b: 4}] as array_struct
'''
;
                          
SELECT
    unnest_array
order by
    unnest_array asc
;
                          """)
    rows = results[-1].fetchall()
    assert len(rows) == 2, rows
    assert rows[0].unnest_array["b"] == 2


def test_struct_in_array_item_access():
    executor = Dialects.DUCK_DB.default_executor()

    results = executor.execute_text("""
key a int;
key b int;
key wrapper struct<a,b>;
key array_struct list<wrapper>;

auto unnest_array<-unnest(array_struct);
merge unnest_array into wrapper;
                                    
datasource struct_array (
    array_struct: array_struct
)
grain (array_struct)
query '''                    
select [{a: 1, b: 2}, {a: 3, b: 4}] as array_struct
'''
;
                          
SELECT
    wrapper.a,
    b
order by
    wrapper.a asc
    ;
                          """)
    rows = results[-1].fetchall()
    assert len(rows) == 2, rows
    assert rows[0].wrapper_a == 1


@pytest.mark.parametrize(
    "select,expected",
    [
        ("select st.a + 1 as x;", [(2,)]),
        ("select abs(st.a) as x;", [(1,)]),
        ("select st.a, st.a + 1 as x;", [(1, 2)]),
        ("select st.a + st.b as x, st.b;", [(3, 2)]),
        ("where st.a = 1 select st.a + 1 as x;", [(2,)]),
        ("where st.a = 2 select st.a + 1 as x;", []),
        (
            "auto y <- unnest([1, 2]); select y, y + st.a as z, st.a + 1 as x order by y asc;",
            [(1, 2, 2), (2, 3, 2)],
        ),
    ],
)
def test_constant_struct_field_in_expression(select: str, expected: list[tuple]):
    executor = Dialects.DUCK_DB.default_executor()
    results = executor.execute_text(f"const st <- struct(1 -> a, 2 -> b); {select}")
    assert [tuple(row) for row in results[-1].fetchall()] == expected


@pytest.mark.parametrize(
    "script,expected",
    [
        ("select st.a.c;", [(1,)]),
        ("select st.a.c + 1 as x;", [(2,)]),
        ("where st.a.c = 1 select st.a.c + st.b as x;", [(3,)]),
        ("where st.a.c = 2 select st.a.c + st.b as x;", []),
        ("select st as q having q.a.c = 2;", []),
        ("def f(z) -> z.a.c + 1; select @f(st) as x;", [(2,)]),
        ("const t <- struct(struct(5 -> c) -> a); select st.a.c, t.a.c;", [(1, 5)]),
        ("const a <- struct(9 -> c); select st.a.c, a.c;", [(1, 9)]),
        (
            "const i <- struct(7 -> d); const t <- struct(i -> a); select t.a.d + 1 as x;",
            [(8,)],
        ),
        (
            "const t <- struct(struct(struct(7 -> e) -> d) -> c); select t.c.d.e + 1 as x;",
            [(8,)],
        ),
    ],
)
def test_nested_struct_field(script: str, expected: list[tuple]):
    executor = Dialects.DUCK_DB.default_executor()
    results = executor.execute_text(
        f"const st <- struct(struct(1 -> c) -> a, 2 -> b); {script}"
    )
    assert [tuple(row) for row in results[-1].fetchall()] == expected


def test_nested_struct_field_from_datasource():
    executor = Dialects.DUCK_DB.default_executor()
    results = executor.execute_text("""
key c int;
key inn struct<c>;
key s struct<inn>;
datasource d (s: s) grain (s)
query '''select {'inn': {'c': 4}} s union all select {'inn': {'c': 6}}''';
select s.inn.c + 1 as x order by x asc;
""")
    assert [tuple(row) for row in results[-1].fetchall()] == [(5,), (7,)]


STRUCT_ROWS = """
key k int;
key c int;
key b int;
key inn struct<c>;
key s struct<inn, b>;
property k.p struct<inn, b>;
datasource d (k: k, s: s, p: p) grain (k)
query '''
select 1 k, {'inn' : {'c' : 4}, 'b' : 1} s, {'inn' : {'c' : 8}, 'b' : 1} p
union all
select 2, {'inn' : {'c' : 3}, 'b' : 2}, {'inn' : {'c' : 9}, 'b' : 0}
''';
"""


@pytest.mark.parametrize(
    "select,expected",
    [
        ("select s order by s.b desc;", [2, 1]),
        ("select s as q order by q.b desc;", [2, 1]),
        ("select s as q order by q.inn.c asc;", [2, 1]),
        ("select s as q order by s.inn.c asc;", [2, 1]),
        ("select s as q order by abs(q.b) desc limit 1;", [2]),
        ("select s as q, count(k) as n order by q.b desc, n asc;", [2, 1]),
        ("with r as select s as q; select r.q order by r.q.b desc;", [2, 1]),
    ],
)
def test_order_by_projected_struct_field(select: str, expected: list[int]):
    executor = Dialects.DUCK_DB.default_executor()
    rows = executor.execute_text(STRUCT_ROWS + select)[-1].fetchall()
    assert [row[0]["b"] for row in rows] == expected


def test_order_by_struct_property_field():
    executor = Dialects.DUCK_DB.default_executor()
    rows = executor.execute_text(STRUCT_ROWS + "select k, p order by p.b asc;")[-1]
    assert [row.k for row in rows.fetchall()] == [2, 1]


def test_order_by_constant_struct_field():
    executor = Dialects.DUCK_DB.default_executor()
    rows = executor.execute_text(
        "const st <- struct(struct(1 -> c) -> a); select st as q order by q.a.c asc;"
    )[-1].fetchall()
    assert [row.q for row in rows] == [{"a": {"c": 1}}]


@pytest.mark.parametrize(
    "select",
    ["select k order by p.b asc;", "select s as q, p as r order by b asc;"],
)
def test_order_by_unprojected_struct_field_rejected(select: str):
    executor = Dialects.DUCK_DB.default_executor()
    with pytest.raises(InvalidSyntaxException, match="not in the SELECT projection"):
        executor.execute_text(STRUCT_ROWS + select)
