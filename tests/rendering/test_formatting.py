"""Round-trip formatting tests for the renderer.

The renderer is also Trilogy's formatter — `trilogy fmt` parses a script and
writes it back through `Renderer.render_statement_string`. These tests lock in:

* line-length-aware wrapping for long boolean conditions
* statement spacing rules (tight runs of imports / declarations, blank lines
  between blocks like `WHERE ... SELECT`)
* idempotent round-trips on representative TPC-DS queries
"""

from dataclasses import replace
from pathlib import Path

import pytest

from trilogy.core.enums import Purpose
from trilogy.core.models.author.conditions import NegatedConditional
from trilogy.core.models.environment.environment import Environment
from trilogy.core.models.environment.imports import EnvironmentConfig
from trilogy.core.statements.author import ConceptDerivationStatement
from trilogy.parsing.render import DEFAULT_MAX_LINE_LENGTH, Renderer
from trilogy.scripts.fmt import render_file

TPCDS_DIR = Path(__file__).resolve().parents[1] / "modeling" / "tpc_ds_duckdb"

# Queries that parse + render + reparse + render stably with the default
# renderer settings. Locked-in to catch regressions on either formatting or
# statement spacing. The full list is large; we sample a cross-section that
# exercises WHERE/HAVING wrapping, multi-select align clauses, CASE blocks,
# rowsets, comments, and function declarations.
TPCDS_ROUND_TRIP_QUERIES = [
    "query01.preql",
    "query03.preql",
    "query06.preql",
    "query07.preql",
    "query10.preql",
    "query13.preql",
    "query18.preql",
    "query22.preql",
    "query33.preql",
    "query46.preql",
    "query55.preql",
    "query66.preql",
    "query82.preql",
    "query96.preql",
]


@pytest.mark.parametrize("query_name", TPCDS_ROUND_TRIP_QUERIES)
def test_tpcds_round_trip(query_name: str):
    path = TPCDS_DIR / query_name
    env = Environment(working_path=path.parent)
    _, queries = env.parse(path.read_text())
    rendered = Renderer().render_statement_string(queries)

    env2 = Environment(working_path=path.parent)
    _, queries2 = env2.parse(rendered)
    rendered2 = Renderer().render_statement_string(queries2)

    assert rendered == rendered2, (
        f"Round-trip not stable for {query_name}\n"
        f"--- first ---\n{rendered}\n--- second ---\n{rendered2}"
    )


ACCESS_MODEL = """
const mp <- {'a': 1};
const numbered <- {1: 'x'};
const st <- struct(1 -> a);
const nested <- {'a': struct(2 -> b)};
"""


def test_default_max_line_length_is_100():
    assert DEFAULT_MAX_LINE_LENGTH == 100
    assert Renderer().max_line_length == 100


def test_long_where_clause_wraps():
    """Long WHERE conditionals are broken across lines on top-level operator."""
    env = Environment()
    _, queries = env.parse("""
key id int;
property id.gender string;
property id.education string;
property id.marital string;
property id.year int;

datasource users (
    id: id,
    g: gender,
    e: education,
    m: marital,
    y: year
)
grain (id)
address memory.users;

WHERE
    gender = 'M' and marital = 'S' and education = 'College' and year = 2000
SELECT
    id;
""")
    rendered = Renderer().to_string(queries[-1])
    expected = """where
    gender = 'M' and marital = 'S' and education = 'College' and year = 2000
select
    id,
;"""
    assert rendered == expected, rendered


def test_very_long_where_clause_wraps_with_default_limit():
    """At default 100-char limit, a long AND chain breaks one part per line."""
    env = Environment()
    _, queries = env.parse("""
key id int;
property id.col_one string;
property id.col_two string;
property id.col_three string;
property id.col_four string;
property id.col_five string;

datasource d (id: id, a: col_one, b: col_two, c: col_three, d: col_four, e: col_five)
grain (id) address memory.t;

WHERE
    col_one = 'aaaaaaaaaa'
    and col_two = 'bbbbbbbbbb'
    and col_three = 'cccccccccc'
    and col_four = 'dddddddddd'
    and col_five = 'eeeeeeeeee'
SELECT id;
""")
    rendered = Renderer().to_string(queries[-1])
    # Expect each AND clause on its own line.
    assert (
        "    col_one = 'aaaaaaaaaa'\n    and col_two = 'bbbbbbbbbb'\n" in rendered
    ), rendered
    # Round-trip the rendered output to confirm it still parses.
    env2 = Environment()
    env2.parse("""
key id int;
property id.col_one string;
property id.col_two string;
property id.col_three string;
property id.col_four string;
property id.col_five string;

datasource d (id: id, a: col_one, b: col_two, c: col_three, d: col_four, e: col_five)
grain (id) address memory.t;
""")
    env2.parse(rendered)


def test_nested_parens_break_with_indent():
    """Paren-wrapped sub-conditions break with extra indent, not flattened."""
    env = Environment()
    _, queries = env.parse("""
key id int;
property id.a string; property id.b string; property id.c string; property id.d string;

datasource d (id: id, A: a, B: b, C: c, D: d) grain (id) address memory.t;

WHERE
    a = 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa'
    and (
        b = 'bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb'
        or c = 'cccccccccccccccccccccccccccccccccccccccccccc'
        or d = 'dddddddddddddddddddddddddddddddddddddddddddd'
    )
SELECT id;
""")
    rendered = Renderer().to_string(queries[-1])
    # Inner OR chain rendered with an extra indent level inside the parens.
    assert "    and (\n        b = " in rendered, rendered
    assert "\n        or c = " in rendered, rendered
    assert "\n        or d = " in rendered, rendered
    assert "\n    )\n" in rendered, rendered


def test_max_line_length_configurable():
    """Narrow limit forces inner paren breaks that fit at default."""
    env = Environment()
    _, queries = env.parse("""
key id int;
property id.a string; property id.b string;

datasource d (id: id, A: a, B: b) grain (id) address memory.t;

WHERE
    a = 'AAAAAAAAAAAAAAAAAAAA' and (b = 'first_value' or b = 'second_value')
SELECT id;
""")
    wide = Renderer(max_line_length=200).to_string(queries[-1])
    narrow = Renderer(max_line_length=30).to_string(queries[-1])

    # Wide limit fits everything on one logical conditional line.
    assert (
        "    a = 'AAAAAAAAAAAAAAAAAAAA' and (b = 'first_value' or b = 'second_value')"
        in wide
    )
    # Narrow limit forces splits.
    assert "\n    and (\n" in narrow, narrow
    assert "\n        or b = 'second_value'\n" in narrow, narrow


def test_statement_spacing_imports_to_select():
    env = Environment()
    _, queries = env.parse("""
key id int;
datasource d (id: id) grain (id) address memory.t;

select id;
""")
    rendered = Renderer().render_statement_string(queries)
    # ConceptDeclaration directly followed by Datasource (different types) → blank line.
    assert "key id int;\n\ndatasource d" in rendered
    # Datasource → SelectStatement: blank line.
    assert ";\n\nselect\n    id," in rendered


def test_statement_spacing_tight_runs():
    env = Environment()
    _, queries = env.parse("""
key a int;
key b int;
key c int;
""")
    rendered = Renderer().render_statement_string(queries)
    # Same statement type packs with a single newline.
    assert rendered == "key a int;\nkey b int;\nkey c int;"


def test_statement_spacing_mixed_declaration_purposes():
    """Tight grouping is per-statement-type; key→property still tightens."""
    env = Environment()
    _, queries = env.parse("""
key a int;
property a.x string;
property a.y string;
""")
    rendered = Renderer().render_statement_string(queries)
    assert rendered == "key a int;\nproperty a.x string;\nproperty a.y string;"


def test_align_clause_uses_and_separator():
    """Multiple ALIGN items are separated by `and` and parse cleanly."""
    env = Environment()
    _, queries = env.parse("""
key id int;
property id.a string;
property id.b string;
datasource d (id: id, A: a, B: b) grain (id) address memory.t;

with mset as
select a as a1, b as b1
merge
select a as a2, b as b2
align
    chan: a1, a2
    AND meas: b1, b2
;

select mset.chan;
""")
    rowset_stmt = queries[-2]
    rendered = Renderer().to_string(rowset_stmt)
    assert "\n    chan: a1, a2\n    and meas: b1, b2\n" in rendered, rendered

    env2 = Environment()
    env2.parse("""
key id int;
property id.a string;
property id.b string;
datasource d (id: id, A: a, B: b) grain (id) address memory.t;
""")
    env2.parse(rendered + "\nselect mset.chan;")


_PAREN_HEAD = """
key id int;
property id.a int;
property id.b int;
datasource nums (id: id, a: a, b: b) grain (id) address memory.t;
with pairs as select a, b;
"""


@pytest.mark.parametrize(
    "predicate",
    [
        # a WHERE condition that both starts with `(` and ends with `)` but is
        # NOT a redundant wrapper — the outer parens must survive the render
        "(a, b) in (pairs.a, pairs.b)",
        "(a, b) in (select pairs.a, pairs.b)",
        "(a, b) not in (pairs.a, pairs.b)",
        "(a + b) = (a + 1)",
    ],
)
def test_paren_leading_where_round_trips(predicate):
    env = Environment()
    _, queries = env.parse(_PAREN_HEAD + f"select id where {predicate};")
    rendered = Renderer().to_string(queries[-1])
    # the internal ROW_TUPLE function name never leaks; the tuple renders as `(a, b)`
    assert "row_tuple" not in rendered
    env2 = Environment()
    _, queries2 = env2.parse(_PAREN_HEAD + rendered)
    assert Renderer().to_string(queries2[-1]) == rendered


DISTINCT_MODEL = """key id int;
property id.species string;
datasource t (id: id, species: species) grain (id) address t;
"""


@pytest.mark.parametrize(
    "text, expected",
    [
        ("select count(distinct species) as n;", "count(distinct(species)) as n"),
        ("select count_distinct(species) as n;", "count(distinct(species)) as n"),
        ("select count(distinct(species)) as n;", "count(distinct(species)) as n"),
        ("select distinct(species) as s;", "distinct(species) as s"),
        ("select group(species) by species as s;", "distinct(species) as s"),
    ],
)
def test_distinct_is_canonical_spelling(text: str, expected: str):
    env = Environment()
    env.parse(DISTINCT_MODEL)
    _, queries = env.parse(text)
    rendered = Renderer().render_statement_string(queries)
    assert expected in rendered, rendered
    _, again = env.parse(rendered)
    assert Renderer().render_statement_string(again) == rendered


BOOLEAN_ITEMS_SCRIPT = """key id int;
property id.x int;
datasource t (id: id, x: x) grain (id)
query '''select * from (values (1, 3), (2, 9), (3, 4)) t(id, x)''';
auto in_range <- (x between 1 and 5) and not (id = 3);
with r as select id, x > 1 and x < 5 as ok;
select
    id,
    (x = 3 or x = 9) and id = 1 as grouped,
    x = 3 or x = 9 and id = 1 as ungrouped,
    in_range,
order by id asc;
select r.id, r.ok order by r.id asc;
"""


def _format(text: str) -> str:
    env = Environment()
    _, statements = env.parse(text)
    return Renderer(environment=env).render_statement_string(statements) + "\n"


def _results(text: str) -> list[list[tuple]]:
    from trilogy import Dialects

    executor = Dialects.DUCK_DB.default_executor()
    return [r.fetchall() for r in executor.execute_text(text) if r is not None]


def test_boolean_select_items_format_round_trip():
    formatted = _format(BOOLEAN_ITEMS_SCRIPT)
    assert _format(formatted) == formatted
    assert "    (x = 3 or x = 9) and id = 1 as grouped" in formatted
    assert "    x = 3 or x = 9 and id = 1 as ungrouped" in formatted
    assert "x > 1 and x < 5 as ok" in formatted
    assert _results(formatted) == _results(BOOLEAN_ITEMS_SCRIPT)


AS_WRITTEN_MODEL = """key id int;
property id.x int;
property id.name string;
property id.flag bool;
property id.score float;
def step(acc, level) -> acc + level;
"""


def _where(condition: str) -> str:
    return f"where\n    {condition}\nselect\n    id,\n;"


@pytest.mark.parametrize(
    "text",
    [
        "auto y <- case x\n    when 1 then 'a'\n    else 'b'\nend;",
        "auto y <- (x + 1) ** 2;",
        "auto y <- (x * 2 + 1)::string;",
        "auto y <- (x > 2)::int;",
        "auto y <- round(score);",
        "auto y <- log(score);",
        "auto y <- regexp_extract(name, 'a(b)');",
        "const y <- array_sort([3, 1]);",
        "const y <- array_reduce([1, 2, 3], @step, 0);",
        "auto y <- sum(1 ? flag);",
        "auto y <- sum(coalesce(x, 0) ? flag);",
        "auto y <- sum((x + 1) ? flag);",
        "auto y <- count(grain(id, x));",
        "auto y <- case\n    when flag then 1.5\n    else 0\nend;",
        "const y <- unnest([1, 2]);",
        "key y <- lower(name);",
        "property <id, x>.y <- lower(name);",
        "property y <- upper(name);",
        "property <id>.a.b <- upper(name);",
        "auto y <- name; # trailing",
        "auto y <- not flag;",
        "with r as select\n    id,\n;",
        _where("flag and name"),
        _where("x > 1 and not (flag and x < 5)"),
        _where("not flag and x not in (1, 2)"),
        _where("not name"),
        _where("not (x > 1)"),
        (
            "with a as rollup(\n    (\n        select\n            name,\n"
            "            sum(score) as total,\n"
            "            rank() over (order by total desc) as rk\n    ),\n"
            "    name\n);\n\nselect\n    a.name,\n    a.rk,\n;"
        ),
        (
            "select\n    id,\n    x > 1 and x < 5 as ok,\n"
            "    (x = 3 or x = 9) and id = 1 as grouped,\n;"
        ),
        "key z int;\nauto y <- z + x;\nkey w int;",
    ],
)
def test_formats_as_written(text: str):
    env = Environment()
    env.parse(AS_WRITTEN_MODEL)
    _, statements = env.parse(text)
    assert Renderer(environment=env).render_statement_string(statements) == text


def test_negated_disjunction_keeps_grouping():
    env = Environment()
    env.parse(AS_WRITTEN_MODEL)
    _, statements = env.parse("where x > 1 and not (flag and x < 5) select id;")
    condition = statements[0].where_clause.conditional
    rendered = Renderer().to_string(condition.right)
    assert rendered == "not (flag and x < 5)"


@pytest.mark.parametrize(
    "text",
    [
        "auto x <- mp['a'];",
        "auto x <- mp['a'] + 1;",
        "auto x <- numbered[1];",
        "auto x <- getattr(st, 'a');",
        "auto x <- nested['a'].b;",
        "validate concepts;",
        "validate datasources;",
    ],
)
def test_access_and_bare_validate_format_as_written(text: str):
    env = Environment()
    env.parse(ACCESS_MODEL)
    _, statements = env.parse(text)
    assert Renderer(environment=env).render_statement_string(statements) == text


@pytest.mark.parametrize(
    "written,expected",
    [
        ('st."a"', "getattr(st, 'a')"),
        ("nested['a'].'b'", "nested['a'].b"),
        ("getattr(nested['a'], 'b')", "nested['a'].b"),
    ],
)
def test_field_access_formats_with_a_dot_where_unambiguous(written: str, expected: str):
    env = Environment()
    env.parse(ACCESS_MODEL)
    _, statements = env.parse(f"auto x <- {written};")
    rendered = Renderer(environment=env).render_statement_string(statements)
    assert rendered == f"auto x <- {expected};"


DATASOURCE = "key id int;\n\ndatasource t (\n    id,\n)\ngrain (id)\n"


@pytest.mark.parametrize(
    "text",
    [
        "parameter pq int default 3;",
        "parameter pq int;",
        "parameter pq int?;",
        "parameter pq numeric(10,2) default -1.5;",
        "parameter pq date default '2024-01-01'; # the day",
        "parameter pq list<int>;",
        "parameter pq list<int> default [1, 2];",
        "parameter pq string;\n" + DATASOURCE + "address f`{pq}.t`;",
        "parameter pq int;\n" + DATASOURCE + "address t\nwhere id = pq;",
        "parameter pq int;\n"
        + DATASOURCE.replace("datasource", "partial datasource")
        + "complete where id > pq\naddress t;",
        "parameter pq int default 5;\n"
        + DATASOURCE.replace("datasource", "partial datasource")
        + "complete where id = pq\naddress t\nwhere id = 5;",
        "key m map<string, list<int>>;",
        "key k int;\nkey m map<k, int>;",
        "key k int;\nkey m list<k>;",
        "key m struct<a: int, b: string?>;",
        "key m struct<a: int metadata(description='hi')>;",
        DATASOURCE + "address t;\n\ncreate datasources t;",
        DATASOURCE + "address t;\n\ncreate if not exists datasources t;",
        DATASOURCE + "address t;\n\ncreate or replace datasources t with data;",
        DATASOURCE + "address t;\n\npublish datasources t;",
        DATASOURCE + "address t;\n\nunpublish datasources t;",
    ],
)
def test_statement_formats_as_written(text: str):
    env = Environment(config=EnvironmentConfig(placeholder_parameters=True))
    _, statements = env.parse(text)
    assert Renderer(environment=env).render_statement_string(statements) == text


def test_placeholder_parameters_reach_imports(tmp_path: Path):
    (tmp_path / "dep.preql").write_text("parameter pq int;")
    config = EnvironmentConfig(placeholder_parameters=True)
    text = "import dep as dep; auto x <- dep.pq + 1;"
    Environment(working_path=tmp_path, config=config).parse(text)
    with pytest.raises(ImportError, match="requires parameter"):
        Environment(working_path=tmp_path).parse(text)


def test_fmt_keeps_a_file_whose_output_does_not_parse(tmp_path: Path, monkeypatch):
    path = tmp_path / "a.preql"
    path.write_text("key id int;")
    monkeypatch.setattr(Renderer, "render_statement_string", lambda *_: "key id;")
    _, formatted, _, error = render_file(str(path))
    assert formatted is None
    assert error is not None and "does not read back" in error


def test_fmt_keeps_a_file_that_loses_a_statement(tmp_path: Path, monkeypatch):
    path = tmp_path / "a.preql"
    path.write_text("key id int;\nkey b int;")
    monkeypatch.setattr(Renderer, "render_statement_string", lambda *_: "key id int;")
    _, formatted, _, error = render_file(str(path))
    assert formatted is None
    assert error is not None and "2 statements became 1" in error


def test_rollup_lifted_columns_round_trip():
    text = """select *rollup(
    (
        select
            name,
            sum(score) as total,
            rank() over (order by total desc) as rk
    ),
    name
)
having
    rk <= 3
;"""
    assert _format(AS_WRITTEN_MODEL + text).endswith(text + "\n")


def test_file_paths_render_as_written(tmp_path: Path):
    script = tmp_path / "model.preql"
    text = """key id int;

datasource t (
    id,
)
grain (id)
file `./data/t.parquet`
freshness by `./probe.py`;"""
    script.write_text(text)
    env = Environment(working_path=tmp_path)
    _, statements = env.parse(text)
    assert Renderer(environment=env).render_statement_string(statements) == text


@pytest.mark.parametrize(
    "text",
    [
        "from m import x;",
        "from m import x, y;",
        "from m as q import x;",
        "from .m import x;",
    ],
)
def test_selective_import_formats_as_written(tmp_path: Path, text: str):
    (tmp_path / "m.preql").write_text("const x <- 1;\nconst y <- 2;\n")
    _, statements = Environment(working_path=tmp_path).parse(text)
    assert Renderer().render_statement_string(statements) == text


@pytest.mark.parametrize(
    "item", ["id as z", "id as z metadata (description='q')", "x + 1 as z"]
)
def test_select_item_metadata_formats_as_written(item: str):
    text = f"select\n    {item},\n;"
    env = Environment()
    env.parse(AS_WRITTEN_MODEL)
    _, statements = env.parse(text)
    assert Renderer(environment=env).render_statement_string(statements) == text


def test_written_forms_fall_back_when_unrecorded():
    env = Environment()
    env.parse(AS_WRITTEN_MODEL)
    _, statements = env.parse(
        "auto y <- upper(name);\nwhere x > 1 and not (flag and x < 5) select id;"
    )
    concept = env.concepts["y"]
    renderer = Renderer(environment=env)
    derived = ConceptDerivationStatement(
        concept=concept, declared_purpose=Purpose.PROPERTY
    )
    assert renderer.to_string(derived) == "property id.y <- upper(name);"
    mismatched = ConceptDerivationStatement(
        concept=concept, declared_purpose=Purpose.METRIC
    )
    assert renderer.to_string(mismatched) == renderer.to_string(
        ConceptDerivationStatement(concept=concept)
    )
    negated = statements[1].where_clause.conditional.right
    assert isinstance(negated, NegatedConditional)
    assert renderer.to_string(replace(negated, written=None)) == (
        "not flag or not (x < 5)"
    )
    assert renderer.to_string(negated.with_namespace("n")) == (
        "not (n.flag and n.x < 5)"
    )
    replaced = negated.with_reference_replacement(
        [("local.x", env.concepts["score"].reference)]
    )
    assert renderer.to_string(replaced) == "not (flag and score < 5)"


def test_explicit_bool_condition_renders_bare():
    assert _format(AS_WRITTEN_MODEL + _where("bool(x)")).endswith(_where("x") + "\n")


def test_cast_operand_keeps_parens_without_parenthetical():
    env = Environment()
    env.parse(AS_WRITTEN_MODEL)
    env.parse("auto y <- (x > 1)::int;")
    cast = env.concepts["y"].lineage
    inner = cast.arguments[0].arguments[0]
    bare = replace(cast, arguments=[inner, *cast.arguments[1:]])
    assert Renderer(environment=env).to_string(bare) == "(x > 1)::int"
