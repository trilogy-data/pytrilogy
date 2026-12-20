from collections.abc import Iterator
from contextlib import contextmanager
from datetime import date, datetime

import pytest

from trilogy import Dialects, Environment
from trilogy.constants import CONFIG, ParserBackend
from trilogy.core.enums import ComparisonOperator, FunctionType, Purpose
from trilogy.core.exceptions import ModelValidationError
from trilogy.core.functions.rust_typing import function_output_type
from trilogy.core.models.author.functions import Function
from trilogy.core.models.core import (
    CONCRETE_TYPES,
    DataType,
    EnumType,
    NumericType,
    TraitDataType,
    ValidatedType,
    ValueRange,
    constant_domain_violation,
    is_compatible_datatype,
)
from trilogy.execution.validation.datasource import inferred_type_check, type_check
from trilogy.execution.validation.environment import validate_environment
from trilogy.parsing.render import Renderer

BACKENDS = [ParserBackend.LARK, ParserBackend.PEST]


@contextmanager
def _using_backend(backend: ParserBackend) -> Iterator[None]:
    prev = CONFIG.parser_backend
    CONFIG.parser_backend = backend
    try:
        yield
    finally:
        CONFIG.parser_backend = prev


def test_value_range():
    assert ValueRange(min=0, max=100).contains(50)
    assert ValueRange(min=0, max=100).contains(0)
    assert ValueRange(min=0, max=100).contains(100)
    assert not ValueRange(min=0, max=100).contains(101)
    assert ValueRange(min=0).contains(10**12)
    assert not ValueRange(min=0).contains(-1)
    assert ValueRange(max=100).contains(-(10**12))
    assert not ValueRange(max=100).contains(101)
    assert str(ValueRange(min=0, max=100)) == "0..100"
    assert str(ValueRange(min=0)) == "0.."
    assert str(ValueRange(max=100)) == "..100"
    assert str(ValueRange(min=42, max=42)) == "42"
    assert str(ValueRange(min=date(2020, 1, 1))) == "'2020-01-01'.."
    with pytest.raises(ValueError):
        ValueRange()
    with pytest.raises(ValueError):
        ValueRange(min=10, max=0)


def test_validated_type_model():
    vint = ValidatedType(type=DataType.INTEGER, ranges=(ValueRange(min=0, max=100),))
    assert vint.check_value(50)
    assert not vint.check_value(101)
    assert vint == DataType.INTEGER
    assert vint.data_type == DataType.INTEGER
    assert hash(vint) == hash(DataType.INTEGER)
    assert is_compatible_datatype(vint, DataType.INTEGER)
    assert is_compatible_datatype(DataType.FLOAT, vint)
    assert not is_compatible_datatype(vint, DataType.STRING)
    assert str(vint) == "int[0..100]"

    multi = ValidatedType(
        type=DataType.INTEGER,
        ranges=(ValueRange(min=0, max=10), ValueRange(min=20, max=30)),
    )
    assert multi.check_value(5)
    assert not multi.check_value(15)
    assert multi.check_value(25)

    vstr = ValidatedType(type=DataType.STRING, pattern="[A-Z]+")
    assert vstr.check_value("ABC")
    assert not vstr.check_value("abc")
    assert not vstr.check_value("ABCd")  # full match, not search
    assert vstr == DataType.STRING

    vnum = ValidatedType(
        type=NumericType(precision=20, scale=5), ranges=(ValueRange(min=0),)
    )
    assert vnum.data_type == DataType.NUMERIC
    assert str(vnum) == "numeric(20,5)[0..]"

    trait = TraitDataType(type=DataType.INTEGER, traits=["thing"])
    assert vint == trait
    assert trait == vint


def test_constant_domain_violation():
    vint = ValidatedType(
        type=DataType.INTEGER,
        ranges=(ValueRange(min=0, max=10), ValueRange(min=20, max=30)),
    )
    assert constant_domain_violation(vint, ComparisonOperator.EQ, 5) is None
    assert constant_domain_violation(vint, ComparisonOperator.EQ, 15) is not None
    # union envelope: > 15 is satisfiable via the 20..30 arm
    assert constant_domain_violation(vint, ComparisonOperator.GT, 15) is None
    assert constant_domain_violation(vint, ComparisonOperator.GT, 30) is not None
    assert constant_domain_violation(vint, ComparisonOperator.GTE, 30) is None
    assert constant_domain_violation(vint, ComparisonOperator.GTE, 31) is not None
    assert constant_domain_violation(vint, ComparisonOperator.LT, 0) is not None
    assert constant_domain_violation(vint, ComparisonOperator.LTE, -1) is not None
    # always-true predicates are not flagged
    assert constant_domain_violation(vint, ComparisonOperator.NE, 500) is None
    # open bounds disable the affected direction
    open_max = ValidatedType(type=DataType.INTEGER, ranges=(ValueRange(min=0),))
    assert constant_domain_violation(open_max, ComparisonOperator.GT, 10**9) is None
    assert constant_domain_violation(open_max, ComparisonOperator.LT, 0) is not None
    # traits unwrap
    wrapped = TraitDataType(type=vint, traits=["thing"])
    assert constant_domain_violation(wrapped, ComparisonOperator.EQ, 15) is not None
    # non-literal / mismatched values are undecidable, not errors
    assert constant_domain_violation(vint, ComparisonOperator.EQ, "abc") is None
    assert constant_domain_violation(DataType.INTEGER, ComparisonOperator.EQ, 5) is None

    vdate = ValidatedType(
        type=DataType.DATE,
        ranges=(ValueRange(min=date(2020, 1, 1), max=date(2024, 12, 31)),),
    )
    assert (
        constant_domain_violation(vdate, ComparisonOperator.EQ, date(2025, 6, 1))
        is not None
    )
    assert (
        constant_domain_violation(vdate, ComparisonOperator.EQ, date(2022, 6, 1))
        is None
    )


@pytest.mark.parametrize("backend", BACKENDS)
def test_validated_type_parsing(backend: ParserBackend):
    with _using_backend(backend):
        env = Environment()
        env.parse("""
key score int[0..100];
key temp float[-40.0..120.5];
key code string['[A-Z]+'];
key bucket int[0..10, 20..30];
key positive int[0..];
key capped int[..100];
key exact int[42];
key event_date date['2020-01-01'..'2024-12-31'];
key event_ts datetime['2020-01-01 00:00:00'..'2024-12-31 23:59:59'];
key money numeric(20,5)[0..];
""")
        score = env.concepts["score"].datatype
        assert isinstance(score, ValidatedType)
        assert score.type == DataType.INTEGER
        assert score.ranges == (ValueRange(min=0, max=100),)

        temp = env.concepts["temp"].datatype
        assert isinstance(temp, ValidatedType)
        assert temp.ranges == (ValueRange(min=-40.0, max=120.5),)

        code = env.concepts["code"].datatype
        assert isinstance(code, ValidatedType)
        assert code.pattern == "[A-Z]+"

        bucket = env.concepts["bucket"].datatype
        assert isinstance(bucket, ValidatedType)
        assert bucket.ranges == (
            ValueRange(min=0, max=10),
            ValueRange(min=20, max=30),
        )

        positive = env.concepts["positive"].datatype
        assert isinstance(positive, ValidatedType)
        assert positive.ranges == (ValueRange(min=0),)

        capped = env.concepts["capped"].datatype
        assert isinstance(capped, ValidatedType)
        assert capped.ranges == (ValueRange(max=100),)

        exact = env.concepts["exact"].datatype
        assert isinstance(exact, ValidatedType)
        assert exact.ranges == (ValueRange(min=42, max=42),)

        event_date = env.concepts["event_date"].datatype
        assert isinstance(event_date, ValidatedType)
        assert event_date.ranges == (
            ValueRange(min=date(2020, 1, 1), max=date(2024, 12, 31)),
        )

        event_ts = env.concepts["event_ts"].datatype
        assert isinstance(event_ts, ValidatedType)
        assert event_ts.ranges == (
            ValueRange(
                min=datetime(2020, 1, 1, 0, 0, 0),
                max=datetime(2024, 12, 31, 23, 59, 59),
            ),
        )

        money = env.concepts["money"].datatype
        assert isinstance(money, ValidatedType)
        assert isinstance(money.type, NumericType)


@pytest.mark.parametrize("backend", BACKENDS)
def test_validated_type_parse_errors(backend: ParserBackend):
    with _using_backend(backend):
        # bad regex
        with pytest.raises(Exception, match="invalid regex"):
            Environment().parse("key code string['[unclosed'];")
        # string ranges are not supported
        with pytest.raises(Exception, match="regex pattern"):
            Environment().parse("key code string['a'..'z'];")
        # inverted range
        with pytest.raises(Exception, match="exceeds max"):
            Environment().parse("key score int[100..0];")
        # int base with float bounds
        with pytest.raises(Exception, match="must be integers"):
            Environment().parse("key score int[0..1.5];")
        # temporal base with unquoted bounds
        with pytest.raises(Exception, match="quoted literals"):
            Environment().parse("key event_date date[0..100];")
        # bad date literal
        with pytest.raises(Exception, match="invalid date literal"):
            Environment().parse("key event_date date['not-a-date'..'2024-01-01'];")


@pytest.mark.parametrize("backend", BACKENDS)
def test_impossible_comparisons(backend: ParserBackend):
    prelude = "key score int[0..100];\nkey code string['[A-Z]+'];\n"
    cases = [
        ("select score where score = 250;", "outside declared domain"),
        ("select score where score > 150;", "no value > 150"),
        ("select score where 150 < score;", "no value > 150"),
        ("select score where score < -5;", "no value < -5"),
        ("select score where score in (50, 250);", "outside declared domain"),
        ("select code where code = 'abc';", "can never match declared pattern"),
        ("select score where score between 150 and 200;", "no value >= 150"),
        ("select score where score between -50 and -10;", "no value <= -10"),
    ]
    with _using_backend(backend):
        for text, frag in cases:
            with pytest.raises(Exception, match=frag):
                Environment().parse(prelude + text)
        # satisfiable predicates parse cleanly
        for text in (
            "select score where score > 50;",
            "select score where score in (5, 50);",
            "select score where score between 50 and 200;",
            "select score where score != 500;",
            "select score where score not in (500,);",
            "select code where code = 'ABC';",
        ):
            Environment().parse(prelude + text)


@pytest.mark.parametrize("backend", BACKENDS)
def test_enum_constant_membership(backend: ParserBackend):
    """Enum impossibility is enforced like ValidatedType domains: constants
    provably outside the declared values hard-error. In-domain predicates —
    including domain-covering ones — parse untouched (they can carry join
    null-rejection; see tests/engine/test_enum_unions.py and the q16 bug doc)."""
    prelude = "key status enum<string>['open', 'closed'];\n"
    with _using_backend(backend):
        with pytest.raises(Exception, match="can never match a declared value"):
            Environment().parse(prelude + "select status where status = 'pending';")
        with pytest.raises(Exception, match="can never match a declared value"):
            Environment().parse(
                prelude + "select status where status in ('open', 'pending');"
            )
        # in-domain, tautology-shaped, and always-true predicates all parse
        Environment().parse(prelude + "select status where status = 'open';")
        Environment().parse(
            prelude + "select status where status in ('open', 'closed');"
        )
        Environment().parse(prelude + "select status where status != 'pending';")
        Environment().parse(prelude + "select status where status not in ('pending',);")


def test_type_check_validated():
    vint = ValidatedType(type=DataType.INTEGER, ranges=(ValueRange(min=0, max=100),))
    assert type_check(50, vint)
    assert not type_check(250, vint)
    assert not type_check(50.0, vint)  # base type still enforced
    assert type_check(None, vint)  # nullable by default
    assert not type_check(None, vint, nullable=False)

    vstr = ValidatedType(type=DataType.STRING, pattern="[A-Z]+")
    assert type_check("ABC", vstr)
    assert not type_check("abc", vstr)
    assert not type_check(123, vstr)

    vdate = ValidatedType(
        type=DataType.DATE,
        ranges=(ValueRange(min=date(2020, 1, 1), max=date(2024, 12, 31)),),
    )
    assert type_check(date(2022, 6, 1), vdate)
    assert not type_check(date(2025, 6, 1), vdate)

    assert inferred_type_check(vint, vint)
    assert not inferred_type_check(DataType.INTEGER, vint)
    assert not inferred_type_check(vint, DataType.INTEGER)


def test_datasource_validation_range_failure():
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text("""
        key id int;
        property id.score int[0..100];

        datasource scores (
            id: id,
            score: score,
        )
        grain (id)
        query '''
        SELECT 1 AS id, 50 AS score UNION ALL
        SELECT 2, 250
        ''';
        """)
    with pytest.raises(ModelValidationError, match="violates declared domain"):
        validate_environment(executor.environment, exec=executor)


def test_datasource_validation_range_pass():
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text("""
        key id int;
        property id.score int[0..100];

        datasource scores (
            id: id,
            score: score,
        )
        grain (id)
        query '''
        SELECT 1 AS id, 0 AS score UNION ALL
        SELECT 2, 100
        ''';
        """)
    validate_environment(executor.environment, exec=executor)


def test_datasource_validation_regex():
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text("""
        key id int;
        property id.code string['[A-Z]+'];

        datasource codes (
            id: id,
            code: code,
        )
        grain (id)
        query '''
        SELECT 1 AS id, 'ABC' AS code UNION ALL
        SELECT 2, 'abc'
        ''';
        """)
    with pytest.raises(ModelValidationError, match="violates declared domain"):
        validate_environment(executor.environment, exec=executor)


def test_datasource_validation_regex_null_ok():
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text("""
        key id int;
        property id.code string['[A-Z]+']?;

        datasource codes (
            id: id,
            code: code,
        )
        grain (id)
        query '''
        SELECT 1 AS id, 'ABC' AS code UNION ALL
        SELECT 2, NULL
        ''';
        """)
    validate_environment(executor.environment, exec=executor)


@pytest.mark.parametrize("backend", BACKENDS)
def test_render_round_trip(backend: ParserBackend):
    text = """key score int[0..100, 250..300];
key code string['[A-Z]+\\d*'];
key event_date date['2020-01-01'..'2024-12-31'];
key positive float[0.5..];
"""
    with _using_backend(backend):
        env = Environment()
        _, stmts = env.parse(text)
        rendered = "\n".join(Renderer().to_string(s) for s in stmts)
        env2 = Environment()
        env2.parse(rendered)
        for name in ("score", "code", "event_date", "positive"):
            assert env.concepts[name].datatype == env2.concepts[name].datatype, name


def test_mock_validated():
    from trilogy.dialect.mock import mock_datatype

    vint = ValidatedType(type=DataType.INTEGER, ranges=(ValueRange(min=5, max=10),))
    vals = mock_datatype(vint, DataType.INTEGER, 50, is_key=True)
    # a key never repeats: the 6-value domain caps the row count
    assert vals == list(range(5, 11))
    assert all(vint.check_value(v) for v in vals)
    vals = mock_datatype(vint, DataType.INTEGER, 50, is_key=False)
    assert all(vint.check_value(v) for v in vals)

    vfloat = ValidatedType(type=DataType.FLOAT, ranges=(ValueRange(min=0.0, max=1.0),))
    vals = mock_datatype(vfloat, DataType.FLOAT, 20, is_key=True)
    assert len(set(vals)) == 20
    assert all(vfloat.check_value(v) for v in vals)

    vdate = ValidatedType(
        type=DataType.DATE,
        ranges=(ValueRange(min=date(2024, 1, 1), max=date(2024, 1, 31)),),
    )
    vals = mock_datatype(vdate, DataType.DATE, 10, is_key=False)
    assert all(vdate.check_value(v) for v in vals)

    vstr = ValidatedType(type=DataType.STRING, pattern="[A-Z]+")
    vals = mock_datatype(vstr, DataType.STRING, 10, is_key=True)
    assert len(set(vals)) == 10
    assert all(vstr.check_value(v) for v in vals)
    vals = mock_datatype(vstr, DataType.STRING, 10, is_key=False)
    assert all(vstr.check_value(v) for v in vals)

    # a construct the sampler does not cover still raises rather than emitting
    # a value that ignores the pattern
    vlook = ValidatedType(type=DataType.STRING, pattern="(?=[A-Z])[A-Z]+")
    with pytest.raises(NotImplementedError):
        mock_datatype(vlook, DataType.STRING, 10)


@pytest.mark.parametrize("backend", BACKENDS)
def test_validator_carried_through_trait(backend: ParserBackend):
    """`type pct int[0..100];` + `int::pct` enforces the range via the trait."""
    prelude = "type pct int[0..100];\nkey score int::pct;\n"
    with _using_backend(backend):
        env = Environment()
        env.parse(prelude)
        dt = env.concepts["score"].datatype
        assert isinstance(dt, TraitDataType)
        assert dt.traits == ["pct"]
        assert isinstance(dt.type, ValidatedType)
        assert dt.type.ranges == (ValueRange(min=0, max=100),)
        assert type_check(50, dt)
        assert not type_check(250, dt)
        with pytest.raises(Exception, match="outside declared domain"):
            Environment().parse(prelude + "select score where score = 250;")
        Environment().parse(prelude + "select score where score = 50;")


@pytest.mark.parametrize("backend", BACKENDS)
def test_validated_type_with_trait_suffix(backend: ParserBackend):
    prelude = "type pct int[0..100];\nkey score int[0..100]::pct;\n"
    with _using_backend(backend):
        env = Environment()
        env.parse(prelude)
        dt = env.concepts["score"].datatype
        assert isinstance(dt, TraitDataType)
        assert isinstance(dt.type, ValidatedType)
        assert dt.type.ranges == (ValueRange(min=0, max=100),)
        # conflicting validators from two sources is a loud error
        with pytest.raises(Exception, match="Conflicting validators"):
            Environment().parse("type pct int[0..100];\nkey score int[0..50]::pct;")


@pytest.mark.parametrize("backend", BACKENDS)
def test_validated_type_trait_round_trip(backend: ParserBackend):
    text = "type pct int[0..100];\nkey score int[0..100]::pct;\n"
    with _using_backend(backend):
        env = Environment()
        _, stmts = env.parse(text)
        rendered = "\n".join(Renderer().to_string(s) for s in stmts)
        env2 = Environment()
        env2.parse(rendered)
        assert env.concepts["score"].datatype == env2.concepts["score"].datatype


@pytest.mark.parametrize("backend", BACKENDS)
def test_validated_type_union_type_declaration_rejected(backend: ParserBackend):
    with (
        _using_backend(backend),
        pytest.raises(Exception, match="union type declarations"),
    ):
        Environment().parse("type weird int[0..100] | string;")


@pytest.mark.parametrize("backend", BACKENDS)
def test_validated_struct_component(backend: ParserBackend):
    with _using_backend(backend):
        env = Environment()
        env.parse("key wrapper struct<score: int[0..100], label: string>;")
        dt = env.concepts["wrapper"].datatype
        from trilogy.core.models.core import StructType

        assert isinstance(dt, StructType)
        field = dt.field_types["score"]
        assert isinstance(field, ValidatedType)
        assert field.ranges == (ValueRange(min=0, max=100),)


@pytest.mark.parametrize("backend", BACKENDS)
def test_validated_tvf_output(backend: ParserBackend):
    with _using_backend(backend):
        executor = Dialects.DUCK_DB.default_executor()
        results = executor.execute_text("""
            key id int;
            property id.score int;

            datasource scores (id: id, score: score)
            grain (id)
            query '''
            SELECT 1 AS id, 50 AS score
            ''';

            with combined as union(
              (select id, score),
              (select id, score)
            ) -> (uid, uscore int[0..100]);
            select combined.uid, combined.uscore;
            """)
        rows = results[-1].fetchall()
        # the stack's projection is its distinct tuples; the validated range
        # still types the output
        assert [tuple(r) for r in rows] == [(1, 50)]


def test_reduce_expression_declared_ranges():
    from trilogy.core.models.build.condition_domains import reduce_expression

    vint = ValidatedType(type=DataType.INTEGER, ranges=(ValueRange(min=0, max=100),))
    # full coverage of the declared domain via one atom
    assert reduce_expression(vint, [(ComparisonOperator.GTE, 0)])
    assert reduce_expression(vint, [(ComparisonOperator.LTE, 100)])
    assert reduce_expression(
        vint, [(ComparisonOperator.LT, 50), (ComparisonOperator.GTE, 50)]
    )
    # partial coverage is not enough
    assert not reduce_expression(vint, [(ComparisonOperator.GTE, 1)])
    assert not reduce_expression(vint, [(ComparisonOperator.LT, 100)])
    # bare int still requires full-line coverage
    assert not reduce_expression(DataType.INTEGER, [(ComparisonOperator.GTE, 0)])
    assert reduce_expression(
        DataType.INTEGER, [(ComparisonOperator.LT, 0), (ComparisonOperator.GTE, 0)]
    )
    # multi-range: every declared range must be covered
    multi = ValidatedType(
        type=DataType.INTEGER,
        ranges=(ValueRange(min=0, max=10), ValueRange(min=20, max=30)),
    )
    assert not reduce_expression(multi, [(ComparisonOperator.LTE, 10)])
    assert reduce_expression(multi, [(ComparisonOperator.LTE, 100)])
    # open bound falls back to the base type's bound on that side
    open_max = ValidatedType(type=DataType.INTEGER, ranges=(ValueRange(min=0),))
    assert not reduce_expression(open_max, [(ComparisonOperator.LTE, 100)])
    assert reduce_expression(open_max, [(ComparisonOperator.GTE, 0)])
    # regex domains are not reasoned about
    vstr = ValidatedType(type=DataType.STRING, pattern="[A-Z]+")
    assert not reduce_expression(vstr, [(ComparisonOperator.EQ, "ABC")])


def test_enum_inequality_envelope():
    from trilogy.core.models.core import EnumType

    enum = EnumType(type=DataType.BIGINT, values=[138504, 294242, 621234, 977787])
    assert constant_domain_violation(enum, ComparisonOperator.GT, 977787) is not None
    assert constant_domain_violation(enum, ComparisonOperator.GTE, 977787) is None
    assert constant_domain_violation(enum, ComparisonOperator.LT, 138504) is not None
    assert constant_domain_violation(enum, ComparisonOperator.EQ, 0) is not None
    assert constant_domain_violation(enum, ComparisonOperator.EQ, 138504) is None
    # NE / NOT_IN (always-true shaped) never flagged
    assert constant_domain_violation(enum, ComparisonOperator.NE, 0) is None
    # string-valued enums: only membership, no envelope
    senum = EnumType(type=DataType.STRING, values=["open", "closed"])
    assert (
        constant_domain_violation(senum, ComparisonOperator.EQ, "pending") is not None
    )
    assert constant_domain_violation(senum, ComparisonOperator.GT, "a") is None


def test_full_table_domain_validation_beyond_sample():
    """SQL-side domain checks scan the whole table — a violation outside the
    100-row Python sample is still caught."""
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text("""
        key id int;
        property id.score int[0..100];

        datasource scores (
            id: id,
            score: score,
        )
        grain (id)
        query '''
        SELECT i AS id, i % 100 AS score FROM range(500) t(i)
        UNION ALL
        SELECT 999 AS id, 250 AS score
        ''';
        """)
    with pytest.raises(ModelValidationError, match="violate declared domain"):
        validate_environment(executor.environment, exec=executor)


def test_full_table_domain_validation_regex_and_enum():
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text("""
        key id int;
        property id.code string['[A-Z]+'];

        datasource codes (
            id: id,
            code: code,
        )
        grain (id)
        query '''
        SELECT i AS id, 'ABC' AS code FROM range(200) t(i)
        UNION ALL
        SELECT 999 AS id, 'abc' AS code
        ''';
        """)
    with pytest.raises(ModelValidationError, match="violate declared domain"):
        validate_environment(executor.environment, exec=executor)

    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text("""
        key id int;
        property id.status enum<string>['open', 'closed'];

        datasource statuses (
            id: id,
            status: status,
        )
        grain (id)
        query '''
        SELECT i AS id, 'open' AS status FROM range(200) t(i)
        UNION ALL
        SELECT 999 AS id, 'pending' AS status
        ''';
        """)
    with pytest.raises(ModelValidationError, match="violate declared domain"):
        validate_environment(executor.environment, exec=executor)


def test_domain_violation_message_is_readable():
    """A domain failure has to be actionable from the CI log alone: the declared
    domain in authoring syntax (not repr-escaped), the offending value, and the
    grain key that locates the row."""
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text("""
        import std.net;

        key name string;
        property name.image string::url_image;

        datasource genus_info (
            genus: name,
            image_url: image,
        )
        grain (name)
        query '''
        SELECT 'Mobula' AS genus, 'https://example.com/m.jpg' AS image_url
        UNION ALL
        SELECT 'genus' AS genus, 'image_url' AS image_url
        ''';
        """)
    with pytest.raises(ModelValidationError) as exc:
        validate_environment(executor.environment, exec=executor)
    message = str(exc.value)

    # the exception renders as its message, not as a stringified args tuple
    assert not message.startswith("(")
    assert "ModelValidationError(...)" not in message
    # the declared domain reads like the source that declared it
    assert r"string['\S+://\S+']::url_image" in message
    assert "Trait<" not in message
    assert "\\\\" not in message
    # the offending value and the key that locates its row are both present
    assert "'image_url'" in message
    assert "local.name='genus'" in message


def test_full_table_domain_validation_passes_clean_data():
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text("""
        key id int;
        property id.score int[0..100];
        property id.code string['[A-Z]+']?;

        datasource scores (
            id: id,
            score: score,
            code: code,
        )
        grain (id)
        query '''
        SELECT i AS id, i % 100 AS score, 'ABC' AS code FROM range(500) t(i)
        UNION ALL
        SELECT 999 AS id, 100 AS score, NULL AS code
        ''';
        """)
    validate_environment(executor.environment, exec=executor)


@pytest.mark.parametrize("backend", BACKENDS)
def test_function_binding_validator(backend: ParserBackend):
    prelude = (
        "def clamped(x: int[0..100]) -> x * 2;\n"
        "key id int;\n"
        "property id.score int;\n"
        "datasource scores (id: id, score: score) grain (id) address tbl;\n"
    )
    with _using_backend(backend):
        # literal outside the declared binding domain is a hard error
        with pytest.raises(Exception, match="outside declared domain"):
            Environment().parse(prelude + "select id, @clamped(250) as doubled;")
        # in-domain literal and concept args are fine
        Environment().parse(prelude + "select id, @clamped(50) as doubled;")
        Environment().parse(prelude + "select id, @clamped(score) as doubled;")


@pytest.mark.parametrize("backend", BACKENDS)
def test_stdlib_traits_carry_validators(backend: ParserBackend):
    """std.date/std.net type declarations carry validators; trait composition
    enforces them on any concept using the trait."""
    with _using_backend(backend):
        env = Environment()
        env.parse("import std.date;\nkey m int::month;")
        dt = env.concepts["m"].datatype
        assert isinstance(dt, TraitDataType)
        assert isinstance(dt.type, ValidatedType)
        assert dt.type.ranges == (ValueRange(min=1, max=12),)
        with pytest.raises(Exception, match="outside declared domain"):
            Environment().parse(
                "import std.date;\nkey m int::month;\nselect m where m = 13;"
            )
        Environment().parse(
            "import std.date;\nkey m int::month;\nselect m where m = 12;"
        )
        with pytest.raises(Exception, match="can never match declared pattern"):
            Environment().parse(
                "import std.net;\nkey e string::email_address;\n"
                "select e where e = 'not-an-email';"
            )
        Environment().parse(
            "import std.net;\nkey e string::email_address;\n"
            "select e where e = 'user@example.com';"
        )


@pytest.mark.parametrize("backend", BACKENDS)
def test_enum_base_composes_with_validated_trait(backend: ParserBackend):
    """enum<...>::trait (ingest's enum + rich-type wrap): enum members are
    verified against the trait's validator and the narrower enum is kept."""
    from trilogy.core.models.core import EnumType

    with _using_backend(backend):
        env = Environment()
        env.parse("import std.date;\nkey q enum<int>[1, 2, 3, 4]::quarter;")
        dt = env.concepts["q"].datatype
        assert isinstance(dt, TraitDataType)
        assert isinstance(dt.type, EnumType)
        with pytest.raises(Exception, match="violate validator"):
            Environment().parse("import std.date;\nkey q enum<int>[1, 2, 13]::quarter;")


def test_query_execution_with_validators():
    executor = Dialects.DUCK_DB.default_executor()
    results = executor.execute_text("""
        key id int;
        property id.score int[0..100];

        datasource scores (
            id: id,
            score: score,
        )
        grain (id)
        query '''
        SELECT 1 AS id, 50 AS score UNION ALL
        SELECT 2, 90
        ''';

        select id, score where score > 60;
        """)
    rows = results[-1].fetchall()
    assert len(rows) == 1
    assert rows[0][1] == 90


def no_types(name: str) -> None:
    return None


def summed(datatype: CONCRETE_TYPES) -> CONCRETE_TYPES:
    arg = Function(
        operator=FunctionType.ABS,
        arguments=[1],
        output_datatype=datatype,
        output_purpose=Purpose.PROPERTY,
    )
    return function_output_type(FunctionType.SUM, [arg], no_types)


def test_strip_value_domain():
    vint = ValidatedType(type=DataType.BIGINT, ranges=(ValueRange(min=0, max=716),))
    assert summed(vint) is DataType.BIGINT

    vnum = ValidatedType(
        type=NumericType(precision=20, scale=5), ranges=(ValueRange(min=0),)
    )
    assert summed(vnum) == NumericType(precision=20, scale=5)

    assert summed(EnumType(type=DataType.INTEGER, values=[1, 2, 3])) is DataType.INTEGER

    stripped = summed(TraitDataType(type=vint, traits=["pct"]))
    assert stripped == TraitDataType(type=DataType.BIGINT, traits=["pct"])

    plain_trait = TraitDataType(type=DataType.INTEGER, traits=["pct"])
    assert summed(plain_trait) is plain_trait
    assert summed(DataType.INTEGER) is DataType.INTEGER


@pytest.mark.parametrize("backend", BACKENDS)
def test_aggregates_drop_value_domain(backend: ParserBackend):
    """A sum over bounded values is not itself bounded; comparisons past the
    per-row domain must parse."""
    prelude = (
        "key game int;\n"
        "property game.ab bigint[1..716];\n"
        "property game.hr bigint[1..73];\n"
    )
    with _using_backend(backend):
        env = Environment()
        env.parse(prelude + "auto at_bats <- sum(ab);\nauto mean_ab <- avg(ab);")
        at_bats = env.concepts["at_bats"].datatype
        assert at_bats is DataType.BIGINT
        assert not isinstance(at_bats, ValidatedType)
        assert env.concepts["mean_ab"].datatype is DataType.DOUBLE
        Environment().parse(
            prelude + "select sum(ab) as at_bats having at_bats > 20000;"
        )
        Environment().parse(
            prelude + "select (sum(hr) / sum(ab)) as per_hr having per_hr < 0.9;"
        )


@pytest.mark.parametrize("backend", BACKENDS)
def test_order_statistics_keep_value_domain(backend: ParserBackend):
    """min/max/any return values drawn from the input domain, so the domain —
    and its impossible-comparison lint — survives them."""
    prelude = "key score int[0..100];\n"
    with _using_backend(backend):
        env = Environment()
        env.parse(prelude + "auto top <- max(score);\nauto bottom <- min(score);")
        for name in ("top", "bottom"):
            dt = env.concepts[name].datatype
            assert isinstance(dt, ValidatedType)
            assert dt.ranges == (ValueRange(min=0, max=100),)
        with pytest.raises(Exception, match="no value > 150"):
            Environment().parse(prelude + "select max(score) as top having top > 150;")
        Environment().parse(prelude + "select max(score) as top having top > 50;")


@pytest.mark.parametrize("backend", BACKENDS)
def test_enum_membership_through_aggregates(backend: ParserBackend):
    from trilogy.core.models.core import EnumType

    with _using_backend(backend):
        env = Environment()
        env.parse("key q enum<int>[1, 2, 3];\nauto total <- sum(q);")
        total = env.concepts["total"].datatype
        assert total is DataType.INTEGER
        assert not isinstance(total, EnumType)
        Environment().parse(
            "key q enum<int>[1, 2, 3];\nselect sum(q) as total having total = 12;"
        )
        # max still returns a member, so membership lint survives
        prelude = "key status enum<string>['open', 'closed'];\n"
        with pytest.raises(Exception, match="can never match a declared value"):
            Environment().parse(
                prelude + "select max(status) as last having last = 'pending';"
            )
        Environment().parse(
            prelude + "select max(status) as last having last = 'open';"
        )


@pytest.mark.parametrize("backend", BACKENDS)
def test_arithmetic_drops_value_domain(backend: ParserBackend):
    """Arithmetic moves values out of the declared domain: ab + 1 can exceed
    the max, hr / ab lands below the min."""
    prelude = (
        "key game int;\n"
        "property game.ab bigint[1..716];\n"
        "property game.hr bigint[1..73];\n"
    )
    with _using_backend(backend):
        env = Environment()
        env.parse(
            prelude
            + "auto next_ab <- ab + 1;\n"
            + "auto ratio <- hr / ab;\n"
            + "auto dbl <- ab * 2;\n"
            + "auto diff <- hr - ab;\n"
            + "auto mag <- abs(diff);\n"
            + "auto sq <- ab ** 2;"
        )
        for name in ("next_ab", "ratio", "dbl", "diff", "mag", "sq"):
            assert not isinstance(env.concepts[name].datatype, ValidatedType), name
        Environment().parse(prelude + "select ab, ab + 1 as bumped where bumped > 717;")
        Environment().parse(
            prelude + "select game, hr / ab as ratio where ratio < 0.9;"
        )
        Environment().parse(prelude + "select hr, hr - ab as diff where diff < 0;")


@pytest.mark.parametrize("backend", BACKENDS)
def test_traits_survive_domain_dropping_functions(backend: ParserBackend):
    """Dropping the value domain must not disturb trait annotations — traits
    are governed separately by the type's DROP clause."""
    prelude = "type pct int[0..100];\nkey score int::pct;\n"
    with _using_backend(backend):
        env = Environment()
        env.parse(prelude + "auto total <- sum(score);\nauto top <- max(score);")
        total = env.concepts["total"].datatype
        assert isinstance(total, TraitDataType)
        assert total.traits == ["pct"]
        assert not isinstance(total.type, ValidatedType)
        top = env.concepts["top"].datatype
        assert isinstance(top, TraitDataType)
        assert isinstance(top.type, ValidatedType)
        Environment().parse(
            prelude + "select sum(score) as total having total > 20000;"
        )
        with pytest.raises(Exception, match="no value > 150"):
            Environment().parse(prelude + "select max(score) as top having top > 150;")


@pytest.mark.parametrize("backend", BACKENDS)
def test_type_drop_clause_same_document(backend: ParserBackend):
    """DROP clauses fire for types declared in the same document: staged types
    were previously invisible to the function factory, so drops only worked
    across separate parse calls."""
    text = (
        "type pct int[0..100] DROP sum;\n"
        "key score int::pct;\n"
        "auto total <- sum(score);\n"
        "auto top <- max(score);"
    )
    with _using_backend(backend):
        env = Environment()
        env.parse(text)
        total = env.concepts["total"].datatype
        assert isinstance(total, TraitDataType)
        assert total.traits == []
        top = env.concepts["top"].datatype
        assert isinstance(top, TraitDataType)
        assert top.traits == ["pct"]


def test_aggregate_beyond_domain_executes():
    executor = Dialects.DUCK_DB.default_executor()
    results = executor.execute_text("""
        key id int;
        property id.score int[0..100];

        datasource scores (id: id, score: score)
        grain (id)
        query '''
        SELECT i AS id, 100 AS score FROM range(300) t(i)
        ''';

        select sum(score) as total having total > 20000;
        """)
    rows = results[-1].fetchall()
    assert [tuple(r) for r in rows] == [(30000,)]
