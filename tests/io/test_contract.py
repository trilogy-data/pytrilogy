from datetime import date, datetime

import pyarrow as pa
import pytest

from trilogy.io.adapters import to_reader
from trilogy.io.contract import (
    Filter,
    Sort,
    SourceRequest,
    accepts_args,
    apply,
    bind,
    decode_b64,
    decode_request,
    effective_pushdown,
    encode_b64,
    encode_request,
    pushdown_parameters,
    read_typed_value,
    request_from_strings,
    split_list,
    split_pair,
    split_static_args,
    typed_value,
)
from trilogy.io.errors import ContractError

ROWS = [{"i": i, "state": "CA" if i % 2 else "NY"} for i in range(10)]


def result(request, pushed=()):
    return apply(to_reader(ROWS), request, pushed).read_all()


def test_filter_parses_operators_and_json_values():
    assert Filter.parse("i >= 5") == Filter("i", ">=", 5)
    assert Filter.parse('state = "CA"') == Filter("state", "=", "CA")
    assert Filter.parse('state in ["CA","NY"]') == Filter("state", "in", ["CA", "NY"])
    assert Filter.parse("state NOT IN [1]").op == "not in"
    assert Filter.parse("state like n%") == Filter("state", "like", "n%")


def test_filter_bare_word_value_stays_a_string():
    assert Filter.parse("state = CA").value == "CA"


def test_filter_rejects_garbage():
    with pytest.raises(ContractError, match="Could not parse filter"):
        Filter.parse("this is not a filter")


def test_filter_renders_back_to_a_parseable_string():
    original = Filter.parse('state in ["CA","NY"]')
    assert Filter.parse(original.render()) == original


def test_filter_rejects_an_operator_it_cannot_evaluate():
    with pytest.raises(ContractError, match="Unsupported filter operator"):
        result(SourceRequest(filters=(Filter("i", "~", 1),)))


def test_membership_accepts_a_scalar_as_a_one_element_set():
    out = result(SourceRequest(filters=(Filter("state", "in", "CA"),)))
    assert set(out.column("state").to_pylist()) == {"CA"}


def test_sort_parses_both_spellings_and_defaults_to_ascending():
    assert Sort.parse("id") == Sort("id", False)
    assert Sort.parse("id:asc") == Sort("id", False)
    assert Sort.parse(" score : DESC ") == Sort("score", True)


def test_sort_rejects_an_unknown_direction():
    with pytest.raises(ContractError, match="Could not parse sort"):
        Sort.parse("id:sideways")


def test_sort_renders_back_to_a_parseable_string():
    for original in (Sort("id"), Sort("score", True)):
        assert Sort.parse(original.render()) == original


# --- ordering ----------------------------------------------------------------


def test_order_by_sorts_the_whole_stream():
    out = result(SourceRequest(order_by=(Sort("i", True),)))
    assert out.column("i").to_pylist() == list(range(9, -1, -1))


def test_order_by_sorts_across_batch_boundaries():
    """The last batch holds the first row, which a streaming sort would miss."""
    batches = (pa.Table.from_pylist([row]) for row in reversed(ROWS))
    out = apply(to_reader(batches), SourceRequest(order_by=(Sort("i"),)), ()).read_all()
    assert out.column("i").to_pylist() == list(range(10))


def test_a_limit_under_an_ordering_returns_the_top_rows():
    out = result(SourceRequest(order_by=(Sort("i", True),), limit=3))
    assert out.column("i").to_pylist() == [9, 8, 7]


def test_ordering_composes_with_filter_limit_and_projection():
    out = result(
        SourceRequest(
            filters=(Filter("state", "=", "CA"),),
            order_by=(Sort("i", True),),
            limit=2,
            columns=("i",),
        )
    )
    assert out.column_names == ["i"]
    assert out.column("i").to_pylist() == [9, 7]


def test_ordering_an_empty_result_keeps_the_schema():
    out = result(SourceRequest(filters=(Filter("i", ">", 99),), order_by=(Sort("i"),)))
    assert out.num_rows == 0
    assert out.column_names == ["i", "state"]


def test_unknown_sort_column_is_a_clear_error():
    with pytest.raises(ContractError, match="Cannot sort by nope"):
        result(SourceRequest(order_by=(Sort("nope"),)))


def test_pushed_down_ordering_is_not_reapplied():
    out = apply(
        to_reader(ROWS), SourceRequest(order_by=(Sort("i", True),)), ("order_by",)
    )
    assert out.read_all().column("i").to_pylist() == list(range(10))


def test_limit_truncates():
    assert result(SourceRequest(limit=3)).num_rows == 3


def test_limit_stops_pulling_from_the_source():
    pulled = []

    def batches():
        for i in range(5):
            pulled.append(i)
            yield pa.Table.from_pylist(ROWS)

    out = apply(to_reader(batches()), SourceRequest(limit=12), ()).read_all()
    assert out.num_rows == 12
    assert len(pulled) == 2


def test_columns_project_and_narrow_the_schema():
    reader = apply(to_reader(ROWS), SourceRequest(columns=("state",)), ())
    assert reader.schema.names == ["state"]
    assert reader.read_all().column_names == ["state"]


def test_filters_apply():
    out = result(SourceRequest(filters=(Filter("state", "=", "CA"),)))
    assert set(out.column("state").to_pylist()) == {"CA"}


def test_every_operator_runs():
    for predicate in (
        Filter("i", ">", 4),
        Filter("i", ">=", 4),
        Filter("i", "<", 4),
        Filter("i", "<=", 4),
        Filter("i", "!=", 4),
        Filter("i", "=", 4),
        Filter("state", "in", ["CA"]),
        Filter("state", "not in", ["CA"]),
        Filter("state", "like", "C%"),
    ):
        result(SourceRequest(filters=(predicate,)))


def test_combined_request():
    out = result(
        SourceRequest(limit=2, filters=(Filter("state", "=", "CA"),), columns=("i",))
    )
    assert out.num_rows == 2
    assert out.column_names == ["i"]


def test_unknown_column_is_a_clear_error():
    with pytest.raises(ContractError, match="Available columns"):
        result(SourceRequest(columns=("nope",)))
    with pytest.raises(ContractError, match="Available columns"):
        result(SourceRequest(filters=(Filter("nope", "=", 1),)))


def test_no_request_returns_the_reader_unchanged():
    reader = to_reader(ROWS)
    assert apply(reader, SourceRequest(), ()) is reader


# --- pushdown ----------------------------------------------------------------


def plain():
    return ROWS


def partial(limit=None, since=None):
    return ROWS


def whole(request: SourceRequest):
    return ROWS


def named_request(request):
    return ROWS


def test_pushdown_detection():
    assert pushdown_parameters(plain) == ()
    assert pushdown_parameters(partial) == ("limit", "since")
    assert pushdown_parameters(whole) == pushdown_parameters(named_request)
    assert "filters" in pushdown_parameters(whole)


def test_pushdown_suppresses_the_fallback():
    assert result(SourceRequest(limit=3), pushed=("limit",)).num_rows == 10


def test_fallback_still_applies_to_fields_not_pushed_down():
    out = result(
        SourceRequest(limit=3, filters=(Filter("state", "=", "CA"),)), pushed=("limit",)
    )
    assert set(out.column("state").to_pylist()) == {"CA"}
    assert out.num_rows == 5


def test_limit_pushdown_is_withdrawn_when_filters_stay_local():
    request = SourceRequest(limit=4, filters=(Filter("state", "=", "CA"),))
    assert effective_pushdown(("limit",), request) == ()
    assert effective_pushdown(("limit", "filters"), request) == ("limit", "filters")
    assert effective_pushdown(("limit",), SourceRequest(limit=4)) == ("limit",)


def test_limit_composes_with_a_local_filter():
    """A source that truncated first would return one row, not four."""
    request = SourceRequest(limit=4, filters=(Filter("state", "=", "CA"),))
    pushdown = effective_pushdown(pushdown_parameters(partial), request)

    def source(limit=None):
        return ROWS[: limit or len(ROWS)]

    out = apply(to_reader(source(**bind(source, request, pushdown))), request, pushdown)
    assert out.read_all().num_rows == 4


def test_withheld_fields_are_blanked_for_a_whole_request_function():
    request = SourceRequest(limit=4, filters=(Filter("state", "=", "CA"),))
    handed = bind(whole, request, ("filters",))["request"]
    assert handed.limit is None
    assert handed.filters == request.filters


def test_bind_omits_unset_fields_so_defaults_apply():
    assert bind(partial, SourceRequest(limit=4)) == {"limit": 4}
    assert bind(partial, SourceRequest()) == {}
    assert bind(plain, SourceRequest(limit=4)) == {}


def test_bind_hands_the_whole_request_over():
    request = SourceRequest(limit=4)
    assert bind(whole, request) == {"request": request}


def test_a_callable_with_no_introspectable_signature_pushes_nothing():
    """`min` is a builtin: inspect cannot describe it, so it owns no field."""
    assert pushdown_parameters(min) == ()
    assert bind(min, SourceRequest(limit=4)) == {}


# --- command-line decoding ---------------------------------------------------


def test_split_list_treats_empty_as_unset():
    assert split_list(None) is None
    assert split_list("") is None
    assert split_list("a, b ,,c") == ("a", "b", "c")


def test_split_pair_requires_a_value():
    assert split_pair(" day = 2026-01-01 ") == ("day", "2026-01-01")
    with pytest.raises(ContractError, match="--partition expects KEY=VALUE"):
        split_pair("day")


def test_request_from_strings_decodes_every_field():
    request = request_from_strings(
        limit=5,
        columns="i, state",
        filters=("state = CA",),
        order_by="state:desc,i",
        since="2026-01-01",
        partition=("day=2026-01-01",),
    )
    assert request == SourceRequest(
        limit=5,
        columns=("i", "state"),
        filters=(Filter("state", "=", "CA"),),
        order_by=(Sort("state", True), Sort("i", False)),
        since="2026-01-01",
        partition={"day": "2026-01-01"},
    )


def test_request_from_strings_defaults_to_an_empty_request():
    assert request_from_strings() == SourceRequest()


FULL_REQUEST = SourceRequest(
    limit=5,
    columns=("id", "first name"),
    filters=(
        Filter("first name", "not in", ["north side", "123"]),
        Filter("day", ">=", date(2026, 1, 2)),
        Filter("seen", "<", datetime(2026, 1, 2, 3, 4)),
        Filter("score", "=", 2.5),
        Filter("flag", "=", True),
    ),
    order_by=(Sort("id", True),),
    since="2026-01-01 00:00:00",
    partition={"day": "a=b c"},
    args=("it's", "", "-x"),
)


def test_a_request_round_trips_exactly():
    token = encode_request(FULL_REQUEST)
    assert set(token) <= set(
        "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"
    )
    assert decode_request(token) == FULL_REQUEST


def test_an_encoded_request_states_each_value_type():
    payload = decode_b64(encode_request(FULL_REQUEST))
    assert payload["v"] == 2
    assert [f["value"] for f in payload["filters"]] == [
        {"type": "string", "value": ["north side", "123"]},
        {"type": "date", "value": "2026-01-02"},
        {"type": "datetime", "value": "2026-01-02T03:04:00"},
        {"type": "float", "value": 2.5},
        {"type": "bool", "value": True},
    ]


def test_an_empty_request_encodes_only_its_version():
    assert decode_b64(encode_request(SourceRequest())) == {"v": 2}


@pytest.mark.parametrize("value", [["CA", 1], [], None, [None], object()])
def test_a_value_without_exactly_one_type_cannot_be_typed(value):
    with pytest.raises(ContractError):
        typed_value(value)


def test_a_float_written_as_a_json_integer_reads_as_a_float():
    value = read_typed_value({"type": "float", "value": 2})
    assert value == 2.0 and isinstance(value, float)


def envelope(**fields) -> str:
    return encode_b64({"v": 2, **fields})


def wire_filter(value: object, op: str = "=", column: str = "a") -> dict:
    return {"column": column, "op": op, "value": value}


@pytest.mark.parametrize(
    "token",
    [
        "not*base64",
        encode_b64([1]),
        encode_b64({"limit": 1}),
        encode_b64({"v": True}),
        encode_b64({"v": 3}),
        envelope(from_a_later_contract=1),
        envelope(limit=-1),
        envelope(limit=True),
        envelope(args=["a", 1]),
        envelope(columns="a"),
        envelope(since=5),
        envelope(partition={"day": 1}),
        envelope(filters={}),
        envelope(order_by=[{"column": "a"}]),
        envelope(order_by=[{"column": "a", "descending": "yes"}]),
        envelope(filters=[wire_filter(1)]),
        envelope(filters=[wire_filter({"type": "int", "value": 1}, op="~")]),
        envelope(filters=[wire_filter({"type": "int", "value": 1}, column="")]),
        envelope(filters=[wire_filter({"type": "int", "value": "1"})]),
        envelope(filters=[wire_filter({"type": "int", "value": True})]),
        envelope(filters=[wire_filter({"type": "uuid", "value": "x"})]),
        envelope(filters=[wire_filter({"type": "date", "value": "tuesday"})]),
        envelope(filters=[{**wire_filter({"type": "int", "value": 1}), "extra": 1}]),
    ],
)
def test_a_malformed_request_is_a_contract_error(token):
    with pytest.raises(ContractError):
        decode_request(token)


def test_an_encoded_request_joins_the_plain_flags():
    token = encode_request(SourceRequest(filters=(Filter("state", "=", "CA"),)))
    request = request_from_strings(filters=["i > 2"], limit=3, requests=[token])
    assert request.filters == (Filter("i", ">", 2), Filter("state", "=", "CA"))
    assert request.limit == 3


def test_requests_merge_and_refuse_a_field_given_twice():
    args = encode_request(SourceRequest(args=("a b",)))
    pushed = encode_request(SourceRequest(limit=2))
    merged = request_from_strings(requests=[args, pushed])
    assert merged == SourceRequest(args=("a b",), limit=2)
    with pytest.raises(ContractError, match="limit is given more than once"):
        request_from_strings(limit=1, requests=[pushed])
    with pytest.raises(ContractError, match="args is given more than once"):
        request_from_strings(args=["x"], requests=[args])


def test_static_args_lead_until_the_first_flag():
    argv = ["USBEL", "-1", "-h", "--limit", "2"]
    assert split_static_args(argv) == (("USBEL", "-1"), ["-h", "--limit", "2"])


def test_a_plain_date_filter_reads_as_the_column_type():
    days = pa.table({"day": [date(2026, 1, d) for d in (1, 2, 3)]})
    request = SourceRequest(filters=(Filter.parse("day >= 2026-01-02"),))
    kept = apply(days.to_reader(), request, ()).read_all()
    assert kept.column("day").to_pylist() == [date(2026, 1, 2), date(2026, 1, 3)]
    listed = SourceRequest(filters=(Filter("day", "in", ["2026-01-03"]),))
    assert apply(days.to_reader(), listed, ()).read_all().num_rows == 1
    bad = SourceRequest(filters=(Filter("day", "=", "tuesday"),))
    with pytest.raises(ContractError, match="not comparable"):
        apply(days.to_reader(), bad, ()).read_all()


def test_a_typed_date_filter_compares_as_a_date():
    days = pa.table({"day": [date(2026, 1, d) for d in (1, 2, 3)]})
    request = SourceRequest(filters=(Filter("day", "<", date(2026, 1, 2)),))
    assert apply(days.to_reader(), request, ()).read_all().num_rows == 1


def test_a_number_is_compared_without_narrowing_it_to_the_column():
    table = pa.table(
        {
            "n": pa.array([-2, -1, 0, 1, 2], pa.int32()),
            "f": pa.array([0.1, 2.0, 0.1, 0.1, 0.1], pa.float32()),
        }
    )
    expected = {
        "n < 1.5": [-2, -1, 0, 1],
        "n > -1.5": [-1, 0, 1, 2],
        "n = 1.5": [],
        "n in [1.5, 2]": [2],
        "n < 3000000000": [-2, -1, 0, 1, 2],
        "f = 0.1": [-2, 0, 1, 2],
        "f in [0.1]": [-2, 0, 1, 2],
    }
    for spelled, kept in expected.items():
        request = SourceRequest(filters=(Filter.parse(spelled),))
        rows = apply(table.to_reader(), request, ()).read_all()
        assert rows.column("n").to_pylist() == kept, spelled


def test_static_args_are_not_a_pushdown_field():
    def takes(args, limit=None):
        return ROWS

    assert "args" not in pushdown_parameters(takes)
    assert accepts_args(takes)
    assert not accepts_args(lambda limit=None: ROWS)
    assert bind(takes, SourceRequest(args=("a",))) == {"args": ("a",)}
    assert not accepts_args(max)  # no inspectable signature
