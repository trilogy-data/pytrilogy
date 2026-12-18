from datetime import date, datetime
from decimal import Decimal

import pytest

from trilogy import Dialects
from trilogy.core.enums import ValidationScope
from trilogy.core.exceptions import (
    DatasourceColumnBindingError,
    DatasourceGrainValidationError,
    DatasourceModelValidationError,
    ModelValidationError,
)
from trilogy.core.models.core import (
    ArrayType,
    DataType,
    EnumType,
    MapType,
    NumericType,
    StructType,
    TraitDataType,
)
from trilogy.execution.validation.datasource import type_check
from trilogy.execution.validation.environment import validate_environment


def test_type_check():
    # Basic string tests
    assert type_check("hello", DataType.STRING)
    assert not type_check(123, DataType.STRING)
    assert type_check("", DataType.STRING)  # empty string

    # Integer tests
    assert type_check(123, DataType.INTEGER)
    assert type_check(0, DataType.INTEGER)
    assert type_check(-123, DataType.INTEGER)
    assert not type_check("123", DataType.INTEGER)
    assert not type_check(123.0, DataType.INTEGER)  # float should not match int

    # BIGINT tests (same as INTEGER in implementation)
    assert type_check(123, DataType.BIGINT)
    assert type_check(2**63 - 1, DataType.BIGINT)  # large integer
    assert not type_check("123", DataType.BIGINT)
    assert not type_check(123.0, DataType.BIGINT)

    # Float tests
    assert type_check(123.45, DataType.FLOAT)
    assert type_check(123, DataType.FLOAT)  # int should match float
    assert type_check(0.0, DataType.FLOAT)
    assert type_check(-123.45, DataType.FLOAT)
    assert not type_check("123.45", DataType.FLOAT)

    # Decimal support in float
    decimal_val = Decimal("123.45")
    assert type_check(decimal_val, DataType.FLOAT)

    # NumericType tests
    numeric_type = NumericType()  # Assuming NumericType can be instantiated
    assert type_check(123.45, numeric_type)
    assert type_check(123, numeric_type)
    assert type_check(decimal_val, numeric_type)
    assert not type_check("123", numeric_type)

    # NUMBER and NUMERIC tests (both handle int, float, Decimal)
    assert type_check(123, DataType.NUMBER)
    assert type_check(123.45, DataType.NUMBER)
    assert type_check(decimal_val, DataType.NUMBER)
    assert not type_check("123", DataType.NUMBER)

    assert type_check(123, DataType.NUMERIC)
    assert type_check(123.45, DataType.NUMERIC)
    assert type_check(decimal_val, DataType.NUMERIC)
    assert not type_check("123", DataType.NUMERIC)

    # Boolean tests
    assert type_check(True, DataType.BOOL)
    assert type_check(False, DataType.BOOL)
    assert not type_check(1, DataType.BOOL)  # int should not match bool
    assert not type_check(0, DataType.BOOL)
    assert not type_check("true", DataType.BOOL)

    # Date tests
    test_date = date(2023, 12, 25)
    assert type_check(test_date, DataType.DATE)
    assert not type_check("2023-12-25", DataType.DATE)
    assert not type_check(
        datetime.now(), DataType.DATE
    )  # datetime should not match date

    # DateTime and Timestamp tests
    test_datetime = datetime(2023, 12, 25, 15, 30, 45)
    assert type_check(test_datetime, DataType.DATETIME)
    assert not type_check(test_datetime, DataType.TIMESTAMP)
    assert not type_check("2023-12-25 15:30:45", DataType.DATETIME)
    assert not type_check(
        test_date, DataType.DATETIME
    )  # date should not match datetime

    # Unix seconds tests
    assert type_check(1640995200, DataType.UNIX_SECONDS)  # int timestamp
    assert type_check(1640995200.123, DataType.UNIX_SECONDS)  # float timestamp
    assert not type_check("1640995200", DataType.UNIX_SECONDS)

    # Date part tests
    assert type_check("year", DataType.DATE_PART)
    assert type_check("month", DataType.DATE_PART)
    assert type_check("day", DataType.DATE_PART)
    assert not type_check(2023, DataType.DATE_PART)

    # Bytes tests
    assert type_check(b"\x00\x01", DataType.BYTES)
    assert type_check(bytearray(b"\x00\x01"), DataType.BYTES)
    assert not type_check("POINT(1 1)", DataType.BYTES)
    assert type_check(b"\x00\x01", DataType.GEOGRAPHY)

    # Array tests
    assert type_check([1, 2, 3], DataType.ARRAY)
    assert type_check([], DataType.ARRAY)  # empty array
    assert type_check(["a", "b"], DataType.ARRAY)
    assert not type_check("not a list", DataType.ARRAY)
    assert not type_check({"key": "value"}, DataType.ARRAY)

    # ArrayType tests
    array_type = ArrayType(type=DataType.INTEGER)
    assert type_check([1, 2, 3], array_type)
    assert not type_check("not a list", array_type)

    # Map tests
    assert type_check({"key": "value"}, DataType.MAP)
    assert type_check({}, DataType.MAP)  # empty dict
    assert type_check({"a": 1, "b": 2}, DataType.MAP)
    assert not type_check([1, 2, 3], DataType.MAP)
    assert not type_check("not a dict", DataType.MAP)

    # MapType tests
    map_type = MapType(key_type=DataType.STRING, value_type=DataType.STRING)
    assert type_check({"key": "value"}, map_type)
    assert not type_check([1, 2, 3], map_type)

    # Struct tests
    assert type_check({"field1": "value1"}, DataType.STRUCT)
    assert type_check({}, DataType.STRUCT)
    assert not type_check([1, 2, 3], DataType.STRUCT)

    # StructType tests
    struct_type = StructType(
        fields=[DataType.STRING, DataType.STRING],
        fields_map={"field1": DataType.STRING, "field2": DataType.STRING},
    )
    assert not type_check("not a dict", struct_type)

    # NULL tests
    assert type_check(None, DataType.NULL)
    assert not type_check("", DataType.NULL)
    assert not type_check(0, DataType.NULL)
    assert not type_check(False, DataType.NULL)

    # UNKNOWN tests (should accept anything)
    assert type_check("anything", DataType.UNKNOWN)
    assert type_check(123, DataType.UNKNOWN)
    assert type_check(None, DataType.UNKNOWN)
    assert type_check([1, 2, 3], DataType.UNKNOWN)
    assert type_check({"key": "value"}, DataType.UNKNOWN)

    # Nullable tests
    assert type_check(None, DataType.STRING)  # nullable by default
    assert type_check(None, DataType.INTEGER)
    assert type_check(None, DataType.FLOAT)
    assert type_check(None, DataType.BOOL)

    # Non-nullable tests
    assert not type_check(None, DataType.STRING, nullable=False)
    assert not type_check(None, DataType.INTEGER, nullable=False)
    assert not type_check(None, DataType.FLOAT, nullable=False)
    assert not type_check(None, DataType.BOOL, nullable=False)

    # EnumType tests
    enum_type = EnumType(
        type=DataType.STRING, values=["Full sun", "Partial shade", "Shade"]
    )
    assert type_check("Full sun", enum_type)
    assert type_check("Shade", enum_type)
    assert not type_check("full_sun", enum_type)  # original key, not display value
    assert not type_check(123, enum_type)  # wrong base type
    assert type_check(None, enum_type)  # nullable by default
    assert not type_check(None, enum_type, nullable=False)

    # TraitDataType tests (recursive handling)
    # Assuming TraitDataType wraps another DataType
    trait_string_type = TraitDataType(type=DataType.STRING, traits=[])
    assert type_check("hello", trait_string_type)
    assert not type_check(123, trait_string_type)
    assert type_check(None, trait_string_type)  # nullable by default
    assert not type_check(None, trait_string_type, nullable=False)

    # Nested TraitDataType
    nested_trait_type = TraitDataType(type=DataType.STRING, traits=[])
    assert type_check("hello", nested_trait_type)
    assert not type_check(123, nested_trait_type)

    # Edge cases and invalid types
    # Test with unsupported/custom types should return False
    class CustomType:
        pass

    custom_obj = CustomType()
    # These should all return False as they don't match any known type
    assert not type_check(custom_obj, DataType.STRING)
    assert not type_check(custom_obj, DataType.INTEGER)
    assert not type_check(custom_obj, DataType.ARRAY)


def test_type_check_edge_cases():
    """Additional edge case tests"""

    # Test very large numbers
    large_int = 2**100
    assert type_check(large_int, DataType.INTEGER)
    assert type_check(large_int, DataType.BIGINT)
    assert type_check(large_int, DataType.FLOAT)  # int should match float

    # Test special float values
    assert type_check(float("inf"), DataType.FLOAT)
    assert type_check(float("-inf"), DataType.FLOAT)
    # Note: NaN might need special handling depending on requirements
    # assert type_check(float('nan'), DataType.FLOAT)

    # Test empty collections
    assert type_check([], DataType.ARRAY)
    assert type_check({}, DataType.MAP)
    assert type_check({}, DataType.STRUCT)

    # Test nested collections
    nested_list = [[1, 2], [3, 4]]
    nested_dict = {"outer": {"inner": "value"}}
    assert type_check(nested_list, DataType.ARRAY)
    assert type_check(nested_dict, DataType.MAP)
    assert type_check(nested_dict, DataType.STRUCT)


def test_validate_datasource_fails_early_for_missing_grain_column():
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text("""
        key city string;
        property city.data_updated_through datetime;

        datasource city_update_time (
            data_updated_through: data_updated_through
        )
        grain (city)
        query '''
        SELECT 'USNYC' as city, TIMESTAMP '2024-01-01 00:00:00' as data_updated_through
        ''';
        """)

    with pytest.raises(ModelValidationError) as exc_info:
        validate_environment(
            executor.environment,
            scope=ValidationScope.DATASOURCES,
            exec=executor,
        )

    assert any(
        isinstance(child, DatasourceGrainValidationError)
        and "not present in datasource output: local.city" in child.message
        for child in exc_info.value.children or []
    )


def test_unique_property_validation_rejects_duplicate_values():
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text("""
        key id int;
        unique property id.code string;

        datasource items (
            id: id,
            code: code,
        )
        grain (id)
        query '''
        SELECT 1 AS id, 'shared' AS code UNION ALL
        SELECT 2, 'shared'
        ''';
        """)

    with pytest.raises(ModelValidationError) as exc_info:
        validate_environment(executor.environment, exec=executor)

    assert any(
        isinstance(child, DatasourceModelValidationError)
        and "Unique property local.code maps to multiple local.id values"
        in child.message
        for child in exc_info.value.children or []
    )


def test_property_validation_allows_duplicate_values():
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text("""
        key id int;
        property id.code string;

        datasource items (
            id: id,
            code: code,
        )
        grain (id)
        query '''
        SELECT 1 AS id, 'shared' AS code UNION ALL
        SELECT 2, 'shared'
        ''';
        """)

    validate_environment(executor.environment, exec=executor)


_CONTAINMENT_PREAMBLE = """
    key city string;
    key entity_id string;
    property entity_id.x float;
"""


def test_complete_where_containment_rejects_foreign_rows():
    """A `complete where` is trusted by the planner and cannot be enforced at
    generation time, so validation is what establishes it. A source returning
    another partition's rows must fail."""
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text(_CONTAINMENT_PREAMBLE + """
        partial datasource shared_feed (
            entity_id: entity_id,
            city: city,
            x: x,
        )
        grain (entity_id)
        complete where city = 'CITY_A'
        query '''
        SELECT 'a1' AS entity_id, 'CITY_A' AS city, 1.0 AS x UNION ALL
        SELECT 's1', 'CITY_B', 2.0
        ''';
        """)

    with pytest.raises(ModelValidationError) as exc_info:
        validate_environment(executor.environment, exec=executor)

    assert any(
        isinstance(child, DatasourceModelValidationError)
        and "fall outside its `complete where" in child.message
        for child in exc_info.value.children or []
    )


def test_complete_where_containment_flags_null_keyed_rows():
    """A NULL-keyed row is outside the claimed slice too — the check must not
    let it escape through NULL comparison semantics."""
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text(_CONTAINMENT_PREAMBLE + """
        partial datasource shared_feed (
            entity_id: entity_id,
            city: city,
            x: x,
        )
        grain (entity_id)
        complete where city = 'CITY_A'
        query '''
        SELECT 'a1' AS entity_id, 'CITY_A' AS city, 1.0 AS x UNION ALL
        SELECT 'n1', cast(null as varchar), 2.0
        ''';
        """)

    with pytest.raises(ModelValidationError) as exc_info:
        validate_environment(executor.environment, exec=executor)

    assert any(
        isinstance(child, DatasourceModelValidationError)
        and "fall outside its `complete where" in child.message
        for child in exc_info.value.children or []
    )


def test_complete_where_containment_accepts_honest_source():
    """The same claim passes once the source actually filters to it."""
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text(_CONTAINMENT_PREAMBLE + """
        partial datasource shared_feed (
            entity_id: entity_id,
            city: city,
            x: x,
        )
        grain (entity_id)
        complete where city = 'CITY_A'
        query '''
        SELECT 'a1' AS entity_id, 'CITY_A' AS city, 1.0 AS x UNION ALL
        SELECT 'a2', 'CITY_A', 2.0
        ''';
        """)

    validate_environment(executor.environment, exec=executor)


def test_complete_where_containment_skipped_when_column_absent():
    """The claim may name a column the source has no way to filter on — the
    same reason generation can't inject it. Skip rather than fail."""
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text(_CONTAINMENT_PREAMBLE + """
        partial datasource no_city (
            entity_id: entity_id,
            x: x,
        )
        grain (entity_id)
        complete where city = 'CITY_A'
        query '''
        SELECT 'a1' AS entity_id, 1.0 AS x UNION ALL
        SELECT 's1', 2.0
        ''';

        datasource cities (
            city: city,
        )
        grain (city)
        query '''SELECT 'CITY_A' AS city''';
        """)

    validate_environment(executor.environment, exec=executor)


_RANGE_PREAMBLE = """
    key entity_id string;
    property entity_id.d date;
"""

_RANGE_CLAIM = """
    grain (entity_id)
    complete where d between cast('2026-01-01' as date) and cast('2026-01-31' as date)
"""


def test_complete_where_containment_handles_between_claim():
    """A date-range partition is a realistic claim shape; the out-of-range row
    must be caught rather than the claim silently skipped."""
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text(
        _RANGE_PREAMBLE
        + "partial datasource january (entity_id: entity_id, d: d)"
        + _RANGE_CLAIM
        + """
        query '''
        SELECT 'a1' AS entity_id, cast('2026-01-15' as date) AS d UNION ALL
        SELECT 'b1', cast('2026-02-15' as date)
        ''';
        """
    )

    with pytest.raises(ModelValidationError) as exc_info:
        validate_environment(executor.environment, exec=executor)

    assert any(
        isinstance(child, DatasourceModelValidationError)
        and "fall outside its `complete where" in child.message
        for child in exc_info.value.children or []
    )


def test_complete_where_containment_accepts_in_range_between_claim():
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text(
        _RANGE_PREAMBLE
        + "partial datasource january (entity_id: entity_id, d: d)"
        + _RANGE_CLAIM
        + """
        query '''
        SELECT 'a1' AS entity_id, cast('2026-01-15' as date) AS d UNION ALL
        SELECT 'a2', cast('2026-01-31' as date)
        ''';
        """
    )

    validate_environment(executor.environment, exec=executor)


_MULTI_DATASOURCE_PREAMBLE = """
    key aircraft_id int;
    property aircraft_id.tail_num string;
    key flight_id int;
"""

_AIRCRAFT_DATASOURCE = """
    datasource aircraft (
        aircraft_id: aircraft_id,
        tail_num: tail_num,
    )
    grain (aircraft_id)
    query '''
    SELECT 1 AS aircraft_id, 'N1' AS tail_num UNION ALL
    SELECT 2, 'N2' UNION ALL
    SELECT 3, 'N3'
    ''';
"""


def test_multi_datasource_complete_binding_cardinality_mismatch():
    """A concept bound complete in two datasources must hold every value the
    other does; one that lacks a value should be marked partial."""
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text(_MULTI_DATASOURCE_PREAMBLE + _AIRCRAFT_DATASOURCE + """
        datasource flight (
            flight_id: flight_id,
            tail_num: tail_num,
        )
        grain (flight_id)
        query '''
        SELECT 10 AS flight_id, 'N1' AS tail_num UNION ALL
        SELECT 20, 'N1' UNION ALL
        SELECT 30, 'N2'
        ''';
        """)

    with pytest.raises(ModelValidationError) as exc_info:
        validate_environment(executor.environment, exec=executor)

    assert any(
        isinstance(child, DatasourceColumnBindingError)
        and "tail_num" in child.message
        and "bound complete in datasource flight" in child.message
        and "missing there" in child.message
        for child in exc_info.value.children or []
    )


def test_multi_datasource_partial_binding_is_not_flagged():
    """Marking the smaller binding as partial should suppress the mismatch error."""
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text(_MULTI_DATASOURCE_PREAMBLE + _AIRCRAFT_DATASOURCE + """
        datasource flight (
            flight_id: flight_id,
            tail_num: ~tail_num,
        )
        grain (flight_id)
        query '''
        SELECT 10 AS flight_id, 'N1' AS tail_num UNION ALL
        SELECT 20, 'N1' UNION ALL
        SELECT 30, 'N2'
        ''';
        """)

    validate_environment(executor.environment, exec=executor)


_AGGREGATE_PREAMBLE = """
    key id int;
    property id.carrier string;
    auto count <- count(id);

    datasource flight (
        id: id,
        carrier: carrier,
    )
    grain (id)
    query '''
    SELECT 1 AS id, 'AA' AS carrier UNION ALL
    SELECT 2, 'AA' UNION ALL
    SELECT 3, 'BA' UNION ALL
    SELECT 4, 'BA' UNION ALL
    SELECT 5, 'CA'
    ''';
"""


def test_multi_datasource_aggregate_count_totals_match():
    """A COUNT-derived metric exposed in multiple precomputed aggregate
    datasources should validate by comparing totals (SUM), not distinct
    cardinality — different grains have different distinct counts but the
    summed values must match."""
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text(_AGGREGATE_PREAMBLE + """
        datasource flight_count_total (
            flight_count: count,
        )
        query '''
        SELECT 5 AS flight_count
        ''';

        datasource flight_count_by_carrier (
            carrier: carrier,
            flight_count: count,
        )
        grain (carrier)
        query '''
        SELECT 'AA' AS carrier, 2 AS flight_count UNION ALL
        SELECT 'BA', 2 UNION ALL
        SELECT 'CA', 1
        ''';
        """)

    validate_environment(executor.environment, exec=executor)


def test_multi_datasource_aggregate_count_totals_mismatch():
    """If one aggregate datasource is missing rows, the SUM total diverges
    and the validator should flag the incomplete binding."""
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text(_AGGREGATE_PREAMBLE + """
        datasource flight_count_total (
            flight_count: count,
        )
        query '''
        SELECT 5 AS flight_count
        ''';

        datasource flight_count_by_carrier (
            carrier: carrier,
            flight_count: count,
        )
        grain (carrier)
        query '''
        SELECT 'AA' AS carrier, 2 AS flight_count UNION ALL
        SELECT 'BA', 2
        ''';
        """)

    with pytest.raises(ModelValidationError) as exc_info:
        validate_environment(executor.environment, exec=executor)

    assert any(
        isinstance(child, DatasourceColumnBindingError)
        and "count" in child.message
        and "flight_count_by_carrier" in child.message
        and "not marked as partial" in child.message
        for child in exc_info.value.children or []
    )


_NAMESPACE_PREFIX_COLLISION_PRODUCT = """
    key id int;
    property id.category string;

    datasource products (
        id: id,
        category: category,
    )
    grain (id)
    query '''
    SELECT 1 AS id, 'jeans' AS category UNION ALL
    SELECT 2, 'shirts'
    ''';
"""

_NAMESPACE_PREFIX_COLLISION_MAIN = """
    key item_id int;
    property item_id.product_category string;

    datasource inventory_items (
        item_id: item_id,
        product_id: product.id,
        product_category: product_category,
        category: product.category,
    )
    grain (item_id)
    query '''
    SELECT 10 AS item_id, 1 AS product_id, 'jeans' AS product_category,
        'jeans' AS category UNION ALL
    SELECT 20, 2, 'shirts', 'shirts'
    ''';
"""


def test_namespace_and_prefixed_property_grain_checks_are_distinct():
    """A namespace `product` and a sibling property `product_category` flatten
    to the same safe_address. The per-concept grain-check helpers must key off
    the concept address, not that flattened name — otherwise one overwrites the
    other and validation plans `product_category` against the products
    datasource, which cannot render it."""
    executor = Dialects.DUCK_DB.default_executor()
    executor.environment.parse(_NAMESPACE_PREFIX_COLLISION_PRODUCT, namespace="product")
    executor.execute_text(_NAMESPACE_PREFIX_COLLISION_MAIN)

    assert (
        executor.environment.concepts["product.category"].safe_address
        == executor.environment.concepts["local.product_category"].safe_address
    )

    validate_environment(executor.environment, exec=executor)


def test_concept_nullable_propagates_to_column_binding():
    """A concept declared nullable (`property x type?`) should accept NULLs in
    every datasource binding without requiring an explicit column-level `?`
    marker."""
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text("""
        key id int;
        property id.dep_time datetime?;

        datasource flight (
            id: id,
            dep_time: dep_time,
        )
        grain (id)
        query '''
        SELECT 1 AS id, TIMESTAMP '2024-01-01 10:00:00' AS dep_time UNION ALL
        SELECT 2, NULL
        ''';
        """)

    validate_environment(executor.environment, exec=executor)


def test_non_nullable_concept_still_flags_unexpected_nulls():
    """If neither the concept nor the column binding is marked nullable, NULL
    values in the data should still trigger a type-mismatch error."""
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text("""
        key id int;
        property id.tail_num string;

        datasource flight (
            id: id,
            tail_num: ~tail_num,
        )
        grain (id)
        query '''
        SELECT 1 AS id, 'N1' AS tail_num UNION ALL
        SELECT 2, NULL
        ''';
        """)

    with pytest.raises(ModelValidationError) as exc_info:
        validate_environment(executor.environment, exec=executor)

    assert any(
        isinstance(child, DatasourceColumnBindingError)
        and "tail_num" in child.message
        and "STRING(NULLABLE)" in child.message
        for child in exc_info.value.children or []
    )


def test_multi_datasource_count_distinct_metric_is_skipped():
    """COUNT_DISTINCT-derived metrics can't be cross-validated by SUM totals
    (the values aren't additive), so the validator should skip them rather
    than emit a spurious mismatch error."""
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text("""
        key id int;
        property id.region string;
        property id.carrier string;
        metric distinct_carriers <- count_distinct(carrier);

        datasource flight (
            id: id,
            region: region,
            carrier: carrier,
        )
        grain (id)
        query '''
        SELECT 1 AS id, 'NA' AS region, 'AA' AS carrier UNION ALL
        SELECT 2, 'NA', 'BA' UNION ALL
        SELECT 3, 'EU', 'CA' UNION ALL
        SELECT 4, 'EU', 'AA'
        ''';

        datasource carriers_by_region_a (
            region: region,
            distinct_carriers: distinct_carriers,
        )
        grain (region)
        query '''
        SELECT 'NA' AS region, 2 AS distinct_carriers UNION ALL
        SELECT 'EU', 2
        ''';

        datasource carriers_by_region_b (
            region: region,
            distinct_carriers: distinct_carriers,
        )
        grain (region)
        query '''
        SELECT 'NA' AS region, 2 AS distinct_carriers UNION ALL
        SELECT 'EU', 1
        ''';
        """)

    # Totals of a COUNT_DISTINCT metric are not comparable, so none is reported.
    # Both tables still claim `region` determines the metric, and EU breaks it.
    results = validate_environment(
        executor.environment, exec=executor, generate_only=True
    )
    errors = [str(r.result) for r in results if r.result]
    assert len(errors) == 1, errors
    assert "bound beside (local.region)" in errors[0], errors
    assert "'EU'" in errors[0], errors


def test_inferred_type_check():
    from trilogy.execution.validation.datasource import inferred_type_check

    # Simple match
    assert inferred_type_check(DataType.STRING, DataType.STRING)
    assert not inferred_type_check(DataType.STRING, DataType.INTEGER)

    # TraitDataType unwrapping
    trait = TraitDataType(type=DataType.INTEGER, traits=[])
    assert inferred_type_check(trait, DataType.INTEGER)
    assert inferred_type_check(DataType.INTEGER, trait)
    assert not inferred_type_check(trait, DataType.STRING)

    # EnumType matching
    enum_a = EnumType(type=DataType.STRING, values=["a", "b"])
    enum_b = EnumType(type=DataType.STRING, values=["a", "b"])
    enum_c = EnumType(type=DataType.STRING, values=["x", "y"])
    assert inferred_type_check(enum_a, enum_b)
    assert not inferred_type_check(enum_a, enum_c)
    # EnumType vs non-EnumType
    assert not inferred_type_check(enum_a, DataType.STRING)
    assert not inferred_type_check(DataType.STRING, enum_a)


def test_validate_environment_without_executor():
    """validate_environment with exec=None uses nullcontext — no crash."""
    from trilogy import Environment
    from trilogy.core.enums import ValidationScope
    from trilogy.execution.validation.environment import validate_environment

    env = Environment()
    env.parse("key id int;")
    # Should not raise — exercises the nullcontext() branch
    validate_environment(env, scope=ValidationScope.CONCEPTS)


def test_duckdb_refine_runtime_value_type():
    from trilogy.dialect.duckdb import DuckDBDialect

    dialect = DuckDBDialect()

    # bytes → geography when result_type is GEOGRAPHY
    assert (
        dialect.refine_runtime_value_type_for_validation(
            None, b"\x00", DataType.BYTES, DataType.GEOGRAPHY, DataType.GEOGRAPHY
        )
        == DataType.GEOGRAPHY
    )

    # No refinement when conditions don't match
    assert (
        dialect.refine_runtime_value_type_for_validation(
            None, b"\x00", DataType.BYTES, DataType.GEOGRAPHY, DataType.STRING
        )
        == DataType.BYTES
    )
    assert (
        dialect.refine_runtime_value_type_for_validation(
            None, "hello", DataType.STRING, DataType.STRING, None
        )
        == DataType.STRING
    )


def test_duckdb_get_result_column_types():
    from unittest.mock import Mock

    from sqlalchemy.engine import CursorResult

    from trilogy.dialect.duckdb import DuckDBDialect

    dialect = DuckDBDialect()

    assert dialect.get_result_column_types_for_validation(object()) is None

    cursor = Mock()
    cursor.description = [("Name", "VARCHAR"), ("Age", "INTEGER"), ("X",)]
    result = Mock(spec=CursorResult)
    result.cursor = cursor

    types = dialect.get_result_column_types_for_validation(result)
    assert types is not None
    assert types["name"] == DataType.STRING
    assert types["age"] == DataType.INTEGER
    assert "x" not in types  # skipped due to len < 2


def test_base_dialect_validation_defaults():
    from trilogy.dialect.base import BaseDialect

    dialect = BaseDialect()
    assert (
        dialect.refine_runtime_value_type_for_validation(
            None, "v", DataType.STRING, DataType.INTEGER
        )
        == DataType.STRING
    )
    assert dialect.get_result_column_types_for_validation(object()) is None


def test_validation_scope_reentrant():
    """Nested validation_scope calls should not reset the cache."""
    from trilogy import Dialects

    executor = Dialects.DUCK_DB.default_executor()
    with executor.validation_scope():
        executor._validation_datasource_cache["test"] = "value"
        # Re-entering should not reset
        with executor.validation_scope():
            assert executor._validation_datasource_cache.get("test") == "value"
        # Still intact after inner exit
        assert executor._validation_datasource_cache.get("test") == "value"
    # Cleaned up after outer exit
    assert executor._validation_datasource_cache is None


def test_validation_scope_cleans_up_temp_tables():
    """validation_scope should drop temp tables on exit."""
    from trilogy import Dialects

    executor = Dialects.DUCK_DB.default_executor()
    with executor.validation_scope():
        executor.execute_raw_sql(
            'CREATE TEMP TABLE "__trilogy_validation_cache_test" AS SELECT 1 AS x'
        )
        executor._validation_temp_tables.append("__trilogy_validation_cache_test")
    # Table should be dropped
    import pytest as _pytest
    from sqlalchemy.exc import ProgrammingError

    with _pytest.raises(ProgrammingError):
        executor.execute_raw_sql('SELECT * FROM "__trilogy_validation_cache_test"')


def test_get_validation_cached_datasource_skips_non_python_script():
    """Non-PYTHON_SCRIPT datasources should be returned as-is."""
    from trilogy import Dialects
    from trilogy.core.enums import AddressType
    from trilogy.core.models.datasource.address import Address
    from trilogy.core.models.datasource.datasource import Datasource

    executor = Dialects.DUCK_DB.default_executor()
    ds = Datasource(
        name="test_ds",
        columns=[],
        address=Address(location="test_table", type=AddressType.TABLE),
    )
    with executor.validation_scope():
        result = executor.get_validation_cached_datasource(ds)
        assert result is ds  # unchanged

    # Without validation scope (cache is None)
    result = executor.get_validation_cached_datasource(ds)
    assert result is ds


_UNIQUE_LIST = """
    import std.collection;
    key species string;
    property species.regions list<int>::unique;

    datasource ranges (species: species, regions: ?regions)
    grain (species)
    query '''
    SELECT 'oak' AS species, {oak} AS regions UNION ALL
    SELECT 'elm', [] UNION ALL
    SELECT 'ash', NULL::int[]
    ''';
"""


def test_unique_list_validation_rejects_a_repeated_element():
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text(_UNIQUE_LIST.format(oak="[1, 2, 1]"))

    with pytest.raises(ModelValidationError) as exc_info:
        validate_environment(executor.environment, exec=executor)

    assert any(
        isinstance(child, DatasourceModelValidationError)
        and "violate declared domain" in child.message
        and "local.regions" in child.message
        for child in exc_info.value.children or []
    )


def test_unique_list_validation_allows_distinct_empty_and_null_lists():
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text(_UNIQUE_LIST.format(oak="[1, 2]"))

    validate_environment(executor.environment, exec=executor)


def test_aggregate_rollups_at_different_grains_are_not_an_fd_violation():
    """A finer rollup holds the metric at its own grain, so its per-origin
    rows are partial counts, not competing values for the origin rollup."""
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text("""
        key id int;
        key origin string;
        key destination string;
        auto flight_count <- count(id);

        datasource flight_count_by_origin (
            origin: origin,
            flight_count: flight_count,
        )
        grain (origin)
        query '''
        SELECT 'SFO' AS origin, 3 AS flight_count
        ''';

        datasource flight_count_by_route (
            origin: origin,
            destination: destination,
            flight_count: flight_count,
        )
        grain (origin, destination)
        query '''
        SELECT 'SFO' AS origin, 'JFK' AS destination, 1 AS flight_count UNION ALL
        SELECT 'SFO', 'LAX', 2
        ''';
        """)

    results = validate_environment(
        executor.environment,
        exec=executor,
        scope=ValidationScope.CONCEPTS,
        generate_only=True,
    )
    errors = [str(r.result) for r in results if r.result]
    assert not any("claims determines it model-wide" in e for e in errors), errors


_NULL_MEMBER_MODEL = """
key region string?;
property region.label string;
datasource regions (region: {binding}region, label: label)
grain (region)
query '''
select 'east' as region, 'East' as label union all
select 'west', 'West'{null_row}
''';
"""


@pytest.mark.parametrize(
    "binding,null_row",
    [("~", ""), ("", " union all select null, 'Unknown'")],
)
def test_a_binding_of_a_nullable_key_matching_its_table_validates(
    binding: str, null_row: str
):
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text(_NULL_MEMBER_MODEL.format(binding=binding, null_row=null_row))
    validate_environment(executor.environment, exec=executor)


def test_a_complete_binding_of_a_nullable_key_must_hold_the_null_member():
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text(_NULL_MEMBER_MODEL.format(binding="", null_row=""))
    with pytest.raises(ModelValidationError) as exc_info:
        validate_environment(executor.environment, exec=executor)
    assert any(
        "declares NULL a member" in child.message and "~region" in child.message
        for child in exc_info.value.children or []
    )


def test_a_type_query_that_fails_to_run_reports_invalid_sql():
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text("""
        key id int;
        datasource broken (id: id)
        grain (id)
        address missing_table_for_validation;
        """)
    with pytest.raises(ModelValidationError) as exc_info:
        validate_environment(
            executor.environment, scope=ValidationScope.DATASOURCES, exec=executor
        )
    assert any(
        "Error executing type query" in child.message
        for child in exc_info.value.children or []
    )


def test_a_dialect_refined_value_type_can_pass_the_declared_type(monkeypatch):
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text("""
        key id int;
        property id.code int;
        datasource items (id: id, code: code)
        grain (id)
        query '''SELECT 1 AS id, 'x' AS code''';
        """)
    with pytest.raises(ModelValidationError):
        validate_environment(
            executor.environment, scope=ValidationScope.DATASOURCES, exec=executor
        )
    monkeypatch.setattr(
        executor.generator,
        "refine_runtime_value_type_for_validation",
        lambda *args, **kwargs: DataType.INTEGER,
    )
    validate_environment(
        executor.environment, scope=ValidationScope.DATASOURCES, exec=executor
    )
